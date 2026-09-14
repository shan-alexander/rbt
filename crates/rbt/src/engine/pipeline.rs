//! Named [`crate::Pipeline`] execution (ADR-012).
//!
//! Serial (`max_inflight = 1`) reuses the parent engine. Inflight > 1 clones rust
//! models + adapters onto **private** [`TransformationEngine`]s (new DataFusion
//! sessions). Host ScalarUDFs on the parent session are not copied — use serial
//! mode or register UDFs on each worker if you need them.

use super::{DagExecutionSummary, TransformationEngine};
use crate::core::pipeline::Pipeline;
use crate::core::project::RbtProjectConfig;
use crate::ops::{plan_pipeline_skip, PipelineSkipPlan};
use anyhow::{Context, Result};
use std::collections::HashMap;
use std::path::{Path, PathBuf};

/// One graph's result inside [`PipelineExecutionSummary`].
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct GraphExecutionSummary {
    pub name: String,
    pub skipped: bool,
    pub skip_reason: Option<String>,
    /// True when this graph ran only because an upstream graph ran (algebra).
    pub forced_by_upstream: bool,
    pub dag: DagExecutionSummary,
}

/// Result of [`TransformationEngine::execute_pipeline`].
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct PipelineExecutionSummary {
    pub pipeline: String,
    pub max_inflight: usize,
    pub graphs: Vec<GraphExecutionSummary>,
}

impl PipelineExecutionSummary {
    pub fn graph(&self, name: &str) -> Option<&GraphExecutionSummary> {
        self.graphs.iter().find(|g| g.name == name)
    }
}

fn resolve_output(graph_dir: Option<&Path>, default: &Path) -> PathBuf {
    match graph_dir {
        Some(p) if p.is_absolute() => p.to_path_buf(),
        Some(p) => default.join(p),
        None => default.to_path_buf(),
    }
}

impl TransformationEngine {
    /// Execute a named DAG-of-DAGs.
    ///
    /// 1. [`plan_pipeline_skip`] — per-graph `plan_skip` + `run(G) = !skip(G) || any(run(up))`.
    /// 2. Waves from [`Pipeline::execution_waves`].
    /// 3. `max_inflight == 1`: serial on **this** engine (same as [`Self::execute_independent`]).
    /// 4. `max_inflight > 1`: independent graphs in a wave run concurrently on private sessions.
    ///
    /// Graphs forced by upstream disable `skip_if_fingerprint_match` for that run so
    /// downstream slices rebuild when a shared dim graph ran.
    pub async fn execute_pipeline(
        &self,
        pipeline: &Pipeline,
        project_dir: impl AsRef<Path>,
        output_dir: impl AsRef<Path>,
        config: &RbtProjectConfig,
    ) -> Result<PipelineExecutionSummary> {
        let project_dir = project_dir.as_ref();
        let output_dir = output_dir.as_ref();
        let max_inflight = pipeline.max_inflight();
        let skip_plan = plan_pipeline_skip(pipeline, project_dir, config)
            .context("E_RBT_PIPELINE: plan_pipeline_skip failed")?;
        let waves = pipeline
            .execution_waves()
            .context("E_RBT_PIPELINE: execution_waves failed")?;

        if max_inflight <= 1 {
            tracing::info!(
                pipeline = %pipeline.name(),
                graphs = pipeline.graphs().len(),
                "E_RBT_PIPELINE: serial exec (max_inflight=1)"
            );
            let mut graphs = Vec::with_capacity(pipeline.graphs().len());
            for wave in waves {
                for i in wave {
                    graphs.push(
                        self.run_one_graph(
                            pipeline,
                            i,
                            &skip_plan,
                            project_dir,
                            output_dir,
                            config,
                        )
                        .await?,
                    );
                }
            }
            return Ok(PipelineExecutionSummary {
                pipeline: pipeline.name().to_string(),
                max_inflight,
                graphs,
            });
        }

        tracing::info!(
            pipeline = %pipeline.name(),
            graphs = pipeline.graphs().len(),
            max_inflight,
            "E_RBT_PIPELINE: concurrent graphs (private sessions)"
        );

        use futures::stream::{self, StreamExt};

        let mut done: HashMap<String, GraphExecutionSummary> = HashMap::new();
        for wave in waves {
            let results = stream::iter(wave.into_iter())
                .map(|i| {
                    let g = &pipeline.graphs()[i];
                    let name = g.name().to_string();
                    let dag = g.dag().clone();
                    let mut scope = g.effective_scope();
                    let row = skip_plan.graphs.iter().find(|r| r.name == name);
                    let forced = row.map(|r| r.forced_by_upstream).unwrap_or(false);
                    if forced {
                        scope.skip_if_fingerprint_match = false;
                    }
                    let skip_reason = row.map(|r| r.reason.clone());
                    let out = resolve_output(g.output_dir(), output_dir);
                    let project_dir = project_dir.to_path_buf();
                    let config = config.clone();
                    let worker = self.spawn_private_engine();
                    async move {
                        let worker = worker.with_context(|| {
                            format!("E_RBT_PIPELINE: spawn private engine for graph '{name}'")
                        })?;
                        let dag_sum = worker
                            .execute_dag_with_scope(&dag, &project_dir, &out, &config, &scope)
                            .await
                            .with_context(|| format!("E_RBT_PIPELINE: graph '{name}' failed"))?;
                        Ok::<_, anyhow::Error>(GraphExecutionSummary {
                            skipped: dag_sum.skipped,
                            skip_reason: dag_sum.skip_reason.clone().or(skip_reason),
                            forced_by_upstream: forced,
                            name,
                            dag: dag_sum,
                        })
                    }
                })
                .buffer_unordered(max_inflight)
                .collect::<Vec<_>>()
                .await;

            for r in results {
                let s = r?;
                done.insert(s.name.clone(), s);
            }
        }

        let graphs = skip_plan
            .graphs
            .iter()
            .filter_map(|r| done.remove(&r.name))
            .collect();
        Ok(PipelineExecutionSummary {
            pipeline: pipeline.name().to_string(),
            max_inflight,
            graphs,
        })
    }

    async fn run_one_graph(
        &self,
        pipeline: &Pipeline,
        index: usize,
        skip_plan: &PipelineSkipPlan,
        project_dir: &Path,
        output_dir: &Path,
        config: &RbtProjectConfig,
    ) -> Result<GraphExecutionSummary> {
        let g = &pipeline.graphs()[index];
        let name = g.name();
        let mut scope = g.effective_scope();
        let row = skip_plan.graphs.iter().find(|r| r.name == name);
        let forced = row.map(|r| r.forced_by_upstream).unwrap_or(false);
        if forced {
            scope.skip_if_fingerprint_match = false;
        }
        let skip_reason = row.map(|r| r.reason.clone());
        let out = resolve_output(g.output_dir(), output_dir);
        let dag_sum = self
            .execute_dag_with_scope(g.dag(), project_dir, &out, config, &scope)
            .await
            .with_context(|| format!("E_RBT_PIPELINE: graph '{name}' failed"))?;
        Ok(GraphExecutionSummary {
            skipped: dag_sum.skipped,
            skip_reason: dag_sum.skip_reason.clone().or(skip_reason),
            forced_by_upstream: forced,
            name: name.to_string(),
            dag: dag_sum,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::dag::{Materialization, ModelLayer};
    use crate::core::frontmatter::{SourceFormat, StagingFrontmatter};
    use crate::core::pipeline::{Pipeline, PipelineGraph};
    use crate::{DagBuilder, ModelSpec, RbtProjectConfig, RunScope};
    use std::fs;

    fn bronze_graph(
        graph_name: &str,
        model: &str,
        file_name: &str,
        table: &str,
        root: &Path,
        skip: bool,
    ) -> PipelineGraph {
        let fm = StagingFrontmatter {
            scan_path: Some(file_name.into()),
            source_format: Some(SourceFormat::Jsonl),
            source_name: Some("bronze".into()),
            source_table: Some(table.into()),
            ..Default::default()
        };
        let out = root.join(format!("{model}.parquet"));
        let dag = DagBuilder::new()
            .model(
                ModelSpec::sql(
                    model,
                    format!("SELECT * FROM {{{{ source('bronze', '{table}') }}}}"),
                )
                .layer(ModelLayer::Staging)
                .materialization(Materialization::Table)
                .frontmatter(fm)
                .output_path(out.to_string_lossy()),
            )
            .build()
            .unwrap();
        let mut scope = RunScope::new();
        scope.skip_if_fingerprint_match = skip;
        PipelineGraph::new(graph_name, dag).with_scope(scope)
    }

    #[tokio::test]
    async fn pipeline_dirty_hourly_skips_independent_daily() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let root = temp.path();
        fs::write(root.join("hourly.jsonl"), "{\"id\":1}\n")?;
        fs::write(root.join("daily.jsonl"), "{\"id\":10}\n")?;

        let pipeline = Pipeline::builder("facts")
            .graph(bronze_graph(
                "fact_hourly",
                "stg_hourly",
                "hourly.jsonl",
                "hourly",
                root,
                true,
            ))
            .graph(bronze_graph(
                "fact_daily",
                "stg_daily",
                "daily.jsonl",
                "daily",
                root,
                true,
            ))
            .max_inflight(2)
            .build()?;

        let engine = TransformationEngine::new();
        let cfg = RbtProjectConfig::default();
        let s1 = engine.execute_pipeline(&pipeline, root, root, &cfg).await?;
        assert_eq!(s1.max_inflight, 2);
        assert_eq!(s1.graphs.len(), 2);
        assert!(s1.graphs.iter().all(|g| !g.skipped));
        assert_eq!(s1.graph("fact_hourly").unwrap().dag.models_executed, 1);
        assert_eq!(s1.graph("fact_daily").unwrap().dag.models_executed, 1);

        let s2 = engine.execute_pipeline(&pipeline, root, root, &cfg).await?;
        assert!(
            s2.graph("fact_hourly").unwrap().skipped,
            "clean hourly should skip"
        );
        assert!(
            s2.graph("fact_daily").unwrap().skipped,
            "clean daily should skip"
        );

        fs::write(root.join("hourly.jsonl"), "{\"id\":1}\n{\"id\":2}\n")?;
        let plan = plan_pipeline_skip(&pipeline, root, &cfg)?;
        assert!(!plan.should_skip);
        assert!(
            plan.run_graphs.contains(&"fact_hourly".into()),
            "{:?}",
            plan.run_graphs
        );
        assert!(
            !plan.run_graphs.contains(&"fact_daily".into()),
            "{:?}",
            plan.run_graphs
        );

        let s3 = engine.execute_pipeline(&pipeline, root, root, &cfg).await?;
        assert!(!s3.graph("fact_hourly").unwrap().skipped);
        assert_eq!(s3.graph("fact_hourly").unwrap().dag.models_executed, 1);
        assert!(
            s3.graph("fact_daily").unwrap().skipped,
            "dirty hourly must not rebuild independent daily"
        );
        Ok(())
    }

    #[tokio::test]
    async fn pipeline_dirty_dim_forces_downstream_facts() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let root = temp.path();
        fs::write(root.join("dim.jsonl"), "{\"id\":1}\n")?;
        fs::write(root.join("hourly.jsonl"), "{\"id\":1}\n")?;
        fs::write(root.join("daily.jsonl"), "{\"id\":10}\n")?;

        let pipeline = Pipeline::builder("medallion")
            .graph(bronze_graph(
                "dim_daily",
                "stg_dim",
                "dim.jsonl",
                "dim",
                root,
                true,
            ))
            .graph(bronze_graph(
                "fact_hourly",
                "stg_hourly",
                "hourly.jsonl",
                "hourly",
                root,
                true,
            ))
            .graph(bronze_graph(
                "fact_daily",
                "stg_daily",
                "daily.jsonl",
                "daily",
                root,
                true,
            ))
            .edge("dim_daily", "fact_hourly")
            .edge("dim_daily", "fact_daily")
            .max_inflight(2)
            .build()?;

        let engine = TransformationEngine::new();
        let cfg = RbtProjectConfig::default();
        let _ = engine.execute_pipeline(&pipeline, root, root, &cfg).await?;

        fs::write(root.join("dim.jsonl"), "{\"id\":1}\n{\"id\":2}\n")?;
        let plan = plan_pipeline_skip(&pipeline, root, &cfg)?;
        let dim = plan.graphs.iter().find(|g| g.name == "dim_daily").unwrap();
        let hourly = plan
            .graphs
            .iter()
            .find(|g| g.name == "fact_hourly")
            .unwrap();
        let daily = plan.graphs.iter().find(|g| g.name == "fact_daily").unwrap();
        assert!(dim.should_run);
        assert!(!dim.forced_by_upstream);
        assert!(
            hourly.should_run && hourly.forced_by_upstream,
            "{}",
            hourly.reason
        );
        assert!(
            daily.should_run && daily.forced_by_upstream,
            "{}",
            daily.reason
        );

        let s = engine.execute_pipeline(&pipeline, root, root, &cfg).await?;
        assert!(!s.graph("dim_daily").unwrap().skipped);
        assert!(!s.graph("fact_hourly").unwrap().skipped);
        assert!(!s.graph("fact_daily").unwrap().skipped);
        assert!(s.graph("fact_hourly").unwrap().forced_by_upstream);
        assert!(s.graph("fact_daily").unwrap().forced_by_upstream);
        Ok(())
    }
}
