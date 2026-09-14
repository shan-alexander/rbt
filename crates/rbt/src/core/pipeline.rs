//! Named DAG-of-DAGs IR (ADR-010 L1 / ADR-012).
//!
//! [`Pipeline`] is a graph whose nodes are [`PipelineGraph`]s (each a [`ModelDag`] +
//! [`RunScope`]). Edges are **graph → graph** barriers (`dim_daily` → `fact_hourly`).
//! Default execution is serial (`max_inflight = 1`). Opt-in inflight > 1 uses private
//! DataFusion sessions — same isolation as RBT-C L1 workers.
//!
//! Graph skip algebra (applied by [`crate::ops::plan_pipeline_skip`]):
//!
//! ```text
//! skip_self(G) = plan_skip(G.dag).should_skip
//! run(G)       = !skip_self(G) || any(run(upstream graphs))
//! ```
//!
//! This does **not** replace in-DAG WorkUnits (RBT-C) or per-node skip inside a graph.

use super::dag::ModelDag;
use super::run_scope::RunScope;
use crate::RbtError;
use anyhow::{bail, Result};
use petgraph::algo::is_cyclic_directed;
use petgraph::graph::DiGraph;
use std::collections::HashMap;
use std::path::{Path, PathBuf};

/// One named [`ModelDag`] in a [`Pipeline`].
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct PipelineGraph {
    name: String,
    dag: ModelDag,
    scope: RunScope,
    output_dir: Option<PathBuf>,
}

impl PipelineGraph {
    /// Graph `name` is the default [`RunScope::pipeline_id`] when the scope has none.
    pub fn new(name: impl Into<String>, dag: ModelDag) -> Self {
        Self {
            name: name.into(),
            dag,
            scope: RunScope::new(),
            output_dir: None,
        }
    }

    pub fn with_scope(mut self, scope: RunScope) -> Self {
        self.scope = scope;
        self
    }

    /// Per-graph lake output root (disjoint write paths). Relative paths resolve
    /// against [`crate::TransformationEngine::execute_pipeline`]'s `output_dir`.
    pub fn with_output_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.output_dir = Some(dir.into());
        self
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn dag(&self) -> &ModelDag {
        &self.dag
    }

    pub fn scope(&self) -> &RunScope {
        &self.scope
    }

    pub fn output_dir(&self) -> Option<&Path> {
        self.output_dir.as_deref()
    }

    /// Scope used for skip + execute: `pipeline_id` defaults to this graph's name.
    pub fn effective_scope(&self) -> RunScope {
        let mut s = self.scope.clone();
        if s.pipeline_id
            .as_ref()
            .map(|p| p.trim().is_empty())
            .unwrap_or(true)
        {
            s.pipeline_id = Some(self.name.clone());
        }
        s
    }
}

/// Named graph-of-graphs. Build with [`PipelineBuilder`].
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Pipeline {
    name: String,
    graphs: Vec<PipelineGraph>,
    /// `(upstream, downstream)` — upstream must complete before downstream starts.
    edges: Vec<(String, String)>,
    /// Concurrent independent graphs. `1` = serial on the parent engine (default).
    max_inflight: usize,
}

impl Pipeline {
    pub fn builder(name: impl Into<String>) -> PipelineBuilder {
        PipelineBuilder::new(name)
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn graphs(&self) -> &[PipelineGraph] {
        &self.graphs
    }

    pub fn graph(&self, name: &str) -> Option<&PipelineGraph> {
        self.graphs.iter().find(|g| g.name == name)
    }

    pub fn edges(&self) -> &[(String, String)] {
        &self.edges
    }

    pub fn max_inflight(&self) -> usize {
        self.max_inflight.max(1)
    }

    /// Graph names that must complete before `name` (direct upstreams).
    pub fn upstream_names(&self, name: &str) -> Vec<&str> {
        self.edges
            .iter()
            .filter(|(_, d)| d == name)
            .map(|(u, _)| u.as_str())
            .collect()
    }

    /// Topological graph indices (insertion order is a stable tie-break).
    pub fn topological_indices(&self) -> Result<Vec<usize>> {
        Ok(self.execution_waves()?.into_iter().flatten().collect())
    }

    /// Independent-graph waves: each inner vec may run concurrently (up to `max_inflight`).
    pub fn execution_waves(&self) -> Result<Vec<Vec<usize>>> {
        let n = self.graphs.len();
        if n == 0 {
            return Ok(Vec::new());
        }
        let mut idx: HashMap<&str, usize> = HashMap::with_capacity(n);
        for (i, g) in self.graphs.iter().enumerate() {
            idx.insert(g.name.as_str(), i);
        }
        let mut indeg = vec![0usize; n];
        let mut adj = vec![Vec::new(); n];
        for (u, d) in &self.edges {
            let ui = *idx
                .get(u.as_str())
                .ok_or_else(|| RbtError::Pipeline(format!("unknown upstream graph '{u}'")))?;
            let di = *idx
                .get(d.as_str())
                .ok_or_else(|| RbtError::Pipeline(format!("unknown downstream graph '{d}'")))?;
            adj[ui].push(di);
            indeg[di] += 1;
        }
        let mut remaining = vec![true; n];
        let mut waves = Vec::new();
        loop {
            let wave: Vec<usize> = (0..n).filter(|&i| remaining[i] && indeg[i] == 0).collect();
            if wave.is_empty() {
                if remaining.iter().any(|&r| r) {
                    return Err(RbtError::Pipeline(
                        "cycle detected while computing execution waves".into(),
                    )
                    .into());
                }
                break;
            }
            for &i in &wave {
                remaining[i] = false;
                for &s in &adj[i] {
                    indeg[s] = indeg[s].saturating_sub(1);
                }
            }
            waves.push(wave);
        }
        Ok(waves)
    }
}

/// Fluent builder for [`Pipeline`].
#[derive(Debug, Clone)]
pub struct PipelineBuilder {
    name: String,
    graphs: Vec<PipelineGraph>,
    edges: Vec<(String, String)>,
    max_inflight: usize,
}

impl PipelineBuilder {
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            graphs: Vec::new(),
            edges: Vec::new(),
            max_inflight: 1,
        }
    }

    pub fn graph(mut self, graph: PipelineGraph) -> Self {
        self.graphs.push(graph);
        self
    }

    /// Convenience: named graph with default [`RunScope`].
    pub fn add(self, name: impl Into<String>, dag: ModelDag) -> Self {
        self.graph(PipelineGraph::new(name, dag))
    }

    /// `upstream` must finish before `downstream` starts.
    pub fn edge(mut self, upstream: impl Into<String>, downstream: impl Into<String>) -> Self {
        self.edges.push((upstream.into(), downstream.into()));
        self
    }

    /// Concurrent independent graphs. `1` (default) is serial on one engine.
    /// Values `> 1` opt into private sessions per inflight graph.
    pub fn max_inflight(mut self, n: usize) -> Self {
        self.max_inflight = n.max(1);
        self
    }

    pub fn build(self) -> Result<Pipeline> {
        let name = self.name.trim().to_string();
        if name.is_empty() {
            bail!(RbtError::Pipeline("pipeline name must be non-empty".into()));
        }
        let mut seen = HashMap::new();
        for (i, g) in self.graphs.iter().enumerate() {
            let n = g.name.trim();
            if n.is_empty() {
                return Err(
                    RbtError::Pipeline(format!("graph at index {i} has an empty name")).into(),
                );
            }
            if let Some(prev) = seen.insert(n.to_string(), i) {
                return Err(RbtError::Pipeline(format!(
                    "duplicate graph name '{n}' (indices {prev} and {i})"
                ))
                .into());
            }
        }
        let mut pg: DiGraph<(), ()> = DiGraph::new();
        let mut map = HashMap::new();
        for g in &self.graphs {
            let idx = pg.add_node(());
            map.insert(g.name.as_str(), idx);
        }
        for (u, d) in &self.edges {
            let Some(&ui) = map.get(u.as_str()) else {
                return Err(
                    RbtError::Pipeline(format!("edge references unknown graph '{u}'")).into(),
                );
            };
            let Some(&di) = map.get(d.as_str()) else {
                return Err(
                    RbtError::Pipeline(format!("edge references unknown graph '{d}'")).into(),
                );
            };
            if ui == di {
                return Err(RbtError::Pipeline(format!("self-edge on graph '{u}'")).into());
            }
            pg.add_edge(ui, di, ());
        }
        if is_cyclic_directed(&pg) {
            return Err(RbtError::Pipeline(format!(
                "cycle in pipeline '{name}' (graph-of-graphs must be a DAG)"
            ))
            .into());
        }
        Ok(Pipeline {
            name,
            graphs: self.graphs,
            edges: self.edges,
            max_inflight: self.max_inflight.max(1),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::dag_builder::{DagBuilder, ModelSpec};

    fn tiny(name: &str) -> ModelDag {
        DagBuilder::new()
            .model(
                ModelSpec::sql(name, "SELECT 1 AS id").output_path(format!("/tmp/{name}.parquet")),
            )
            .build()
            .unwrap()
    }

    #[test]
    fn waves_dim_then_two_facts() -> Result<()> {
        let p = Pipeline::builder("medallion")
            .add("dim_daily", tiny("stg_dim"))
            .add("fact_hourly", tiny("stg_hourly"))
            .add("fact_daily", tiny("stg_daily"))
            .edge("dim_daily", "fact_hourly")
            .edge("dim_daily", "fact_daily")
            .max_inflight(2)
            .build()?;
        assert_eq!(p.max_inflight(), 2);
        let waves = p.execution_waves()?;
        assert_eq!(waves.len(), 2);
        assert_eq!(waves[0], vec![0]); // dim insertion order
        assert_eq!(waves[1], vec![1, 2]); // both facts
        let hourly = p.graph("fact_hourly").unwrap();
        assert_eq!(
            hourly.effective_scope().pipeline_id.as_deref(),
            Some("fact_hourly")
        );
        Ok(())
    }

    #[test]
    fn cycle_fail_closed() {
        let err = Pipeline::builder("bad")
            .add("a", tiny("stg_a"))
            .add("b", tiny("stg_b"))
            .edge("a", "b")
            .edge("b", "a")
            .build()
            .unwrap_err();
        let msg = format!("{err:#}");
        assert!(msg.contains("E_RBT_PIPELINE"), "{msg}");
        assert!(msg.contains("cycle"), "{msg}");
    }

    #[test]
    fn duplicate_and_unknown_edge() {
        let dup = Pipeline::builder("p")
            .add("a", tiny("stg_a"))
            .add("a", tiny("stg_a2"))
            .build()
            .unwrap_err();
        assert!(format!("{dup:#}").contains("duplicate"));
        let unk = Pipeline::builder("p")
            .add("a", tiny("stg_a"))
            .edge("a", "missing")
            .build()
            .unwrap_err();
        assert!(format!("{unk:#}").contains("unknown"));
    }

    #[test]
    fn host_pipeline_id_not_overwritten() -> Result<()> {
        let g = PipelineGraph::new("hourly", tiny("stg_h"))
            .with_scope(RunScope::new().with_pipeline_id("facts_hourly"));
        assert_eq!(
            g.effective_scope().pipeline_id.as_deref(),
            Some("facts_hourly")
        );
        Ok(())
    }
}
