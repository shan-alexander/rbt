//! Lake ops façade for embedders (RBT-L1.4 / ADR-007).
//!
//! Thin composition over receipts, fingerprints, materializers, and [`ModelSpec`].
//! Does **not** introduce a second execution engine — same SoT as CLI/`execute_dag*`.
//!
//! # Patterns
//!
//! Structural **façade**: intentional, stable names for the 80% silver path so hosts
//! avoid inventing skip paths or re-copying engine skip logic.
//!
//! # Example
//!
//! ```rust,no_run
//! use rbt::ops::{plan_skip, stage_model_spec, upsert_registry};
//! use rbt::{ModelDag, RbtProjectConfig, RunScope, SourceFormat, UpsertConfig};
//! use std::path::Path;
//! # fn demo(dag: &ModelDag, cfg: &RbtProjectConfig, batches: &[rbt::arrow::record_batch::RecordBatch]) -> anyhow::Result<()> {
//! let project = Path::new(".");
//! let scope = RunScope::new().with_var("report_date", "2026-08-01");
//! let plan = plan_skip(dag, project, cfg, &scope)?;
//! if plan.should_skip {
//!     return Ok(());
//! }
//! let stg = stage_model_spec(
//!     "stg_events",
//!     "SELECT * FROM {{ source('bronze', 'events') }}",
//!     "bronze/events",
//!     SourceFormat::Parquet,
//!     Some(&["entity_id".into()]),
//! ).output_path("/tmp/stg_events.parquet");
//! let _ = stg;
//! let upsert_cfg = UpsertConfig {
//!     unique_key: vec!["entity_id".into()],
//!     touch_columns: vec!["last_seen".into()],
//!     compare_columns: None,
//! };
//! upsert_registry(Path::new("/tmp/dim.parquet"), batches, &upsert_cfg, None, &[])?;
//! # Ok(())
//! # }
//! ```

use crate::core::dag::{Materialization, ModelDag, ModelLayer};
use crate::core::dag_builder::ModelSpec;
use crate::core::frontmatter::{SourceFormat, StagingFrontmatter};
use crate::core::pipeline::Pipeline;
use crate::core::project::RbtProjectConfig;
use crate::core::receipt::{
    artifact_fingerprint, bronze_fingerprint, effective_contract_version,
    fingerprints_match_for_skip, node_inputs_fingerprint, RunReceipt, RunStatus,
};
use crate::core::run_scope::RunScope;
use crate::materializer::stream::{MaterializeWriteOptions, StreamWriteStats};
use crate::materializer::upsert::{materialize_keyed_upsert, UpsertConfig, UpsertStats};
use crate::testing::Assertion;
use anyhow::Result;
use arrow::record_batch::RecordBatch;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};

/// Per-node skip row (ADR-010). Hosts print this without reimplementing fingerprints.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct NodeSkipPlan {
    pub name: String,
    /// True when this node's own inputs match last Ok (before downstream propagation).
    pub skip_self: bool,
    /// True after `run(n) = !skip_self || any(run(upstream))` — engine uses this.
    pub should_run: bool,
    pub reason: String,
    pub inputs_fp: String,
    pub previous_inputs_fp: Option<String>,
    pub output_fp: Option<String>,
}

/// Result of comparing current bronze fingerprint to the latest successful receipt.
///
/// **Skip is pipeline-level** unless per-node `inputs_fp` exists on the last Ok receipt:
/// whole DAG, `skip_scope_key` (vars + identity + `pipeline_id` + DAG model-set),
/// scan-contract files + upstream output stats + optional Design B `content_id`.
/// `contract_version` is the coarse nuke. See EMBEDDING.md and ADR-010.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct SkipPlan {
    /// Current bronze fingerprint (path_stat or content mode per project config).
    pub current_fingerprint: String,
    /// Effective contract version used for the compare.
    pub contract_version: String,
    /// Scope key used to load `latest_{scope_key}.json` ([`RunScope::skip_scope_key`]).
    pub scope_key: String,
    /// Previous successful receipt fingerprint, if any.
    pub previous_fingerprint: Option<String>,
    /// True when **every** node may skip (whole-DAG skip).
    pub should_skip: bool,
    /// Human-readable reason when `should_skip` or when forced re-run.
    pub reason: String,
    /// DAG model-set id mixed into `scope_key`.
    pub dag_identity: String,
    /// Per-node plans (topo order). Empty on fingerprint errors.
    pub nodes: Vec<NodeSkipPlan>,
    /// Model names that must materialize (`should_run`).
    pub run_models: Vec<String>,
    /// True when last Ok receipt had per-node `inputs_fp` — `run_models` is authoritative.
    pub per_node: bool,
}

/// Per-graph skip row for a named [`Pipeline`] (ADR-012).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct GraphSkipPlan {
    pub name: String,
    /// True when this graph's own [`plan_skip`] says whole-DAG skip.
    pub skip_self: bool,
    /// After `run(G) = !skip_self || any(run(upstream))`. Skip-disabled scopes always run.
    pub should_run: bool,
    /// True when `should_run` only because an upstream graph ran.
    pub forced_by_upstream: bool,
    pub reason: String,
    pub dag: SkipPlan,
}

/// Pipeline-level skip plan (topo order).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct PipelineSkipPlan {
    pub pipeline: String,
    pub graphs: Vec<GraphSkipPlan>,
    /// Graph names that must execute (`should_run`).
    pub run_graphs: Vec<String>,
    /// True when **every** graph may skip.
    pub should_skip: bool,
}

/// Plan whether a scoped run can skip (library form of CLI `--skip-if-match`).
///
/// **Identity (ADR-010):**
/// 1. Latest receipt for `scope.skip_scope_key(dag)` with `status == Ok`
///    (`latest_` is never updated by `Skipped` receipts).
/// 2. When that receipt has per-node `inputs_fp`, skip is **per-node**:
///    dirty bronze → node + downstream; dirty dim output → dim + `ref()` marts;
///    independent map kernels whose inputs did not change stay skipped.
/// 3. Legacy receipts (no per-node fps) compare whole-DAG bronze fingerprint +
///    `contract_version` (0.10 behaviour, but with DAG identity in the key).
///
/// Does **not** require `scope.skip_if_fingerprint_match` to be set — the host decides
/// whether to honour `should_skip` / `run_models`.
pub fn plan_skip(
    dag: &ModelDag,
    project_dir: &Path,
    config: &RbtProjectConfig,
    scope: &RunScope,
) -> Result<SkipPlan> {
    scope.validate_identity()?;
    warn_identity_in_templates(dag, scope);
    let dag_identity = dag.dag_identity();
    let scope_key = scope.skip_scope_key(dag);
    let contract_version = effective_contract_version(config, scope);
    let current_fingerprint = bronze_fingerprint(dag, project_dir, config, scope)?;

    let prev = RunReceipt::load_latest_for_scope(project_dir, &scope_key);
    let previous_fingerprint = prev.as_ref().map(|r| r.bronze_fingerprint.clone());

    let names = dag
        .topological_names()
        .unwrap_or_else(|_| dag.model_names_sorted());
    let mut prev_inputs: HashMap<String, String> = HashMap::new();
    let mut has_node_fps = false;
    if let Some(ref r) = prev {
        if r.status == RunStatus::Ok {
            for m in &r.model_results {
                if let Some(ref fp) = m.inputs_fp {
                    has_node_fps = true;
                    let key = m
                        .name
                        .split('@')
                        .next()
                        .unwrap_or(m.name.as_str())
                        .to_string();
                    prev_inputs.insert(key, fp.clone());
                }
            }
        }
    }

    // Always compute per-node fps so the Ok receipt can arm per-node skip next run.
    let mut nodes: Vec<NodeSkipPlan> = Vec::new();
    let mut skip_self: HashMap<String, bool> = HashMap::new();
    for name in &names {
        let inputs_fp = node_inputs_fingerprint(dag, name, project_dir, config, scope)?;
        let previous_inputs_fp = prev_inputs.get(name).cloned();
        let self_ok = has_node_fps
            && previous_inputs_fp
                .as_ref()
                .map(|p| fingerprints_match_for_skip(p, &inputs_fp))
                .unwrap_or(false);
        skip_self.insert(name.clone(), self_ok);
        let output_fp = dag.node_map.get(name).and_then(|i| {
            dag.graph[*i]
                .output_path
                .as_ref()
                .map(|p| artifact_fingerprint(&PathBuf::from(p)))
        });
        let reason = if !has_node_fps {
            "no per-node inputs_fp on last Ok receipt (will stamp this run)".into()
        } else if self_ok {
            "inputs_fp matches last Ok receipt".into()
        } else if previous_inputs_fp.is_none() {
            "no per-node inputs_fp for this model on last Ok receipt".into()
        } else {
            "inputs_fp changed vs last Ok receipt".into()
        };
        nodes.push(NodeSkipPlan {
            name: name.clone(),
            skip_self: self_ok,
            should_run: !self_ok,
            reason,
            inputs_fp,
            previous_inputs_fp,
            output_fp,
        });
    }

    if has_node_fps {
        let mut run: HashSet<String> = names
            .iter()
            .filter(|n| !skip_self.get(*n).copied().unwrap_or(false))
            .cloned()
            .collect();
        let mut changed = true;
        while changed {
            changed = false;
            for name in &names {
                if run.contains(name) {
                    continue;
                }
                for up in dag.upstream_model_names(name) {
                    if run.contains(&up) {
                        run.insert(name.clone());
                        changed = true;
                        break;
                    }
                }
            }
        }
        for n in &mut nodes {
            n.should_run = run.contains(&n.name);
            if n.should_run && n.skip_self {
                n.reason = format!("{}; must run because an upstream is dirty", n.reason);
            }
        }
    }

    let run_models: Vec<String> = nodes
        .iter()
        .filter(|n| n.should_run)
        .map(|n| n.name.clone())
        .collect();

    let (should_skip, reason) = if has_node_fps {
        if run_models.is_empty() {
            (
                true,
                "all nodes inputs_fp match last Ok receipt (per-node skip)".into(),
            )
        } else {
            (
                false,
                format!(
                    "per-node skip: {} of {} model(s) must run",
                    run_models.len(),
                    names.len()
                ),
            )
        }
    } else {
        match &prev {
            Some(r)
                if r.status == RunStatus::Ok
                    && fingerprints_match_for_skip(&r.bronze_fingerprint, &current_fingerprint)
                    && r.contract_version == contract_version =>
            {
                (
                    true,
                    "bronze fingerprint + contract_version match previous successful receipt \
                     (whole-DAG; receipt has no per-node inputs_fp)"
                        .into(),
                )
            }
            Some(r) if r.status != RunStatus::Ok => (
                false,
                format!("previous receipt status was {:?}; re-execute", r.status),
            ),
            Some(r) if r.contract_version != contract_version => (
                false,
                format!(
                    "contract_version changed ({} → {}); re-execute",
                    r.contract_version, contract_version
                ),
            ),
            Some(_) => (
                false,
                "bronze fingerprint changed vs previous successful receipt; re-execute".into(),
            ),
            None => (
                false,
                "no previous successful receipt for scope; execute".into(),
            ),
        }
    };

    Ok(SkipPlan {
        current_fingerprint,
        contract_version,
        scope_key,
        previous_fingerprint,
        should_skip,
        reason,
        dag_identity,
        nodes,
        run_models,
        per_node: has_node_fps,
    })
}

/// Plan skip for each graph, then apply graph algebra (ADR-012):
///
/// ```text
/// run(G) = !skip_self(G) || any(run(upstream graphs))
/// ```
///
/// Graphs with `skip_if_fingerprint_match == false` always `should_run`.
pub fn plan_pipeline_skip(
    pipeline: &Pipeline,
    project_dir: &Path,
    config: &RbtProjectConfig,
) -> Result<PipelineSkipPlan> {
    let order = pipeline.topological_indices()?;
    let mut by_name: HashMap<String, bool> = HashMap::new();
    let mut graphs = Vec::with_capacity(order.len());
    for i in order {
        let g = &pipeline.graphs()[i];
        let scope = g.effective_scope();
        let dag_plan = plan_skip(g.dag(), project_dir, config, &scope)?;
        let skip_self = dag_plan.should_skip;
        let upstream_ran = pipeline
            .upstream_names(g.name())
            .iter()
            .any(|u| by_name.get(*u).copied().unwrap_or(false));
        let (should_run, forced_by_upstream, reason) = if !scope.skip_if_fingerprint_match {
            (
                true,
                false,
                "skip_if_fingerprint_match is false; graph will execute".into(),
            )
        } else if !skip_self {
            (true, false, dag_plan.reason.clone())
        } else if upstream_ran {
            (
                true,
                true,
                "graph skip_self but an upstream graph must run (DAG-of-DAGs algebra)".into(),
            )
        } else {
            (false, false, dag_plan.reason.clone())
        };
        by_name.insert(g.name().to_string(), should_run);
        graphs.push(GraphSkipPlan {
            name: g.name().to_string(),
            skip_self,
            should_run,
            forced_by_upstream,
            reason,
            dag: dag_plan,
        });
    }
    let run_graphs: Vec<String> = graphs
        .iter()
        .filter(|g| g.should_run)
        .map(|g| g.name.clone())
        .collect();
    let should_skip = run_graphs.is_empty() && !graphs.is_empty();
    Ok(PipelineSkipPlan {
        pipeline: pipeline.name().to_string(),
        graphs,
        run_graphs,
        should_skip,
    })
}

fn warn_identity_in_templates(dag: &ModelDag, scope: &RunScope) {
    for name in dag.model_names_sorted() {
        let Some(idx) = dag.node_map.get(&name) else {
            continue;
        };
        let Some(fm) = dag.graph[*idx].frontmatter.as_ref() else {
            continue;
        };
        let Some(ref path) = fm.scan_path else {
            continue;
        };
        for k in scope.identity.keys() {
            let braced = format!("{{{k}}}");
            let dollar = format!("${{{k}}}");
            if path.contains(&braced) || path.contains(&dollar) {
                tracing::warn!(
                    model = %name,
                    identity_key = %k,
                    scan_path = %path,
                    "E_RBT_IDENTITY: identity var appears in scan_path template; it will not expand. \
                     Use --var / with_var for path binds, --identity / with_identity for skip salts only."
                );
            }
        }
    }
}

/// Build a staging [`ModelSpec`] with a bronze scan contract (common silver entry).
///
/// Sets layer `Staging`, materialization `Table`, and frontmatter `scan_path` /
/// `source_format` / optional `grain`. Caller should set `.output_path(...)` before
/// execute when writing Parquet.
pub fn stage_model_spec(
    name: impl Into<String>,
    sql: impl Into<String>,
    scan_path: impl Into<String>,
    source_format: SourceFormat,
    grain: Option<&[String]>,
) -> ModelSpec {
    let mut fm = StagingFrontmatter {
        scan_path: Some(scan_path.into()),
        source_format: Some(source_format),
        materialization: Some("table".into()),
        ..Default::default()
    };
    if let Some(g) = grain {
        if !g.is_empty() {
            fm.grain = Some(g.to_vec());
        }
    }
    ModelSpec::sql(name, sql)
        .layer(ModelLayer::Staging)
        .materialization(Materialization::Table)
        .frontmatter(fm)
}

/// Build a mart [`ModelSpec`] configured for `keyed_upsert` (dim / registry).
///
/// `unique_key` is required (match columns). When empty, frontmatter will still be set
/// but materialize fails closed with `E_RBT_UPSERT_KEY` — same as file projects.
pub fn keyed_upsert_model_spec(
    name: impl Into<String>,
    sql: impl Into<String>,
    unique_key: &[String],
    touch_columns: &[String],
    compare_columns: Option<&[String]>,
) -> ModelSpec {
    let fm = StagingFrontmatter {
        materialization: Some("keyed_upsert".into()),
        unique_key: Some(unique_key.to_vec()),
        touch_columns: Some(touch_columns.to_vec()),
        compare_columns: compare_columns.map(|c| c.to_vec()),
        grain: Some(unique_key.to_vec()),
        ..Default::default()
    };
    ModelSpec::sql(name, sql)
        .layer(ModelLayer::Mart)
        .materialization(Materialization::KeyedUpsert)
        .frontmatter(fm)
}

/// Materialize a Type-1 registry / dim parquet via [`materialize_keyed_upsert`].
///
/// Hosts supply **candidate** batches (already computed in SQL or Rust). Peers not in
/// the candidate set are kept. `write_opts` defaults to project-independent stream options
/// when `None`.
pub fn upsert_registry(
    dest_parquet: &Path,
    candidates: &[RecordBatch],
    cfg: &UpsertConfig,
    write_opts: Option<&MaterializeWriteOptions>,
    assertions: &[Assertion],
) -> Result<(StreamWriteStats, UpsertStats)> {
    let default_opts = MaterializeWriteOptions::default();
    let opts = write_opts.unwrap_or(&default_opts);
    materialize_keyed_upsert(dest_parquet, candidates, cfg, opts, assertions)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::dag_builder::DagBuilder;
    use crate::core::project::RbtProjectConfig;
    use arrow::array::Int64Array;
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use std::sync::Arc;
    use tempfile::tempdir;

    fn tiny_dag() -> ModelDag {
        DagBuilder::new()
            .model(ModelSpec::sql("stg_a", "SELECT 1 AS id").output_path("/tmp/stg_a.parquet"))
            .build()
            .unwrap()
    }

    #[test]
    fn plan_skip_no_receipt_executes() {
        let dir = tempdir().unwrap();
        let dag = tiny_dag();
        let cfg = RbtProjectConfig::default();
        let scope = RunScope::new().with_var("d", "1");
        let plan = plan_skip(&dag, dir.path(), &cfg, &scope).unwrap();
        assert!(!plan.should_skip);
        assert!(plan.reason.contains("no previous"));
        assert!(!plan.current_fingerprint.is_empty());
        assert!(!plan.scope_key.is_empty());
        assert!(!plan.dag_identity.is_empty());
    }

    #[test]
    fn skip_scope_key_differs_for_different_model_sets() {
        let a = tiny_dag();
        let b = DagBuilder::new()
            .model(ModelSpec::sql("stg_b", "SELECT 2 AS id").output_path("/tmp/stg_b.parquet"))
            .build()
            .unwrap();
        let scope = RunScope::new().with_var("entity", "a.com");
        assert_ne!(
            scope.skip_scope_key(&a),
            scope.skip_scope_key(&b),
            "same vars + different DAG must not share latest_*"
        );
        let same = tiny_dag();
        assert_eq!(scope.skip_scope_key(&a), scope.skip_scope_key(&same));
    }

    #[test]
    fn pipeline_id_changes_skip_key() {
        let dag = tiny_dag();
        let s1 = RunScope::new().with_var("entity", "a.com");
        let s2 = RunScope::new()
            .with_var("entity", "a.com")
            .with_pipeline_id("hourly");
        assert_ne!(s1.skip_scope_key(&dag), s2.skip_scope_key(&dag));
    }

    #[test]
    fn skipped_receipt_does_not_break_next_plan_skip() {
        use crate::core::receipt::{ModelRunResult, RunReceipt, RunStatus};
        use std::collections::BTreeMap;
        let dir = tempdir().unwrap();
        let dag = tiny_dag();
        let cfg = RbtProjectConfig::default();
        let scope = RunScope::new().with_var("d", "1");
        let plan = plan_skip(&dag, dir.path(), &cfg, &scope).unwrap();
        let ok = RunReceipt {
            schema_version: RunReceipt::SCHEMA_VERSION,
            run_id: "ok1".into(),
            project: "p".into(),
            package_version: "0".into(),
            contract_version: plan.contract_version.clone(),
            scope_key: plan.scope_key.clone(),
            vars: scope.vars.clone(),
            status: RunStatus::Ok,
            skipped: false,
            skip_reason: None,
            bronze_fingerprint: plan.current_fingerprint.clone(),
            pipeline_id: None,
            identity: BTreeMap::new(),
            dag_identity: Some(plan.dag_identity.clone()),
            models_executed: 1,
            total_rows: 1,
            bronze_sources: 0,
            model_results: vec![],
            started_unix_ms: 1,
            finished_unix_ms: 2,
            wall_ms: 1,
            error: None,
        };
        ok.write(dir.path()).unwrap();
        let plan_ok = plan_skip(&dag, dir.path(), &cfg, &scope).unwrap();
        assert!(plan_ok.should_skip, "{}", plan_ok.reason);

        let skip = RunReceipt {
            run_id: "skip1".into(),
            status: RunStatus::Skipped,
            skipped: true,
            skip_reason: Some("unchanged".into()),
            models_executed: 0,
            total_rows: 0,
            ..ok.clone()
        };
        skip.write(dir.path()).unwrap();
        let plan_after_skip = plan_skip(&dag, dir.path(), &cfg, &scope).unwrap();
        assert!(
            plan_after_skip.should_skip,
            "Skipped must not evict Ok baseline: {}",
            plan_after_skip.reason
        );
        let _ = ModelRunResult::skipped("stg_a", None, None, None);
    }

    #[test]
    fn stage_model_spec_sets_scan_and_layer() {
        let spec = stage_model_spec(
            "stg_events",
            "SELECT 1",
            "bronze/events",
            SourceFormat::Parquet,
            Some(&["entity_id".into()]),
        );
        assert_eq!(spec.name, "stg_events");
        assert_eq!(spec.layer, Some(ModelLayer::Staging));
        let fm = spec.frontmatter.as_ref().unwrap();
        assert_eq!(fm.scan_path.as_deref(), Some("bronze/events"));
        assert_eq!(fm.source_format, Some(SourceFormat::Parquet));
        assert_eq!(fm.grain.as_ref().unwrap(), &vec!["entity_id".to_string()]);
    }

    #[test]
    fn keyed_upsert_model_spec_sets_keys() {
        let spec = keyed_upsert_model_spec(
            "dim_entity",
            "SELECT 1 AS entity_id",
            &["entity_id".into()],
            &["last_seen".into()],
            None,
        );
        assert_eq!(spec.materialization, Materialization::KeyedUpsert);
        let fm = spec.frontmatter.unwrap();
        assert_eq!(fm.unique_key.unwrap(), vec!["entity_id"]);
        assert_eq!(fm.touch_columns.unwrap(), vec!["last_seen"]);
    }

    #[test]
    fn upsert_registry_inserts_then_keeps() -> Result<()> {
        let dir = tempdir()?;
        let dest = dir.path().join("dim.parquet");
        let schema = Arc::new(Schema::new(vec![
            Field::new("entity_id", DataType::Int64, false),
            Field::new("v", DataType::Int64, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(Int64Array::from(vec![10, 20])),
            ],
        )?;
        let cfg = UpsertConfig {
            unique_key: vec!["entity_id".into()],
            touch_columns: vec![],
            compare_columns: Some(vec!["v".into()]),
        };
        let (w1, s1) = upsert_registry(&dest, &[batch], &cfg, None, &[])?;
        assert!(dest.is_file());
        assert_eq!(s1.total_rows, 2);
        assert_eq!(w1.rows, 2);

        // Second run with only key=1 updated; key=2 must be kept
        let batch2 = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(Int64Array::from(vec![11])),
            ],
        )?;
        let (_w2, s2) = upsert_registry(&dest, &[batch2], &cfg, None, &[])?;
        assert_eq!(s2.total_rows, 2);
        Ok(())
    }
}
