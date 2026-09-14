//! Documented embedder façade (ADR-011).
//!
//! ```rust,no_run
//! use rbt::prelude::*;
//! # async fn demo() -> anyhow::Result<()> {
//! let dag = DagBuilder::new()
//!     .model(ModelSpec::sql("stg_x", "SELECT 1 AS id").output_path("/tmp/stg_x.parquet"))
//!     .build()?;
//! let engine = TransformationEngine::new();
//! let scope = RunScope::new().with_pipeline_id("facts_hourly");
//! let pipeline = Pipeline::builder("medallion")
//!     .graph(PipelineGraph::new("facts_hourly", dag).with_scope(scope))
//!     .max_inflight(1)
//!     .build()?;
//! let _ = (engine, pipeline);
//! # Ok(())
//! # }
//! ```
//!
//! Prefer this module in new hosts. Crate-root re-exports remain for 0.12 compatibility.

pub use crate::error::{is_partition_not_implemented, RbtError};
pub use crate::ops::{
    keyed_upsert_model_spec, plan_pipeline_skip, plan_skip, stage_model_spec, upsert_registry,
    GraphSkipPlan, NodeSkipPlan, PipelineSkipPlan, SkipPlan,
};
pub use crate::{
    async_trait, DagBuilder, GraphExecutionSummary, Materialization, ModelDag, ModelKind,
    ModelLayer, ModelSpec, OutputFormat, ParallelContract, PartitionInput, PartitionKey, Pipeline,
    PipelineBuilder, PipelineExecutionSummary, PipelineGraph, RbtEngineBuilder, RbtProjectConfig,
    RunScope, RustModel, RustModelContext, RustModelOutput, ScopeValue, TransformationEngine,
    UdfPack,
};
