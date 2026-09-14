//! # rbt
//!
//! **Data-engineering workflow engine** for medallion lakes: bronze files → silver/gold
//! Parquet via SQL DAGs (DataFusion), with run scope, receipts, optional Iceberg-FS,
//! first-class **Rust model nodes** (Design B), and **surrogate keys** (hash + MIISK).
//!
//! Crate on crates.io: **`rbt-datalake`**. Import path and CLI binary: **`rbt`**.
//!
//! ## Install
//!
//! **CLI**
//! ```bash
//! cargo install rbt-datalake
//! rbt --help
//! ```
//!
//! **Library**
//! ```toml
//! [dependencies]
//! rbt-datalake = "0.13"
//! ```
//!
//! ## Quick start (library)
//!
//! **File project frontend** (CLI / DE layout):
//!
//! ```rust,no_run
//! use rbt::{RbtProjectConfig, RunScope, TransformationEngine};
//! # async fn demo() -> anyhow::Result<()> {
//! let project = std::path::Path::new(".");
//! let config = RbtProjectConfig::load(project)?;
//! let dag = config.build_dag(project, None)?;
//! let engine = TransformationEngine::new();
//! // Scalar + multi-value partition binds (RBT-A1)
//! let scope = RunScope::new()
//!     .with_var("report_date", "2026-07-29")
//!     .with_var_multi("entity", ["a.com", "b.com"])?;
//! let _summary = engine
//!     .execute_dag_with_scope(&dag, project, "./target/output", &config, &scope)
//!     .await?;
//! # Ok(())
//! # }
//! ```
//!
//! **Programmatic IR** (embedders / no `models/` directory — RBT-L1.3):
//!
//! ```rust,no_run
//! use rbt::{DagBuilder, Materialization, ModelLayer, ModelSpec, OutputFormat};
//! # fn demo() -> anyhow::Result<()> {
//! let dag = DagBuilder::new()
//!     .model(
//!         ModelSpec::sql("stg_x", "SELECT 1 AS id")
//!             .layer(ModelLayer::Staging)
//!             .materialization(Materialization::Table)
//!             .output_format(OutputFormat::Parquet)
//!             .output_path("/tmp/stg_x.parquet"),
//!     )
//!     .build()?;
//! assert!(dag.node_map.contains_key("stg_x"));
//! # Ok(())
//! # }
//! ```
//!
//! File projects and [`DagBuilder`] share the same [`ModelDag`] execution IR.
//! [`ModelSpec`] defaults to an empty `catalog_prefix` (L1.10) so `ref('x')` matches bare tables.
//!
//! ## Embed profile
//!
//! ```toml
//! rbt-datalake = { version = "0.13", default-features = false, features = ["sql", "parquet"] }
//! # optional: "iceberg", "jshift", "cli"
//! ```
//!
//! Stack crates are re-exported as [`arrow`], [`parquet`], [`datafusion`] (and
//! `iceberg` when enabled) so hosts share one monomorphic ABI.
//!
//! ## Surrogate keys (RBT-A16 / ADR-009)
//!
//! Built-in SQL: [`sk`](crate::engine::udf) / `surrogate_key(algo, …)` / `sk_unknown()`.
//! Frontmatter: `surrogate_key:` + optional `surrogate_key_algo` (`balanced` default,
//! `integer` for durable MIISK). Upsert matches on natural grain — never on SK.
//! See [`SurrogateKeyConfig`], [`SkAlgo`], [`apply_surrogate_key`].
//!
//! ## Host UDFs (L1.5 / Design A)
//!
//! Register domain kernels without subclassing the engine:
//!
//! ```rust,no_run
//! use rbt::{RbtEngineBuilder, UdfPack};
//! use rbt::datafusion::prelude::SessionContext;
//! # struct MyPack;
//! # impl UdfPack for MyPack {
//! #   fn register(&self, _ctx: &SessionContext) -> anyhow::Result<()> { Ok(()) }
//! # }
//! # async fn demo() -> anyhow::Result<()> {
//! let engine = RbtEngineBuilder::new()
//!     .with_udf_pack(MyPack)
//!     .build()
//!     .await?;
//! let _ = engine;
//! # Ok(())
//! # }
//! ```
//!
//! ## Design B — Rust model nodes
//!
//! Whole-node transforms in the same DAG as SQL: implement [`RustModel`], register with
//! [`RbtEngineBuilder::with_rust_model`], place with [`ModelSpec::rust`]. Same materializer
//! and `ref()` path as SQL (table, keyed_upsert, scoped_replace, incremental_append).
//!
//! Lake helpers: [`ops`] (`plan_skip`, `plan_pipeline_skip`, `stage_model_spec`, `upsert_registry`).
//! Named DAG-of-DAGs: [`Pipeline`] / [`PipelineBuilder`] (`max_inflight`, ADR-012).
//! Pipeline stages: [`TransformationEngine::stage_register_bronze`],
//! [`TransformationEngine::stage_execute_tiers`], [`stage_write_receipt`].
//! Bronze adapters: [`BronzeAdapter`], [`register_host_adapter`], [`register_named_adapter`].
//! See also: [EMBEDDING.md](https://github.com/shan-alexander/rbt/blob/main/docs/EMBEDDING.md).
//! Prefer [`prelude`] in new embeds. Skip identity: [`RunScope::skip_scope_key`],
//! [`RunScope::with_identity`], [`RunScope::with_pipeline_id`] (ADR-010). Named graphs:
//! [`TransformationEngine::execute_pipeline`]. Typed errors: [`RbtError`]. Host-owned
//! session: [`TransformationEngine::from_session`].
//!
//! ## Run scope (A1)
//!
//! See [`RunScope`] and [`ScopeValue`]: repeated `--var`, `--var-file`, and
//! `with_var_multi` bind hive **IN** filters. Showcase:
//! `examples/a1_multi_value_scope`.

#![doc(html_root_url = "https://docs.rs/rbt-datalake/0.13.0")]

pub mod core;
pub mod engine;
pub mod error;
pub mod json;
pub mod materializer;
pub mod measure;
pub mod ops;
pub mod prelude;
pub mod scan;
pub mod testing;

// --- Public API (stable surface for library users) ---------------------------

pub use core::{
    align_batches_to_declared, apply_scope_to_frontmatter, artifact_fingerprint,
    bronze_fingerprint, classify_parallel_contract, contract_diff_to_bronze_diagnostics,
    declared_schema_for_frontmatter, effective_contract_version, empty_batch_for_frontmatter,
    enrich_plan_from_manifests, ensure_declared_columns, expand_braced_vars,
    expand_partition_bindings, fingerprints_match_for_skip, merge_stream_and_declared,
    model_has_test_contract, node_inputs_fingerprint, parse_fingerprint_prefix,
    parse_logical_dtype, parse_select_spec, plan_execution, resolve_scan_path, run_contract_diff,
    run_doctor, scan_path_exists, scope_for_unit, strip_contract_prefix,
    try_apply_scope_to_frontmatter, try_declared_schema, AcceptedValuesEntry, BronzeCheckMode,
    BronzeDiagnostic, BronzeValidationReport, ColumnMeta, ConcurrencyConfig, ConsolidatePolicy,
    ContractDiffColumn, ContractDiffReport, ContractsConfig, DagBuilder, DependencyRef,
    DiagnosticSeverity, DoctorFinding, DoctorReport, DoctorSeverity, EnumContract, EnumProbe,
    ErrorReport, ExecutionConfig, ExecutionPlan, ExecutionStrategy, FingerprintAlgo,
    FingerprintConfig, FingerprintMode, IcebergConfig, IcebergWriteMode, Materialization,
    MaterializeConfig, MaterializeMode, ModelDag, ModelKind, ModelLayer, ModelNode, ModelRole,
    ModelRunResult, ModelSpec, ModelTests, OnMissing, OnNewPolicy, OutputFormat, ParallelContract,
    PartRef, PathGlobSet, Pipeline, PipelineBuilder, PipelineGraph, ProjectLoadMode,
    RbtProjectConfig, RbtTemplateEngine, RefBackend, RefStrategy, RelationshipTest, RunReceipt,
    RunScope, RunStatus, ScanConfig, ScopeValue, SelectMode, SelectToken, SourceFormat,
    SqlModelParser, StagingFrontmatter, WorkUnit, DEFAULT_MAX_ROW_GROUP_BYTES,
    DEFAULT_MAX_ROW_GROUP_ROWS, DEFAULT_MEMTABLE_MAX_ROWS, DEFAULT_MULTI_VAR_LIMIT,
    DEFAULT_PROTOBUF_MAX_PAYLOAD_BYTES, SUPPORTED_LOGICAL_DTYPES,
};

/// Re-export for Design B implementors: `#[async_trait] impl RustModel for …`.
pub use async_trait::async_trait;
pub use engine::rust_model::{
    batches_to_stream, build_partition_input, empty_batch_for_schema, is_partition_not_implemented,
    schema_from_fields, validate_batches_schema, PartitionInput, PartitionKey, RustModel,
    RustModelContext, RustModelOutput, RustModelRegistry,
};
pub use engine::sk_registry::{
    assign_miisk_column, default_registry_path, grain_key, SkRegistry, MIISK_FIRST_SK,
};
pub use engine::surrogate_key::{
    apply_surrogate_key, expand_sk_shorthands, hash_batch_columns, hash_grain_fields,
    stamp_batch_sk, unknown_array, unknown_digest, SkAlgo, SkEncoding, SurrogateKeyConfig,
    SK_DOMAIN_PREFIX, SK_NULL_TOKEN,
};
pub use engine::udf::{
    register_builtin_udfs, register_scalar_udf, register_udf_pack, UdfPack, BUILTIN_UDF_NAMES,
};
pub use engine::{
    register_bronze_for_model, register_bronze_for_model_scoped, register_bronze_sources_for_dag,
    register_bronze_sources_for_dag_scoped, BronzeRegistrationMode, BronzeSourceMeta,
    BronzeTableProvider, DagExecutionSummary, GraphExecutionSummary, PipelineExecutionSummary,
    PreviewResult, RbtEngineBuilder, TransformationEngine,
};

pub use materializer::{
    alias_ref_path, clear_incremental_parts, consolidate_parts_to_parquet, incremental_ref_path,
    looks_like_identity_sql, materialize_alias, materialize_incremental_append_stream,
    materialize_keyed_upsert, materialize_scoped_replace_stream,
    materialize_scoped_replace_stream_with, materialize_stream,
    materialize_table_parts_only_stream, merge_manifest_upsert_part, new_wap_run_id, part_is_clean,
    parts_dir_for_parquet, read_alias_sidecar, resolve_alias_upstream, resolve_part_keys,
    resolve_parts_layout, scope_part_id, scoped_part_rel_path, sibling_iceberg_dir, stamp_batch,
    table_layout_root, upsert_batches, upstream_lake_path, uses_parts_directory, wap_publish,
    write_iceberg_fs_table, write_parquet_stream, AliasPublishMode, AliasSidecar, ColumnStats,
    IncrementalManifest, LineageStamp, MaterializeWriteOptions, MultiFormatWriter, PartMeta,
    PartsLayout, ScopedPartPublish, StreamWriteStats, UpsertConfig, UpsertResult, UpsertStats,
    WapAuditLog, WapMaterializer, WapModelPaths, WapPhase, WapStatus, DEFAULT_UPSERT_MAX_ROWS,
};
#[cfg(feature = "iceberg")]
pub use materializer::{
    verify_iceberg_catalog_table, write_iceberg_catalog_batches, IcebergCatalogOptions,
    IcebergCatalogWriteStats,
};
pub use measure::{
    default_report_path, list_scenarios, run_measure_scenario, write_measure_report, MeasureReport,
    ModeCompare, DEFAULT_WHALE_PARTS, DEFAULT_WHALE_ROWS, SCENARIO_COMPLEX_BRONZE,
    SCENARIO_CONCURRENT_TIER_VS_SERIAL, SCENARIO_ENTITY_REGISTRY_UPSERT,
    SCENARIO_INCREMENTAL_APPEND, SCENARIO_MULTI_VALUE_IN_VS_FANOUT, SCENARIO_SMOKE_PIPELINE,
    SCENARIO_STREAM_VS_COLLECT, SCENARIO_VALIDATE_DX, SCENARIO_WHALE_SYNTHETIC,
};
pub use scan::parts::{is_parts_directory, list_part_files, PartsManifest};

pub use engine::stages::{
    expand_model_selection, stage_plan_skip, stage_write_receipt, ExecuteTiersOptions,
    PipelineStage, ReceiptWriteArgs, StageExecuteResult,
};
pub use error::RbtError;
pub use json::{JShiftExtractor, JsonExtractSpec};
pub use ops::{
    keyed_upsert_model_spec, plan_pipeline_skip, plan_skip, stage_model_spec, upsert_registry,
    GraphSkipPlan, NodeSkipPlan, PipelineSkipPlan, SkipPlan,
};
pub use scan::adapter::{
    adapter_for, adapter_for_name, builtin_adapters, clear_host_adapters, read_with_adapter,
    register_host_adapter, register_named_adapter, resolve_for_request, AdapterRegistry,
    BronzeAdapter, NamedBronzeAdapter, ResolvedAdapter,
};
pub use scan::{parse_hive_partitions, LakeScanner, ScanFileOrder, ScanRequest};
// parts re-exported above

pub use testing::{
    assertions_from_model_tests, Assertion, RecordBatchValidator, StreamingAssertionRunner,
    UniqueKeyTracker, ValidationResult,
};

/// Package version string.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

// --- L1.2 / ADR-005: one Arrow/DataFusion major for the process -------------
// Prefer `rbt::arrow` / `rbt::datafusion` in embedders to avoid dual-linking.
/// Re-export of the [arrow] crate used by this build.
pub use arrow;
/// Re-export of [datafusion] (SQL engine).
pub use datafusion;
#[cfg(feature = "iceberg")]
/// Re-export of [iceberg] when feature `iceberg` is enabled.
pub use iceberg;
/// Re-export of [parquet] aligned with [`arrow`].
pub use parquet;
