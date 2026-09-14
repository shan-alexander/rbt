//! `rbt::core`: Core pipeline model declarations, AST/Jinja template resolution, and DAG topological compilation.

pub mod contracts;
pub mod dag;
pub mod dag_builder;
pub mod diagnostics;
pub mod doctor;
pub mod frontmatter;
pub mod parser;
pub mod paths;
pub mod pipeline;
pub mod project;
pub mod receipt;
pub mod run_scope;
pub mod schema_emit;
pub mod select;
pub mod work_unit;

pub use contracts::{
    contract_diff_to_bronze_diagnostics, run_contract_diff, strip_contract_prefix,
    ContractDiffColumn, ContractDiffReport, ContractsConfig, EnumContract, EnumProbe, OnNewPolicy,
};
pub use dag::{
    parse_materialization_hint, Materialization, ModelDag, ModelKind, ModelLayer, ModelNode,
    ModelRole, OutputFormat,
};
pub use dag_builder::{DagBuilder, ModelSpec};
pub use diagnostics::{
    dep_missing_report, extract_missing_table_hint, format_model_list, is_table_not_found_error,
    list_siblings, project_missing_report, ref_missing_report, sql_table_report, ContextField,
    DoctorFinding, DoctorReport, DoctorSeverity, ErrorReport,
};
pub use doctor::run_doctor;
pub use frontmatter::{
    parse_logical_dtype, resolve_scan_path, scan_path_exists, AcceptedValuesEntry, BronzeCheckMode,
    BronzeDiagnostic, BronzeValidationReport, ColumnMeta, DiagnosticSeverity, ModelTests,
    RelationshipTest, SourceFormat, StagingFrontmatter,
};
pub use parser::{DependencyRef, RbtTemplateEngine, SqlModelParser};
pub use paths::PathGlobSet;
pub use paths::{
    expand_roots, path_matches_globs, resolve_configured_path, resolve_project_path,
    validate_glob_patterns,
};
pub use pipeline::{Pipeline, PipelineBuilder, PipelineGraph};
pub use project::{
    ConcurrencyConfig, ConsolidatePolicy, ExecutionConfig, ExecutionStrategy, FingerprintAlgo,
    FingerprintConfig, FingerprintMode, IcebergConfig, IcebergWriteMode, MaterializeConfig,
    MaterializeMode, ProjectLoadMode, RbtProjectConfig, RefBackend, RefStrategy, ScanConfig,
    DEFAULT_MAX_ROW_GROUP_BYTES, DEFAULT_MAX_ROW_GROUP_ROWS, DEFAULT_MEMTABLE_MAX_ROWS,
    DEFAULT_PROTOBUF_MAX_PAYLOAD_BYTES,
};
pub use receipt::{
    apply_scope_to_frontmatter, artifact_fingerprint, bronze_fingerprint,
    effective_contract_version, fingerprints_match_for_skip, node_inputs_fingerprint,
    parse_fingerprint_prefix, try_apply_scope_to_frontmatter, ModelRunResult, RunReceipt,
    RunStatus,
};
pub use run_scope::{
    expand_braced_vars, fnv1a64, OnMissing, RunScope, ScopeValue, DEFAULT_MULTI_VAR_LIMIT,
};
pub use schema_emit::{
    align_batches_to_declared, declared_schema_for_frontmatter, empty_batch_for_frontmatter,
    ensure_declared_columns, merge_stream_and_declared, try_declared_schema,
    SUPPORTED_LOGICAL_DTYPES,
};
pub use select::{model_has_test_contract, parse_select_spec, SelectMode, SelectToken};
pub use work_unit::{
    classify_parallel_contract, enrich_plan_from_manifests, expand_partition_bindings,
    plan_execution, scope_for_unit, ExecutionPlan, ParallelContract, PartRef, WorkUnit,
};
