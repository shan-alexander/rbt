//! Staging SQL frontmatter: bronze scan contract and compile-time path checks.

use crate::core::run_scope::OnMissing;
use anyhow::{bail, Context, Result};
use arrow::datatypes::{DataType, SchemaRef, TimeUnit};
use serde::{Deserialize, Serialize};
use std::fmt;
use std::path::{Path, PathBuf};

/// How `rbt compile` treats missing/unresolvable bronze `scan_path` entries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum BronzeCheckMode {
    /// Skip filesystem checks (DAG structure only).
    Off,
    /// Emit warnings; compile still succeeds (default for `compile`).
    #[default]
    Warn,
    /// Missing or invalid bronze sources fail compile.
    Fail,
}

impl BronzeCheckMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Warn => "warn",
            Self::Fail => "fail",
        }
    }
}

impl fmt::Display for BronzeCheckMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Supported bronze file formats for staging lake scans (RBT-A10 adapter registry).
///
/// Deserialization delegates to [`SourceFormat::parse`], so YAML frontmatter, JSON, and
/// programmatic parsing accept the same canonical names, aliases (e.g. `tsv`, `ndjson`,
/// `pq`, `feather`, `text`, `protobin`, `htm`), and hyphen/case normalization, and fail
/// closed with `E_RBT_SOURCE_FORMAT` on unknown format strings.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceFormat {
    /// Newline-delimited JSON (aliases: `ndjson`, `json_lines`).
    Jsonl,
    /// Single JSON document or JSON array of objects.
    Json,
    /// Apache Parquet (alias: `pq`).
    Parquet,
    /// Delimited text (alias: `tsv`; `.tsv` files split on tabs, otherwise commas).
    Csv,
    /// Arrow IPC file (random-access footer; aliases: `arrow`, `arrow_file`, `ipc`, `feather`).
    ArrowIpc,
    /// Arrow IPC stream (append-friendly / WAL-style; aliases: `arrow_stream`, `ipc_stream`).
    ArrowIpcStream,
    /// Line-oriented application / server logs.
    Log,
    /// Line-oriented text (llms.txt, docs dumps, structured line files; alias: `text`).
    Txt,
    /// TOML tables / array-of-tables as rows.
    Toml,
    /// Length-delimited or whole-file protobuf blobs (opaque bronze; aliases: `pb`, `proto`, `protobin`).
    ///
    /// Each file becomes one row: `_source_path` (Utf8) + `payload` (Binary).
    /// Typed decode of domain messages is a later step (Rust models / schema registry).
    Protobuf,
    /// Whole-file HTML as one row (`html` Utf8 + path/len; alias: `htm`) for SQL regexp — not a browser.
    Html,
    /// Whole-file XML as one row (`xml` Utf8). Structure: pre-normalize to JSONL or SQL.
    Xml,
    /// Whole-file robots.txt-style body (`body` Utf8; alias: `robots_txt`) — one row per file.
    Robots,
}

impl SourceFormat {
    /// All formats (docs, registry exhaustiveness tests).
    pub const ALL: &'static [SourceFormat] = &[
        Self::Jsonl,
        Self::Json,
        Self::Parquet,
        Self::Csv,
        Self::ArrowIpc,
        Self::ArrowIpcStream,
        Self::Log,
        Self::Txt,
        Self::Toml,
        Self::Protobuf,
        Self::Html,
        Self::Xml,
        Self::Robots,
    ];

    pub fn all_names() -> Vec<&'static str> {
        Self::ALL.iter().map(|f| f.as_str()).collect()
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Jsonl => "jsonl",
            Self::Json => "json",
            Self::Parquet => "parquet",
            Self::Csv => "csv",
            Self::ArrowIpc => "arrow_ipc",
            Self::ArrowIpcStream => "arrow_ipc_stream",
            Self::Log => "log",
            Self::Txt => "txt",
            Self::Toml => "toml",
            Self::Protobuf => "protobuf",
            Self::Html => "html",
            Self::Xml => "xml",
            Self::Robots => "robots",
        }
    }

    /// Prefer DataFusion listing / external table registration when true.
    pub fn prefers_datafusion_listing(self) -> bool {
        matches!(self, Self::Parquet | Self::Csv | Self::Json | Self::Jsonl)
    }

    /// Infer format from a file extension (without the dot).
    pub fn from_extension(ext: &str) -> Option<Self> {
        match ext.to_ascii_lowercase().as_str() {
            "jsonl" | "ndjson" => Some(Self::Jsonl),
            "json" => Some(Self::Json),
            "parquet" | "pq" => Some(Self::Parquet),
            "csv" | "tsv" => Some(Self::Csv),
            "arrow" | "arrows" | "ipc" | "feather" => Some(Self::ArrowIpc),
            "arrows_stream" | "ipc_stream" => Some(Self::ArrowIpcStream),
            "log" => Some(Self::Log),
            "txt" | "text" | "md" => Some(Self::Txt),
            "toml" => Some(Self::Toml),
            "pb" | "protobuf" | "protobin" => Some(Self::Protobuf),
            "html" | "htm" => Some(Self::Html),
            "xml" => Some(Self::Xml),
            "robots" => Some(Self::Robots),
            _ => None,
        }
    }

    /// Parse free-form frontmatter / CLI format strings (builtins only).
    pub fn parse(s: &str) -> Result<Self> {
        Self::try_parse(s).ok_or_else(|| {
            anyhow::anyhow!(
                "E_RBT_SOURCE_FORMAT: unknown source_format '{}'. Expected one of: {}. \
                 For proprietary formats register a named host adapter and set frontmatter \
                 `adapter: <name>` (see docs/BRONZE_ADAPTERS.md).",
                s.trim(),
                Self::all_names().join(", ")
            )
        })
    }

    /// Builtin format from string, or `None` if not a known source_format name.
    pub fn try_parse(s: &str) -> Option<Self> {
        let key = s.trim().to_ascii_lowercase().replace('-', "_");
        match key.as_str() {
            "jsonl" | "ndjson" | "json_lines" => Some(Self::Jsonl),
            "json" => Some(Self::Json),
            "parquet" | "pq" => Some(Self::Parquet),
            "csv" | "tsv" => Some(Self::Csv),
            "arrow_ipc" | "arrow" | "arrow_file" | "ipc" | "feather" => Some(Self::ArrowIpc),
            "arrow_ipc_stream" | "arrow_stream" | "ipc_stream" => Some(Self::ArrowIpcStream),
            "log" => Some(Self::Log),
            "txt" | "text" => Some(Self::Txt),
            "toml" => Some(Self::Toml),
            "protobuf" | "pb" | "proto" | "protobin" => Some(Self::Protobuf),
            "html" | "htm" => Some(Self::Html),
            "xml" => Some(Self::Xml),
            "robots" | "robots_txt" => Some(Self::Robots),
            _ => None,
        }
    }
}

impl fmt::Display for SourceFormat {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for SourceFormat {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct SourceFormatVisitor;

        impl serde::de::Visitor<'_> for SourceFormatVisitor {
            type Value = SourceFormat;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a bronze source_format name (e.g. parquet, csv, tsv, jsonl)")
            }

            fn visit_str<E>(self, v: &str) -> std::result::Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                SourceFormat::parse(v).map_err(E::custom)
            }
        }

        deserializer.deserialize_str(SourceFormatVisitor)
    }
}

/// FK-style relationship check: every non-null value in `column` must exist in
/// `to_model.to_column` (parent must already be materialised / registered).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RelationshipTest {
    /// Child column on this model.
    pub column: String,
    /// Parent model name (same DAG; must be registered for `ref()`).
    #[serde(alias = "to", alias = "ref")]
    pub to_model: String,
    /// Parent column (defaults to same name as `column` when omitted).
    #[serde(default, alias = "field")]
    pub to_column: Option<String>,
}

impl RelationshipTest {
    pub fn parent_column(&self) -> &str {
        self.to_column.as_deref().unwrap_or(self.column.as_str())
    }
}

/// One column's accepted_values: inline list **or** project contract enum name.
///
/// YAML:
/// ```yaml
/// accepted_values:
///   source: works.source          # contracts.enums.works.source
///   topic_track: [semicon, agritech]  # inline
/// ```
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(untagged)]
pub enum AcceptedValuesEntry {
    /// Explicit allowed values.
    List(Vec<String>),
    /// Reference to `contracts.enums.<name>` (optional `$` / `$contract:` prefix).
    Contract(String),
}

/// Declared data-quality tests for a model (run after materialization when present).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct ModelTests {
    /// Columns that must have zero nulls.
    #[serde(default)]
    pub not_null: Option<Vec<String>>,
    /// Single column unique, or multi-column composite unique when len > 1.
    #[serde(default)]
    pub unique: Option<Vec<String>>,
    /// Map of column → allowed values (inline list) or contract enum name (string).
    #[serde(default)]
    pub accepted_values: Option<std::collections::HashMap<String, AcceptedValuesEntry>>,
    /// FK-ish checks against already-materialised models (P6 / G6).
    #[serde(default)]
    pub relationships: Option<Vec<RelationshipTest>>,
    /// When true (default), failed tests abort `rbt run` for that model.
    #[serde(default)]
    pub fail_on_error: Option<bool>,
}

impl ModelTests {
    pub fn is_empty(&self) -> bool {
        self.not_null.as_ref().map(|v| v.is_empty()).unwrap_or(true)
            && self.unique.as_ref().map(|v| v.is_empty()).unwrap_or(true)
            && self
                .accepted_values
                .as_ref()
                .map(|m| m.is_empty())
                .unwrap_or(true)
            && self
                .relationships
                .as_ref()
                .map(|r| r.is_empty())
                .unwrap_or(true)
    }

    pub fn should_fail_on_error(&self) -> bool {
        self.fail_on_error.unwrap_or(true)
    }
}

/// Per-column documentation for humans and AI agents.
///
/// * `description` — short label (1–2 lines)
/// * `context` — longer intent, units, lineage, caveats (agent-oriented)
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct ColumnMeta {
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub context: Option<String>,
    /// Optional logical type hint (`utf8`, `int64`, `float64`, `timestamp`, …).
    #[serde(default)]
    pub dtype: Option<String>,
    /// Optional unit (`USD`, `shares`, `ratio`, `ns_epoch`, …).
    #[serde(default)]
    pub unit: Option<String>,
}

/// YAML frontmatter embedded in model SQL files (`---` … `---`).
///
/// Used on staging, transforms, and marts. Scan-related fields only apply when
/// a bronze scan contract (`scan_path`) is present.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct StagingFrontmatter {
    /// Human-readable model purpose (docs + future catalog).
    #[serde(default)]
    pub description: Option<String>,
    /// Longer model-level context for AI agents (why it exists, consumers, caveats).
    #[serde(default)]
    pub context: Option<String>,
    /// Column-level description + context map (name → meta).
    #[serde(default)]
    pub columns: Option<std::collections::BTreeMap<String, ColumnMeta>>,

    /// Explicit bronze format. If omitted, inferred from `scan_path` extension.
    #[serde(default)]
    pub source_format: Option<SourceFormat>,
    /// File or directory to scan (project-relative, absolute, or `$root/...` template).
    #[serde(default)]
    pub scan_path: Option<String>,
    /// Filename / relative-path glob(s) under `scan_path` (OR semantics).
    ///
    /// Examples: `crawlplan.parquet`, `**/raw_snoop/crawlplan.parquet`, `*.jsonl`.
    /// Empty / omitted = all files matching `source_format`.
    /// Accepts a single string or a YAML list.
    ///
    /// **Pushdown note:** any non-empty `path_glob` forces the scan→MemTable bronze path
    /// (DataFusion directory listing / predicate pushdown is **not** used for that source),
    /// because listing providers cannot apply rbt's filename globs or hive path injection.
    #[serde(default, deserialize_with = "deserialize_string_or_vec")]
    pub path_glob: Option<Vec<String>>,
    /// Optional hive-style partition keys (path injection + future pruning).
    #[serde(default)]
    pub partition_by: Option<Vec<String>>,
    /// jshift / projection field paths for selective JSON(L) extract.
    #[serde(default)]
    pub paths: Option<Vec<String>>,
    /// Override catalog/schema name for registration (default: first `source()` name).
    #[serde(default)]
    pub source_name: Option<String>,
    /// Override table name for registration (default: first `source()` table).
    #[serde(default)]
    pub source_table: Option<String>,
    /// TOML: key of the array-of-tables to expand into rows (default: auto-detect).
    #[serde(default)]
    pub toml_rows_key: Option<String>,
    /// When true, use scan→MemTable path even for formats that support DF listing.
    #[serde(default)]
    pub force_scan: Option<bool>,
    /// Only scan hive-partitioned files whose path segments match these values (equality).
    /// Example: `{ timeframe: "1m" }` keeps `.../timeframe=1m/...` and skips `timeframe=1d`.
    #[serde(default)]
    pub require_partitions: Option<std::collections::HashMap<String, String>>,
    /// Multi-value partition filter (**RBT-A1**): keep files where hive key is **in** the list.
    ///
    /// Filled by run scope when a var is multi (`--var entity=a --var entity=b`);
    /// can also be set statically in frontmatter. Combined with
    /// [`Self::require_partitions`] (equality) via AND.
    #[serde(default)]
    pub require_partitions_in: Option<std::collections::HashMap<String, Vec<String>>>,
    /// Inject `_source_path` (Utf8) with the absolute file path for each row.
    /// Enables path-based ordering; prefer `_ingest_seq` for multi-file last-wins.
    #[serde(default)]
    pub inject_source_path: Option<bool>,
    /// Inject `_ingest_seq` (Int64) — stable 0..n-1 per file in scan order (A10.13).
    /// Use `ORDER BY _ingest_seq DESC` for last-wins after multi-file bronze.
    #[serde(default)]
    pub inject_ingest_seq: Option<bool>,
    /// Inject `_source_mtime` (Int64 unix seconds) from file metadata (optional).
    #[serde(default)]
    pub inject_source_mtime: Option<bool>,
    /// Multi-file list order before assign `_ingest_seq`: `path` (default) | `mtime`.
    /// `path` = lexicographic relative path under scan root (stable total order).
    /// `mtime` = mtime ascending, then path (mtime alone is not trustworthy across hosts).
    #[serde(default)]
    pub scan_order: Option<String>,
    /// Host named bronze adapter (A10.12). When set, decode via
    /// [`crate::scan::adapter::register_named_adapter`] registry — not a builtin
    /// [`SourceFormat`]. Fail-closed if unregistered (`E_RBT_SOURCE_FORMAT`).
    #[serde(default)]
    pub adapter: Option<String>,
    /// When scan root is missing or filters match no files: `error` (default) | `empty`.
    ///
    /// `empty` registers a zero-row table with a declared schema from `columns.*.dtype`
    /// (plus `partition_by` keys as Utf8). Required for partial multi-artifact bronze.
    #[serde(default)]
    pub on_missing: Option<OnMissing>,
    /// Silver stage policy hint (docs + future engine): `full_refresh` | `latest_only` |
    /// `append` | `mirror_bronze`. Does not change SQL by itself — authors implement
    /// semantics in the model; rbt may use this for materialization defaults later.
    #[serde(default)]
    pub stage_mode: Option<String>,
    /// When true, scan_path is a multi-part parquet directory (`*.parts` / `_rbt_manifest.json`).
    /// Also auto-detected when the resolved path is a parts directory.
    #[serde(default)]
    pub parts: Option<bool>,
    /// RBT-A2: vars that form the scoped part identity (default: intersection of
    /// `partition_by` and run-scope vars). Used by `materialization: scoped_replace`.
    #[serde(default)]
    pub part_key: Option<Vec<String>>,
    /// Stamp `_rbt_run_id`, `_rbt_contract_version`, `_rbt_model` (+ optional fingerprint)
    /// onto each output row at materialize time (P6 lineage).
    #[serde(default)]
    pub lineage_stamp: Option<bool>,

    /// Logical grain of the model (e.g. `[symbol, timestamp_ns]`).
    #[serde(default)]
    pub grain: Option<Vec<String>>,
    /// Optional surrogate-key column to stamp at materialize (ADR-009 / RBT-A16).
    /// Requires [`Self::grain`]. Upsert still matches on grain / unique_key, not SK.
    #[serde(default)]
    pub surrogate_key: Option<String>,
    /// Algo for [`Self::surrogate_key`] / bare `sk()` expansion default context.
    /// Default: `balanced` (blake3_128). See ADR-009.
    #[serde(default)]
    pub surrogate_key_algo: Option<String>,
    /// `binary` (default) or `hex` for digest algos (ignored for `fast64`).
    #[serde(default)]
    pub surrogate_key_encoding: Option<String>,
    /// When true, append one all-zero Unknown member row on full-refresh table materialize.
    #[serde(default)]
    pub unknown_member: Option<bool>,
    /// Primary uniqueness contract (usually same as grain for staging facts).
    /// For `keyed_upsert`, defaults to `grain` when omitted (RBT-A7).
    #[serde(default)]
    pub unique_key: Option<Vec<String>>,
    /// Columns updated on touch-only upserts when compare attrs are unchanged (RBT-A7).
    /// May be empty (then touch-only becomes a no-op write for that key).
    #[serde(default)]
    pub touch_columns: Option<Vec<String>>,
    /// Attribute columns compared NULL-safe to decide touch vs full replace (RBT-A7).
    /// Default when omitted: all non-key, non-touch columns present in the SQL result.
    #[serde(default)]
    pub compare_columns: Option<Vec<String>>,
    /// Free-form tags for selection / docs / receipt metadata (RBT-A3).
    #[serde(default)]
    pub tags: Option<Vec<String>>,
    /// Free-form publish phase for hosts (RBT-A3), e.g. `inventory` | `final`.
    /// Written onto run receipts under `models[].phase` — engine does not interpret values.
    #[serde(default)]
    pub phase: Option<String>,
    /// Materialization hint: `table` | `view` | `incremental_append` | `scoped_replace` |
    /// `keyed_upsert` | `alias` (zero-copy / identity).
    #[serde(default)]
    pub materialization: Option<String>,
    /// Upstream model name for `materialization: alias` (RBT-C Phase 0).
    ///
    /// When omitted, rbt uses the single `{{ ref('…') }}` dependency if the model has exactly one.
    #[serde(default, alias = "alias_ref", alias = "zero_copy_of")]
    pub alias_of: Option<String>,
    /// RBT-C: declare partition-parallel safety for the scheduler.
    ///
    /// - `true` → eligible for multi-value fan-out when keys are present  
    /// - `false` → force mega / serial plan (global grain)  
    /// - omit → heuristic (`scoped_replace` + keys → local; global windows → global)
    #[serde(default)]
    pub parallel_safe: Option<bool>,
    /// RBT-C Phase 3: physical part layout for `scoped_replace` / parts strategies.
    ///
    /// - `parts` (default) — `model.parts/part-{scope_id}.parquet`
    /// - `hive` — `model/symbol=AAPL/data.parquet` (hive-style dirs; good for external tools)
    ///
    /// YAML: `parts_layout: hive` (aliases: `layout` is **not** used — reserved elsewhere).
    #[serde(default)]
    pub parts_layout: Option<String>,
    /// RBT-C Phase 3: columns that are sorted within each part (contract; verified lightly on write).
    ///
    /// Example: `sort_within_part: [timestamp_ns]` for OHLCV bars per symbol.
    #[serde(default)]
    pub sort_within_part: Option<Vec<String>>,
    /// Post-materialization assertions.
    #[serde(default)]
    pub tests: Option<ModelTests>,
    /// Opaque metadata for tools and agents (strings, lists, nested maps OK).
    #[serde(default)]
    pub meta: Option<std::collections::BTreeMap<String, serde_yaml::Value>>,
}

impl StagingFrontmatter {
    /// Resolve format from explicit field or path extension.
    pub fn resolve_format(&self) -> Result<SourceFormat> {
        if let Some(fmt) = self.source_format {
            return Ok(fmt);
        }
        let path = self
            .scan_path
            .as_deref()
            .context("frontmatter missing both source_format and scan_path")?;
        // Strip globs for extension sniffing: `foo/*.jsonl` → look at last segment
        let candidate = path.rsplit('/').next().unwrap_or(path);
        let candidate = candidate.trim_matches(|c| c == '*' || c == '?');
        if let Some(ext) = Path::new(candidate).extension().and_then(|e| e.to_str()) {
            if let Some(fmt) = SourceFormat::from_extension(ext) {
                return Ok(fmt);
            }
        }
        // Directory paths: no extension — require explicit format
        bail!(
            "Cannot infer source_format from scan_path '{}'; set source_format explicitly",
            path
        );
    }

    pub fn has_scan_contract(&self) -> bool {
        self.scan_path
            .as_ref()
            .map(|s| !s.trim().is_empty())
            .unwrap_or(false)
    }

    pub fn on_missing_policy(&self) -> OnMissing {
        self.on_missing.unwrap_or(OnMissing::Error)
    }

    pub fn wants_lineage_stamp(&self) -> bool {
        self.lineage_stamp.unwrap_or(false)
    }

    pub fn wants_parts_source(&self) -> bool {
        self.parts.unwrap_or(false)
    }

    /// Build Arrow schema for empty bronze frames (`on_missing: empty`).
    ///
    /// Fields: declared `columns` with `dtype`, then any `partition_by` keys not already
    /// present (Utf8), then optional `_source_path`. Shared with materialize via
    /// [`crate::core::schema_emit`] (RBT-A6).
    pub fn empty_frame_schema(&self) -> Result<SchemaRef> {
        crate::core::schema_emit::declared_schema_for_frontmatter(self)
    }

    /// Validate / resolve keyed upsert config from frontmatter (RBT-A7).
    ///
    /// * `unique_key` required, ≥1 column, non-empty names  
    /// * `touch_columns` optional (default empty)  
    /// * `compare_columns` optional (resolved later against schema if omitted)  
    /// * key / touch / compare must be pairwise disjoint when compare is explicit
    pub fn keyed_upsert_config(&self) -> Result<crate::materializer::upsert::UpsertConfig> {
        crate::materializer::upsert::UpsertConfig::from_frontmatter(self)
    }
}

/// Parse logical dtype strings used in frontmatter `columns.*.dtype`.
pub fn parse_logical_dtype(s: &str) -> Result<DataType> {
    let key = s.trim().to_ascii_lowercase().replace('-', "_");
    Ok(match key.as_str() {
        "utf8" | "string" | "str" | "varchar" | "text" => DataType::Utf8,
        "int64" | "long" | "bigint" | "i64" => DataType::Int64,
        "int32" | "int" | "i32" => DataType::Int32,
        "int16" | "smallint" | "i16" => DataType::Int16,
        "int8" | "tinyint" | "i8" => DataType::Int8,
        "uint64" | "u64" => DataType::UInt64,
        "uint32" | "u32" => DataType::UInt32,
        "float64" | "double" | "f64" => DataType::Float64,
        "float32" | "float" | "f32" => DataType::Float32,
        "bool" | "boolean" => DataType::Boolean,
        "binary" | "bytes" | "blob" => DataType::Binary,
        "date" | "date32" => DataType::Date32,
        "timestamp" | "timestamp_us" | "timestamptz" => {
            DataType::Timestamp(TimeUnit::Microsecond, None)
        }
        "timestamp_ms" => DataType::Timestamp(TimeUnit::Millisecond, None),
        "timestamp_ns" => DataType::Timestamp(TimeUnit::Nanosecond, None),
        "timestamp_s" => DataType::Timestamp(TimeUnit::Second, None),
        other => bail!(
            "unknown dtype '{other}' (expected utf8|int64|int32|float64|bool|binary|date|timestamp…)"
        ),
    })
}

/// Severity of a bronze compile diagnostic.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DiagnosticSeverity {
    Warning,
    Error,
}

/// One compile-time finding about bronze frontmatter / scan paths.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BronzeDiagnostic {
    pub model: String,
    pub severity: DiagnosticSeverity,
    pub code: &'static str,
    pub message: String,
}

impl fmt::Display for BronzeDiagnostic {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let level = match self.severity {
            DiagnosticSeverity::Warning => "warning",
            DiagnosticSeverity::Error => "error",
        };
        write!(
            f,
            "{}[{}] model={}: {}",
            level, self.code, self.model, self.message
        )
    }
}

/// Result of bronze path validation during compile.
#[derive(Debug, Clone, Default)]
pub struct BronzeValidationReport {
    pub diagnostics: Vec<BronzeDiagnostic>,
}

impl BronzeValidationReport {
    pub fn warning_count(&self) -> usize {
        self.diagnostics
            .iter()
            .filter(|d| d.severity == DiagnosticSeverity::Warning)
            .count()
    }

    pub fn error_count(&self) -> usize {
        self.diagnostics
            .iter()
            .filter(|d| d.severity == DiagnosticSeverity::Error)
            .count()
    }

    pub fn has_errors(&self) -> bool {
        self.error_count() > 0
    }
}

/// Resolve `scan_path` against the project root (no named roots). Prefer
/// [`crate::core::paths::resolve_project_path`] when `roots:` are in play.
pub fn resolve_scan_path(project_dir: &Path, scan_path: &str) -> PathBuf {
    crate::core::paths::resolve_project_path(project_dir, scan_path, &Default::default())
        .unwrap_or_else(|_| project_dir.to_path_buf())
}

pub use crate::core::paths::is_remote_uri;

/// Deserialize either a single string or a sequence into `Option<Vec<String>>`.
fn deserialize_string_or_vec<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<Vec<String>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    use serde::de::{self, SeqAccess, Visitor};
    use std::fmt;

    struct StringOrVec;
    impl<'de> Visitor<'de> for StringOrVec {
        type Value = Option<Vec<String>>;

        fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
            f.write_str("a string or list of strings")
        }

        fn visit_none<E: de::Error>(self) -> std::result::Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_unit<E: de::Error>(self) -> std::result::Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_str<E: de::Error>(self, v: &str) -> std::result::Result<Self::Value, E> {
            Ok(Some(vec![v.to_string()]))
        }

        fn visit_string<E: de::Error>(self, v: String) -> std::result::Result<Self::Value, E> {
            Ok(Some(vec![v]))
        }

        fn visit_seq<A: SeqAccess<'de>>(
            self,
            mut seq: A,
        ) -> std::result::Result<Self::Value, A::Error> {
            let mut out = Vec::new();
            while let Some(s) = seq.next_element::<String>()? {
                out.push(s);
            }
            Ok(Some(out))
        }
    }

    deserializer.deserialize_any(StringOrVec)
}

/// Whether a resolved local scan path currently exists (file or directory).
/// Remote URIs are treated as "exists" for compile (runtime / object-store later).
pub fn scan_path_exists(project_dir: &Path, scan_path: &str) -> bool {
    scan_path_exists_with_roots(project_dir, scan_path, &std::collections::HashMap::new())
}

/// Like [`scan_path_exists`] but expands `$root` templates from project config.
pub fn scan_path_exists_with_roots(
    project_dir: &Path,
    scan_path: &str,
    roots: &std::collections::HashMap<String, String>,
) -> bool {
    if is_remote_uri(scan_path.trim()) {
        return true;
    }
    let Ok(resolved) = crate::core::paths::resolve_project_path(project_dir, scan_path, roots)
    else {
        return false;
    };
    // Support simple trailing globs: `dir/*.jsonl` → check parent dir
    let check = strip_simple_glob(&resolved);
    check.exists()
}

fn strip_simple_glob(path: &Path) -> PathBuf {
    let s = path.to_string_lossy();
    if s.contains('*') || s.contains('?') {
        if let Some(parent) = path.parent() {
            return parent.to_path_buf();
        }
    }
    path.to_path_buf()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn format_from_extension_and_parse() {
        assert_eq!(
            SourceFormat::from_extension("jsonl"),
            Some(SourceFormat::Jsonl)
        );
        assert_eq!(
            SourceFormat::from_extension("toml"),
            Some(SourceFormat::Toml)
        );
        assert_eq!(SourceFormat::from_extension("log"), Some(SourceFormat::Log));
        assert_eq!(
            SourceFormat::parse("arrow-ipc").unwrap(),
            SourceFormat::ArrowIpc
        );
        assert_eq!(SourceFormat::parse("ndjson").unwrap(), SourceFormat::Jsonl);
    }

    #[test]
    fn resolve_format_from_path() {
        let fm = StagingFrontmatter {
            scan_path: Some("lake/bronze/raw.jsonl".into()),
            ..Default::default()
        };
        assert_eq!(fm.resolve_format().unwrap(), SourceFormat::Jsonl);
    }

    #[test]
    fn remote_uri_exists_for_compile() {
        assert!(scan_path_exists(
            Path::new("/tmp"),
            "s3://bucket/bronze/x.jsonl"
        ));
    }

    #[test]
    fn frontmatter_serde_accepts_all_try_parse_aliases() {
        let cases = [
            ("jsonl", SourceFormat::Jsonl),
            ("ndjson", SourceFormat::Jsonl),
            ("json_lines", SourceFormat::Jsonl),
            ("json-lines", SourceFormat::Jsonl),
            ("json", SourceFormat::Json),
            ("parquet", SourceFormat::Parquet),
            ("pq", SourceFormat::Parquet),
            ("csv", SourceFormat::Csv),
            ("tsv", SourceFormat::Csv),
            ("TSV", SourceFormat::Csv),
            ("arrow_ipc", SourceFormat::ArrowIpc),
            ("arrow-ipc", SourceFormat::ArrowIpc),
            ("arrow", SourceFormat::ArrowIpc),
            ("arrow_file", SourceFormat::ArrowIpc),
            ("ipc", SourceFormat::ArrowIpc),
            ("feather", SourceFormat::ArrowIpc),
            ("arrow_ipc_stream", SourceFormat::ArrowIpcStream),
            ("arrow-ipc-stream", SourceFormat::ArrowIpcStream),
            ("arrow_stream", SourceFormat::ArrowIpcStream),
            ("ipc_stream", SourceFormat::ArrowIpcStream),
            ("log", SourceFormat::Log),
            ("txt", SourceFormat::Txt),
            ("text", SourceFormat::Txt),
            ("toml", SourceFormat::Toml),
            ("protobuf", SourceFormat::Protobuf),
            ("pb", SourceFormat::Protobuf),
            ("proto", SourceFormat::Protobuf),
            ("protobin", SourceFormat::Protobuf),
            ("html", SourceFormat::Html),
            ("htm", SourceFormat::Html),
            ("xml", SourceFormat::Xml),
            ("robots", SourceFormat::Robots),
            ("robots_txt", SourceFormat::Robots),
            ("robots-txt", SourceFormat::Robots),
        ];

        for (raw, expected) in cases {
            assert_eq!(
                SourceFormat::try_parse(raw),
                Some(expected),
                "try_parse({raw})"
            );
            let yaml = format!("source_format: {raw}\nscan_path: data/input\n");
            let fm: StagingFrontmatter =
                serde_yaml::from_str(&yaml).unwrap_or_else(|e| panic!("yaml for '{raw}': {e}"));
            assert_eq!(fm.source_format, Some(expected), "yaml({raw})");
        }
    }

    #[test]
    fn source_format_serde_roundtrips_and_rejects_unknown_with_code() {
        for &fmt in SourceFormat::ALL {
            let json = serde_json::to_string(&fmt).unwrap();
            let back: SourceFormat = serde_json::from_str(&json).unwrap();
            assert_eq!(back, fmt);

            let yaml = serde_yaml::to_string(&fmt).unwrap();
            let back_yaml: SourceFormat = serde_yaml::from_str(&yaml).unwrap();
            assert_eq!(back_yaml, fmt);
        }

        let err = serde_yaml::from_str::<StagingFrontmatter>("source_format: bogus\n")
            .unwrap_err()
            .to_string();
        assert!(err.contains("E_RBT_SOURCE_FORMAT"), "{err}");

        assert!(
            serde_yaml::from_str::<StagingFrontmatter>("source_format: [not, a, string]\n")
                .is_err()
        );
    }
}
