use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use walkdir::WalkDir;

use super::dag::{Materialization, ModelDag, ModelLayer, OutputFormat};
use super::paths::{resolve_configured_path, resolve_project_path};

/// Default MemTable row cutoff when `ref_strategy: memtable` and max rows omitted.
pub const DEFAULT_MEMTABLE_MAX_ROWS: usize = 50_000;

/// How completed models are exposed to downstream `{{ ref() }}` in the same run.
///
/// Default is lake-as-truth **parquet / file re-read** (no long-lived MemTable).
/// Opt into MemTable via `materialize.ref_strategy: memtable` in `rbt_project.yml`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RefStrategy {
    /// Always re-read the written lake file for `ref()` (default).
    #[default]
    #[serde(alias = "parquet_reread", alias = "lake", alias = "file")]
    Parquet,
    /// Keep an in-memory `MemTable` when `row_count < memtable_max_rows`; else re-read file.
    #[serde(alias = "mem_table", alias = "memory", alias = "arc")]
    Memtable,
}

/// Chosen backend after applying strategy + row cutoff.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefBackend {
    /// DataFusion `MemTable` holding Arrow batches (Arc-shared).
    MemTable,
    /// Re-read model output from the lake path (`register_parquet` / json / csv).
    LakeFile,
}

/// How model SQL results are written to the lake.
///
/// Default is **`stream`**: `execute_stream` → batch write → drop batch (no full
/// `Vec<RecordBatch>` retention). Use **`collect`** only for debugging / emergency.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MaterializeMode {
    /// Pull DataFusion stream batch-by-batch; atomic publish; bounded peak RAM.
    #[default]
    #[serde(alias = "streaming")]
    Stream,
    /// `DataFrame::collect` then write (legacy; holds full result in RAM).
    #[serde(alias = "batch", alias = "legacy")]
    Collect,
}

/// Default Parquet max row-group row count for streaming writers.
pub const DEFAULT_MAX_ROW_GROUP_ROWS: usize = 1_000_000;
/// Default Parquet in-progress size threshold before `flush()` (128 MiB).
pub const DEFAULT_MAX_ROW_GROUP_BYTES: usize = 128 * 1024 * 1024;

/// How `OutputFormat::Iceberg` is written.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IcebergWriteMode {
    /// Official `iceberg` crate: create table → DataFileWriter → fast_append commit.
    #[default]
    #[serde(alias = "catalog_commit", alias = "sor")]
    Catalog,
    /// Hand-rolled FS layout (`data/` + `metadata/vN.json`) — demos / dual-write sidecar.
    #[serde(alias = "fs", alias = "layout")]
    Filesystem,
}

/// Iceberg-specific materialize options (`materialize.iceberg:`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IcebergConfig {
    /// `catalog` (default, P2 SoR) | `filesystem` (legacy layout)
    #[serde(default)]
    pub mode: IcebergWriteMode,
    /// Catalog namespace (MemoryCatalog single level). Default: `rbt`.
    #[serde(default = "default_iceberg_namespace")]
    pub namespace: String,
}

fn default_iceberg_namespace() -> String {
    "rbt".into()
}

impl Default for IcebergConfig {
    fn default() -> Self {
        Self {
            mode: IcebergWriteMode::Catalog,
            namespace: default_iceberg_namespace(),
        }
    }
}

/// Whether to rewrite a monolithic `model.parquet` from `.parts/` (RBT-A5).
///
/// | Value | Table materialization | incremental_append / scoped_replace |
/// |-------|----------------------|-------------------------------------|
/// | `auto` (default) | Single file | Parts only |
/// | `never` | Parts only (one `part-full.parquet`) | Parts only |
/// | `always` | Single file | Parts + rebuild single file after write |
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum ConsolidatePolicy {
    #[default]
    Auto,
    Never,
    Always,
}

impl ConsolidatePolicy {
    pub fn parse(s: &str) -> anyhow::Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "auto" | "default" => Ok(Self::Auto),
            "never" | "parts" | "parts_only" => Ok(Self::Never),
            "always" | "monolith" | "single" => Ok(Self::Always),
            other => anyhow::bail!(
                "E_RBT_CONSOLIDATE: unknown consolidate '{other}' (auto | never | always)"
            ),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Never => "never",
            Self::Always => "always",
        }
    }

    /// Table strategy writes a single dest parquet file (not under .parts/).
    pub fn table_writes_monolith(self) -> bool {
        !matches!(self, Self::Never)
    }

    /// After parts strategies, also rebuild dest parquet from all parts.
    pub fn parts_also_write_monolith(self) -> bool {
        matches!(self, Self::Always)
    }
}

/// Optional materialization / `ref()` registration policy (`materialize:` in yml).
///
/// All fields are optional; omitting the whole block keeps lake-as-truth Parquet re-read
/// and **stream** write mode.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MaterializeConfig {
    /// `stream` (default) | `collect`
    #[serde(default)]
    pub mode: MaterializeMode,
    /// `parquet` (default) | `memtable`
    #[serde(default)]
    pub ref_strategy: RefStrategy,
    /// Used only when `ref_strategy: memtable`. Defaults to [`DEFAULT_MEMTABLE_MAX_ROWS`].
    #[serde(default = "default_memtable_max_rows")]
    pub memtable_max_rows: usize,
    /// Parquet `WriterProperties` max rows per row group (stream + collect writers).
    #[serde(default = "default_max_row_group_rows")]
    pub max_row_group_rows: usize,
    /// Soft flush threshold for Parquet `in_progress_size` (bytes).
    #[serde(default = "default_max_row_group_bytes")]
    pub max_row_group_bytes: usize,
    /// Iceberg catalog vs filesystem layout.
    #[serde(default)]
    pub iceberg: IcebergConfig,
    /// Write-Audit-Publish: stage under `{wap_root}/{run_id}/`, audit, then atomic publish.
    /// Default false (stream still uses partial→rename atomicity without WAP dirs).
    #[serde(default)]
    pub wap: bool,
    /// Root directory for WAP staging (relative to project, absolute, or `$root` template).
    ///
    /// Default when omitted: `{project_dir}/.wap`. Put this on the **same volume** as lake
    /// outputs when possible (Windows cannot `rename` across drives; we fall back to
    /// copy+delete, but same-volume is still preferred for true atomicity).
    #[serde(default)]
    pub wap_root: Option<String>,
    /// Parts vs monolith publish policy (RBT-A5). Default `auto`.
    #[serde(default)]
    pub consolidate: ConsolidatePolicy,
    /// RBT-C Phase 3: default physical layout for part strategies when model omits
    /// `parts_layout`. `parts` (default) or `hive`.
    #[serde(default)]
    pub default_parts_layout: Option<String>,
}

fn default_memtable_max_rows() -> usize {
    DEFAULT_MEMTABLE_MAX_ROWS
}

fn default_max_row_group_rows() -> usize {
    DEFAULT_MAX_ROW_GROUP_ROWS
}

fn default_max_row_group_bytes() -> usize {
    DEFAULT_MAX_ROW_GROUP_BYTES
}

impl Default for MaterializeConfig {
    fn default() -> Self {
        Self {
            mode: MaterializeMode::Stream,
            ref_strategy: RefStrategy::Parquet,
            memtable_max_rows: DEFAULT_MEMTABLE_MAX_ROWS,
            max_row_group_rows: DEFAULT_MAX_ROW_GROUP_ROWS,
            max_row_group_bytes: DEFAULT_MAX_ROW_GROUP_BYTES,
            iceberg: IcebergConfig::default(),
            wap: false,
            wap_root: None,
            consolidate: ConsolidatePolicy::Auto,
            default_parts_layout: None,
        }
    }
}

/// Default max size for a single opaque protobuf bronze file (1 GiB).
pub const DEFAULT_PROTOBUF_MAX_PAYLOAD_BYTES: u64 = 1024 * 1024 * 1024;

/// How bronze fingerprints are computed for skip-if-match (RBT-A4).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum FingerprintMode {
    /// Path + size + mtime (fast; default). Legacy receipts used bare `fnv1a64:…`.
    #[default]
    PathStat,
    /// Hash file contents (correct when mtime/size are unreliable).
    ContentHash,
}

impl FingerprintMode {
    pub fn parse(s: &str) -> anyhow::Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "path_stat" | "path-stat" | "stat" | "fnv" | "fnv1a64" => Ok(Self::PathStat),
            "content_hash" | "content-hash" | "content" | "hash" => Ok(Self::ContentHash),
            other => anyhow::bail!(
                "E_RBT_FINGERPRINT_MODE: unknown mode '{other}' (path_stat | content_hash)"
            ),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::PathStat => "path_stat",
            Self::ContentHash => "content_hash",
        }
    }
}

/// Hash algorithm for [`FingerprintMode::ContentHash`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum FingerprintAlgo {
    #[default]
    Blake3,
    Sha256,
}

impl FingerprintAlgo {
    pub fn parse(s: &str) -> anyhow::Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "blake3" | "b3" => Ok(Self::Blake3),
            "sha256" | "sha2" | "sha-256" => Ok(Self::Sha256),
            other => {
                anyhow::bail!("E_RBT_FINGERPRINT_MODE: unknown algo '{other}' (blake3 | sha256)")
            }
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Blake3 => "blake3",
            Self::Sha256 => "sha256",
        }
    }
}

/// `fingerprint:` block in `rbt_project.yml` (RBT-A4).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FingerprintConfig {
    #[serde(default)]
    pub mode: FingerprintMode,
    /// Used when `mode: content_hash`.
    #[serde(default)]
    pub algo: FingerprintAlgo,
    /// If &gt; 0, hash only the first N bytes of each bronze file (escape hatch for huge files).
    /// **Danger:** partial hash can collide if files share a common prefix.
    #[serde(default)]
    pub max_bytes_per_file: u64,
}

impl Default for FingerprintConfig {
    fn default() -> Self {
        Self {
            mode: FingerprintMode::PathStat,
            algo: FingerprintAlgo::Blake3,
            max_bytes_per_file: 0,
        }
    }
}

impl FingerprintConfig {
    /// Apply env overrides: `RBT_FINGERPRINT_MODE`, `RBT_FINGERPRINT_ALGO`,
    /// `RBT_FINGERPRINT_MAX_BYTES`.
    pub fn with_env_overrides(mut self) -> anyhow::Result<Self> {
        if let Ok(m) = std::env::var("RBT_FINGERPRINT_MODE") {
            if !m.trim().is_empty() {
                self.mode = FingerprintMode::parse(&m)?;
            }
        }
        if let Ok(a) = std::env::var("RBT_FINGERPRINT_ALGO") {
            if !a.trim().is_empty() {
                self.algo = FingerprintAlgo::parse(&a)?;
            }
        }
        if let Ok(n) = std::env::var("RBT_FINGERPRINT_MAX_BYTES") {
            if !n.trim().is_empty() {
                self.max_bytes_per_file = n.trim().parse().map_err(|_| {
                    anyhow::anyhow!(
                        "E_RBT_FINGERPRINT_MODE: RBT_FINGERPRINT_MAX_BYTES must be u64, got '{n}'"
                    )
                })?;
            }
        }
        Ok(self)
    }
}

/// Optional scan / bronze ingest limits (`scan:` in yml).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScanConfig {
    /// Max bytes for one `source_format: protobuf` file. Default: 1 GiB.
    ///
    /// Override to raise/lower the safety cap for opaque `payload` columns.
    #[serde(default = "default_protobuf_max_payload_bytes")]
    pub protobuf_max_payload_bytes: u64,
    /// Spill Arrow IPC bronze (hive / multi-file) to a single Parquet cache, then
    /// register via DataFusion listing — avoids holding every IPC partition in a MemTable.
    ///
    /// Default **true**. Set `false` only for tiny trees or debugging MemTable path.
    ///
    /// **Recommended bronze landing is Parquet** (hive or `.parts/`) — listing registration,
    /// **no spill**. Arrow IPC remains fully supported via this spill path.
    #[serde(default = "default_spill_arrow_ipc")]
    pub spill_arrow_ipc: bool,
    /// Directory (project-relative or absolute / `$root`) for bronze spill files.
    /// Default: `.rbt/bronze_spill`.
    ///
    /// When [`Self::reuse_register`] is true, spill files are reused across runs when the
    /// per-source bronze path fingerprint matches the sidecar (see bronze register cache).
    #[serde(default = "default_spill_dir")]
    pub spill_dir: String,
    /// Reuse Arrow IPC (etc.) spill Parquet when bronze landings and the scan settings that
    /// determine the stored data are unchanged.
    ///
    /// Default **true**. Independent of `RunScope::skip_if_fingerprint_match` (which skips
    /// the **whole DAG**). With reuse on, a forced rematerialize of silver/gold still
    /// avoids re-decoding unchanged bronze.
    ///
    /// CLI: `--force-bronze-register` sets this to **false** for one run.
    /// Env: `RBT_BRONZE_REUSE_REGISTER=0|false|off` disables.
    #[serde(default = "default_true_bool_scan")]
    pub reuse_register: bool,
}

fn default_protobuf_max_payload_bytes() -> u64 {
    DEFAULT_PROTOBUF_MAX_PAYLOAD_BYTES
}

fn default_spill_arrow_ipc() -> bool {
    true
}

fn default_spill_dir() -> String {
    ".rbt/bronze_spill".into()
}

fn default_true_bool_scan() -> bool {
    true
}

impl Default for ScanConfig {
    fn default() -> Self {
        Self {
            protobuf_max_payload_bytes: DEFAULT_PROTOBUF_MAX_PAYLOAD_BYTES,
            spill_arrow_ipc: true,
            spill_dir: default_spill_dir(),
            reuse_register: true,
        }
    }
}

impl ScanConfig {
    /// Apply env overrides for bronze register reuse.
    pub fn with_env_overrides(mut self) -> Self {
        if let Ok(v) = std::env::var("RBT_BRONZE_REUSE_REGISTER") {
            match v.trim().to_ascii_lowercase().as_str() {
                "0" | "false" | "no" | "off" => self.reuse_register = false,
                "1" | "true" | "yes" | "on" => self.reuse_register = true,
                _ => {}
            }
        }
        self
    }
}

impl MaterializeConfig {
    /// Resolve write mode: env `RBT_MATERIALIZE_MODE=stream|collect` overrides yml.
    pub fn effective_mode(&self) -> MaterializeMode {
        match std::env::var("RBT_MATERIALIZE_MODE")
            .or_else(|_| std::env::var("RBT_STREAM_MATERIALIZE"))
            .ok()
            .as_deref()
        {
            // RBT_STREAM_MATERIALIZE=1 / true → stream; 0 / false → collect
            Some("1") | Some("true") | Some("TRUE") | Some("yes") | Some("on") => {
                MaterializeMode::Stream
            }
            Some("0") | Some("false") | Some("FALSE") | Some("no") | Some("off") => {
                MaterializeMode::Collect
            }
            Some(s) if s.eq_ignore_ascii_case("stream") || s.eq_ignore_ascii_case("streaming") => {
                MaterializeMode::Stream
            }
            Some(s) if s.eq_ignore_ascii_case("collect") || s.eq_ignore_ascii_case("batch") => {
                MaterializeMode::Collect
            }
            _ => self.mode,
        }
    }

    /// Decide MemTable vs lake file for a model that produced `row_count` rows.
    pub fn choose_ref_backend(&self, row_count: usize) -> RefBackend {
        match self.ref_strategy {
            RefStrategy::Parquet => RefBackend::LakeFile,
            RefStrategy::Memtable if row_count < self.memtable_max_rows => RefBackend::MemTable,
            RefStrategy::Memtable => RefBackend::LakeFile,
        }
    }
}

/// Layer-specific target storage & path configuration.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct LayerConfig {
    pub path: PathBuf,
    pub target_path: PathBuf,
    pub default_format: Option<String>,
}

/// How the engine schedules tiers and multi-value partitions (RBT-C).
///
/// Set via `execution.concurrency.strategy` in `rbt_project.yml` or CLI
/// `--execution-strategy`. When concurrency is **disabled**, the effective
/// strategy is always [`Serial`](Self::Serial) regardless of this field.
///
/// # Strategies
///
/// | Value | Fan-out multi-value → WorkUnits | Concurrent models in a tier (L1) | Concurrent partition units (L2) |
/// |-------|----------------------------------|----------------------------------|----------------------------------|
/// | `serial` | no | no | no |
/// | `model_tier` | no | yes (if workers>1) | no |
/// | `partition` | yes (when eligible) | no | yes (if workers>1) |
/// | `auto` | yes (when eligible) | yes | yes |
///
/// # YAML
///
/// ```yaml
/// execution:
///   concurrency:
///     enabled: true
///     max_workers: 8
///     strategy: auto
/// ```
///
/// # CLI
///
/// ```bash
/// rbt run -p proj --jobs 8 --execution-strategy partition
/// ```
///
/// `--jobs N` with N>1 enables concurrency and promotes `serial` → `auto` if you
/// did not set a strategy explicitly (see [`ConcurrencyConfig::apply_jobs`]).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionStrategy {
    /// Compat: one mega plan per model; no L1/L2 concurrency, no multi-value fan-out.
    /// Default for 0.10.x behavior and for `enabled: false`.
    #[default]
    Serial,
    /// Concurrent independent models within a topo tier (L1). Private sessions.
    ModelTier,
    /// Multi-value × partition_by → WorkUnits (L2); units may run concurrent when workers > 1.
    Partition,
    /// L2 fan-out when eligible; L1 concurrent when tier width > 1 and workers > 1.
    Auto,
}

impl ExecutionStrategy {
    pub fn parse(s: &str) -> anyhow::Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "serial" | "none" | "off" => Ok(Self::Serial),
            "model_tier" | "model_tiers" | "tier" | "tiers" => Ok(Self::ModelTier),
            "partition" | "partitions" | "part" => Ok(Self::Partition),
            "auto" | "default" => Ok(Self::Auto),
            other => anyhow::bail!(
                "E_RBT_CONCURRENT: unknown execution strategy '{other}' \
                 (serial | model_tier | partition | auto)"
            ),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Serial => "serial",
            Self::ModelTier => "model_tier",
            Self::Partition => "partition",
            Self::Auto => "auto",
        }
    }
}

/// Optional concurrency block under `execution.concurrency` (RBT-C).
///
/// # Defaults (safe / compatible)
///
/// | Field | Default | Meaning |
/// |-------|---------|---------|
/// | `enabled` | `false` | Serial mega path; multi-value = SQL `IN` filter |
/// | `max_workers` | `1` | No parallel unit execution |
/// | `strategy` | `serial` | See [`ExecutionStrategy`] |
/// | `multi_value_fanout_threshold` | `4` | Min multi-value size before fan-out |
/// | `dirty_part_skip` | `true` | Skip clean parts when `source_fp` matches |
///
/// # Full example
///
/// ```yaml
/// execution:
///   concurrency:
///     enabled: true
///     max_workers: 8
///     strategy: partition
///     multi_value_fanout_threshold: 4
///     dirty_part_skip: true
///     # partition_keys: [symbol]   # optional override; else model part_key/partition_by
/// ```
///
/// # Isolation model (read this before enabling)
///
/// Concurrent workers use **private DataFusion `SessionContext`s**. Never assume a
/// shared catalog across units. Part files for different `scope_id`s are disjoint;
/// only `_rbt_manifest.json` is merged under a lockfile.
///
/// # Spill
///
/// Workers may use `{project}/.rbt/spill/{run_id}/worker_{i}/` for temp data.
///
/// # Library
///
/// ```rust,ignore
/// let mut cfg = RbtProjectConfig::load(proj)?;
/// cfg.execution.concurrency.apply_jobs(8);
/// cfg.execution.concurrency.apply_strategy(ExecutionStrategy::Partition);
/// engine.execute_dag_with_scope(&dag, proj, out, &cfg, &scope).await?;
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConcurrencyConfig {
    /// Master switch. Default **false** (0.10.x serial compat).
    ///
    /// When false, [`effective_strategy`](Self::effective_strategy) is always
    /// [`ExecutionStrategy::Serial`] and multi-value is never expanded to WorkUnits.
    #[serde(default)]
    pub enabled: bool,
    /// Max in-flight workers (models or partition units). Default 1.
    ///
    /// CLI `--jobs N` sets this and enables concurrency when N > 1.
    #[serde(default = "default_max_workers")]
    pub max_workers: usize,
    /// Scheduling strategy (see [`ExecutionStrategy`]).
    #[serde(default)]
    pub strategy: ExecutionStrategy,
    /// When multi-value size ≥ this **and** the model is partition-local with
    /// `scoped_replace`, expand into N WorkUnits instead of one IN-filter mega plan.
    ///
    /// Default `4` avoids tiny fan-outs (e.g. 2 entities) paying process overhead.
    #[serde(default = "default_fanout_threshold")]
    pub multi_value_fanout_threshold: usize,
    /// Skip partition units whose part `source_fp` matches the current bronze
    /// fingerprint for that scalar scope (dirty-part skip). Default true.
    #[serde(default = "default_true_bool")]
    pub dirty_part_skip: bool,
    /// Optional override for which keys participate in fan-out (else model
    /// `part_key` / `partition_by`). Reserved for advanced hosts; usually leave null.
    #[serde(default)]
    pub partition_keys: Option<Vec<String>>,
    /// Phase 3: soft partition WorkUnits by estimated bytes descending (large first).
    /// Default true when concurrency enabled.
    #[serde(default = "default_true_bool")]
    pub large_parts_first: bool,
    /// Phase 3: soft advisory cap on sum of in-flight part bytes (scheduling note / future hard cap).
    /// `null` = unlimited. Used for plan notes and ordering heuristics today.
    #[serde(default)]
    pub max_inflight_bytes: Option<u64>,
}

fn default_max_workers() -> usize {
    1
}
fn default_fanout_threshold() -> usize {
    4
}
fn default_true_bool() -> bool {
    true
}

impl Default for ConcurrencyConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            max_workers: 1,
            strategy: ExecutionStrategy::Serial,
            multi_value_fanout_threshold: 4,
            dirty_part_skip: true,
            partition_keys: None,
            large_parts_first: true,
            max_inflight_bytes: None,
        }
    }
}

impl ConcurrencyConfig {
    pub fn is_enabled(&self) -> bool {
        self.enabled && self.max_workers >= 1
    }

    pub fn effective_max_workers(&self) -> usize {
        self.max_workers.max(1)
    }

    pub fn effective_strategy(&self) -> ExecutionStrategy {
        if !self.enabled {
            return ExecutionStrategy::Serial;
        }
        self.strategy
    }

    /// Apply CLI `--jobs N` (enables concurrency; promotes serial → auto).
    pub fn apply_jobs(&mut self, jobs: usize) {
        let n = jobs.max(1);
        self.enabled = n > 1 || self.enabled;
        self.max_workers = n;
        if n > 1 && matches!(self.strategy, ExecutionStrategy::Serial) {
            self.strategy = ExecutionStrategy::Auto;
        }
        if n > 1 {
            self.enabled = true;
        }
    }

    /// Apply CLI `--execution-strategy`.
    pub fn apply_strategy(&mut self, s: ExecutionStrategy) {
        self.strategy = s;
        if !matches!(s, ExecutionStrategy::Serial) {
            self.enabled = true;
        }
    }
}

/// Top-level `execution:` block in `rbt_project.yml`.
///
/// Today only hosts concurrency/scheduling. Future fields (cost caps, spill roots)
/// land here without changing the root schema again.
///
/// ```yaml
/// execution:
///   concurrency:
///     enabled: true
///     max_workers: 8
///     strategy: auto
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionConfig {
    /// WorkUnit / concurrent scheduler config (RBT-C). Default disabled.
    #[serde(default)]
    pub concurrency: ConcurrencyConfig,
}

/// Project-wide `rbt_project.yml` configuration schema.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RbtProjectConfig {
    pub name: String,
    pub version: String,
    pub models_dir: PathBuf,
    pub target_path: PathBuf,
    /// Logical contract / model-pack version for fingerprints and skip-if-match (P5b).
    /// Bump when silver SQL or bronze column contracts change meaning.
    #[serde(default)]
    pub contract_version: Option<String>,
    #[serde(default)]
    pub layers: HashMap<String, LayerConfig>,
    /// Optional; defaults to lake-as-truth Parquet re-read for `ref()`.
    #[serde(default)]
    pub materialize: MaterializeConfig,
    /// Optional bronze scan limits (e.g. protobuf payload cap).
    #[serde(default)]
    pub scan: ScanConfig,
    /// Named absolute (or relative) roots for multi-root lakes.
    ///
    /// Referenced in paths as `$name` or `${name}` (e.g. `$nonprod_lake/lz/runs`).
    #[serde(default)]
    pub roots: HashMap<String, String>,
    /// Value contracts / enum registry (`contracts.enums`) for accepted_values + contract-diff.
    #[serde(default)]
    pub contracts: super::contracts::ContractsConfig,
    /// Bronze fingerprint mode for skip-if-match (RBT-A4).
    #[serde(default)]
    pub fingerprint: FingerprintConfig,
    /// Execution / concurrency (RBT-C). Default serial.
    #[serde(default)]
    pub execution: ExecutionConfig,
}

impl Default for RbtProjectConfig {
    fn default() -> Self {
        let mut layers = HashMap::new();
        layers.insert(
            "staging".to_string(),
            LayerConfig {
                path: PathBuf::from("models/staging"),
                // Silver endpoints (stg_*)
                target_path: PathBuf::from("lake/silver/stage"),
                default_format: Some("parquet".to_string()),
            },
        );
        layers.insert(
            "transforms".to_string(),
            LayerConfig {
                path: PathBuf::from("models/transforms"),
                // Gold transforms (ref stg_* only)
                target_path: PathBuf::from("lake/gold/tf"),
                default_format: Some("parquet".to_string()),
            },
        );
        layers.insert(
            "marts".to_string(),
            LayerConfig {
                path: PathBuf::from("models/marts"),
                target_path: PathBuf::from("lake/gold"),
                default_format: Some("parquet_and_iceberg".to_string()),
            },
        );

        Self {
            name: "rbt_project".to_string(),
            version: "1.0.0".to_string(),
            models_dir: PathBuf::from("models"),
            target_path: PathBuf::from("lake/gold"),
            contract_version: None,
            layers,
            materialize: MaterializeConfig::default(),
            scan: ScanConfig::default(),
            roots: HashMap::new(),
            contracts: super::contracts::ContractsConfig::default(),
            fingerprint: FingerprintConfig::default(),
            execution: ExecutionConfig::default(),
        }
    }
}

/// How [`RbtProjectConfig::load_with_mode`] treats a missing yml file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProjectLoadMode {
    /// Missing yml → built-in defaults (library / tests).
    DefaultIfMissing,
    /// Missing yml → `E_RBT_PROJECT_MISSING` (CLI default).
    RequireYml,
}

impl RbtProjectConfig {
    /// Loads `rbt_project.yml` from project directory or returns default configuration.
    ///
    /// Library / tests: missing yml → defaults (no error). Prefer [`Self::load_for_cli`]
    /// for operator-facing runs so a deleted config is not silently ignored.
    pub fn load(project_dir: &Path) -> Result<Self> {
        Self::load_with_mode(project_dir, ProjectLoadMode::DefaultIfMissing)
    }

    /// CLI load: missing `rbt_project.yml` is an error unless
    /// `RBT_ALLOW_DEFAULT_PROJECT=1` (or `true` / `yes`).
    pub fn load_for_cli(project_dir: &Path) -> Result<Self> {
        let allow_default = std::env::var("RBT_ALLOW_DEFAULT_PROJECT")
            .map(|v| {
                matches!(
                    v.trim().to_ascii_lowercase().as_str(),
                    "1" | "true" | "yes" | "on"
                )
            })
            .unwrap_or(false);
        if allow_default {
            Self::load_with_mode(project_dir, ProjectLoadMode::DefaultIfMissing)
        } else {
            Self::load_with_mode(project_dir, ProjectLoadMode::RequireYml)
        }
    }

    /// Load with explicit missing-yml policy.
    pub fn load_with_mode(project_dir: &Path, mode: ProjectLoadMode) -> Result<Self> {
        let project_file = project_dir.join("rbt_project.yml");
        if project_file.exists() {
            let content = fs::read_to_string(&project_file).with_context(|| {
                format!(
                    "E_RBT_PROJECT_LOAD: cannot read project file {}\n\n\
                     What failed:\n  Config file exists but is unreadable (permissions or I/O).\n\n\
                     How to fix:\n  1. Check file permissions / lock.\n  2. Re-checkout from git if corrupt.",
                    project_file.display()
                )
            })?;
            let mut config: RbtProjectConfig =
                serde_yaml::from_str(&content).with_context(|| {
                    format!(
                        "E_RBT_PROJECT_LOAD: failed to parse {}\n\n\
                     What failed:\n  YAML syntax or type mismatch in project config.\n\n\
                     Context:\n  project_dir: {}\n  file: {}\n\n\
                     How to fix:\n  1. Validate YAML indentation and quotes.\n  \
                     2. Check keys: name, version, models_dir, target_path, optional \
                     materialize:/scan:/roots:/layers:/contracts:/fingerprint.\n  \
                     3. rbt doctor -p {}",
                        project_file.display(),
                        project_dir.display(),
                        project_file.display(),
                        project_dir.display()
                    )
                })?;

            let defaults = Self::default();
            for (key, val) in defaults.layers {
                config.layers.entry(key).or_insert(val);
            }
            config.fingerprint = config.fingerprint.with_env_overrides()?;
            config.scan = config.scan.with_env_overrides();
            // An unknown default_parts_layout used to be ignored and the default written.
            if let Some(layout) = config.materialize.default_parts_layout.as_deref() {
                crate::materializer::PartsLayout::parse(layout)
                    .context("materialize.default_parts_layout in rbt_project.yml")?;
            }
            Ok(config)
        } else {
            match mode {
                ProjectLoadMode::RequireYml => {
                    Err(crate::core::diagnostics::project_missing_report(project_dir).into_error())
                }
                ProjectLoadMode::DefaultIfMissing => {
                    if project_dir.join("models").is_dir() {
                        tracing::warn!(
                            project_dir = %project_dir.display(),
                            "W_RBT_PROJECT_DEFAULT: rbt_project.yml missing but models/ present; \
                             using built-in defaults (roots/layers may be wrong). \
                             CLI should use load_for_cli / restore yml."
                        );
                    }
                    let mut config = Self::default();
                    config.fingerprint = config.fingerprint.with_env_overrides()?;
                    config.scan = config.scan.with_env_overrides();
                    Ok(config)
                }
            }
        }
    }

    /// Resolve a configured path (absolute, relative, or `$root/...`) against the project.
    pub fn resolve_path(&self, project_dir: &Path, configured: &str) -> Result<PathBuf> {
        resolve_project_path(project_dir, configured, &self.roots)
    }

    /// Layer output directory (file parent for flat parquet, or table root parent).
    pub fn resolve_layer_target_dir(
        &self,
        project_dir: &Path,
        layer: ModelLayer,
    ) -> Result<PathBuf> {
        let layer_key = match layer {
            ModelLayer::Staging => "staging",
            ModelLayer::Transform => "transforms",
            ModelLayer::Mart => "marts",
        };
        if let Some(layer_cfg) = self.layers.get(layer_key) {
            resolve_configured_path(project_dir, &layer_cfg.target_path, &self.roots)
        } else {
            resolve_configured_path(project_dir, &self.target_path, &self.roots)
        }
    }

    /// Resolves destination output file path for a model based on its layer configuration.
    ///
    /// Supports absolute `target_path` and `$root` templates — never nests an absolute
    /// lake path under `project_dir`.
    pub fn resolve_model_target_path(
        &self,
        project_dir: &Path,
        model_name: &str,
        layer: ModelLayer,
        ext: &str,
    ) -> Result<PathBuf> {
        let dir = self
            .resolve_layer_target_dir(project_dir, layer)
            .with_context(|| {
                format!(
                    "E_RBT_MODEL_TARGET: cannot resolve output directory for model '{model_name}' \
                 (layer={layer:?}). Check `layers.*.target_path`, top-level `target_path`, and \
                 `roots:` in rbt_project.yml."
                )
            })?;
        Ok(dir.join(format!("{model_name}.{ext}")))
    }

    /// Directory target for Iceberg-style table roots (no file extension).
    pub fn resolve_model_target_dir(
        &self,
        project_dir: &Path,
        model_name: &str,
        layer: ModelLayer,
    ) -> Result<PathBuf> {
        let dir = self
            .resolve_layer_target_dir(project_dir, layer)
            .with_context(|| {
                format!(
                    "E_RBT_MODEL_TARGET: cannot resolve table directory for model '{model_name}' \
                 (layer={layer:?}). Check layer target_path and roots:."
                )
            })?;
        Ok(dir.join(model_name))
    }

    /// Discovers all `.sql` models under `models/` directory, resolves layer target paths, and constructs `ModelDag`.
    pub fn build_dag(
        &self,
        project_dir: &Path,
        cli_format_override: Option<OutputFormat>,
    ) -> Result<ModelDag> {
        let models_dir = project_dir.join(&self.models_dir);
        let mut dag = ModelDag::new();

        if !models_dir.exists() {
            let default_fmt = cli_format_override.unwrap_or(OutputFormat::Parquet);
            dag.add_model_with_format(
                "stg_users",
                "SELECT 1 AS id, 'Alice' AS name, 'admin' AS role",
                Materialization::Table,
                default_fmt,
                None,
                "",
            )?;
            dag.build_graph()?;
            return Ok(dag);
        }

        let mut model_count = 0;
        for entry in WalkDir::new(&models_dir).into_iter().filter_map(|e| e.ok()) {
            let path = entry.path();
            if path.is_file() && path.extension().is_some_and(|ext| ext == "sql") {
                let stem = path.file_stem().and_then(|s| s.to_str()).with_context(|| {
                    format!(
                        "E_RBT_MODEL_NAME: invalid file stem for model path {}",
                        path.display()
                    )
                })?;
                let raw_sql = fs::read_to_string(path).with_context(|| {
                    format!(
                        "E_RBT_MODEL_IO: failed reading model SQL {}",
                        path.display()
                    )
                })?;

                let layer = ModelLayer::from_name(stem);
                let format = cli_format_override.clone().unwrap_or_else(|| {
                    let layer_key = match layer {
                        ModelLayer::Staging => "staging",
                        ModelLayer::Transform => "transforms",
                        ModelLayer::Mart => "marts",
                    };
                    if let Some(l_cfg) = self.layers.get(layer_key) {
                        match l_cfg.default_format.as_deref() {
                            Some("parquet") => OutputFormat::Parquet,
                            Some("jsonl") => OutputFormat::Jsonl,
                            Some("csv") => OutputFormat::Csv,
                            Some("iceberg") => OutputFormat::Iceberg,
                            Some("parquet_and_iceberg") => OutputFormat::ParquetAndIceberg,
                            _ => OutputFormat::Parquet,
                        }
                    } else {
                        OutputFormat::Parquet
                    }
                });

                let target_file_path = match format {
                    OutputFormat::Iceberg => self
                        .resolve_model_target_dir(project_dir, stem, layer)
                        .with_context(|| {
                            format!(
                                "E_RBT_MODEL_TARGET: model '{stem}' (Iceberg) — \
                                 failed resolving layer target. \
                                 layer={layer:?}; project={}",
                                project_dir.display()
                            )
                        })?,
                    OutputFormat::Parquet
                    | OutputFormat::ParquetAndIceberg
                    | OutputFormat::ZeroCopyClone => self
                        .resolve_model_target_path(project_dir, stem, layer, "parquet")
                        .with_context(|| {
                            format!(
                                "E_RBT_MODEL_TARGET: model '{stem}' (parquet) — \
                                 failed resolving layer target. \
                                 layer={layer:?}; project={}",
                                project_dir.display()
                            )
                        })?,
                    OutputFormat::Jsonl => self
                        .resolve_model_target_path(project_dir, stem, layer, "jsonl")
                        .with_context(|| {
                            format!(
                                "E_RBT_MODEL_TARGET: model '{stem}' (jsonl) — \
                                 failed resolving layer target"
                            )
                        })?,
                    OutputFormat::Csv => self
                        .resolve_model_target_path(project_dir, stem, layer, "csv")
                        .with_context(|| {
                            format!(
                                "E_RBT_MODEL_TARGET: model '{stem}' (csv) — \
                                 failed resolving layer target"
                            )
                        })?,
                };

                dag.add_model_with_format(
                    stem,
                    &raw_sql,
                    Materialization::Table,
                    format,
                    Some(target_file_path.to_string_lossy().to_string()),
                    "",
                )?;
                model_count += 1;
            }
        }

        if model_count == 0 {
            let default_fmt = cli_format_override.unwrap_or(OutputFormat::Parquet);
            dag.add_model_with_format(
                "stg_users",
                "SELECT 1 AS id, 'Alice' AS name, 'admin' AS role",
                Materialization::Table,
                default_fmt,
                None,
                "",
            )?;
        }

        dag.build_graph()?;
        Ok(dag)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_layer_target_path_resolution() -> Result<()> {
        let config = RbtProjectConfig::default();
        let project_dir = Path::new("/tmp/test_project");

        let stg_path = config.resolve_model_target_path(
            project_dir,
            "stg_trades",
            ModelLayer::Staging,
            "parquet",
        )?;
        assert_eq!(
            stg_path,
            project_dir.join("lake/silver/stage/stg_trades.parquet")
        );

        let tf_path = config.resolve_model_target_path(
            project_dir,
            "tf_1m_bars",
            ModelLayer::Transform,
            "parquet",
        )?;
        assert_eq!(tf_path, project_dir.join("lake/gold/tf/tf_1m_bars.parquet"));

        let mart_path = config.resolve_model_target_path(
            project_dir,
            "fact_1d_bars",
            ModelLayer::Mart,
            "parquet",
        )?;
        assert_eq!(
            mart_path,
            project_dir.join("lake/gold/fact_1d_bars.parquet")
        );

        Ok(())
    }

    #[test]
    fn materialize_defaults_to_parquet_reread() {
        let cfg = MaterializeConfig::default();
        assert_eq!(cfg.ref_strategy, RefStrategy::Parquet);
        assert_eq!(cfg.mode, MaterializeMode::Stream);
        assert_eq!(cfg.memtable_max_rows, DEFAULT_MEMTABLE_MAX_ROWS);
        assert_eq!(cfg.max_row_group_rows, DEFAULT_MAX_ROW_GROUP_ROWS);
        assert_eq!(cfg.choose_ref_backend(0), RefBackend::LakeFile);
        assert_eq!(cfg.choose_ref_backend(1_000_000), RefBackend::LakeFile);
        assert_eq!(cfg.consolidate, ConsolidatePolicy::Auto);
    }

    #[test]
    fn consolidate_policy_parse_and_yaml() -> Result<()> {
        assert_eq!(ConsolidatePolicy::parse("never")?, ConsolidatePolicy::Never);
        assert_eq!(
            ConsolidatePolicy::parse("ALWAYS")?,
            ConsolidatePolicy::Always
        );
        assert_eq!(
            ConsolidatePolicy::parse("parts_only")?,
            ConsolidatePolicy::Never
        );
        assert!(ConsolidatePolicy::Auto.table_writes_monolith());
        assert!(!ConsolidatePolicy::Never.table_writes_monolith());
        assert!(ConsolidatePolicy::Always.parts_also_write_monolith());
        assert!(!ConsolidatePolicy::Auto.parts_also_write_monolith());

        let yml = r#"
name: t
version: "1"
models_dir: models
target_path: lake/gold
materialize:
  consolidate: never
"#;
        let cfg: RbtProjectConfig = serde_yaml::from_str(yml)?;
        assert_eq!(cfg.materialize.consolidate, ConsolidatePolicy::Never);
        Ok(())
    }

    #[test]
    fn materialize_mode_from_yaml() -> Result<()> {
        let yml = r#"
name: t
version: "1"
models_dir: models
target_path: lake/gold
materialize:
  mode: collect
  max_row_group_rows: 1000
"#;
        let cfg: RbtProjectConfig = serde_yaml::from_str(yml)?;
        assert_eq!(cfg.materialize.mode, MaterializeMode::Collect);
        assert_eq!(cfg.materialize.max_row_group_rows, 1000);
        Ok(())
    }

    #[test]
    fn materialize_memtable_respects_cutoff() {
        let cfg = MaterializeConfig {
            ref_strategy: RefStrategy::Memtable,
            memtable_max_rows: 50_000,
            ..Default::default()
        };
        assert_eq!(cfg.choose_ref_backend(49_999), RefBackend::MemTable);
        assert_eq!(cfg.choose_ref_backend(50_000), RefBackend::LakeFile);
        assert_eq!(cfg.choose_ref_backend(50_001), RefBackend::LakeFile);
    }

    #[test]
    fn parse_materialize_block_from_yaml() -> Result<()> {
        let yml = r#"
name: t
version: "1"
models_dir: models
target_path: lake/gold
materialize:
  ref_strategy: memtable
  memtable_max_rows: 10000
"#;
        let cfg: RbtProjectConfig = serde_yaml::from_str(yml)?;
        assert_eq!(cfg.materialize.ref_strategy, RefStrategy::Memtable);
        assert_eq!(cfg.materialize.memtable_max_rows, 10_000);
        assert_eq!(
            cfg.materialize.choose_ref_backend(9_999),
            RefBackend::MemTable
        );
        assert_eq!(
            cfg.materialize.choose_ref_backend(10_000),
            RefBackend::LakeFile
        );
        Ok(())
    }

    #[test]
    fn parse_project_without_materialize_uses_defaults() -> Result<()> {
        let yml = r#"
name: t
version: "1"
models_dir: models
target_path: lake/gold
"#;
        let cfg: RbtProjectConfig = serde_yaml::from_str(yml)?;
        assert_eq!(cfg.materialize, MaterializeConfig::default());
        Ok(())
    }

    #[test]
    fn parse_memtable_without_max_rows_defaults_cutoff() -> Result<()> {
        let yml = r#"
name: t
version: "1"
models_dir: models
target_path: lake/gold
materialize:
  ref_strategy: memtable
"#;
        let cfg: RbtProjectConfig = serde_yaml::from_str(yml)?;
        assert_eq!(cfg.materialize.ref_strategy, RefStrategy::Memtable);
        assert_eq!(cfg.materialize.memtable_max_rows, DEFAULT_MEMTABLE_MAX_ROWS);
        Ok(())
    }

    #[test]
    fn absolute_layer_target_not_nested_under_project() -> Result<()> {
        let yml = r#"
name: multi_root_demo
version: "1"
models_dir: models
target_path: /mnt/datalake/acme/nonprod/lake_us/lake/gold
layers:
  staging:
    path: models/staging
    target_path: /mnt/datalake/acme/nonprod/lake_us/lake/silver/stage
    default_format: parquet
"#;
        let cfg: RbtProjectConfig = serde_yaml::from_str(yml)?;
        let project = Path::new("/home/dev/rbt_projects/demo");
        let stg =
            cfg.resolve_model_target_path(project, "stg_events", ModelLayer::Staging, "parquet")?;
        assert_eq!(
            stg,
            PathBuf::from(
                "/mnt/datalake/acme/nonprod/lake_us/lake/silver/stage/stg_events.parquet"
            )
        );
        assert!(!stg.starts_with(project));
        Ok(())
    }

    #[test]
    fn multi_root_template_in_layer_target() -> Result<()> {
        let yml = r#"
name: multi_root_demo
version: "1"
models_dir: models
target_path: $nonprod_lake/gold
roots:
  nonprod_lake: /mnt/datalake/acme/nonprod/lake_us/lake
layers:
  staging:
    path: models/staging
    target_path: $nonprod_lake/silver/stage
    default_format: parquet
"#;
        let cfg: RbtProjectConfig = serde_yaml::from_str(yml)?;
        let project = Path::new("/home/dev/proj");
        let dir = cfg.resolve_layer_target_dir(project, ModelLayer::Staging)?;
        assert_eq!(
            dir,
            PathBuf::from("/mnt/datalake/acme/nonprod/lake_us/lake/silver/stage")
        );
        Ok(())
    }

    #[test]
    fn bad_root_in_layer_target_is_error() {
        let yml = r#"
name: t
version: "1"
models_dir: models
target_path: lake/gold
layers:
  staging:
    path: models/staging
    target_path: $missing_root/silver
    default_format: parquet
"#;
        let cfg: RbtProjectConfig = serde_yaml::from_str(yml).unwrap();
        let err = cfg
            .resolve_layer_target_dir(Path::new("/proj"), ModelLayer::Staging)
            .unwrap_err()
            .to_string();
        assert!(err.contains("E_RBT_ROOT_UNKNOWN") || err.contains("E_RBT_LAYER_PATH"));
    }

    #[test]
    fn scan_config_defaults_protobuf_cap() {
        let cfg = ScanConfig::default();
        assert_eq!(
            cfg.protobuf_max_payload_bytes,
            DEFAULT_PROTOBUF_MAX_PAYLOAD_BYTES
        );
        assert_eq!(DEFAULT_PROTOBUF_MAX_PAYLOAD_BYTES, 1024 * 1024 * 1024);
    }

    #[test]
    fn scan_config_override_from_yml() -> Result<()> {
        let yml = r#"
name: t
version: "1"
models_dir: models
target_path: lake/gold
scan:
  protobuf_max_payload_bytes: 4096
"#;
        let cfg: RbtProjectConfig = serde_yaml::from_str(yml)?;
        assert_eq!(cfg.scan.protobuf_max_payload_bytes, 4096);
        // omit scan: → default 1 GiB
        let yml2 = r#"
name: t
version: "1"
models_dir: models
target_path: lake/gold
"#;
        let cfg2: RbtProjectConfig = serde_yaml::from_str(yml2)?;
        assert_eq!(
            cfg2.scan.protobuf_max_payload_bytes,
            DEFAULT_PROTOBUF_MAX_PAYLOAD_BYTES
        );
        Ok(())
    }

    #[test]
    fn load_for_cli_requires_yml() {
        let dir = tempfile::tempdir().unwrap();
        let err = RbtProjectConfig::load_with_mode(dir.path(), ProjectLoadMode::RequireYml)
            .unwrap_err()
            .to_string();
        assert!(err.contains("E_RBT_PROJECT_MISSING"), "{err}");
        // library load still defaults
        let cfg = RbtProjectConfig::load(dir.path()).unwrap();
        assert_eq!(cfg.name, "rbt_project");
    }

    /// Workspace examples stay loadable / 0.3.7-shaped (roots + defaults).
    #[test]
    fn load_workspace_example_projects() -> Result<()> {
        let manifest = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        let repo = manifest.join("../..");
        for (rel, name, expect_root) in [
            ("examples/smoke_fixture", "smoke_fixture", "lake"),
            (
                "examples/full_e2e_rbt_example",
                "full_e2e_design_a_sql",
                "lake",
            ),
        ] {
            let dir = repo.join(rel);
            if !dir.join("rbt_project.yml").is_file() {
                // crates.io source package may omit large e2e bronze; skip if missing
                continue;
            }
            let cfg = RbtProjectConfig::load(&dir)?;
            assert_eq!(cfg.name, name, "example {rel}");
            assert_eq!(
                cfg.roots.get("lake").map(String::as_str),
                Some(expect_root),
                "example {rel} should declare roots.lake"
            );
            assert_eq!(cfg.materialize.ref_strategy, RefStrategy::Parquet);
            assert_eq!(
                cfg.scan.protobuf_max_payload_bytes,
                DEFAULT_PROTOBUF_MAX_PAYLOAD_BYTES
            );
            let silver = cfg.resolve_layer_target_dir(&dir, ModelLayer::Staging)?;
            let silver_s = silver.to_string_lossy();
            // smoke: lake/silver/…; full_e2e Design A: lake/sql_models_output/silver/…
            assert!(
                silver_s.contains("silver") || silver_s.contains("Silver"),
                "staging target for {rel}: {silver_s}"
            );
            // DAG builds when models_dir exists (smoke: models/; e2e: src/models/sql_models_approach)
            let models = dir.join(&cfg.models_dir);
            if models.is_dir() {
                let dag = cfg.build_dag(&dir, None)?;
                assert!(
                    dag.graph.node_count() >= 3,
                    "example {rel} expected ≥3 models, got {}",
                    dag.graph.node_count()
                );
            }
        }
        Ok(())
    }

    #[test]
    fn unknown_default_parts_layout_fails_load() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("rbt_project.yml"),
            "name: p\nversion: 1\nmodels_dir: models\ntarget_path: target\nmaterialize:\n  default_parts_layout: hvie\n",
        )
        .unwrap();
        let err = format!("{:#}", RbtProjectConfig::load(dir.path()).unwrap_err());
        assert!(err.contains("E_RBT_LAYOUT"), "{err}");
        assert!(err.contains("default_parts_layout"), "{err}");

        std::fs::write(
            dir.path().join("rbt_project.yml"),
            "name: p\nversion: 1\nmodels_dir: models\ntarget_path: target\nmaterialize:\n  default_parts_layout: hive\n",
        )
        .unwrap();
        let cfg = RbtProjectConfig::load(dir.path()).unwrap();
        assert_eq!(
            cfg.materialize.default_parts_layout.as_deref(),
            Some("hive")
        );
    }

    #[test]
    fn unknown_model_parts_layout_fails_dag_build() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("rbt_project.yml"),
            "name: p\nversion: 1\nmodels_dir: models\ntarget_path: target\n",
        )
        .unwrap();
        let models = dir.path().join("models/staging");
        std::fs::create_dir_all(&models).unwrap();
        let sql = |layout: &str| {
            format!(
                "---\nmaterialization: scoped_replace\nparts_layout: {layout}\n---\nSELECT 1 AS id\n"
            )
        };
        std::fs::write(models.join("stg_x.sql"), sql("hvie")).unwrap();
        let cfg = RbtProjectConfig::load(dir.path()).unwrap();
        let err = format!("{:#}", cfg.build_dag(dir.path(), None).unwrap_err());
        assert!(err.contains("E_RBT_LAYOUT"), "{err}");
        assert!(err.contains("stg_x"), "{err}");

        std::fs::write(models.join("stg_x.sql"), sql("hive")).unwrap();
        cfg.build_dag(dir.path(), None).unwrap();
    }
}
