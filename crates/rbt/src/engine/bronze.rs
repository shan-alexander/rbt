//! Frontmatter-driven bronze source registration.
//!
//! ## Architecture
//!
//! * **Path A (DataFusion listing / external tables)** — **preferred for Parquet bronze**
//!   (hive dirs or multi-file / `.parts/` tables). No spill; DF can push predicates.
//! * **Path B (scan → MemTable or spill→Parquet)** — when rbt must apply path globs,
//!   inject path-derived columns, or decode formats DF does not list well (Arrow IPC
//!   hive, log, protobuf, …). Arrow IPC multi-file defaults to **spill→Parquet** then
//!   Path A listing (bounded RAM).
//!
//! ### Recommended landing
//!
//! Land **Parquet** under a hive or parts directory (`source_format: parquet`). Omit
//! `inject_source_path` / path-only metadata if columns already live in the files so
//! registration stays on Path A.
//!
//! ### Register reuse
//!
//! For spill paths, `scan.reuse_register` (default true) reuses the spill Parquet when
//! the per-source bronze path fingerprint and scan settings match a sidecar — independent of DAG-level
//! `--skip-if-match` (which skips all materialize).
//!
//! [`BronzeTableProvider`] is intentionally thin: it delegates scan/schema to the
//! inner provider and carries bronze metadata for lineage / debugging.

use crate::core::dag::{ModelDag, ModelNode};
use crate::core::frontmatter::{SourceFormat, StagingFrontmatter};
use crate::core::run_scope::{OnMissing, RunScope};
use crate::scan::{LakeScanner, ScanRequest};
use anyhow::{bail, Context, Result};
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::catalog::TableProvider;
use datafusion::common::TableReference;
use datafusion::datasource::MemTable;
use datafusion::error::Result as DFResult;
use datafusion::execution::context::SessionContext;
use datafusion::execution::options::ArrowReadOptions;
use datafusion::logical_expr::{Expr, TableType};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::{CsvReadOptions, JsonReadOptions, ParquetReadOptions};
use std::any::Any;
use std::collections::{BTreeSet, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// Metadata retained on the bronze provider for debugging and future lineage.
#[derive(Debug, Clone)]
pub struct BronzeSourceMeta {
    pub model_name: String,
    pub source_schema: String,
    pub source_table: String,
    pub format: SourceFormat,
    pub scan_path: PathBuf,
    pub registration_mode: BronzeRegistrationMode,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BronzeRegistrationMode {
    /// Inner provider is a DataFusion listing / external table.
    DataFusionListing,
    /// Inner provider is a MemTable filled by `rbt::scan` (small / non-spill formats).
    ScanMemTable,
    /// Arrow IPC (etc.) spilled file-by-file to Parquet then listed — bounded peak RAM.
    ScanSpillParquet,
}

/// Thin `TableProvider` wrapper around a DataFusion listing table or MemTable.
#[derive(Debug)]
pub struct BronzeTableProvider {
    pub meta: BronzeSourceMeta,
    inner: Arc<dyn TableProvider>,
}

impl BronzeTableProvider {
    pub fn wrap(inner: Arc<dyn TableProvider>, meta: BronzeSourceMeta) -> Self {
        Self { meta, inner }
    }

    pub fn inner(&self) -> &Arc<dyn TableProvider> {
        &self.inner
    }
}

#[async_trait]
impl TableProvider for BronzeTableProvider {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn schema(&self) -> SchemaRef {
        self.inner.schema()
    }

    fn table_type(&self) -> TableType {
        self.inner.table_type()
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        self.inner.scan(state, projection, filters, limit).await
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DFResult<Vec<datafusion::logical_expr::TableProviderFilterPushDown>> {
        self.inner.supports_filters_pushdown(filters)
    }
}

/// Registers all bronze sources declared by model frontmatter into `ctx`.
///
/// Idempotent per `(schema, table)` within a single run (tracked by `registered`).
/// Uses `config.roots` and `config.scan` (no re-read of yml per model).
/// Optional [`RunScope`] expands `{var}` templates and partition binds (P5a).
pub async fn register_bronze_sources_for_dag(
    ctx: &SessionContext,
    dag: &ModelDag,
    project_dir: &Path,
    registered: &mut HashSet<(String, String)>,
    config: &crate::core::project::RbtProjectConfig,
) -> Result<usize> {
    register_bronze_sources_for_dag_scoped(ctx, dag, project_dir, registered, config, None, None)
        .await
}

/// Like [`register_bronze_sources_for_dag`] with an explicit run scope.
pub async fn register_bronze_sources_for_dag_scoped(
    ctx: &SessionContext,
    dag: &ModelDag,
    project_dir: &Path,
    registered: &mut HashSet<(String, String)>,
    config: &crate::core::project::RbtProjectConfig,
    scope: Option<&RunScope>,
    adapters: Option<&crate::scan::adapter::AdapterRegistry>,
) -> Result<usize> {
    let mut count = 0;
    for idx in dag.graph.node_indices() {
        let node = &dag.graph[idx];
        if let Some(n) = register_bronze_for_model_scoped(
            ctx,
            node,
            project_dir,
            registered,
            config,
            scope,
            adapters,
        )
        .await?
        {
            count += n;
        }
    }
    Ok(count)
}

/// Register bronze for a single model if it has a scan contract.
pub async fn register_bronze_for_model(
    ctx: &SessionContext,
    node: &ModelNode,
    project_dir: &Path,
    registered: &mut HashSet<(String, String)>,
    config: &crate::core::project::RbtProjectConfig,
) -> Result<Option<usize>> {
    register_bronze_for_model_scoped(ctx, node, project_dir, registered, config, None, None).await
}

/// Register bronze with optional run scope (partition binds + var templates + on_missing).
pub async fn register_bronze_for_model_scoped(
    ctx: &SessionContext,
    node: &ModelNode,
    project_dir: &Path,
    registered: &mut HashSet<(String, String)>,
    config: &crate::core::project::RbtProjectConfig,
    scope: Option<&RunScope>,
    adapters: Option<&crate::scan::adapter::AdapterRegistry>,
) -> Result<Option<usize>> {
    let Some(fm_raw) = node.frontmatter.as_ref() else {
        return Ok(None);
    };
    if !fm_raw.has_scan_contract() {
        return Ok(None);
    }

    let default_scope = RunScope::default();
    let scope = scope.unwrap_or(&default_scope);
    let fm_owned = crate::core::receipt::try_apply_scope_to_frontmatter(fm_raw, scope)
        .with_context(|| format!("E_RBT_VAR: apply run scope to bronze model '{}'", node.name))?;
    let fm = &fm_owned;

    let (schema_name, table_name) = ModelDag::bronze_source_ident(node).with_context(|| {
        format!(
            "model '{}': frontmatter has scan_path but no source identity \
             (add source() in SQL or source_name/source_table in frontmatter)",
            node.name
        )
    })?;

    let key = (schema_name.clone(), table_name.clone());
    if registered.contains(&key) {
        tracing::debug!(
            "Bronze source {}.{} already registered; skipping model '{}'",
            schema_name,
            table_name,
            node.name
        );
        return Ok(None);
    }

    ensure_schema(ctx, &schema_name).await?;

    let format = fm
        .resolve_format()
        .with_context(|| format!("model '{}': cannot resolve source_format", node.name))?;

    let raw_scan = fm.scan_path.as_deref().unwrap();
    let resolved = crate::core::paths::resolve_project_path(project_dir, raw_scan, &config.roots)
        .with_context(|| {
        format!(
            "E_RBT_BRONZE_PATH: model '{}': cannot resolve scan_path '{}'. \
                     Check absolute paths and `roots:` templates in rbt_project.yml.",
            node.name, raw_scan
        )
    })?;
    let on_missing = fm.on_missing_policy();
    if !resolved.exists() && !crate::core::frontmatter::is_remote_uri(raw_scan) {
        if on_missing == OnMissing::Empty {
            let provider = empty_memtable(fm, scope).with_context(|| {
                format!(
                    "model '{}': on_missing empty frame failed (scan_path missing)",
                    node.name
                )
            })?;
            return finish_register(
                ctx,
                registered,
                key,
                schema_name,
                table_name,
                node,
                format,
                resolved,
                provider,
                BronzeRegistrationMode::ScanMemTable,
            )
            .await;
        }
        bail!(
            "E_RBT_BRONZE_SCAN_PATH_NOT_FOUND: model '{}': bronze scan_path does not exist: {} \
             (resolved {}). Hint: verify the lake path and `$root` expansion, \
             or set on_missing: empty for optional artifact families.",
            node.name,
            raw_scan,
            resolved.display()
        );
    }

    let path_str = resolved.to_string_lossy().to_string();

    // P6: multi-part parquet directories (manifest-aware).
    let parts_mode = fm.wants_parts_source()
        || crate::scan::parts::is_parts_directory(&resolved)
        || matches!(format, SourceFormat::Parquet)
            && resolved.is_dir()
            && crate::scan::parts::manifest_path(&resolved).is_file();

    if parts_mode {
        // A parts directory with no part yet holds no file of the declared format, which
        // on_missing: empty covers like an absent path.
        if on_missing == OnMissing::Empty && crate::scan::parts::has_no_parts(&resolved)? {
            let provider = empty_memtable(fm, scope).with_context(|| {
                format!(
                    "model '{}': on_missing empty frame failed (no parts under {})",
                    node.name,
                    resolved.display()
                )
            })?;
            return finish_register(
                ctx,
                registered,
                key,
                schema_name,
                table_name,
                node,
                SourceFormat::Parquet,
                resolved,
                provider,
                BronzeRegistrationMode::ScanMemTable,
            )
            .await;
        }
        let provider = register_parts_parquet(ctx, &resolved)
            .await
            .with_context(|| {
                format!(
                    "model '{}': parts parquet registration failed for {}",
                    node.name,
                    resolved.display()
                )
            })?;
        return finish_register(
            ctx,
            registered,
            key,
            schema_name,
            table_name,
            node,
            SourceFormat::Parquet,
            resolved,
            provider,
            BronzeRegistrationMode::DataFusionListing,
        )
        .await;
    }

    let use_scan = should_use_scan_path(fm, format);

    let (inner, mode) = if use_scan {
        if should_spill_to_parquet(format, config) {
            match scan_spill_to_listing(
                ctx,
                project_dir,
                fm,
                format,
                config,
                &schema_name,
                &table_name,
                adapters,
            )
            .await
            {
                Ok(provider) => (provider, BronzeRegistrationMode::ScanSpillParquet),
                Err(e) if on_missing == OnMissing::Empty && is_empty_or_missing_err(&e) => (
                    empty_memtable(fm, scope)?,
                    BronzeRegistrationMode::ScanMemTable,
                ),
                Err(e) => {
                    return Err(e).with_context(|| {
                        format!(
                            "model '{}': bronze spill→parquet failed (format={})",
                            node.name, format
                        )
                    })
                }
            }
        } else {
            match scan_to_memtable(project_dir, fm, format, config, adapters).await {
                Ok(provider) => (provider, BronzeRegistrationMode::ScanMemTable),
                Err(e) if on_missing == OnMissing::Empty && is_empty_or_missing_err(&e) => (
                    empty_memtable(fm, scope)?,
                    BronzeRegistrationMode::ScanMemTable,
                ),
                Err(e) => {
                    return Err(e)
                        .with_context(|| format!("model '{}': bronze scan failed", node.name))
                }
            }
        }
    } else {
        let extension = if crate::core::paths::is_remote_uri(&path_str) {
            remote_listing_extension(ctx, &path_str, format).await
        } else {
            local_listing_extension(&resolved, format)
        };
        let listed = match extension {
            Ok(ext) => listing_table_provider(ctx, &path_str, format, ext.as_deref()).await,
            Err(e) => Err(e),
        };
        match listed {
            Ok(provider) => (provider, BronzeRegistrationMode::DataFusionListing),
            Err(e) if on_missing == OnMissing::Empty && is_empty_or_missing_err(&e) => (
                empty_memtable(fm, scope)?,
                BronzeRegistrationMode::ScanMemTable,
            ),
            Err(e) => {
                return Err(e).with_context(|| {
                    format!(
                        "model '{}': DataFusion listing registration failed for {}",
                        node.name, path_str
                    )
                })
            }
        }
    };

    finish_register(
        ctx,
        registered,
        key,
        schema_name,
        table_name,
        node,
        format,
        resolved,
        inner,
        mode,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn finish_register(
    ctx: &SessionContext,
    registered: &mut HashSet<(String, String)>,
    key: (String, String),
    schema_name: String,
    table_name: String,
    node: &ModelNode,
    format: SourceFormat,
    resolved: PathBuf,
    inner: Arc<dyn TableProvider>,
    mode: BronzeRegistrationMode,
) -> Result<Option<usize>> {
    let meta = BronzeSourceMeta {
        model_name: node.name.clone(),
        source_schema: schema_name.clone(),
        source_table: table_name.clone(),
        format,
        scan_path: resolved,
        registration_mode: mode,
    };

    let bronze = Arc::new(BronzeTableProvider::wrap(inner, meta));
    let table_ref = TableReference::partial(schema_name.clone(), table_name.clone());

    // Replace if present (re-runs / tests)
    let _ = ctx.deregister_table(table_ref.clone());
    ctx.register_table(table_ref, bronze)
        .map_err(|e| anyhow::anyhow!("register {}.{}: {}", schema_name, table_name, e))?;

    registered.insert(key);
    tracing::info!(
        "Registered bronze source {}.{} from model '{}' ({:?}, format={})",
        schema_name,
        table_name,
        node.name,
        mode,
        format
    );
    Ok(Some(1))
}

fn is_empty_or_missing_err(e: &anyhow::Error) -> bool {
    let s = format!("{e:#}");
    s.contains("E_RBT_BRONZE_SCAN_EMPTY")
        || s.contains("E_RBT_BRONZE_SCAN_PATH_NOT_FOUND")
        || s.contains("bronze scan produced zero batches")
}

/// Zero-row MemTable with declared schema (RBT-A6 `empty_batch_for_frontmatter`).
fn empty_memtable(fm: &StagingFrontmatter, scope: &RunScope) -> Result<Arc<dyn TableProvider>> {
    let batch = crate::core::schema_emit::empty_batch_for_frontmatter(fm)?;
    let schema = batch.schema();
    let _ = scope; // reserved: future constant partition columns on empty frames
    let mem = MemTable::try_new(schema, vec![vec![batch]])
        .map_err(|e| anyhow::anyhow!("MemTable empty: {e}"))?;
    Ok(Arc::new(mem))
}

fn should_use_scan_path(fm: &StagingFrontmatter, format: SourceFormat) -> bool {
    if fm.force_scan.unwrap_or(false) {
        return true;
    }

    // --- Recommended Parquet bronze: stay on DataFusion listing (no spill/MemTable) ---
    // When landings already include partition keys as columns (or need no path inject),
    // a directory / .parts registration is the fast path.
    if matches!(format, SourceFormat::Parquet) && parquet_prefers_listing(fm) {
        return false;
    }

    // Hive partition injection / filters / source path / path_glob require the scan path
    // (DataFusion listing does not inject path-derived columns or apply rbt globs).
    if fm
        .partition_by
        .as_ref()
        .map(|p| !p.is_empty())
        .unwrap_or(false)
        || fm
            .require_partitions
            .as_ref()
            .map(|p| !p.is_empty())
            .unwrap_or(false)
        || fm
            .require_partitions_in
            .as_ref()
            .map(|p| !p.is_empty())
            .unwrap_or(false)
        || fm
            .path_glob
            .as_ref()
            .map(|p| !p.is_empty())
            .unwrap_or(false)
        || fm.inject_source_path.unwrap_or(false)
        || fm.inject_ingest_seq.unwrap_or(false)
        || fm.inject_source_mtime.unwrap_or(false)
        || fm
            .adapter
            .as_ref()
            .map(|s| !s.trim().is_empty())
            .unwrap_or(false)
    {
        return true;
    }
    // jshift selective extract
    if matches!(format, SourceFormat::Jsonl | SourceFormat::Json)
        && fm.paths.as_ref().map(|p| !p.is_empty()).unwrap_or(false)
    {
        return true;
    }
    // Nested hive dirs, stream IPC, opaque/binary, and whole-file text need scan path.
    matches!(
        format,
        SourceFormat::Log
            | SourceFormat::Txt
            | SourceFormat::Toml
            | SourceFormat::ArrowIpc
            | SourceFormat::ArrowIpcStream
            | SourceFormat::Protobuf
            | SourceFormat::Html
            | SourceFormat::Xml
            | SourceFormat::Robots
    )
}

/// True when Parquet bronze can use Path A listing (fast, no spill).
///
/// Requires no path-derived injects / custom adapters. Optional globs that only mean
/// "all parquet" are treated as listing-friendly. Partition keys should live **in the
/// files** (or hive dirs read by DF); `partition_by` alone does not force scan for Parquet
/// when injects are off.
fn parquet_prefers_listing(fm: &StagingFrontmatter) -> bool {
    if fm.inject_source_path.unwrap_or(false)
        || fm.inject_ingest_seq.unwrap_or(false)
        || fm.inject_source_mtime.unwrap_or(false)
        || fm
            .adapter
            .as_ref()
            .map(|s| !s.trim().is_empty())
            .unwrap_or(false)
    {
        return false;
    }
    // require_partitions* still force scan so we prune hive before open (listing root
    // would scan all symbols). Hosts that want pure listing omit require_* and filter in SQL.
    if fm
        .require_partitions
        .as_ref()
        .map(|p| !p.is_empty())
        .unwrap_or(false)
        || fm
            .require_partitions_in
            .as_ref()
            .map(|p| !p.is_empty())
            .unwrap_or(false)
    {
        return false;
    }
    match fm.path_glob.as_ref() {
        None => true,
        Some(g) if g.is_empty() => true,
        Some(g) => g.iter().all(|p| {
            let p = p.trim();
            p == "*.parquet"
                || p == "**/*.parquet"
                || p == "part-*.parquet"
                || p == "**/part-*.parquet"
                || p == "*.parts"
        }),
    }
}

async fn ensure_schema(ctx: &SessionContext, schema_name: &str) -> Result<()> {
    // DataFusion accepts CREATE SCHEMA via SQL
    let sql = format!(
        "CREATE SCHEMA IF NOT EXISTS \"{}\"",
        schema_name.replace('"', "")
    );
    ctx.sql(&sql)
        .await
        .with_context(|| format!("CREATE SCHEMA {}", schema_name))?
        .collect()
        .await
        .with_context(|| format!("CREATE SCHEMA {} collect", schema_name))?;
    Ok(())
}

/// Register a multi-file parquet parts directory as one table provider.
async fn register_parts_parquet(
    ctx: &SessionContext,
    parts_dir: &Path,
) -> Result<Arc<dyn TableProvider>> {
    let files = crate::scan::parts::list_part_files(parts_dir)?;
    tracing::info!(
        "Parts source: {} file(s) under {} (manifest_rows={:?})",
        files.len(),
        parts_dir.display(),
        crate::scan::parts::manifest_total_rows(parts_dir)
    );
    // DataFusion lists directories recursively; registering the directory is enough when
    // only part-*.parquet files live there. Prefer directory registration for pushdown.
    let path_str = parts_dir.to_string_lossy().to_string();
    listing_table_provider(ctx, &path_str, SourceFormat::Parquet, None)
        .await
        .with_context(|| {
            format!(
                "E_RBT_PARTS: register_parquet on parts dir {} ({} files)",
                parts_dir.display(),
                files.len()
            )
        })
}

fn listing_extensions(format: SourceFormat) -> &'static [&'static str] {
    crate::scan::adapter::builtin_adapters()
        .iter()
        .find(|a| a.format() == format)
        .map(|a| a.extensions())
        .unwrap_or_default()
}

fn known_listing_extension(file: &Path, known: &[&str]) -> Option<String> {
    let ext = file.extension()?.to_str()?;
    known
        .iter()
        .any(|k| k.eq_ignore_ascii_case(ext))
        .then(|| format!(".{ext}"))
}

fn single_file_listing_extension(
    file: &Path,
    display: &Path,
    format: SourceFormat,
    is_file: bool,
    is_zero: impl FnOnce() -> Result<bool>,
) -> Result<Option<String>> {
    let ext = known_listing_extension(file, listing_extensions(format));
    // A zero-byte file has no header and no rows. DataFusion lists it as a table
    // with no columns, and the run succeeds with an empty, schemaless output.
    if is_file && ext.is_some() && is_zero()? {
        bail!(
            "E_RBT_BRONZE_SCAN_EMPTY: {} file {} is zero bytes, so it has no schema and no \
             rows. Hint: check that the file was written completely, or set \
             on_missing: empty for optional artifact families.",
            format,
            display.display()
        );
    }
    Ok(ext)
}

/// Shared checks for one directory, on the local filesystem or in an object store.
/// Files are consumed one at a time.
struct DirectoryListing<'a> {
    path: &'a Path,
    format: SourceFormat,
    known: &'static [&'static str],
    extensions: BTreeSet<String>,
    nested: Option<String>,
    matched: usize,
    zero_byte: usize,
    remote: bool,
}

impl<'a> DirectoryListing<'a> {
    fn new(path: &'a Path, format: SourceFormat, remote: bool) -> Self {
        Self {
            path,
            format,
            known: listing_extensions(format),
            extensions: BTreeSet::new(),
            nested: None,
            matched: 0,
            zero_byte: 0,
            remote,
        }
    }

    /// `file` is the full local path, or the path relative to the scan URI for an object store.
    fn record<'d>(
        &mut self,
        file: &Path,
        dirs: impl Iterator<Item = std::borrow::Cow<'d, str>>,
        is_zero: impl FnOnce() -> Result<bool>,
    ) -> Result<()> {
        let Some(ext) = known_listing_extension(file, self.known) else {
            return Ok(());
        };
        let mut non_hive = false;
        for dir in dirs {
            if dir.contains('=') {
                continue;
            }
            // Bookkeeping such as _delta_log/ or .ipynb_checkpoints/ is not bronze.
            if dir.starts_with(['_', '.']) {
                return Ok(());
            }
            non_hive = true;
        }
        if non_hive && self.nested.is_none() {
            self.nested = Some(if self.remote {
                let base = self.path.to_string_lossy();
                format!("{}/{}", base.trim_end_matches('/'), file.display())
            } else {
                file.display().to_string()
            });
        }
        self.extensions.insert(ext);
        self.matched += 1;
        if is_zero()? {
            self.zero_byte += 1;
        }
        Ok(())
    }

    fn finish(mut self) -> Result<Option<String>> {
        let path = self.path;
        let format = self.format;
        if let Some(file) = &self.nested {
            // The scanner reads only local files, so do not suggest it for an object store.
            let hint = if self.remote {
                "Hint: point scan_path at the directory that holds the files."
            } else {
                "Hint: point scan_path at the directory that holds the files, or set \
                 force_scan: true to read them all."
            };
            bail!(
                "E_RBT_BRONZE_PARTIAL_LISTING: {} is in a subdirectory of scan_path {} that is not \
                 named key=value, and a listing skips it. {}",
                file,
                path.display(),
                hint
            );
        }
        if self.extensions.len() > 1 {
            let hint = if self.remote {
                "Hint: keep one extension per directory, or point scan_path at a single file."
            } else {
                "Hint: set path_glob to select one kind, or force_scan: true to read them all."
            };
            bail!(
                "E_RBT_BRONZE_PARTIAL_LISTING: {} holds {} files with different extensions ({}), \
                 and one listing can read only one of them. {}",
                path.display(),
                format,
                self.extensions.into_iter().collect::<Vec<_>>().join(", "),
                hint
            );
        }
        if self.extensions.is_empty() {
            bail!(
                "E_RBT_BRONZE_SCAN_EMPTY: no {} files (.{}) under {}. Hint: check scan_path and \
                 source_format, or set on_missing: empty for optional artifact families.",
                format,
                self.known.join(", ."),
                path.display()
            );
        }
        if self.matched == self.zero_byte {
            bail!(
                "E_RBT_BRONZE_SCAN_EMPTY: every {} file under {} is zero bytes ({} file(s)), so \
                 they have no schema and no rows. Hint: check that the files were written \
                 completely, or set on_missing: empty for optional artifact families.",
                format,
                path.display(),
                self.matched
            );
        }
        Ok(self.extensions.pop_first())
    }
}

/// File extension (with the dot) that a DataFusion listing of a local `path` has to use.
///
/// A listing reads one case-sensitive extension and skips every other file without a word,
/// as well as files in subdirectories not named `key=value`. The scan path skips neither, so
/// fail when the listing would read only some of the files, or none. Also fail when every
/// matching file is zero bytes: such files list as a table with no columns.
///
/// `None` means DataFusion's own default, for a single file with an extension that no adapter
/// claims.
fn local_listing_extension(path: &Path, format: SourceFormat) -> Result<Option<String>> {
    if !path.is_dir() {
        return single_file_listing_extension(path, path, format, path.is_file(), || {
            is_zero_byte(path)
        });
    }

    let mut files = Vec::new();
    crate::scan::collect_files(path, &mut files)
        .with_context(|| format!("E_RBT_BRONZE_IO: list {}", path.display()))?;

    let mut listing = DirectoryListing::new(path, format, false);
    for file in &files {
        let dirs = file
            .parent()
            .and_then(|d| d.strip_prefix(path).ok())
            .into_iter()
            .flat_map(Path::components)
            .map(|c| c.as_os_str().to_string_lossy());
        listing.record(file, dirs, || is_zero_byte(file))?;
    }
    listing.finish()
}

/// The same checks as local listings, using the object store that DataFusion itself reads
/// the URI from. A store that is missing or cannot be listed is an error.
async fn remote_listing_extension(
    ctx: &SessionContext,
    scan_path: &str,
    format: SourceFormat,
) -> Result<Option<String>> {
    use datafusion::datasource::listing::ListingTableUrl;
    use datafusion::object_store::{Error as ObjectStoreError, ObjectStoreExt};
    use futures::TryStreamExt;

    let path = Path::new(scan_path);
    let url = ListingTableUrl::parse(scan_path)
        .with_context(|| format!("E_RBT_BRONZE_PATH: invalid bronze scan_path {scan_path}"))?;
    let store = ctx
        .runtime_env()
        .object_store(url.object_store())
        .with_context(|| {
            format!(
                "E_RBT_BRONZE_IO: cannot access bronze scan_path {scan_path}. \
                 Hint: register an object store for this URI in the DataFusion session."
            )
        })?;

    // As in DataFusion, a URI without a trailing slash names one object if it exists;
    // otherwise it may name a directory.
    if !url.is_collection() {
        match store.head(url.prefix()).await {
            Ok(meta) => {
                return single_file_listing_extension(
                    Path::new(meta.location.as_ref()),
                    path,
                    format,
                    true,
                    || Ok(meta.size == 0),
                );
            }
            Err(ObjectStoreError::NotFound { .. }) => {}
            Err(e) => {
                return Err(anyhow::Error::new(e)).with_context(|| {
                    format!("E_RBT_BRONZE_IO: stat bronze scan_path {scan_path}")
                });
            }
        }
    }

    let mut listing = DirectoryListing::new(path, format, true);
    let mut stream = store.list(Some(url.prefix()));
    let mut objects = 0usize;
    while let Some(meta) = stream
        .try_next()
        .await
        .with_context(|| format!("E_RBT_BRONZE_IO: list {scan_path}"))?
    {
        objects += 1;
        let prefix = url.prefix().as_ref();
        let location = meta.location.as_ref();
        let relative = if prefix.is_empty() {
            location
        } else if let Some(relative) = location
            .strip_prefix(prefix)
            .and_then(|rest| rest.strip_prefix('/'))
        {
            relative
        } else if location == prefix {
            // The object itself, returned when listing a prefix with the same name.
            if meta.size == 0 {
                continue;
            }
            bail!(
                "E_RBT_BRONZE_PARTIAL_LISTING: {scan_path} lists an object with the same name as \
                 the directory prefix. Hint: point scan_path at the object without a trailing \
                 slash, or move the object out of the prefix."
            );
        } else {
            bail!(
                "E_RBT_BRONZE_IO: list {scan_path} returned an object outside the prefix: \
                 {location}"
            );
        };
        let dirs = relative
            .rsplit_once('/')
            .into_iter()
            .flat_map(|(dirs, _)| dirs.split('/'))
            .map(std::borrow::Cow::Borrowed);
        listing.record(Path::new(relative), dirs, || Ok(meta.size == 0))?;
    }

    if objects == 0 && !url.is_collection() {
        bail!(
            "E_RBT_BRONZE_SCAN_PATH_NOT_FOUND: bronze scan_path does not exist: {scan_path}. \
             Hint: verify the lake path, or set on_missing: empty for optional artifact families."
        );
    }
    listing.finish()
}

/// True when `path` is a regular file of length 0.
fn is_zero_byte(path: &Path) -> Result<bool> {
    let meta = std::fs::metadata(path)
        .with_context(|| format!("E_RBT_BRONZE_IO: stat {}", path.display()))?;
    Ok(meta.is_file() && meta.len() == 0)
}

/// Path A: materialize a DF listing provider, then return it for wrapping.
///
/// `extension` (with the dot) is the one to list; `None` takes the format's default.
async fn listing_table_provider(
    ctx: &SessionContext,
    path: &str,
    format: SourceFormat,
    extension: Option<&str>,
) -> Result<Arc<dyn TableProvider>> {
    // Register under a private temp name, extract provider, deregister.
    let tmp = format!(
        "__rbt_bronze_tmp_{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    );

    match format {
        SourceFormat::Parquet => {
            let mut opts = ParquetReadOptions::default();
            if let Some(ext) = extension {
                opts.file_extension = ext;
            }
            ctx.register_parquet(&tmp, path, opts).await?;
        }
        SourceFormat::Csv => {
            let mut opts = CsvReadOptions::default();
            if let Some(ext) = extension {
                opts = opts.file_extension(ext);
                if ext.eq_ignore_ascii_case(".tsv") {
                    opts = opts.delimiter(b'\t');
                }
            }
            ctx.register_csv(&tmp, path, opts).await?;
        }
        SourceFormat::Jsonl => {
            let opts = JsonReadOptions::default()
                .file_extension(extension.unwrap_or(".jsonl"))
                .newline_delimited(true);
            // DF register_type_check requires path to end with extension; if directory, ok
            if let Err(e) = ctx.register_json(&tmp, path, opts).await {
                // The extension is right when it came from the files, so the files are bad.
                // Listing another extension would find none and give an empty table.
                if extension.is_some() {
                    return Err(e.into());
                }
                // Fallback: .json extension / generic
                tracing::debug!("jsonl register with .jsonl failed ({e}); retrying default");
                ctx.register_json(&tmp, path, JsonReadOptions::default())
                    .await?;
            }
        }
        SourceFormat::Json => {
            super::json_listing::validate_json_listing(ctx, path, extension).await?;
            let mut opts = JsonReadOptions::default().newline_delimited(false);
            if let Some(ext) = extension {
                opts = opts.file_extension(ext);
            }
            ctx.register_json(&tmp, path, opts).await?;
        }
        SourceFormat::ArrowIpc => {
            ctx.register_arrow(&tmp, path, ArrowReadOptions::default())
                .await?;
        }
        other => bail!("listing_table_provider does not support format {}", other),
    }

    let provider = ctx
        .table_provider(TableReference::bare(tmp.as_str()))
        .await
        .with_context(|| format!("lookup temp bronze table {}", tmp))?;
    let _ = ctx.deregister_table(TableReference::bare(tmp.as_str()))?;
    Ok(provider)
}

fn should_spill_to_parquet(
    format: SourceFormat,
    config: &crate::core::project::RbtProjectConfig,
) -> bool {
    config.scan.spill_arrow_ipc
        && matches!(
            format,
            SourceFormat::ArrowIpc | SourceFormat::ArrowIpcStream
        )
}

fn attach_host_registry(
    req: &mut ScanRequest,
    adapters: Option<&crate::scan::adapter::AdapterRegistry>,
) {
    if let Some(reg) = adapters {
        req.host_registry = Some(reg.clone());
    }
}

async fn scan_to_memtable(
    project_dir: &Path,
    fm: &StagingFrontmatter,
    format: SourceFormat,
    config: &crate::core::project::RbtProjectConfig,
    adapters: Option<&crate::scan::adapter::AdapterRegistry>,
) -> Result<Arc<dyn TableProvider>> {
    let mut req = ScanRequest::from_frontmatter_with_config(
        project_dir,
        fm,
        config.roots.clone(),
        &config.scan,
    )?;
    attach_host_registry(&mut req, adapters);
    req.format = format;
    let scanner = LakeScanner::from_request(&req);
    let batches = scanner.scan(&req).await?;
    if batches.is_empty() {
        if req.allow_empty {
            let schema = fm.empty_frame_schema().unwrap_or_else(|_| {
                Arc::new(arrow::datatypes::Schema::new(vec![
                    arrow::datatypes::Field::new("_empty", arrow::datatypes::DataType::Utf8, true),
                ]))
            });
            let batch = RecordBatch::new_empty(schema.clone());
            let mem = MemTable::try_new(schema, vec![vec![batch]])
                .map_err(|e| anyhow::anyhow!("MemTable::try_new empty: {e}"))?;
            return Ok(Arc::new(mem));
        }
        bail!(
            "E_RBT_BRONZE_SCAN_EMPTY: bronze scan produced zero batches for {}",
            req.resolved_path()?.display()
        );
    }
    let schema = batches[0].schema();
    // MemTable expects Vec<Vec<RecordBatch>> partitions
    let mem = MemTable::try_new(schema, vec![batches])
        .map_err(|e| anyhow::anyhow!("MemTable::try_new: {}", e))?;
    Ok(Arc::new(mem))
}

/// Stream Arrow IPC (etc.) file-by-file into a project spill Parquet, then DF-list it.
///
/// When `scan.reuse_register` is true and a prior spill sidecar matches the current
/// per-source path fingerprint and scan options, re-registers the existing spill without
/// re-decoding.
#[allow(clippy::too_many_arguments)]
async fn scan_spill_to_listing(
    ctx: &SessionContext,
    project_dir: &Path,
    fm: &StagingFrontmatter,
    format: SourceFormat,
    config: &crate::core::project::RbtProjectConfig,
    schema_name: &str,
    table_name: &str,
    adapters: Option<&crate::scan::adapter::AdapterRegistry>,
) -> Result<Arc<dyn TableProvider>> {
    let mut req = ScanRequest::from_frontmatter_with_config(
        project_dir,
        fm,
        config.roots.clone(),
        &config.scan,
    )?;
    attach_host_registry(&mut req, adapters);
    req.format = format;
    let scanner = LakeScanner::from_request(&req);

    let spill_root = crate::core::paths::resolve_project_path(
        project_dir,
        &config.scan.spill_dir,
        &config.roots,
    )
    .with_context(|| {
        format!(
            "E_RBT_BRONZE_SPILL: resolve spill_dir '{}'",
            config.scan.spill_dir
        )
    })?;
    std::fs::create_dir_all(&spill_root)
        .with_context(|| format!("E_RBT_BRONZE_SPILL: mkdir {}", spill_root.display()))?;
    let safe = format!(
        "{}__{}.parquet",
        schema_name.replace('/', "_"),
        table_name.replace('/', "_")
    );
    let spill_path = spill_root.join(safe);
    let sidecar_path = spill_register_sidecar_path(&spill_path);
    let source_fp = source_path_fingerprint(&scanner, &req)?;
    let scan_options = spill_scan_options(&scanner, &req)?;

    if config.scan.reuse_register
        && spill_path.is_file()
        && sidecar_matches(&sidecar_path, &source_fp, &scan_options)
    {
        tracing::info!(
            "Bronze {}.{} register reuse (spill cache hit) → {} fp={}",
            schema_name,
            table_name,
            spill_path.display(),
            source_fp
        );
        return listing_table_provider(
            ctx,
            spill_path.to_str().unwrap_or_default(),
            SourceFormat::Parquet,
            None,
        )
        .await;
    }

    let opts = crate::materializer::MaterializeWriteOptions::from_config(&config.materialize, true);
    let stats = scanner
        .scan_spill_to_parquet(&req, &spill_path, &opts)
        .with_context(|| format!("E_RBT_BRONZE_SPILL: spill to {}", spill_path.display()))?;
    tracing::info!(
        "Bronze {}.{} spilled {} rows ({} batches) → {}",
        schema_name,
        table_name,
        stats.rows,
        stats.batches,
        spill_path.display()
    );
    write_spill_register_sidecar(
        &sidecar_path,
        &source_fp,
        &scan_options,
        stats.rows,
        stats.batches,
    )?;

    listing_table_provider(
        ctx,
        spill_path.to_str().unwrap_or_default(),
        SourceFormat::Parquet,
        None,
    )
    .await
}

fn spill_register_sidecar_path(spill_path: &Path) -> PathBuf {
    let mut s = spill_path.as_os_str().to_os_string();
    s.push(".rbt_register.json");
    PathBuf::from(s)
}

fn source_path_fingerprint(scanner: &LakeScanner, req: &ScanRequest) -> Result<String> {
    use crate::core::run_scope::fnv1a64;
    use std::fs;
    let (root, files) = scanner.list_files(req)?;
    let mut lines: Vec<String> = Vec::with_capacity(files.len() + 2);
    lines.push(format!("format={}", req.format.as_str()));
    lines.push(format!("root={}", root.display()));
    for f in files {
        let rel = f
            .strip_prefix(&root)
            .map(|p| p.display().to_string())
            .unwrap_or_else(|_| f.display().to_string());
        let meta = fs::metadata(&f).ok();
        let size = meta.as_ref().map(|m| m.len()).unwrap_or(0);
        let mtime = meta
            .as_ref()
            .and_then(|m| m.modified().ok())
            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
            .map(|d| d.as_secs())
            .unwrap_or(0);
        lines.push(format!("{rel}\t{size}\t{mtime}"));
    }
    lines.sort();
    let joined = lines.join("\n");
    let h = fnv1a64(joined.as_bytes());
    Ok(format!("path_stat:fnv1a64:{h:016x}"))
}

#[cfg(test)]
#[path = "bronze/tests/spill_cache_tests.rs"]
mod spill_cache_tests;

/// Scan settings that change the contents of a spill without necessarily changing the
/// selected source files. Those files, after partition and glob filters, are covered by
/// [`source_path_fingerprint`]. The settings are stored as JSON so they compare exactly.
fn spill_scan_options(scanner: &LakeScanner, req: &ScanRequest) -> Result<serde_json::Value> {
    #[derive(serde::Serialize)]
    struct SpillScanOptions<'a> {
        paths: &'a [String],
        toml_rows_key: Option<&'a str>,
        partition_by: &'a [String],
        inject_source_path: bool,
        inject_ingest_seq: bool,
        inject_source_mtime: bool,
        file_order: &'static str,
        custom_adapter: Option<&'a str>,
        protobuf_max_payload_bytes: Option<u64>,
    }

    // Destructure every field so a new scan setting has to be considered here.
    let ScanRequest {
        project_dir: _,
        scan_path: _,
        format,
        paths,
        toml_rows_key,
        partition_by,
        require_partitions: _,
        require_partitions_in: _,
        path_glob: _,
        inject_source_path,
        inject_ingest_seq,
        inject_source_mtime,
        file_order,
        custom_adapter,
        host_registry: _,
        roots: _,
        protobuf_max_payload_bytes,
        allow_empty: _,
    } = req;

    let paths = if paths.is_empty() {
        &scanner.paths
    } else {
        paths
    };
    Ok(serde_json::to_value(SpillScanOptions {
        paths,
        toml_rows_key: toml_rows_key.as_deref(),
        partition_by,
        inject_source_path: *inject_source_path,
        inject_ingest_seq: *inject_ingest_seq,
        inject_source_mtime: *inject_source_mtime,
        file_order: file_order.as_str(),
        custom_adapter: custom_adapter.as_deref(),
        protobuf_max_payload_bytes: (*format == SourceFormat::Protobuf)
            .then_some(*protobuf_max_payload_bytes),
    })?)
}

fn sidecar_matches(
    sidecar: &Path,
    expected_fp: &str,
    expected_options: &serde_json::Value,
) -> bool {
    let Ok(raw) = std::fs::read_to_string(sidecar) else {
        return false;
    };
    let Ok(v) = serde_json::from_str::<serde_json::Value>(&raw) else {
        return false;
    };
    // A sidecar written before scan options were recorded has no `scan_options`, so it
    // cannot show which settings produced its spill and is rebuilt.
    v.get("fingerprint")
        .and_then(|x| x.as_str())
        .map(|fp| fp == expected_fp)
        .unwrap_or(false)
        && v.get("scan_options") == Some(expected_options)
}

fn write_spill_register_sidecar(
    sidecar: &Path,
    fingerprint: &str,
    scan_options: &serde_json::Value,
    rows: usize,
    batches: usize,
) -> Result<()> {
    let body = serde_json::json!({
        "fingerprint": fingerprint,
        "scan_options": scan_options,
        "rows": rows,
        "batches": batches,
        "schema_version": 1,
    });
    if let Some(parent) = sidecar.parent() {
        std::fs::create_dir_all(parent)?;
    }
    std::fs::write(sidecar, serde_json::to_vec_pretty(&body)?)
        .with_context(|| format!("write bronze register sidecar {}", sidecar.display()))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::dag::{Materialization, ModelDag, OutputFormat};
    use crate::core::frontmatter::StagingFrontmatter;

    mod json_listing_tests;

    #[test]
    fn parquet_listing_preferred_without_injects() {
        let fm = StagingFrontmatter {
            path_glob: Some(vec!["**/*.parquet".into()]),
            partition_by: Some(vec!["symbol".into()]),
            ..Default::default()
        };
        assert!(parquet_prefers_listing(&fm));
        assert!(!should_use_scan_path(&fm, SourceFormat::Parquet));
    }

    #[test]
    fn parquet_scan_when_require_partitions() {
        let mut req = std::collections::HashMap::new();
        req.insert("timeframe".into(), "1m".into());
        let fm = StagingFrontmatter {
            require_partitions: Some(req),
            ..Default::default()
        };
        assert!(!parquet_prefers_listing(&fm));
        assert!(should_use_scan_path(&fm, SourceFormat::Parquet));
    }

    #[test]
    fn parquet_scan_when_inject_source_path() {
        let fm = StagingFrontmatter {
            inject_source_path: Some(true),
            ..Default::default()
        };
        assert!(!parquet_prefers_listing(&fm));
    }

    #[tokio::test]
    async fn register_arrow_ipc_spills_to_parquet() -> Result<()> {
        use arrow::array::Int64Array;
        use arrow::datatypes::{DataType, Field, Schema};
        use arrow::ipc::writer::FileWriter;
        use arrow::record_batch::RecordBatch;
        use std::sync::Arc;

        let temp = tempfile::tempdir()?;
        let bronze = temp.path().join("lake/bronze/symbol=X/timeframe=1m");
        std::fs::create_dir_all(&bronze)?;
        let schema = Arc::new(Schema::new(vec![
            Field::new("symbol", DataType::Utf8, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(arrow::array::StringArray::from(vec!["X", "X"])),
                Arc::new(Int64Array::from(vec![1, 2])),
            ],
        )?;
        let f = std::fs::File::create(bronze.join("chunk.arrow"))?;
        let mut w = FileWriter::try_new(f, &schema)?;
        w.write(&batch)?;
        w.finish()?;

        let sql = r#"---
source_format: arrow_ipc
scan_path: "lake/bronze"
path_glob: "**/*.arrow"
partition_by: [symbol, timeframe]
require_partitions:
  timeframe: "1m"
inject_source_path: true
---
SELECT symbol, timeframe, v FROM {{ source('bronze', 'ohlcv') }}
"#;
        let mut dag = ModelDag::new();
        dag.add_model_with_format(
            "stg_ohlcv",
            sql,
            Materialization::Table,
            OutputFormat::Parquet,
            None,
            "",
        )?;
        dag.build_graph()?;

        let ctx = SessionContext::new();
        let mut registered = HashSet::new();
        let cfg = crate::core::project::RbtProjectConfig::default();
        assert!(cfg.scan.spill_arrow_ipc);
        let n =
            register_bronze_sources_for_dag(&ctx, &dag, temp.path(), &mut registered, &cfg).await?;
        assert_eq!(n, 1);

        let spill = temp.path().join(".rbt/bronze_spill/bronze__ohlcv.parquet");
        assert!(
            spill.exists(),
            "expected spill parquet at {}",
            spill.display()
        );

        let df = ctx.sql("SELECT COUNT(*) AS c FROM bronze.ohlcv").await?;
        let batches = df.collect().await?;
        // 2 data rows
        let c = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0);
        assert_eq!(c, 2);
        Ok(())
    }

    #[tokio::test]
    async fn register_jsonl_from_frontmatter() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let bronze = temp.path().join("raw.jsonl");
        std::fs::write(
            &bronze,
            r#"{"ticker":"NVDA","price":1.5}
{"ticker":"AAPL","price":2.5}
"#,
        )?;

        let sql = format!(
            r#"---
source_format: jsonl
scan_path: "{}"
---
SELECT ticker, price FROM {{{{ source('bronze', 'raw_trades') }}}}
"#,
            bronze.file_name().unwrap().to_string_lossy()
        );

        let mut dag = ModelDag::new();
        dag.add_model_with_format(
            "stg_trades",
            &sql,
            Materialization::Table,
            OutputFormat::Parquet,
            None,
            "",
        )?;
        dag.build_graph()?;

        let engine_ctx = SessionContext::new();
        let mut registered = HashSet::new();
        let cfg = crate::core::project::RbtProjectConfig::default();
        let n =
            register_bronze_sources_for_dag(&engine_ctx, &dag, temp.path(), &mut registered, &cfg)
                .await?;
        assert_eq!(n, 1);

        let df = engine_ctx
            .sql("SELECT COUNT(*) AS c FROM bronze.raw_trades")
            .await?;
        let batches = df.collect().await?;
        assert_eq!(batches[0].num_rows(), 1);
        Ok(())
    }

    /// Register one `source_format: csv` model over `scan_path` and return `id=name` rows.
    async fn read_delimited(root: &Path, scan_path: &str, extra: &str) -> Result<Vec<String>> {
        let sql = format!(
            "---\nsource_format: csv\nscan_path: {scan_path}\n{extra}---\n\
             SELECT id, name FROM {{{{ source('bronze', 'people') }}}}\n"
        );
        let mut dag = ModelDag::new();
        dag.add_model("stg_people", &sql, Materialization::Table, "")?;
        dag.build_graph()?;

        let ctx = SessionContext::new();
        let cfg = crate::core::project::RbtProjectConfig::default();
        register_bronze_sources_for_dag(&ctx, &dag, root, &mut HashSet::new(), &cfg).await?;
        // `id + 0` only plans when id was inferred as a number.
        let batches = ctx
            .sql(
                "SELECT CONCAT(CAST(id + 0 AS VARCHAR), '=', name) AS r \
                 FROM bronze.people ORDER BY id",
            )
            .await?
            .collect()
            .await?;
        let mut rows = Vec::new();
        for batch in &batches {
            let col = arrow::compute::cast(batch.column(0), &arrow::datatypes::DataType::Utf8)?;
            let col = col
                .as_any()
                .downcast_ref::<arrow::array::StringArray>()
                .context("utf8 column")?;
            rows.extend(col.iter().flatten().map(str::to_string));
        }
        Ok(rows)
    }

    #[tokio::test]
    async fn tsv_bronze_splits_on_tabs() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let dir = temp.path().join("tsv");
        std::fs::create_dir_all(&dir)?;
        std::fs::write(dir.join("a.tsv"), "id\tname\n1\tAnn, A\n2\tBo\n")?;
        std::fs::write(dir.join("b.tsv"), "id\tname\n3\tCy\n")?;
        std::fs::write(temp.path().join("UPPER.TSV"), "id\tname\n4\tDi\n")?;

        let all = ["1=Ann, A", "2=Bo", "3=Cy"];
        // Listing: single file and directory.
        assert_eq!(
            read_delimited(temp.path(), "tsv/b.tsv", "").await?,
            ["3=Cy"]
        );
        assert_eq!(
            read_delimited(temp.path(), "UPPER.TSV", "").await?,
            ["4=Di"]
        );
        assert_eq!(read_delimited(temp.path(), "tsv", "").await?, all);
        // Scan: same rows.
        assert_eq!(
            read_delimited(temp.path(), "tsv", "force_scan: true\n").await?,
            all
        );
        Ok(())
    }

    #[tokio::test]
    async fn mixed_csv_and_tsv_directory_is_not_read_partially() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let dir = temp.path().join("mix");
        std::fs::create_dir_all(&dir)?;
        std::fs::write(dir.join("a.tsv"), "id\tname\n1\tAnn, A\n")?;
        std::fs::write(dir.join("b.csv"), "id,name\n2,Bo\n")?;

        let err = read_delimited(temp.path(), "mix", "").await.unwrap_err();
        let msg = format!("{err:#}");
        assert!(msg.contains("E_RBT_BRONZE_PARTIAL_LISTING"), "{msg}");
        assert!(msg.contains("(.csv, .tsv)"), "{msg}");

        // Both ways out named in the hint work.
        assert_eq!(
            read_delimited(temp.path(), "mix", "path_glob: ['*.csv']\n").await?,
            ["2=Bo"]
        );
        assert_eq!(
            read_delimited(temp.path(), "mix", "force_scan: true\n").await?,
            ["1=Ann, A", "2=Bo"]
        );
        Ok(())
    }

    /// Register `SELECT *` over `scan_path` and return the row count.
    ///
    /// Selecting no column by name matters: a named column hides an empty listing behind a
    /// "no such column" error.
    async fn count_rows(root: &Path, format: &str, scan_path: &str, extra: &str) -> Result<usize> {
        let sql = format!(
            "---\nsource_format: {format}\nscan_path: {scan_path}\n{extra}---\n\
             SELECT * FROM {{{{ source('bronze', 'people') }}}}\n"
        );
        let mut dag = ModelDag::new();
        dag.add_model("stg_people", &sql, Materialization::Table, "")?;
        dag.build_graph()?;

        let ctx = SessionContext::new();
        let cfg = crate::core::project::RbtProjectConfig::default();
        register_bronze_sources_for_dag(&ctx, &dag, root, &mut HashSet::new(), &cfg).await?;
        Ok(ctx.table("bronze.people").await?.count().await?)
    }

    fn write_bronze(root: &Path, file: &str, body: impl AsRef<[u8]>) -> Result<()> {
        let path = root.join(file);
        std::fs::create_dir_all(path.parent().context("parent")?)?;
        Ok(std::fs::write(path, body)?)
    }

    fn one_row_parquet() -> Result<Vec<u8>> {
        let batch = RecordBatch::try_from_iter([(
            "id",
            Arc::new(arrow::array::Int64Array::from(vec![1])) as arrow::array::ArrayRef,
        )])?;
        let mut bytes = Vec::new();
        let mut writer =
            datafusion::parquet::arrow::ArrowWriter::try_new(&mut bytes, batch.schema(), None)?;
        writer.write(&batch)?;
        writer.close()?;
        Ok(bytes)
    }

    #[tokio::test]
    async fn empty_parts_directory_follows_on_missing() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let root = temp.path();
        std::fs::create_dir_all(root.join("events.parts"))?;
        let optional = "on_missing: empty\ncolumns:\n  id: { dtype: int64 }\n";

        // Required by default: still an error.
        let err = count_rows(root, "parquet", "events.parts", "")
            .await
            .unwrap_err();
        assert!(format!("{err:#}").contains("E_RBT_PARTS"), "{err:#}");
        // Optional: the declared zero-row table, like an absent path.
        assert_eq!(
            count_rows(root, "parquet", "events.parts", optional).await?,
            0
        );

        // A manifest that lists no part is just as empty.
        std::fs::write(
            root.join("events.parts/_rbt_manifest.json"),
            r#"{"parts":[]}"#,
        )?;
        assert_eq!(
            count_rows(root, "parquet", "events.parts", optional).await?,
            0
        );

        // A manifest naming a part that is not on disk is broken, not empty.
        std::fs::write(
            root.join("events.parts/_rbt_manifest.json"),
            r#"{"parts":["part-0000000000001.parquet"]}"#,
        )?;
        let err = count_rows(root, "parquet", "events.parts", optional)
            .await
            .unwrap_err();
        assert!(format!("{err:#}").contains("missing part"), "{err:#}");

        // Once a part lands, its rows are read.
        std::fs::write(
            root.join("events.parts/part-0000000000001.parquet"),
            one_row_parquet()?,
        )?;
        assert_eq!(
            count_rows(root, "parquet", "events.parts", optional).await?,
            1
        );
        Ok(())
    }

    #[tokio::test]
    async fn listing_without_matching_files_follows_on_missing() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let root = temp.path();
        write_bronze(root, "other/notes.txt", "not bronze")?;
        std::fs::create_dir_all(root.join("empty"))?;

        for format in ["parquet", "csv", "jsonl", "json"] {
            for dir in ["empty", "other"] {
                let err = count_rows(root, format, dir, "").await.unwrap_err();
                let msg = format!("{err:#}");
                assert!(msg.contains("E_RBT_BRONZE_SCAN_EMPTY"), "{format}: {msg}");

                let optional = "on_missing: empty\ncolumns:\n  id: { dtype: int64 }\n";
                assert_eq!(count_rows(root, format, dir, optional).await?, 0);
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn zero_byte_bronze_files_are_an_error_not_a_schemaless_table() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let root = temp.path();
        write_bronze(root, "zero_csv/a.csv", "")?;
        write_bronze(root, "zero_csv/b.csv", "")?;
        write_bronze(root, "zero_jsonl/dt=1/a.jsonl", "")?;
        write_bronze(root, "zero_pq/a.parquet", "")?;
        write_bronze(root, "one_csv/a.csv", "")?;
        write_bronze(root, "mixed_csv/a.csv", "id,name\n1,Ann\n")?;
        write_bronze(root, "mixed_csv/b.csv", "")?;

        let optional = "on_missing: empty\ncolumns:\n  id: { dtype: int64 }\n";
        for (format, dir) in [
            ("csv", "zero_csv"),
            ("jsonl", "zero_jsonl"),
            ("parquet", "zero_pq"),
            ("csv", "one_csv/a.csv"),
        ] {
            let err = count_rows(root, format, dir, "").await.unwrap_err();
            let msg = format!("{err:#}");
            assert!(msg.contains("E_RBT_BRONZE_SCAN_EMPTY"), "{dir}: {msg}");
            assert!(msg.contains("zero bytes"), "{dir}: {msg}");
            assert_eq!(count_rows(root, format, dir, optional).await?, 0, "{dir}");
        }

        // A zero-byte file beside one with data does not hide the data.
        assert_eq!(count_rows(root, "csv", "mixed_csv", "").await?, 1);
        Ok(())
    }

    #[tokio::test]
    async fn listing_reads_every_extension_the_format_claims() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let root = temp.path();
        write_bronze(root, "nd/a.ndjson", "{\"id\":1}\n{\"id\":2}\n")?;
        write_bronze(root, "pq/dt=1/a.pq", one_row_parquet()?)?;
        write_bronze(root, "upper/a.CSV", "id\n1\n")?;

        assert_eq!(count_rows(root, "jsonl", "nd", "").await?, 2);
        assert_eq!(count_rows(root, "jsonl", "nd/a.ndjson", "").await?, 2);
        assert_eq!(count_rows(root, "parquet", "pq", "").await?, 1);
        assert_eq!(count_rows(root, "parquet", "pq/dt=1/a.pq", "").await?, 1);
        assert_eq!(count_rows(root, "csv", "upper", "").await?, 1);
        assert_eq!(count_rows(root, "csv", "upper/a.CSV", "").await?, 1);
        Ok(())
    }

    #[tokio::test]
    async fn malformed_jsonl_is_an_error_not_an_empty_table() -> Result<()> {
        let temp = tempfile::tempdir()?;
        write_bronze(temp.path(), "bad/a.jsonl", "not json\n")?;
        for extra in ["", "on_missing: empty\n"] {
            let err = count_rows(temp.path(), "jsonl", "bad", extra).await;
            let msg = format!("{:#}", err.unwrap_err());
            assert!(
                msg.contains("DataFusion listing registration failed"),
                "{msg}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn listing_that_would_skip_files_fails() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let root = temp.path();
        let row = "{\"id\":1}\n";
        write_bronze(root, "mixed/a.jsonl", row)?;
        write_bronze(root, "mixed/b.ndjson", row)?;
        write_bronze(root, "nested/a.jsonl", row)?;
        write_bronze(root, "nested/2024/b.jsonl", row)?;

        for dir in ["mixed", "nested"] {
            // Files exist, so on_missing: empty must not hide them.
            for extra in ["", "on_missing: empty\n"] {
                let err = count_rows(root, "jsonl", dir, extra).await.unwrap_err();
                let msg = format!("{err:#}");
                assert!(msg.contains("E_RBT_BRONZE_PARTIAL_LISTING"), "{dir}: {msg}");
            }
            // The way out named in the hint reads both files.
            let all = count_rows(root, "jsonl", dir, "force_scan: true\n").await?;
            assert_eq!(all, 2, "{dir}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn listing_reads_hive_partitions_beside_bookkeeping() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let root = temp.path();
        let row = "{\"id\":1}\n";
        write_bronze(root, "hive/dt=1/hour=2/a.jsonl", row)?;
        write_bronze(root, "hive/dt=2/a.jsonl", row)?;
        write_bronze(root, "hive/_log/0.jsonl", row)?;
        assert_eq!(count_rows(root, "jsonl", "hive", "").await?, 2);
        Ok(())
    }

    async fn count_rows_in(
        ctx: &SessionContext,
        root: &Path,
        format: &str,
        scan_path: &str,
        extra: &str,
    ) -> Result<usize> {
        let sql = format!(
            "---\nsource_format: {format}\nscan_path: \"{scan_path}\"\n{extra}---\nSELECT * FROM {{{{ source('bronze', 'people') }}}}\n"
        );
        let mut dag = ModelDag::new();
        dag.add_model("stg_people", &sql, Materialization::Table, "")?;
        dag.build_graph()?;
        let cfg = crate::core::project::RbtProjectConfig::default();
        register_bronze_sources_for_dag(ctx, &dag, root, &mut HashSet::new(), &cfg).await?;
        Ok(ctx.table("bronze.people").await?.count().await?)
    }

    /// Check one populated layout through a `file://` URI or a registered object store.
    async fn assert_remote_listing_checks(
        ctx: &SessionContext,
        root: &Path,
        base: &str,
    ) -> Result<()> {
        let optional = "on_missing: empty\ncolumns:\n  id: { dtype: int64 }\n";
        let read = |format: &'static str, rel: &'static str, extra: &'static str| {
            let scan = format!("{base}{rel}");
            async move { count_rows_in(ctx, root, format, &scan, extra).await }
        };

        for (format, rel, code) in [
            ("jsonl", "empty/", "E_RBT_BRONZE_SCAN_EMPTY"),
            ("csv", "empty/", "E_RBT_BRONZE_SCAN_EMPTY"),
            ("json", "empty/", "E_RBT_BRONZE_SCAN_EMPTY"),
            ("parquet", "empty/", "E_RBT_BRONZE_SCAN_EMPTY"),
            ("jsonl", "absent/", "E_RBT_BRONZE_SCAN_EMPTY"),
            ("jsonl", "absent.jsonl", "E_RBT_BRONZE_SCAN_PATH_NOT_FOUND"),
            ("jsonl", "zero/", "E_RBT_BRONZE_SCAN_EMPTY"),
            ("jsonl", "zero/a.jsonl", "E_RBT_BRONZE_SCAN_EMPTY"),
        ] {
            let err = read(format, rel, "").await.unwrap_err();
            assert!(format!("{err:#}").contains(code), "{format} {rel}: {err:#}");
            assert_eq!(read(format, rel, optional).await?, 0, "{format} {rel}");
        }

        for rel in ["mixed/", "nested/", "dotted.jsonl"] {
            for extra in ["", optional] {
                let err = read("jsonl", rel, extra).await.unwrap_err();
                assert!(
                    format!("{err:#}").contains("E_RBT_BRONZE_PARTIAL_LISTING"),
                    "{rel}: {err:#}"
                );
            }
        }

        assert_eq!(read("jsonl", "nd/", "").await?, 2);
        assert_eq!(read("jsonl", "nd/a.ndjson", "").await?, 1);
        assert_eq!(read("jsonl", "hive/", "").await?, 2);
        assert_eq!(read("csv", "upper/", "").await?, 1);
        assert_eq!(read("csv", "tsv/", "").await?, 1);
        assert_eq!(read("parquet", "pq/", "").await?, 1);
        Ok(())
    }

    fn remote_fixture() -> Result<Vec<(&'static str, Vec<u8>)>> {
        let row = "{\"id\":1}\n";
        let mut files: Vec<(&'static str, Vec<u8>)> = Vec::new();
        for (name, body) in [
            ("empty/notes.txt", "not bronze".to_string()),
            ("zero/a.jsonl", String::new()),
            ("mixed/a.jsonl", row.to_string()),
            ("mixed/b.ndjson", row.to_string()),
            ("nested/a.jsonl", row.to_string()),
            ("nested/2024/b.jsonl", row.to_string()),
            ("dotted.jsonl/a.jsonl", row.to_string()),
            ("dotted.jsonl/2024/b.jsonl", row.to_string()),
            ("nd/a.ndjson", row.to_string()),
            ("nd/b.ndjson", row.to_string()),
            ("hive/dt=1/a.jsonl", row.to_string()),
            ("hive/dt=2/b.jsonl", String::new()),
            ("hive/dt=2/c.jsonl", row.to_string()),
            ("hive/_log/0.jsonl", row.to_string()),
            ("upper/a.CSV", "id\n1\n".to_string()),
            ("tsv/a.tsv", "id\tname\n1\tAnn\n".to_string()),
        ] {
            files.push((name, body.into_bytes()));
        }
        files.push(("pq/a.pq", one_row_parquet()?));
        Ok(files)
    }

    #[tokio::test]
    async fn file_uri_listings_apply_local_checks() -> Result<()> {
        let temp = tempfile::tempdir()?;
        for (name, body) in remote_fixture()? {
            write_bronze(temp.path(), name, body)?;
        }
        let base = format!("file://{}/", temp.path().display());
        assert_remote_listing_checks(&SessionContext::new(), temp.path(), &base).await
    }

    #[tokio::test]
    async fn object_store_listings_apply_local_checks() -> Result<()> {
        use datafusion::object_store::{
            memory::InMemory, path::Path as ObjectPath, ObjectStoreExt,
        };
        let temp = tempfile::tempdir()?;
        let store = Arc::new(InMemory::new());
        for (name, body) in remote_fixture()? {
            store.put(&ObjectPath::from(name), body.into()).await?;
        }
        let ctx = SessionContext::new();
        let base = datafusion::datasource::listing::ListingTableUrl::parse("s3://bucket/")?;
        ctx.register_object_store(base.get_url(), store);
        assert_remote_listing_checks(&ctx, temp.path(), "s3://bucket/").await
    }

    #[tokio::test]
    async fn remote_listing_without_object_store_fails_even_when_optional() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let ctx = SessionContext::new();
        let optional = "on_missing: empty\ncolumns:\n  id: { dtype: int64 }\n";
        for extra in ["", optional] {
            let err = count_rows_in(&ctx, temp.path(), "jsonl", "s3://missing/d/", extra)
                .await
                .unwrap_err();
            assert!(format!("{err:#}").contains("E_RBT_BRONZE_IO"), "{err:#}");
        }
        Ok(())
    }
}
