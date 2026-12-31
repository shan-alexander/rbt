//! Run receipts and bronze content fingerprints (P5b).
//!
//! A receipt is the **consumer authority** for “did this scope succeed?” — not “file exists”.
//! Fingerprints cover the filtered bronze file set + contract version so identical re-drives
//! can skip materialize when `skip_if_fingerprint_match` is set.

use crate::core::dag::ModelDag;
use crate::core::frontmatter::StagingFrontmatter;
use crate::core::project::{FingerprintAlgo, FingerprintConfig, FingerprintMode, RbtProjectConfig};
use crate::core::run_scope::{fnv1a64, RunScope};
use crate::scan::{LakeScanner, ScanRequest};
use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};
use tracing;

/// Machine-readable result of one `rbt run` (or library execute with receipts enabled).
///
/// Hosts branch on [`RunReceipt::status`], per-model [`ModelRunResult::phase`] / `tags`
/// (RBT-A3), and fingerprints without scraping logs.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RunReceipt {
    pub schema_version: u32,
    pub run_id: String,
    pub project: String,
    pub package_version: String,
    /// Project or CLI contract version used for skip decisions.
    pub contract_version: String,
    pub scope_key: String,
    /// Run vars (string or multi array) — RBT-A1.
    pub vars: BTreeMap<String, crate::core::run_scope::ScopeValue>,
    pub status: RunStatus,
    pub skipped: bool,
    pub skip_reason: Option<String>,
    pub bronze_fingerprint: String,
    /// ADR-010 pipeline id (receipt debug; skip key already mixes it in).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pipeline_id: Option<String>,
    /// ADR-010 identity binds (not run vars).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub identity: BTreeMap<String, crate::core::run_scope::ScopeValue>,
    /// DAG model-set id used for skip (`ModelDag::dag_identity`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dag_identity: Option<String>,
    pub models_executed: usize,
    pub total_rows: usize,
    pub bronze_sources: usize,
    /// Per-model outcomes (JSON field name: `models`; also accepts legacy `model_results`).
    #[serde(rename = "models", alias = "model_results")]
    pub model_results: Vec<ModelRunResult>,
    pub started_unix_ms: u128,
    pub finished_unix_ms: u128,
    pub wall_ms: u128,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum RunStatus {
    #[default]
    Ok,
    Skipped,
    Error,
}

/// Per-model outcome inside a receipt (RBT-A3 phase/tags + timing; B4 kind).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ModelRunResult {
    pub name: String,
    /// `success` | `skipped` | `error` (free for hosts; engine sets these).
    #[serde(default = "default_model_status")]
    pub status: String,
    /// Authoring kind: `sql` | `rust` (Design B). Omitted on legacy receipts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    /// Rows produced this run for the model.
    #[serde(alias = "rows")]
    pub row_count: usize,
    /// Frontmatter `phase:` (optional free-form host vocabulary).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phase: Option<String>,
    /// Frontmatter `tags:` (optional free-form).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<String>,
    /// Wall time for this model’s materialize (ms).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub elapsed_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// Keyed upsert counters (RBT-A7); omitted for non-upsert materializations.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rows_inserted: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rows_updated: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rows_touched: Option<usize>,
    /// Existing keys not in the incoming candidate batch (kept as-is).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rows_kept: Option<usize>,
    /// Materialization strategy name (`table`, `scoped_replace`, …) when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub materialization: Option<String>,
    /// Per-node skip input fingerprint (ADR-010).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inputs_fp: Option<String>,
    /// Per-node output artifact fingerprint (`path_stat` of parquet/parts).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_fp: Option<String>,
}

fn default_model_status() -> String {
    "success".into()
}

impl ModelRunResult {
    pub fn success(
        name: impl Into<String>,
        row_count: usize,
        output_path: Option<String>,
        phase: Option<String>,
        tags: Vec<String>,
        elapsed_ms: Option<u64>,
    ) -> Self {
        Self {
            name: name.into(),
            status: "success".into(),
            kind: None,
            row_count,
            phase,
            tags,
            elapsed_ms,
            output_path,
            error: None,
            rows_inserted: None,
            rows_updated: None,
            rows_touched: None,
            rows_kept: None,
            materialization: None,
            inputs_fp: None,
            output_fp: None,
        }
    }

    /// Record a per-node skip (still registers existing lake output for `ref()`).
    pub fn skipped(
        name: impl Into<String>,
        inputs_fp: Option<String>,
        output_fp: Option<String>,
        output_path: Option<String>,
    ) -> Self {
        Self {
            name: name.into(),
            status: "skipped".into(),
            kind: None,
            row_count: 0,
            phase: None,
            tags: Vec::new(),
            elapsed_ms: None,
            output_path,
            error: None,
            rows_inserted: None,
            rows_updated: None,
            rows_touched: None,
            rows_kept: None,
            materialization: None,
            inputs_fp,
            output_fp,
        }
    }

    pub fn with_fps(mut self, inputs_fp: Option<String>, output_fp: Option<String>) -> Self {
        self.inputs_fp = inputs_fp;
        self.output_fp = output_fp;
        self
    }

    pub fn with_kind(mut self, kind: impl Into<String>) -> Self {
        self.kind = Some(kind.into());
        self
    }

    pub fn with_materialization(mut self, m: impl Into<String>) -> Self {
        self.materialization = Some(m.into());
        self
    }

    pub fn with_upsert_stats(
        mut self,
        inserted: usize,
        updated: usize,
        touched: usize,
        kept: usize,
    ) -> Self {
        self.rows_inserted = Some(inserted);
        self.rows_updated = Some(updated);
        self.rows_touched = Some(touched);
        self.rows_kept = Some(kept);
        self
    }
}

impl RunReceipt {
    /// Schema 2: `models[]` with phase/tags/elapsed_ms/status (still reads schema 1).
    pub const SCHEMA_VERSION: u32 = 2;

    pub fn receipt_dir(project_dir: &Path) -> PathBuf {
        project_dir.join(".rbt").join("runs")
    }

    pub fn path_for(project_dir: &Path, run_id: &str) -> PathBuf {
        Self::receipt_dir(project_dir).join(format!("{run_id}.json"))
    }

    /// Latest successful receipt for this scope (for skip-if-match).
    pub fn latest_path_for_scope(project_dir: &Path, scope_key: &str) -> PathBuf {
        Self::receipt_dir(project_dir).join(format!("latest_{scope_key}.json"))
    }

    pub fn write(&self, project_dir: &Path) -> Result<PathBuf> {
        let dir = Self::receipt_dir(project_dir);
        fs::create_dir_all(&dir)?;
        let path = Self::path_for(project_dir, &self.run_id);
        let body =
            serde_json::to_string_pretty(self).context("E_RBT_RECEIPT: serialize RunReceipt")?;
        fs::write(&path, body)
            .with_context(|| format!("E_RBT_RECEIPT: write {}", path.display()))?;
        // ADR-010: skip baseline is last **Ok** only. A Skipped run may write
        // `{run_id}.json` for audit but must not evict latest_ (oscillation:
        // Ok → Skip overwrites latest → plan_skip sees Skipped → re-execute).
        if self.status == RunStatus::Ok {
            let latest = Self::latest_path_for_scope(project_dir, &self.scope_key);
            fs::write(&latest, serde_json::to_string_pretty(self)?)?;
        }
        Ok(path)
    }

    pub fn load(path: &Path) -> Result<Self> {
        let raw = fs::read_to_string(path)
            .with_context(|| format!("E_RBT_RECEIPT: read {}", path.display()))?;
        serde_json::from_str(&raw)
            .with_context(|| format!("E_RBT_RECEIPT: parse {}", path.display()))
    }

    pub fn load_latest_for_scope(project_dir: &Path, scope_key: &str) -> Option<Self> {
        let p = Self::latest_path_for_scope(project_dir, scope_key);
        Self::load(&p).ok()
    }
}

/// Effective contract version: run scope override → project yml → `"0"`.
pub fn effective_contract_version(config: &RbtProjectConfig, scope: &RunScope) -> String {
    scope
        .contract_version
        .clone()
        .or_else(|| config.contract_version.clone())
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "0".into())
}

/// Prefix kind for a fingerprint string (RBT-A4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FingerprintPrefix {
    /// Current path_stat mode (`path_stat:fnv1a64:…`) or legacy bare `fnv1a64:…`.
    PathStat,
    ContentBlake3,
    ContentSha256,
    Unknown,
}

/// Parse the mode prefix of a stored fingerprint (for skip compatibility).
pub fn parse_fingerprint_prefix(fp: &str) -> FingerprintPrefix {
    if fp.starts_with("path_stat:fnv1a64:") || fp.starts_with("fnv1a64:") {
        FingerprintPrefix::PathStat
    } else if fp.starts_with("content:blake3:") {
        FingerprintPrefix::ContentBlake3
    } else if fp.starts_with("content:sha256:") {
        FingerprintPrefix::ContentSha256
    } else {
        FingerprintPrefix::Unknown
    }
}

/// Whether previous and current fingerprints allow skip-if-match.
///
/// Mode mismatch (e.g. path_stat vs content) → **false** (force re-execute).
/// Legacy `fnv1a64:X` is treated as path_stat and matches `path_stat:fnv1a64:X`.
pub fn fingerprints_match_for_skip(previous: &str, current: &str) -> bool {
    if previous == current {
        return true;
    }
    let p = parse_fingerprint_prefix(previous);
    let c = parse_fingerprint_prefix(current);
    if p == FingerprintPrefix::Unknown || c == FingerprintPrefix::Unknown || p != c {
        return false;
    }
    // Normalize legacy path_stat bare form
    let pn = previous.strip_prefix("path_stat:").unwrap_or(previous);
    let cn = current.strip_prefix("path_stat:").unwrap_or(current);
    pn == cn
}

/// Build a stable bronze fingerprint for the DAG under this scope (RBT-A4).
///
/// **path_stat** (default): sorted lines of `model\\trel\\tsize\\tmtime` + contract/scope
/// → `path_stat:fnv1a64:{hex}` (legacy bare `fnv1a64:` still accepted on skip compare).
///
/// **content_hash**: sorted lines of `model\\trel\\t{file_digest}` + contract/scope
/// → `content:blake3:{hex}` or `content:sha256:{hex}`.
pub fn bronze_fingerprint(
    dag: &ModelDag,
    project_dir: &Path,
    config: &RbtProjectConfig,
    scope: &RunScope,
) -> Result<String> {
    bronze_fingerprint_with(dag, project_dir, config, scope, &config.fingerprint)
}

/// Explicit fingerprint config (tests / CLI override).
pub fn bronze_fingerprint_with(
    dag: &ModelDag,
    project_dir: &Path,
    config: &RbtProjectConfig,
    scope: &RunScope,
    fp_cfg: &FingerprintConfig,
) -> Result<String> {
    let contract = effective_contract_version(config, scope);
    let mut lines: Vec<String> = Vec::new();
    lines.push(format!("contract_version={contract}"));
    // A1: multi-value sets must participate in skip identity even when file lists match.
    {
        let mut parts: Vec<String> = scope
            .vars
            .iter()
            .map(|(k, v)| format!("{k}={}", v.canonical()))
            .collect();
        parts.sort();
        lines.push(format!("scope_vars={}", parts.join("&")));
    }
    // ADR-010: pipeline / identity / DAG model-set / Design B content ids.
    if let Some(ref p) = scope.pipeline_id {
        lines.push(format!("pipeline_id={p}"));
    }
    {
        let mut id_parts: Vec<String> = scope
            .identity
            .iter()
            .map(|(k, v)| format!("{k}={}", v.canonical()))
            .collect();
        id_parts.sort();
        if !id_parts.is_empty() {
            lines.push(format!("identity={}", id_parts.join("&")));
        }
    }
    lines.push(format!("dag_identity={}", dag.dag_identity()));
    {
        let mut cids: Vec<String> = scope
            .model_content_ids
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect();
        cids.sort();
        if !cids.is_empty() {
            lines.push(format!("content_ids={}", cids.join("&")));
        }
    }
    lines.push(format!("fp_mode={}", fp_cfg.mode.as_str()));
    if matches!(fp_cfg.mode, FingerprintMode::ContentHash) {
        lines.push(format!("fp_algo={}", fp_cfg.algo.as_str()));
        if fp_cfg.max_bytes_per_file > 0 {
            lines.push(format!("fp_max_bytes={}", fp_cfg.max_bytes_per_file));
        }
    }

    for idx in dag.graph.node_indices() {
        let node = &dag.graph[idx];
        let Some(fm) = node.frontmatter.as_ref() else {
            continue;
        };
        if !fm.has_scan_contract() {
            continue;
        }
        let fm_eff = try_apply_scope_to_frontmatter(fm, scope).with_context(|| {
            format!(
                "E_RBT_FINGERPRINT: apply scope to bronze model '{}'",
                node.name
            )
        })?;
        let mut req = ScanRequest::from_frontmatter_with_config(
            project_dir,
            &fm_eff,
            config.roots.clone(),
            &config.scan,
        )?;
        req.allow_empty = true;
        let scanner = LakeScanner::from_request(&req);
        match scanner.list_files(&req) {
            Ok((root, files)) => {
                if files.is_empty() {
                    lines.push(format!("{}\tEMPTY\t{}", node.name, root.display()));
                } else {
                    for f in files {
                        let rel = f
                            .strip_prefix(&root)
                            .map(|p| p.display().to_string())
                            .unwrap_or_else(|_| f.display().to_string());
                        match fp_cfg.mode {
                            FingerprintMode::PathStat => {
                                let meta = fs::metadata(&f).ok();
                                let size = meta.as_ref().map(|m| m.len()).unwrap_or(0);
                                let mtime = meta
                                    .and_then(|m| m.modified().ok())
                                    .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                                    .map(|d| d.as_secs())
                                    .unwrap_or(0);
                                lines.push(format!("{}\t{}\t{}\t{}", node.name, rel, size, mtime));
                            }
                            FingerprintMode::ContentHash => {
                                let digest = hash_file_hex(&f, fp_cfg).with_context(|| {
                                    format!("E_RBT_FINGERPRINT: content hash {}", f.display())
                                })?;
                                lines.push(format!("{}\t{}\t{}", node.name, rel, digest));
                            }
                        }
                    }
                }
            }
            Err(_) => {
                lines.push(format!("{}\tMISSING\t{}", node.name, req.scan_path));
            }
        }
    }

    lines.sort();
    let manifest = lines.join("\n");
    match fp_cfg.mode {
        FingerprintMode::PathStat => {
            let digest = fnv1a64(manifest.as_bytes());
            Ok(format!("path_stat:fnv1a64:{digest:016x}"))
        }
        FingerprintMode::ContentHash => match fp_cfg.algo {
            FingerprintAlgo::Blake3 => {
                let h = blake3::hash(manifest.as_bytes());
                Ok(format!("content:blake3:{}", h.to_hex()))
            }
            FingerprintAlgo::Sha256 => {
                let mut h = Sha256::new();
                h.update(manifest.as_bytes());
                Ok(format!("content:sha256:{:x}", h.finalize()))
            }
        },
    }
}

/// `path_stat` fingerprint of a lake artifact (file or parts directory).
pub fn artifact_fingerprint(path: &Path) -> String {
    if !path.exists() {
        return format!("MISSING\t{}", path.display());
    }
    let mut lines: Vec<String> = Vec::new();
    if path.is_file() {
        lines.push(file_stat_line(path, path));
    } else if path.is_dir() {
        let mut files: Vec<PathBuf> = Vec::new();
        if let Ok(rd) = fs::read_dir(path) {
            for ent in rd.flatten() {
                let p = ent.path();
                if p.is_file() {
                    files.push(p);
                }
            }
        }
        files.sort();
        for f in files {
            lines.push(file_stat_line(path, &f));
        }
        if lines.is_empty() {
            lines.push(format!("EMPTYDIR\t{}", path.display()));
        }
    } else {
        lines.push(format!("OTHER\t{}", path.display()));
    }
    lines.sort();
    let digest = fnv1a64(lines.join("\n").as_bytes());
    format!("path_stat:fnv1a64:{digest:016x}")
}

fn file_stat_line(root: &Path, f: &Path) -> String {
    let rel = f
        .strip_prefix(root)
        .map(|p| p.display().to_string())
        .unwrap_or_else(|_| f.display().to_string());
    let meta = fs::metadata(f).ok();
    let size = meta.as_ref().map(|m| m.len()).unwrap_or(0);
    let mtime = meta
        .and_then(|m| m.modified().ok())
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_secs())
        .unwrap_or(0);
    format!("{rel}\t{size}\t{mtime}")
}

/// Per-node skip input fingerprint (ADR-010).
///
/// Bronze scan files for this node (if any) ∪ current `path_stat` of each
/// upstream model output ∪ contract ∪ rust `content_id`.
pub fn node_inputs_fingerprint(
    dag: &ModelDag,
    node_name: &str,
    project_dir: &Path,
    config: &RbtProjectConfig,
    scope: &RunScope,
) -> Result<String> {
    let Some(idx) = dag.node_map.get(node_name) else {
        anyhow::bail!("E_RBT_SKIP: unknown model '{node_name}' in DAG");
    };
    let node = &dag.graph[*idx];
    let contract = effective_contract_version(config, scope);
    let mut lines: Vec<String> = Vec::new();
    lines.push(format!("contract_version={contract}"));
    lines.push(format!("model={node_name}"));
    if let Some(cid) = scope.model_content_ids.get(node_name) {
        lines.push(format!("content_id={cid}"));
    }
    if node.kind == crate::core::dag::ModelKind::Rust {
        lines.push("kind=rust".into());
    }

    if let Some(fm) = node.frontmatter.as_ref() {
        if fm.has_scan_contract() {
            let fm_eff = try_apply_scope_to_frontmatter(fm, scope)?;
            let mut req = ScanRequest::from_frontmatter_with_config(
                project_dir,
                &fm_eff,
                config.roots.clone(),
                &config.scan,
            )?;
            req.allow_empty = true;
            let scanner = LakeScanner::from_request(&req);
            match scanner.list_files(&req) {
                Ok((root, files)) => {
                    if files.is_empty() {
                        lines.push(format!("bronze\tEMPTY\t{}", root.display()));
                    } else {
                        for f in files {
                            let rel = f
                                .strip_prefix(&root)
                                .map(|p| p.display().to_string())
                                .unwrap_or_else(|_| f.display().to_string());
                            let meta = fs::metadata(&f).ok();
                            let size = meta.as_ref().map(|m| m.len()).unwrap_or(0);
                            let mtime = meta
                                .and_then(|m| m.modified().ok())
                                .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                                .map(|d| d.as_secs())
                                .unwrap_or(0);
                            lines.push(format!("bronze\t{rel}\t{size}\t{mtime}"));
                        }
                    }
                }
                Err(_) => {
                    lines.push(format!("bronze\tMISSING\t{}", req.scan_path));
                }
            }
        }
    }

    for up in dag.upstream_model_names(node_name) {
        if let Some(up_idx) = dag.node_map.get(&up) {
            if let Some(ref op) = dag.graph[*up_idx].output_path {
                let p = PathBuf::from(op);
                lines.push(format!("up:{up}\t{}", artifact_fingerprint(&p)));
            } else {
                lines.push(format!("up:{up}\tNO_OUTPUT_PATH"));
            }
        }
    }

    lines.sort();
    let digest = fnv1a64(lines.join("\n").as_bytes());
    Ok(format!("path_stat:fnv1a64:{digest:016x}"))
}

fn hash_file_hex(path: &Path, fp_cfg: &FingerprintConfig) -> Result<String> {
    let mut file =
        File::open(path).with_context(|| format!("E_RBT_FINGERPRINT: open {}", path.display()))?;
    let limit = fp_cfg.max_bytes_per_file;
    let mut buf = [0u8; 64 * 1024];
    let mut remaining = if limit == 0 { u64::MAX } else { limit };

    match fp_cfg.algo {
        FingerprintAlgo::Blake3 => {
            let mut hasher = blake3::Hasher::new();
            while remaining > 0 {
                let to_read = std::cmp::min(buf.len() as u64, remaining) as usize;
                let n = file.read(&mut buf[..to_read])?;
                if n == 0 {
                    break;
                }
                hasher.write_all(&buf[..n])?;
                remaining = remaining.saturating_sub(n as u64);
            }
            Ok(hasher.finalize().to_hex().to_string())
        }
        FingerprintAlgo::Sha256 => {
            let mut hasher = Sha256::new();
            while remaining > 0 {
                let to_read = std::cmp::min(buf.len() as u64, remaining) as usize;
                let n = file.read(&mut buf[..to_read])?;
                if n == 0 {
                    break;
                }
                hasher.update(&buf[..n]);
                remaining = remaining.saturating_sub(n as u64);
            }
            Ok(format!("{:x}", hasher.finalize()))
        }
    }
}

/// Clone frontmatter with run-scope templates and effective partition filters applied.
///
/// Prefer [`try_apply_scope_to_frontmatter`] in engine/scan paths so multi-value
/// template errors surface as `E_RBT_VAR_MULTI`. This convenience panics only in
/// debug on failure; release falls back to unscoped frontmatter with an error log
/// (tests that expect soft behavior should use `try_` explicitly).
pub fn apply_scope_to_frontmatter(fm: &StagingFrontmatter, scope: &RunScope) -> StagingFrontmatter {
    match try_apply_scope_to_frontmatter(fm, scope) {
        Ok(f) => f,
        Err(e) => {
            tracing::error!(
                "apply_scope_to_frontmatter failed ({e}); returning unscoped frontmatter — \
                 callers should use try_apply_scope_to_frontmatter"
            );
            debug_assert!(
                false,
                "apply_scope_to_frontmatter failed: {e}; use try_apply_scope_to_frontmatter"
            );
            fm.clone()
        }
    }
}

/// Fallible scope apply (templates + partition equality / IN filters).
pub fn try_apply_scope_to_frontmatter(
    fm: &StagingFrontmatter,
    scope: &RunScope,
) -> Result<StagingFrontmatter> {
    let mut out = fm.clone();
    if let Some(sp) = out.scan_path.as_ref() {
        out.scan_path = Some(scope.expand_template(sp)?);
    }
    if let Some(globs) = out.path_glob.as_ref() {
        let mut expanded = Vec::with_capacity(globs.len());
        for g in globs {
            expanded.push(scope.expand_template(g)?);
        }
        out.path_glob = Some(expanded);
    }
    let partition_by = out.partition_by.clone().unwrap_or_default();
    let base = out.require_partitions.clone().unwrap_or_default();
    let (eq, mut inset) = scope.effective_partition_filters(&partition_by, &base)?;
    // Merge static frontmatter require_partitions_in (scope multi wins per key)
    if let Some(static_in) = out.require_partitions_in.as_ref() {
        for (k, v) in static_in {
            inset.entry(k.clone()).or_insert_with(|| v.clone());
        }
    }
    if !eq.is_empty() {
        out.require_partitions = Some(eq);
    } else {
        out.require_partitions = None;
    }
    if !inset.is_empty() {
        out.require_partitions_in = Some(inset);
    } else {
        out.require_partitions_in = None;
    }
    Ok(out)
}

pub fn now_unix_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::run_scope::RunScope;

    #[test]
    fn receipt_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let r = RunReceipt {
            schema_version: RunReceipt::SCHEMA_VERSION,
            run_id: "run_test".into(),
            project: "p".into(),
            package_version: "0.6.0".into(),
            contract_version: "1".into(),
            scope_key: "s0".into(),
            vars: BTreeMap::new(),
            status: RunStatus::Ok,
            skipped: false,
            skip_reason: None,
            bronze_fingerprint: "fnv1a64:00".into(),
            pipeline_id: None,
            identity: BTreeMap::new(),
            dag_identity: None,
            models_executed: 1,
            total_rows: 2,
            bronze_sources: 1,
            model_results: vec![ModelRunResult::success(
                "stg_x",
                2,
                Some("lake/stg_x.parquet".into()),
                Some("inventory".into()),
                vec!["stage".into(), "optional".into()],
                Some(42),
            )],
            started_unix_ms: 1,
            finished_unix_ms: 2,
            wall_ms: 1,
            error: None,
        };
        let p = r.write(dir.path()).unwrap();
        let body = fs::read_to_string(&p).unwrap();
        assert!(body.contains("\"models\""), "receipt should use models key");
        assert!(body.contains("\"phase\": \"inventory\""));
        assert!(body.contains("\"row_count\": 2"));
        let loaded = RunReceipt::load(&p).unwrap();
        assert_eq!(loaded.run_id, "run_test");
        assert_eq!(loaded.model_results[0].phase.as_deref(), Some("inventory"));
        assert_eq!(loaded.model_results[0].tags, vec!["stage", "optional"]);
        assert_eq!(loaded.model_results[0].elapsed_ms, Some(42));
        assert!(RunReceipt::latest_path_for_scope(dir.path(), "s0").exists());
    }

    #[test]
    fn receipt_reads_legacy_model_results_and_rows() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("legacy.json");
        fs::write(
            &path,
            r#"{
              "schema_version": 1,
              "run_id": "old",
              "project": "p",
              "package_version": "0.6",
              "contract_version": "0",
              "scope_key": "s0",
              "vars": {},
              "status": "ok",
              "skipped": false,
              "skip_reason": null,
              "bronze_fingerprint": "fnv1a64:00",
              "models_executed": 1,
              "total_rows": 3,
              "bronze_sources": 0,
              "model_results": [{"name": "stg_a", "rows": 3, "output_path": null}],
              "started_unix_ms": 1,
              "finished_unix_ms": 2,
              "wall_ms": 1,
              "error": null
            }"#,
        )
        .unwrap();
        let loaded = RunReceipt::load(&path).unwrap();
        assert_eq!(loaded.model_results.len(), 1);
        assert_eq!(loaded.model_results[0].row_count, 3);
        assert_eq!(loaded.model_results[0].status, "success");
    }

    #[test]
    fn fingerprint_includes_scope_vars_line() {
        use crate::core::dag::ModelDag;
        use crate::core::project::RbtProjectConfig;
        let dir = tempfile::tempdir().unwrap();
        let config = RbtProjectConfig::default();
        let dag = ModelDag::new();
        let s1 = RunScope::new().with_var("entity", "a.com");
        let s2 = RunScope::new()
            .with_var_multi("entity", ["a.com", "b.com"])
            .unwrap();
        let f1 = bronze_fingerprint(&dag, dir.path(), &config, &s1).unwrap();
        let f2 = bronze_fingerprint(&dag, dir.path(), &config, &s2).unwrap();
        assert!(f1.starts_with("path_stat:fnv1a64:"));
        assert_ne!(
            f1, f2,
            "multi vs single scope must change fingerprint even with empty bronze"
        );
    }

    #[test]
    fn fingerprints_match_legacy_and_mode_mismatch() {
        assert!(fingerprints_match_for_skip(
            "fnv1a64:abcdef0123456789",
            "path_stat:fnv1a64:abcdef0123456789"
        ));
        assert!(!fingerprints_match_for_skip(
            "path_stat:fnv1a64:aaaaaaaaaaaaaaaa",
            "content:blake3:bbbb"
        ));
        assert!(fingerprints_match_for_skip(
            "content:blake3:deadbeef",
            "content:blake3:deadbeef"
        ));
    }

    #[test]
    fn content_hash_stable_across_rewrite() {
        use crate::core::dag::{Materialization, ModelDag};
        use crate::core::project::{
            FingerprintAlgo, FingerprintConfig, FingerprintMode, RbtProjectConfig,
        };

        let dir = tempfile::tempdir().unwrap();
        let bronze = dir.path().join("bronze");
        fs::create_dir_all(&bronze).unwrap();
        let f = bronze.join("works.jsonl");
        fs::write(&f, "{\"id\":1}\n").unwrap();

        let config = RbtProjectConfig {
            fingerprint: FingerprintConfig {
                mode: FingerprintMode::ContentHash,
                algo: FingerprintAlgo::Blake3,
                max_bytes_per_file: 0,
            },
            ..Default::default()
        };

        let sql = r#"---
source_format: jsonl
scan_path: bronze
path_glob: works.jsonl
---
SELECT 1 AS x
"#;
        let mut dag = ModelDag::new();
        dag.add_model("stg_x", sql, Materialization::Table, "rbt")
            .unwrap();
        dag.build_graph().unwrap();

        let scope = RunScope::new();
        let fp1 = bronze_fingerprint_with(&dag, dir.path(), &config, &scope, &config.fingerprint)
            .unwrap();
        assert!(fp1.starts_with("content:blake3:"), "{fp1}");

        // Rewrite identical bytes (mtime may change) — content fingerprint stable
        fs::write(&f, "{\"id\":1}\n").unwrap();
        let fp2 = bronze_fingerprint_with(&dag, dir.path(), &config, &scope, &config.fingerprint)
            .unwrap();
        assert_eq!(
            fp1, fp2,
            "content hash must ignore mtime when content identical"
        );

        fs::write(&f, "{\"id\":2}\n").unwrap();
        let fp3 = bronze_fingerprint_with(&dag, dir.path(), &config, &scope, &config.fingerprint)
            .unwrap();
        assert_ne!(fp1, fp3, "content change must change fingerprint");
    }

    #[test]
    fn apply_scope_expands_scan_path() {
        let fm = StagingFrontmatter {
            scan_path: Some("lake/{domain}/raw".into()),
            partition_by: Some(vec!["report_date".into()]),
            require_partitions: Some({
                let mut m = std::collections::HashMap::new();
                m.insert("report_date".into(), "{report_date}".into());
                m
            }),
            ..Default::default()
        };
        let scope = RunScope::new()
            .with_var("domain", "acme")
            .with_var("report_date", "2026-07-29");
        let e = apply_scope_to_frontmatter(&fm, &scope);
        assert_eq!(e.scan_path.as_deref(), Some("lake/acme/raw"));
        assert_eq!(
            e.require_partitions
                .as_ref()
                .and_then(|m| m.get("report_date"))
                .map(String::as_str),
            Some("2026-07-29")
        );
    }

    #[test]
    fn skipped_receipt_does_not_overwrite_latest_ok() {
        let dir = tempfile::tempdir().unwrap();
        let ok = RunReceipt {
            schema_version: RunReceipt::SCHEMA_VERSION,
            run_id: "run_ok".into(),
            project: "p".into(),
            package_version: "0.12.0".into(),
            contract_version: "1".into(),
            scope_key: "s0".into(),
            vars: BTreeMap::new(),
            status: RunStatus::Ok,
            skipped: false,
            skip_reason: None,
            bronze_fingerprint: "path_stat:fnv1a64:aaaaaaaaaaaaaaaa".into(),
            pipeline_id: None,
            identity: BTreeMap::new(),
            dag_identity: None,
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
        let skip = RunReceipt {
            run_id: "run_skip".into(),
            status: RunStatus::Skipped,
            skipped: true,
            skip_reason: Some("unchanged".into()),
            bronze_fingerprint: "path_stat:fnv1a64:aaaaaaaaaaaaaaaa".into(),
            models_executed: 0,
            total_rows: 0,
            ..ok.clone()
        };
        skip.write(dir.path()).unwrap();
        let latest = RunReceipt::load_latest_for_scope(dir.path(), "s0").unwrap();
        assert_eq!(latest.status, RunStatus::Ok);
        assert_eq!(latest.run_id, "run_ok");
        assert!(RunReceipt::path_for(dir.path(), "run_skip").is_file());
    }

    #[test]
    fn identity_var_does_not_expand_in_scan_path() {
        let fm = StagingFrontmatter {
            scan_path: Some("lake/{slice}/raw".into()),
            ..Default::default()
        };
        let scope = RunScope::new().with_identity("slice", "hourly").unwrap();
        let e = apply_scope_to_frontmatter(&fm, &scope);
        assert_eq!(
            e.scan_path.as_deref(),
            Some("lake/{slice}/raw"),
            "identity vars must not template-expand"
        );
    }
}
