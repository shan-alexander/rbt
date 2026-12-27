//! Keyed upsert materialization (RBT-A7) — Type-1 entity-grain tables.
//!
//! **Honest scope (v1):** collect SQL + existing Parquet into memory, upsert, atomic
//! full rewrite of a single parquet file. Guarded by [`DEFAULT_UPSERT_MAX_ROWS`].
//!
//! ## Semantics (per incoming row)
//!
//! 1. Key missing in store → **insert** full row  
//! 2. Key present and all `compare_columns` equal (NULL-safe) → **touch** only  
//! 3. Else → **update** all non-key columns from incoming (including touch)
//!
//! Peer keys not present in the incoming batch are **kept**.

use crate::core::frontmatter::StagingFrontmatter;
use crate::materializer::stream::{
    load_parquet_batches, write_parquet_batches_atomic, MaterializeWriteOptions, StreamWriteStats,
};
use crate::testing::{Assertion, RecordBatchValidator, ValidationResult};
use anyhow::{bail, Context, Result};
use arrow::array::{
    Array, ArrayRef, BooleanArray, Date32Array, Float32Array, Float64Array, Int16Array, Int32Array,
    Int64Array, Int8Array, LargeStringArray, StringArray, StringViewArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray, UInt32Array, UInt64Array,
};
use arrow::compute::concat_batches;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::Arc;

/// Default max rows (existing + incoming) before `E_RBT_UPSERT_TOO_LARGE`.
/// Override with env `RBT_UPSERT_MAX_ROWS`.
pub const DEFAULT_UPSERT_MAX_ROWS: usize = 2_000_000;

/// Upsert key / touch / compare configuration (from frontmatter).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpsertConfig {
    pub unique_key: Vec<String>,
    pub touch_columns: Vec<String>,
    /// When `None`, resolved at execute time to all non-key, non-touch schema columns.
    pub compare_columns: Option<Vec<String>>,
}

impl UpsertConfig {
    pub fn from_frontmatter(fm: &StagingFrontmatter) -> Result<Self> {
        // unique_key defaults to grain (natural key columns) when omitted.
        // Note: this is the *match columns*, not a surrogate-key hash of the grain
        // (surrogate SK generation is a separate epic — see roadmap RBT-A16).
        let unique_key: Vec<String> = fm
            .unique_key
            .clone()
            .or_else(|| fm.grain.clone())
            .unwrap_or_default()
            .into_iter()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();
        if unique_key.is_empty() {
            bail!(
                "E_RBT_UPSERT_KEY: materialization keyed_upsert requires unique_key: or grain: \
                 (e.g. grain: [entity_id] — unique_key defaults to grain when omitted)"
            );
        }

        let touch_columns: Vec<String> = fm
            .touch_columns
            .clone()
            .unwrap_or_default()
            .into_iter()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();

        let compare_columns = fm.compare_columns.as_ref().map(|cols| {
            cols.iter()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect::<Vec<_>>()
        });

        let key_set: HashSet<&str> = unique_key.iter().map(String::as_str).collect();
        let touch_set: HashSet<&str> = touch_columns.iter().map(String::as_str).collect();

        for t in &touch_columns {
            if key_set.contains(t.as_str()) {
                bail!(
                    "E_RBT_UPSERT_SCHEMA: touch_columns '{t}' overlaps unique_key — \
                     keys are immutable"
                );
            }
        }

        if let Some(ref cmp) = compare_columns {
            for c in cmp {
                if key_set.contains(c.as_str()) {
                    bail!("E_RBT_UPSERT_SCHEMA: compare_columns '{c}' overlaps unique_key");
                }
                if touch_set.contains(c.as_str()) {
                    bail!(
                        "E_RBT_UPSERT_SCHEMA: compare_columns '{c}' overlaps touch_columns \
                         (touch is not compared)"
                    );
                }
            }
        }

        // Dedup keys preserving order
        let mut seen = HashSet::new();
        let unique_key: Vec<String> = unique_key
            .into_iter()
            .filter(|k| seen.insert(k.clone()))
            .collect();

        Ok(Self {
            unique_key,
            touch_columns,
            compare_columns,
        })
    }

    /// Resolve compare columns against a schema (default = all non-key non-touch fields).
    ///
    /// Default excludes lineage `_rbt_*` columns and common SK suffixes (`*_sk`) so
    /// surrogate-key stamps do not force updates (ADR-009 / RBT-A7 polish).
    pub fn resolve_compare_columns(&self, schema: &Schema) -> Result<Vec<String>> {
        if let Some(ref explicit) = self.compare_columns {
            for c in explicit {
                if schema.index_of(c).is_err() {
                    bail!("E_RBT_UPSERT_SCHEMA: compare_columns '{c}' not found in result schema");
                }
            }
            return Ok(explicit.clone());
        }
        let key: HashSet<&str> = self.unique_key.iter().map(String::as_str).collect();
        let touch: HashSet<&str> = self.touch_columns.iter().map(String::as_str).collect();
        Ok(schema
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .filter(|n| {
                if key.contains(n.as_str()) || touch.contains(n.as_str()) {
                    return false;
                }
                // Lineage stamps
                if n.starts_with("_rbt_") {
                    return false;
                }
                // Conventional SK column names (entity_sk, symbol_sk, …)
                if n.ends_with("_sk") || n == "sk" {
                    return false;
                }
                true
            })
            .collect())
    }

    pub fn validate_schema(&self, schema: &Schema) -> Result<()> {
        for k in &self.unique_key {
            if schema.index_of(k).is_err() {
                bail!("E_RBT_UPSERT_KEY: unique_key column '{k}' missing from SQL result schema");
            }
        }
        for t in &self.touch_columns {
            if schema.index_of(t).is_err() {
                bail!("E_RBT_UPSERT_SCHEMA: touch_columns '{t}' missing from SQL result schema");
            }
        }
        let _ = self.resolve_compare_columns(schema)?;
        Ok(())
    }
}

/// Counters for receipt / ops (RBT-A7.6).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct UpsertStats {
    pub rows_inserted: usize,
    /// Non-key attributes changed (full non-key replace).
    pub rows_updated: usize,
    /// Compare equal → only touch columns applied.
    pub rows_touched: usize,
    /// Existing keys not present in incoming batch (kept as-is).
    pub rows_kept: usize,
    /// Final table row count after upsert.
    pub total_rows: usize,
}

/// Result of a pure in-memory upsert (no IO).
#[derive(Debug, Clone)]
pub struct UpsertResult {
    pub batch: RecordBatch,
    pub stats: UpsertStats,
}

fn upsert_max_rows() -> usize {
    std::env::var("RBT_UPSERT_MAX_ROWS")
        .ok()
        .and_then(|s| s.parse().ok())
        .filter(|&n| n > 0)
        .unwrap_or(DEFAULT_UPSERT_MAX_ROWS)
}

/// Concat batches; empty input → empty batch with `schema`.
pub fn concat_or_empty(schema: SchemaRef, batches: &[RecordBatch]) -> Result<RecordBatch> {
    if batches.is_empty() {
        return Ok(RecordBatch::new_empty(schema));
    }
    concat_batches(&schema, batches)
        .map_err(|e| anyhow::anyhow!("E_RBT_UPSERT_SCHEMA: concat batches: {e}"))
}

/// The match key of every row of a batch, back to back in one buffer.
struct RowKeys {
    bytes: Vec<u8>,
    /// Where each row's key ends (and the next one starts).
    ends: Vec<usize>,
}

impl RowKeys {
    /// NULL-safe: a NULL key part equals only NULL.
    fn encode(batch: &RecordBatch, key_idxs: &[usize]) -> Result<Self> {
        let mut keys = Self {
            bytes: Vec::with_capacity(batch.num_rows() * key_idxs.len() * 16),
            ends: Vec::with_capacity(batch.num_rows()),
        };
        for row in 0..batch.num_rows() {
            for &idx in key_idxs {
                let col = batch.column(idx);
                if col.is_null(row) {
                    keys.bytes.push(b'N');
                } else {
                    keys.bytes.push(b'V');
                    encode_scalar(col.as_ref(), row, &mut keys.bytes)?;
                }
            }
            keys.ends.push(keys.bytes.len());
        }
        Ok(keys)
    }

    fn get(&self, row: usize) -> &[u8] {
        let start = if row == 0 { 0 } else { self.ends[row - 1] };
        &self.bytes[start..self.ends[row]]
    }
}

fn utf8_value(col: &dyn Array, row: usize) -> Result<&str> {
    match col.data_type() {
        DataType::Utf8 => Ok(col
            .as_any()
            .downcast_ref::<StringArray>()
            .context("E_RBT_UPSERT_SCHEMA: utf8 downcast")?
            .value(row)),
        DataType::LargeUtf8 => Ok(col
            .as_any()
            .downcast_ref::<LargeStringArray>()
            .context("E_RBT_UPSERT_SCHEMA: large_utf8 downcast")?
            .value(row)),
        DataType::Utf8View => Ok(col
            .as_any()
            .downcast_ref::<StringViewArray>()
            .context("E_RBT_UPSERT_SCHEMA: utf8_view downcast")?
            .value(row)),
        other => bail!("E_RBT_UPSERT_SCHEMA: not a utf8 family type {other:?}"),
    }
}

fn encode_scalar(col: &dyn Array, row: usize, out: &mut Vec<u8>) -> Result<()> {
    match col.data_type() {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
            // Length first, so ("ab", "c") and ("a", "bc") stay different keys.
            let text = utf8_value(col, row)?;
            out.extend_from_slice(&(text.len() as u64).to_le_bytes());
            out.extend_from_slice(text.as_bytes());
        }
        DataType::Int64 => {
            let a = col.as_any().downcast_ref::<Int64Array>().unwrap();
            out.extend_from_slice(&a.value(row).to_le_bytes());
        }
        DataType::Int32 => {
            let a = col.as_any().downcast_ref::<Int32Array>().unwrap();
            out.extend_from_slice(&a.value(row).to_le_bytes());
        }
        DataType::Int16 => {
            let a = col.as_any().downcast_ref::<Int16Array>().unwrap();
            out.extend_from_slice(&a.value(row).to_le_bytes());
        }
        DataType::Int8 => {
            let a = col.as_any().downcast_ref::<Int8Array>().unwrap();
            out.push(a.value(row) as u8);
        }
        DataType::UInt64 => {
            let a = col.as_any().downcast_ref::<UInt64Array>().unwrap();
            out.extend_from_slice(&a.value(row).to_le_bytes());
        }
        DataType::UInt32 => {
            let a = col.as_any().downcast_ref::<UInt32Array>().unwrap();
            out.extend_from_slice(&a.value(row).to_le_bytes());
        }
        DataType::Float64 => {
            let a = col.as_any().downcast_ref::<Float64Array>().unwrap();
            out.extend_from_slice(&a.value(row).to_bits().to_le_bytes());
        }
        DataType::Float32 => {
            let a = col.as_any().downcast_ref::<Float32Array>().unwrap();
            out.extend_from_slice(&a.value(row).to_bits().to_le_bytes());
        }
        DataType::Boolean => {
            let a = col.as_any().downcast_ref::<BooleanArray>().unwrap();
            out.push(if a.value(row) { 1 } else { 0 });
        }
        DataType::Date32 => {
            let a = col.as_any().downcast_ref::<Date32Array>().unwrap();
            out.extend_from_slice(&a.value(row).to_le_bytes());
        }
        DataType::Timestamp(unit, _) => {
            let v = match unit {
                arrow::datatypes::TimeUnit::Second => col
                    .as_any()
                    .downcast_ref::<TimestampSecondArray>()
                    .unwrap()
                    .value(row),
                arrow::datatypes::TimeUnit::Millisecond => col
                    .as_any()
                    .downcast_ref::<TimestampMillisecondArray>()
                    .unwrap()
                    .value(row),
                arrow::datatypes::TimeUnit::Microsecond => col
                    .as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .unwrap()
                    .value(row),
                arrow::datatypes::TimeUnit::Nanosecond => col
                    .as_any()
                    .downcast_ref::<TimestampNanosecondArray>()
                    .unwrap()
                    .value(row),
            };
            out.extend_from_slice(&v.to_le_bytes());
        }
        other => bail!(
            "E_RBT_UPSERT_SCHEMA: unique_key / compare column type {other:?} not supported \
             for keyed upsert (use utf8|int*|float*|bool|date32|timestamp)"
        ),
    }
    Ok(())
}

/// NULL-safe equality of one column at two row indices (possibly different batches).
fn scalar_eq(a: &dyn Array, ra: usize, b: &dyn Array, rb: usize) -> Result<bool> {
    let an = a.is_null(ra);
    let bn = b.is_null(rb);
    if an && bn {
        return Ok(true);
    }
    if an || bn {
        return Ok(false);
    }
    if a.data_type() != b.data_type() {
        bail!(
            "E_RBT_UPSERT_SCHEMA: compare type mismatch {:?} vs {:?}",
            a.data_type(),
            b.data_type()
        );
    }
    match a.data_type() {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
            Ok(utf8_value(a, ra)? == utf8_value(b, rb)?)
        }
        DataType::Int64 => {
            let aa = a.as_any().downcast_ref::<Int64Array>().unwrap();
            let bb = b.as_any().downcast_ref::<Int64Array>().unwrap();
            Ok(aa.value(ra) == bb.value(rb))
        }
        DataType::Int32 => {
            let aa = a.as_any().downcast_ref::<Int32Array>().unwrap();
            let bb = b.as_any().downcast_ref::<Int32Array>().unwrap();
            Ok(aa.value(ra) == bb.value(rb))
        }
        DataType::Date32 => {
            let aa = a.as_any().downcast_ref::<Date32Array>().unwrap();
            let bb = b.as_any().downcast_ref::<Date32Array>().unwrap();
            Ok(aa.value(ra) == bb.value(rb))
        }
        DataType::Timestamp(unit, _) => {
            let va = match unit {
                arrow::datatypes::TimeUnit::Second => a
                    .as_any()
                    .downcast_ref::<TimestampSecondArray>()
                    .unwrap()
                    .value(ra),
                arrow::datatypes::TimeUnit::Millisecond => a
                    .as_any()
                    .downcast_ref::<TimestampMillisecondArray>()
                    .unwrap()
                    .value(ra),
                arrow::datatypes::TimeUnit::Microsecond => a
                    .as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .unwrap()
                    .value(ra),
                arrow::datatypes::TimeUnit::Nanosecond => a
                    .as_any()
                    .downcast_ref::<TimestampNanosecondArray>()
                    .unwrap()
                    .value(ra),
            };
            let vb = match unit {
                arrow::datatypes::TimeUnit::Second => b
                    .as_any()
                    .downcast_ref::<TimestampSecondArray>()
                    .unwrap()
                    .value(rb),
                arrow::datatypes::TimeUnit::Millisecond => b
                    .as_any()
                    .downcast_ref::<TimestampMillisecondArray>()
                    .unwrap()
                    .value(rb),
                arrow::datatypes::TimeUnit::Microsecond => b
                    .as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .unwrap()
                    .value(rb),
                arrow::datatypes::TimeUnit::Nanosecond => b
                    .as_any()
                    .downcast_ref::<TimestampNanosecondArray>()
                    .unwrap()
                    .value(rb),
            };
            Ok(va == vb)
        }
        DataType::Int16 => {
            let aa = a.as_any().downcast_ref::<Int16Array>().unwrap();
            let bb = b.as_any().downcast_ref::<Int16Array>().unwrap();
            Ok(aa.value(ra) == bb.value(rb))
        }
        DataType::Int8 => {
            let aa = a.as_any().downcast_ref::<Int8Array>().unwrap();
            let bb = b.as_any().downcast_ref::<Int8Array>().unwrap();
            Ok(aa.value(ra) == bb.value(rb))
        }
        DataType::UInt64 => {
            let aa = a.as_any().downcast_ref::<UInt64Array>().unwrap();
            let bb = b.as_any().downcast_ref::<UInt64Array>().unwrap();
            Ok(aa.value(ra) == bb.value(rb))
        }
        DataType::UInt32 => {
            let aa = a.as_any().downcast_ref::<UInt32Array>().unwrap();
            let bb = b.as_any().downcast_ref::<UInt32Array>().unwrap();
            Ok(aa.value(ra) == bb.value(rb))
        }
        DataType::Float64 => {
            let aa = a.as_any().downcast_ref::<Float64Array>().unwrap();
            let bb = b.as_any().downcast_ref::<Float64Array>().unwrap();
            Ok(aa.value(ra).to_bits() == bb.value(rb).to_bits())
        }
        DataType::Float32 => {
            let aa = a.as_any().downcast_ref::<Float32Array>().unwrap();
            let bb = b.as_any().downcast_ref::<Float32Array>().unwrap();
            Ok(aa.value(ra).to_bits() == bb.value(rb).to_bits())
        }
        DataType::Boolean => {
            let aa = a.as_any().downcast_ref::<BooleanArray>().unwrap();
            let bb = b.as_any().downcast_ref::<BooleanArray>().unwrap();
            Ok(aa.value(ra) == bb.value(rb))
        }
        other => bail!("E_RBT_UPSERT_SCHEMA: compare type {other:?} not supported"),
    }
}

/// Merge schemas: existing fields first, then any new fields from incoming.
///
/// A field that only one side has can be NULL in the result: stored rows have no
/// value for a new column, and inserted rows none for a dropped one.
fn merge_schemas(existing: &Schema, incoming: &Schema) -> SchemaRef {
    let mut fields: Vec<Field> = Vec::with_capacity(existing.fields().len());
    for old in existing.fields() {
        let nullable = match incoming.field_with_name(old.name()) {
            Ok(new) => old.is_nullable() || new.is_nullable(),
            Err(_) => true,
        };
        fields.push(old.as_ref().clone().with_nullable(nullable));
    }
    let mut seen: HashSet<&str> = existing
        .fields()
        .iter()
        .map(|f| f.name().as_str())
        .collect();
    for new in incoming.fields() {
        if seen.insert(new.name()) {
            fields.push(new.as_ref().clone().with_nullable(true));
        }
    }
    Arc::new(Schema::new(fields))
}

/// Which stored and incoming row each result row is made from, one entry per
/// result row in each list.
struct MergePlan {
    /// Row in the stored table; `None` for an inserted key.
    existing: Vec<Option<usize>>,
    /// Row in the incoming batch; `None` for a kept key.
    incoming: Vec<Option<usize>>,
    /// For keys on both sides: a compared column differs.
    changed: Vec<bool>,
}

impl MergePlan {
    /// Match rows by key: stored keys in their order, then new keys in theirs.
    fn match_keys(existing: &RowKeys, incoming: &RowKeys, unique_key: &[String]) -> Result<Self> {
        let mut plan = Self {
            existing: Vec::with_capacity(existing.ends.len()),
            incoming: Vec::with_capacity(existing.ends.len()),
            changed: Vec::new(),
        };
        let mut slots: HashMap<&[u8], usize> =
            HashMap::with_capacity(existing.ends.len().max(incoming.ends.len()));
        for row in 0..existing.ends.len() {
            match slots.entry(existing.get(row)) {
                // Last existing wins if duplicate keys in store (shouldn't happen)
                Entry::Occupied(slot) => plan.existing[*slot.get()] = Some(row),
                Entry::Vacant(slot) => {
                    slot.insert(plan.existing.len());
                    plan.existing.push(Some(row));
                    plan.incoming.push(None);
                }
            }
        }
        for row in 0..incoming.ends.len() {
            let earlier = match slots.entry(incoming.get(row)) {
                Entry::Occupied(slot) => plan.incoming[*slot.get()].replace(row),
                Entry::Vacant(slot) => {
                    slot.insert(plan.existing.len());
                    plan.existing.push(None);
                    plan.incoming.push(Some(row));
                    None
                }
            };
            // Fail closed on duplicate keys in the candidate batch (no silent last-wins).
            if earlier.is_some() {
                bail!(
                    "E_RBT_UPSERT_KEY: duplicate unique_key in incoming candidate batch at row {row}. \
                     Candidate SQL must be unique on {unique_key:?}. Fix with latest-per-key \
                     (ROW_NUMBER / QUALIFY) in a transform before keyed_upsert."
                );
            }
        }
        plan.changed = vec![false; plan.existing.len()];
        Ok(plan)
    }

    /// Mark the keys on both sides whose values in this column differ.
    fn compare_column(&mut self, existing: Option<&ArrayRef>, incoming: &ArrayRef) -> Result<()> {
        for slot in 0..self.changed.len() {
            let (Some(old_row), Some(new_row)) = (self.existing[slot], self.incoming[slot]) else {
                continue;
            };
            if self.changed[slot] {
                continue;
            }
            let equal = match existing {
                Some(existing) => {
                    scalar_eq(existing.as_ref(), old_row, incoming.as_ref(), new_row)?
                }
                // A new column: stored rows count as NULL.
                None => incoming.is_null(new_row),
            };
            self.changed[slot] = !equal;
        }
        Ok(())
    }

    fn stats(&self) -> UpsertStats {
        let mut stats = UpsertStats {
            total_rows: self.changed.len(),
            ..Default::default()
        };
        for slot in 0..self.changed.len() {
            let count = match (self.existing[slot], self.incoming[slot]) {
                (None, _) => &mut stats.rows_inserted,
                (_, None) => &mut stats.rows_kept,
                _ if self.changed[slot] => &mut stats.rows_updated,
                _ => &mut stats.rows_touched,
            };
            *count += 1;
        }
        stats
    }

    /// Build one result column. `overwrite` says whether a key on both sides
    /// takes the incoming value, given whether it changed.
    fn build_column(
        &self,
        field: &Field,
        existing: Option<&ArrayRef>,
        incoming: Option<&ArrayRef>,
        overwrite: impl Fn(bool) -> bool,
    ) -> Result<ArrayRef> {
        // (side, row): 0 is the stored table, 1 the incoming batch.
        let mut picks: Vec<(usize, usize)> = Vec::with_capacity(self.changed.len());
        for slot in 0..self.changed.len() {
            picks.push(match (self.existing[slot], self.incoming[slot]) {
                (Some(old), Some(_)) if incoming.is_none() || !overwrite(self.changed[slot]) => {
                    (0, old)
                }
                (_, Some(new)) => (1, new),
                (Some(old), None) => (0, old),
                (None, None) => unreachable!("a result row has a source"),
            });
        }
        // A side without this column supplies a single NULL.
        let null = arrow::array::new_null_array(field.data_type(), 1);
        let mut sides = [&null, &null];
        for (side, column) in [existing, incoming].into_iter().enumerate() {
            match column {
                Some(column) if column.data_type() == field.data_type() => sides[side] = column,
                Some(column) if picks.iter().any(|&(from, _)| from == side) => bail!(
                    "E_RBT_UPSERT_SCHEMA: column '{}' is {:?} in the stored table but {:?} in the \
                     SQL result",
                    field.name(),
                    field.data_type(),
                    column.data_type()
                ),
                Some(_) => {}
                None => {
                    for pick in picks.iter_mut().filter(|(from, _)| *from == side) {
                        pick.1 = 0;
                    }
                }
            }
        }
        arrow::compute::interleave(&sides.map(|side| side.as_ref()), &picks)
            .map_err(|e| anyhow::anyhow!("E_RBT_UPSERT_SCHEMA: merge column {}: {e}", field.name()))
    }
}

/// Pure in-memory Type-1 upsert (RBT-A7.3).
///
/// `existing` may be empty. `incoming` is the SQL result for this run.
/// Output order: existing key order (stable), then newly inserted keys in
/// incoming encounter order.
///
/// Works a column at a time: rows are matched by key once, then each result
/// column is copied from the stored and the incoming column in one pass.
pub fn upsert_batches(
    existing: &RecordBatch,
    incoming: &RecordBatch,
    cfg: &UpsertConfig,
) -> Result<UpsertResult> {
    cfg.validate_schema(incoming.schema().as_ref())?;
    // Existing may be empty schema; if non-empty, keys must exist
    if existing.num_rows() > 0 {
        for k in &cfg.unique_key {
            if existing.schema().index_of(k).is_err() {
                bail!(
                    "E_RBT_UPSERT_KEY: unique_key column '{k}' missing from existing table schema"
                );
            }
        }
    }

    let compare = cfg.resolve_compare_columns(incoming.schema().as_ref())?;
    let out_schema = if existing.num_columns() == 0 {
        incoming.schema()
    } else {
        merge_schemas(existing.schema().as_ref(), incoming.schema().as_ref())
    };

    let max = upsert_max_rows();
    let total_in = existing.num_rows().saturating_add(incoming.num_rows());
    if total_in > max {
        bail!(
            "E_RBT_UPSERT_TOO_LARGE: existing {} + incoming {} rows exceeds max {max} \
             (set RBT_UPSERT_MAX_ROWS to raise; v1 is in-memory collect)",
            existing.num_rows(),
            incoming.num_rows()
        );
    }

    let in_key_idxs: Vec<usize> = cfg
        .unique_key
        .iter()
        .map(|k| incoming.schema().index_of(k).unwrap())
        .collect();

    let ex_key_idxs: Vec<usize> = if existing.num_rows() > 0 {
        cfg.unique_key
            .iter()
            .map(|k| existing.schema().index_of(k).unwrap())
            .collect()
    } else {
        Vec::new()
    };
    let existing_keys = RowKeys::encode(existing, &ex_key_idxs)?;
    let incoming_keys = RowKeys::encode(incoming, &in_key_idxs)?;
    let mut plan = MergePlan::match_keys(&existing_keys, &incoming_keys, &cfg.unique_key)?;

    for name in &compare {
        let new = incoming.column_by_name(name).with_context(|| {
            format!("E_RBT_UPSERT_SCHEMA: compare col '{name}' missing on incoming")
        })?;
        plan.compare_column(existing.column_by_name(name), new)
            .with_context(|| format!("E_RBT_UPSERT_SCHEMA: compare column '{name}'"))?;
    }

    let key: HashSet<&str> = cfg.unique_key.iter().map(String::as_str).collect();
    let touch: HashSet<&str> = cfg.touch_columns.iter().map(String::as_str).collect();
    let mut columns = Vec::with_capacity(out_schema.fields().len());
    for field in out_schema.fields() {
        let name = field.name().as_str();
        // Keys are immutable, touch columns always follow the incoming row, and
        // the rest only when a compared column changed.
        let (is_key, is_touch) = (key.contains(name), touch.contains(name));
        columns.push(plan.build_column(
            field,
            existing.column_by_name(name),
            incoming.column_by_name(name),
            |changed| !is_key && (is_touch || changed),
        )?);
    }
    let batch = RecordBatch::try_new(out_schema, columns)
        .context("E_RBT_UPSERT_SCHEMA: assemble upsert batch")?;
    Ok(UpsertResult {
        batch,
        stats: plan.stats(),
    })
}

/// Load existing parquet (if any), upsert with SQL batches, atomic write.
pub fn materialize_keyed_upsert(
    dest_parquet: &Path,
    incoming: &[RecordBatch],
    cfg: &UpsertConfig,
    opts: &MaterializeWriteOptions,
    assertions: &[Assertion],
) -> Result<(StreamWriteStats, UpsertStats)> {
    if incoming.is_empty() {
        // No SQL batches — still need schema; fail closed unless empty existing
        if !dest_parquet.exists() {
            bail!(
                "E_RBT_UPSERT_SCHEMA: keyed_upsert produced zero batches and no existing table \
                 at {}",
                dest_parquet.display()
            );
        }
        // Keep existing as-is (no-op run)
        let existing = load_parquet_batches(dest_parquet)?;
        let rows: usize = existing.iter().map(|b| b.num_rows()).sum();
        let validation = if assertions.is_empty() {
            ValidationResult {
                total_rows: rows,
                passed_assertions: 0,
                failed_assertions: 0,
                errors: Vec::new(),
            }
        } else {
            RecordBatchValidator::validate_batches(&existing, assertions)
        };
        let kept = UpsertStats {
            rows_kept: rows,
            total_rows: rows,
            ..Default::default()
        };
        return Ok((
            StreamWriteStats {
                rows,
                batches: existing.len(),
                path: dest_parquet.to_path_buf(),
                bytes_written: dest_parquet.metadata().map(|m| m.len()).unwrap_or(0),
                validation,
            },
            kept,
        ));
    }

    let in_schema = incoming[0].schema();
    for (i, b) in incoming.iter().enumerate().skip(1) {
        if b.schema().as_ref() != in_schema.as_ref() {
            bail!("E_RBT_UPSERT_SCHEMA: incoming batch {i} schema mismatch");
        }
    }
    let incoming_batch = concat_or_empty(in_schema.clone(), incoming)?;

    let existing_batch = if dest_parquet.is_file() {
        let batches = load_parquet_batches(dest_parquet).with_context(|| {
            format!(
                "E_RBT_UPSERT_SCHEMA: read existing {}",
                dest_parquet.display()
            )
        })?;
        if batches.is_empty() {
            RecordBatch::new_empty(in_schema.clone())
        } else {
            let sch = batches[0].schema();
            concat_or_empty(sch, &batches)?
        }
    } else {
        RecordBatch::new_empty(in_schema.clone())
    };

    let result = upsert_batches(&existing_batch, &incoming_batch, cfg)?;
    // ADR-009 / A16: stamp SK (+ optional Unknown) after merge — hash or MIISK registry.
    let mut out_batch = result.batch;
    if let Some(ref sk) = opts.surrogate_key {
        out_batch = crate::engine::surrogate_key::apply_surrogate_key(&out_batch, sk)
            .with_context(|| format!("E_RBT_SK: keyed_upsert stamp '{}' failed", sk.column))?;
    }
    let mut stats = result.stats;
    stats.total_rows = out_batch.num_rows();
    let out_batches = vec![out_batch];

    let validation = if assertions.is_empty() {
        ValidationResult {
            total_rows: stats.total_rows,
            passed_assertions: 0,
            failed_assertions: 0,
            errors: Vec::new(),
        }
    } else {
        RecordBatchValidator::validate_batches(&out_batches, assertions)
    };

    if validation.failed_assertions > 0 && opts.fail_fast_assertions {
        bail!(
            "E_RBT_MATERIALIZE_ASSERT: keyed_upsert assertions failed: {}",
            validation.errors.join("; ")
        );
    }

    let rows = write_parquet_batches_atomic(&out_batches, dest_parquet, opts)?;
    let bytes = dest_parquet.metadata().map(|m| m.len()).unwrap_or(0);
    Ok((
        StreamWriteStats {
            rows,
            batches: 1,
            path: dest_parquet.to_path_buf(),
            bytes_written: bytes,
            validation,
        },
        stats,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::surrogate_key::{SkAlgo, SkEncoding, SurrogateKeyConfig};
    use arrow::array::{Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};

    fn batch_entities(rows: &[(&str, &str, &str)]) -> RecordBatch {
        // entity_id, attr, last_seen
        let schema = Arc::new(Schema::new(vec![
            Field::new("entity_id", DataType::Utf8, true),
            Field::new("attr", DataType::Utf8, true),
            Field::new("last_seen", DataType::Utf8, true),
        ]));
        let e: Vec<&str> = rows.iter().map(|r| r.0).collect();
        let a: Vec<&str> = rows.iter().map(|r| r.1).collect();
        let t: Vec<&str> = rows.iter().map(|r| r.2).collect();
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(e)),
                Arc::new(StringArray::from(a)),
                Arc::new(StringArray::from(t)),
            ],
        )
        .unwrap()
    }

    fn cfg() -> UpsertConfig {
        UpsertConfig {
            unique_key: vec!["entity_id".into()],
            touch_columns: vec!["last_seen".into()],
            compare_columns: Some(vec!["attr".into()]),
        }
    }

    #[test]
    fn insert_new_keys() {
        let existing = RecordBatch::new_empty(batch_entities(&[]).schema());
        let incoming = batch_entities(&[("a", "x", "d1"), ("b", "y", "d1")]);
        let r = upsert_batches(&existing, &incoming, &cfg()).unwrap();
        assert_eq!(r.stats.rows_inserted, 2);
        assert_eq!(r.stats.total_rows, 2);
        assert_eq!(r.batch.num_rows(), 2);
    }

    #[test]
    fn touch_only_when_attrs_equal() {
        let existing = batch_entities(&[("a", "x", "d1"), ("b", "y", "d1")]);
        let incoming = batch_entities(&[("a", "x", "d2")]); // same attr, new touch
        let r = upsert_batches(&existing, &incoming, &cfg()).unwrap();
        assert_eq!(r.stats.rows_touched, 1);
        assert_eq!(r.stats.rows_updated, 0);
        assert_eq!(r.stats.rows_inserted, 0);
        assert_eq!(r.stats.rows_kept, 1);
        assert_eq!(r.stats.total_rows, 2);
        // Find entity a
        let ids = r
            .batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let attrs = r
            .batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let seen = r
            .batch
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let mut found = false;
        for i in 0..r.batch.num_rows() {
            if ids.value(i) == "a" {
                assert_eq!(attrs.value(i), "x");
                assert_eq!(seen.value(i), "d2");
                found = true;
            }
            if ids.value(i) == "b" {
                assert_eq!(seen.value(i), "d1");
            }
        }
        assert!(found);
    }

    #[test]
    fn update_when_attrs_change() {
        let existing = batch_entities(&[("a", "x", "d1")]);
        let incoming = batch_entities(&[("a", "z", "d2")]);
        let r = upsert_batches(&existing, &incoming, &cfg()).unwrap();
        assert_eq!(r.stats.rows_updated, 1);
        assert_eq!(r.stats.rows_touched, 0);
        let attrs = r
            .batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(attrs.value(0), "z");
    }

    #[test]
    fn multi_key_unique() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("entity", DataType::Utf8, true),
            Field::new("region", DataType::Utf8, true),
            Field::new("v", DataType::Int64, true),
            Field::new("seen", DataType::Utf8, true),
        ]));
        let existing = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["a", "a"])),
                Arc::new(StringArray::from(vec!["us", "eu"])),
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec!["d1", "d1"])),
            ],
        )
        .unwrap();
        let incoming = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["a"])),
                Arc::new(StringArray::from(vec!["us"])),
                Arc::new(Int64Array::from(vec![1])), // same v → touch
                Arc::new(StringArray::from(vec!["d9"])),
            ],
        )
        .unwrap();
        let cfg = UpsertConfig {
            unique_key: vec!["entity".into(), "region".into()],
            touch_columns: vec!["seen".into()],
            compare_columns: Some(vec!["v".into()]),
        };
        let r = upsert_batches(&existing, &incoming, &cfg).unwrap();
        assert_eq!(r.stats.rows_touched, 1);
        assert_eq!(r.stats.total_rows, 2);
    }

    #[test]
    fn missing_unique_key_errors() {
        let fm = StagingFrontmatter {
            materialization: Some("keyed_upsert".into()),
            ..Default::default()
        };
        let err = UpsertConfig::from_frontmatter(&fm).unwrap_err().to_string();
        assert!(err.contains("E_RBT_UPSERT_KEY"));
    }

    #[test]
    fn unique_key_defaults_to_grain() {
        let fm = StagingFrontmatter {
            grain: Some(vec!["entity_id".into()]),
            touch_columns: Some(vec!["last_seen".into()]),
            ..Default::default()
        };
        let cfg = UpsertConfig::from_frontmatter(&fm).unwrap();
        assert_eq!(cfg.unique_key, vec!["entity_id"]);
    }

    #[test]
    fn duplicate_incoming_keys_fail_closed() {
        let existing = RecordBatch::new_empty(batch_entities(&[]).schema());
        let incoming = batch_entities(&[("a", "x", "d1"), ("a", "y", "d2")]);
        let err = upsert_batches(&existing, &incoming, &cfg())
            .unwrap_err()
            .to_string();
        assert!(err.contains("E_RBT_UPSERT_KEY"));
        assert!(err.contains("duplicate"));
    }

    #[test]
    fn null_safe_compare() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, true),
            Field::new("attr", DataType::Utf8, true),
            Field::new("seen", DataType::Utf8, true),
        ]));
        let existing = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec![Some("a")])),
                Arc::new(StringArray::from(vec![None::<&str>])),
                Arc::new(StringArray::from(vec![Some("d1")])),
            ],
        )
        .unwrap();
        let incoming = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec![Some("a")])),
                Arc::new(StringArray::from(vec![None::<&str>])),
                Arc::new(StringArray::from(vec![Some("d2")])),
            ],
        )
        .unwrap();
        let cfg = UpsertConfig {
            unique_key: vec!["id".into()],
            touch_columns: vec!["seen".into()],
            compare_columns: Some(vec!["attr".into()]),
        };
        let r = upsert_batches(&existing, &incoming, &cfg).unwrap();
        assert_eq!(r.stats.rows_touched, 1);
    }

    #[test]
    fn keyed_upsert_stamps_miisk_and_reuses_registry() {
        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("dim.parquet");
        let reg = dir.path().join("sk_registry").join("dim.parquet");
        let incoming = batch_entities(&[("a", "x", "d1"), ("b", "y", "d1")]);
        let sk = SurrogateKeyConfig {
            column: "entity_sk".into(),
            algo: SkAlgo::Integer,
            encoding: SkEncoding::Binary,
            grain_cols: vec!["entity_id".into()],
            unknown_member: false,
            registry_path: Some(reg.clone()),
        };
        let opts = MaterializeWriteOptions::default().with_surrogate_key(sk.clone());
        let (_stats, u1) =
            materialize_keyed_upsert(&dest, &[incoming], &cfg(), &opts, &[]).unwrap();
        assert_eq!(u1.rows_inserted, 2);
        let loaded = load_parquet_batches(&dest).unwrap();
        let batch = &loaded[0];
        let sk_idx = batch.schema().index_of("entity_sk").unwrap();
        let sks = batch
            .column(sk_idx)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert!(sks.values().contains(&1));
        assert!(sks.values().contains(&2));
        assert!(!sks.values().contains(&0));

        // Second run: update a, insert c — a/b keep SKs from registry
        let incoming2 = batch_entities(&[("a", "x2", "d2"), ("c", "z", "d2")]);
        let (_s2, u2) = materialize_keyed_upsert(&dest, &[incoming2], &cfg(), &opts, &[]).unwrap();
        assert_eq!(u2.rows_inserted, 1);
        assert_eq!(u2.rows_updated, 1);
        assert_eq!(u2.rows_kept, 1); // b kept
        let loaded2 = load_parquet_batches(&dest).unwrap();
        let b2 = &loaded2[0];
        let sk_idx = b2.schema().index_of("entity_sk").unwrap();
        let sks2 = b2
            .column(sk_idx)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let e_idx = b2.schema().index_of("entity_id").unwrap();
        let ents = b2
            .column(e_idx)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let mut map = std::collections::HashMap::new();
        for i in 0..b2.num_rows() {
            if ents.is_null(i) {
                continue;
            }
            map.insert(ents.value(i).to_string(), sks2.value(i));
        }
        assert_eq!(map.get("a"), Some(&1));
        assert_eq!(map.get("b"), Some(&2));
        assert_eq!(map.get("c"), Some(&3));
        assert!(reg.is_file());

        // Unknown member: ensure single zero SK row when requested
        let mut sk_unk = sk.clone();
        sk_unk.unknown_member = true;
        let opts_unk = MaterializeWriteOptions::default().with_surrogate_key(sk_unk);
        let incoming3 = batch_entities(&[("a", "x2", "d3")]);
        let _ = materialize_keyed_upsert(&dest, &[incoming3], &cfg(), &opts_unk, &[]).unwrap();
        let loaded3 = load_parquet_batches(&dest).unwrap();
        let b3 = &loaded3[0];
        let sks3 = b3
            .column(b3.schema().index_of("entity_sk").unwrap())
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let zeros = sks3.values().iter().filter(|&&v| v == 0).count();
        assert_eq!(zeros, 1);
    }

    #[test]
    fn default_compare_excludes_sk_suffix() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("entity_id", DataType::Utf8, true),
            Field::new("attr", DataType::Utf8, true),
            Field::new("entity_sk", DataType::Int64, true),
            Field::new("_rbt_run_id", DataType::Utf8, true),
        ]));
        let cfg = UpsertConfig {
            unique_key: vec!["entity_id".into()],
            touch_columns: vec![],
            compare_columns: None,
        };
        let cols = cfg.resolve_compare_columns(&schema).unwrap();
        assert_eq!(cols, vec!["attr".to_string()]);
    }

    fn text_cols(cols: &[(&str, &[&str])]) -> RecordBatch {
        // Every field is NOT NULL, as DataFusion reports literals and COALESCE.
        let schema = Schema::new(
            cols.iter()
                .map(|(name, _)| Field::new(*name, DataType::Utf8, false))
                .collect::<Vec<_>>(),
        );
        let columns = cols
            .iter()
            .map(|(_, values)| Arc::new(StringArray::from(values.to_vec())) as ArrayRef)
            .collect();
        RecordBatch::try_new(Arc::new(schema), columns).unwrap()
    }

    fn values<'a>(batch: &'a RecordBatch, name: &str) -> Vec<Option<&'a str>> {
        let col = batch.column_by_name(name).unwrap();
        col.as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .iter()
            .collect()
    }

    fn keyed_on(unique_key: &[&str]) -> UpsertConfig {
        UpsertConfig {
            unique_key: unique_key.iter().map(|k| k.to_string()).collect(),
            touch_columns: vec![],
            compare_columns: None,
        }
    }

    #[test]
    fn keys_that_join_to_the_same_text_stay_apart() {
        // 0x1f used to separate key parts, so these two rows were one key.
        let existing = text_cols(&[("a", &["x\u{1f}Vy"]), ("b", &["z"]), ("v", &["old"])]);
        let incoming = text_cols(&[("a", &["x"]), ("b", &["y\u{1f}Vz"]), ("v", &["new"])]);
        let r = upsert_batches(&existing, &incoming, &keyed_on(&["a", "b"])).unwrap();
        assert_eq!((r.stats.rows_kept, r.stats.rows_inserted), (1, 1));
        assert_eq!(values(&r.batch, "v"), [Some("old"), Some("new")]);
    }

    #[test]
    fn a_not_null_column_can_be_added_or_dropped() {
        let two = text_cols(&[("id", &["a", "b"]), ("gone", &["1", "2"])]);
        let new = text_cols(&[("id", &["b", "c"]), ("added", &["x", "y"])]);
        let r = upsert_batches(&two, &new, &keyed_on(&["id"])).unwrap();
        assert_eq!(values(&r.batch, "id"), [Some("a"), Some("b"), Some("c")]);
        assert_eq!(values(&r.batch, "gone"), [Some("1"), Some("2"), None]);
        assert_eq!(values(&r.batch, "added"), [None, Some("x"), Some("y")]);
        let schema = r.batch.schema();
        assert!(!schema.field_with_name("id").unwrap().is_nullable());
        assert!(schema.field_with_name("added").unwrap().is_nullable());
    }

    #[test]
    fn result_keeps_key_order_and_each_rows_source() {
        let existing = batch_entities(&[
            ("a", "1", "d1"),
            ("b", "1", "d1"),
            ("c", "1", "d1"),
            ("d", "1", "d1"),
        ]);
        let incoming = batch_entities(&[("z", "1", "d2"), ("c", "2", "d2"), ("b", "1", "d2")]);
        let mut cfg = cfg();
        // Rows whose compared columns are equal keep their other columns.
        cfg.compare_columns = Some(vec!["attr".into()]);
        let r = upsert_batches(&existing, &incoming, &cfg).unwrap();
        let ids = values(&r.batch, "entity_id");
        assert_eq!(ids, [Some("a"), Some("b"), Some("c"), Some("d"), Some("z")]);
        let attrs = values(&r.batch, "attr");
        assert_eq!(
            attrs,
            [Some("1"), Some("1"), Some("2"), Some("1"), Some("1")]
        );
        assert_eq!(
            r.stats,
            UpsertStats {
                rows_inserted: 1,
                rows_updated: 1,
                rows_touched: 1,
                rows_kept: 2,
                total_rows: 5,
            }
        );
    }

    #[test]
    fn a_column_that_changed_type_is_named_in_the_error() {
        let existing = text_cols(&[("id", &["a"]), ("n", &["1"])]);
        let schema = Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("n", DataType::Int64, false),
        ]);
        let columns: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from(vec!["b"])),
            Arc::new(Int64Array::from(vec![1])),
        ];
        let incoming = RecordBatch::try_new(Arc::new(schema), columns).unwrap();
        let err = upsert_batches(&existing, &incoming, &keyed_on(&["id"])).unwrap_err();
        let err = err.to_string();
        assert!(err.contains("E_RBT_UPSERT_SCHEMA: column 'n'"), "{err}");
    }
}
