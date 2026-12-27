//! Keyed upsert merge, in memory.
//!
//! Run from workspace root:
//! ```bash
//! cargo bench -p rbt-datalake --bench keyed_upsert
//! # faster smoke:
//! RBT_UPSERT_BENCH_QUICK=1 cargo bench -p rbt-datalake --bench keyed_upsert
//! ```

use arrow::array::{Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use rbt::materializer::{upsert_batches, UpsertConfig};
use std::sync::Arc;
use std::time::Duration;

/// Rows `ids` of an entity table with two text and two number columns.
fn entities(ids: std::ops::Range<usize>, day: &str) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("entity_id", DataType::Utf8, false),
        Field::new("name", DataType::Utf8, true),
        Field::new("score", DataType::Int64, true),
        Field::new("rank", DataType::Int64, true),
        Field::new("last_seen", DataType::Utf8, true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from_iter_values(
                ids.clone().map(|i| format!("E{i:08}")),
            )),
            Arc::new(StringArray::from_iter_values(
                ids.clone().map(|i| format!("entity {i}")),
            )),
            // One row in three differs between days.
            Arc::new(Int64Array::from_iter_values(ids.clone().map(|i| {
                if i % 3 == 0 {
                    (i + day.len()) as i64
                } else {
                    i as i64
                }
            }))),
            Arc::new(Int64Array::from_iter_values(ids.clone().map(|i| i as i64))),
            Arc::new(StringArray::from_iter_values(ids.map(|_| day))),
        ],
    )
    .unwrap()
}

fn bench_merge(c: &mut Criterion) {
    let quick = std::env::var("RBT_UPSERT_BENCH_QUICK").is_ok_and(|v| v == "1");
    let cfg = UpsertConfig {
        unique_key: vec!["entity_id".into()],
        touch_columns: vec!["last_seen".into()],
        compare_columns: None,
    };
    let mut g = c.benchmark_group("keyed_upsert");
    g.sample_size(10);
    g.warm_up_time(Duration::from_millis(200));
    g.measurement_time(Duration::from_secs(1));
    let sizes: &[usize] = if quick { &[10_000] } else { &[10_000, 200_000] };
    for &n in sizes {
        let stored = entities(0..n, "monday");
        // Half as many incoming rows: most match a stored key, the rest are new.
        let incoming = entities(n * 3 / 5..n * 11 / 10, "wednesday");
        g.throughput(Throughput::Elements((n + n / 2) as u64));
        g.bench_with_input(BenchmarkId::new("merge", n), &n, |b, _| {
            b.iter(|| upsert_batches(&stored, &incoming, &cfg).unwrap())
        });
    }
    g.finish();
}

criterion_group!(benches, bench_merge);
criterion_main!(benches);
