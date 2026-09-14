---
tags: [plan, skip, embed, library, receipts, RbtError]
node_type: plan
status: done
aliases:
  - rbt-datalake skip identity and library surface
  - L0 skip identity
  - host learnings 2026-09-14
---
# Skip identity + library surface (host letter 2026-09-14)

**Status:** done (shipped in **0.13.0**)  
**Baseline:** rbt-datalake **0.12.0**  
**ADRs:** [[ADR-010 Skip identity, receipts, and DAG-of-DAGs]] ·
[[ADR-011 Library surface — prelude, typed errors, session ownership]]  
**Input:** wild host letter (skip identity, DAG-of-DAGs, shared dims) blended with
internal library review (prelude, `RbtError`, `from_session`).  
**Complements:** [[Partition work units and concurrent scheduler]] (RBT-C) — do
**not** collapse this into `--jobs` on a mega DAG.

RBT-C = in-DAG partitions. This plan = **skip identity, receipts, composing DAGs,
typed library errors**.

---

## Blend / priority (locked)

Host letter is **all high value**. Internal review numbers:

| Review # | Keep? | Notes |
|----------|-------|--------|
| **1 prelude / façade** | **P0** | `rbt::prelude` |
| **3 `RbtError`** | **P0** | stop string-matching `E_RBT_*` |
| 2 private fields / `#[non_exhaustive]` | P2 | start on new skip types |
| 4 engine-owned adapters | P2 | process global remains fallback |
| 5 `from_session` | P1 | |
| 6 Cargo `sql`/`parquet` markers | **deferred** | features do not strip DataFusion; not this epic |

Host P0–P2 from the letter map onto L0/L1 below.

---

## L0 — Honesty and skip correctness

- [x] ADR-010 / ADR-011 written
- [x] **`latest_` = last `Ok` only** (`Skipped` must not evict the baseline)
- [x] Document skip as pipeline-level (EMBEDDING + `plan_skip` rustdoc)
- [x] Keep tier logs honest (serial vs concurrent)

## L1 — Skip identity hosts should not fake

- [x] `RunScope::pipeline_id` in skip `scope_key`
- [x] `RunScope::with_identity` — fingerprint + key, **no** `{var}` expansion
- [x] Fail-closed if identity key also in `vars`
- [x] DAG identity (sorted model names) in `skip_scope_key`
- [x] Per-node skip from **output** fingerprints + bronze + `content_id`
- [x] Dirty bronze → node + downstream; dirty dim → dim + `ref()` marts; independent maps skip
- [x] Legacy receipts (no per-node fps) fall back to whole-DAG bronze compare
- [x] `RustModel::content_id()` + `RunScope::model_content_ids`
- [x] Structured `SkipPlan.nodes` / `run_models` for host logging
- [x] CLI `--pipeline-id` / `--identity KEY=VALUE`
- [x] Warn when identity key appears as `{key}` in a scan_path (tracing + doctor)

## L2 — DAG of DAGs (library, not Airflow)

- [x] `execute_independent` sequential helper (one engine, N dags)
- [x] inflight > 1 + private sessions (`PipelineBuilder::max_inflight`)
- [x] named `Pipeline` IR (`Pipeline` / `PipelineGraph` / `plan_pipeline_skip`)
- [x] example: `examples/pipeline_graphs`

## Library contract (parallel, not skip-blocking)

- [x] `RbtError` + `code()`; partition-not-implemented is a variant
- [x] `rbt::prelude`
- [x] `TransformationEngine::from_session` / `session` / `into_session`
- [x] Engine-owned `AdapterRegistry` + `ScanRequest.host_registry` (process global remains fallback)

## Verify

- [x] Unit: skip receipt does not overwrite `latest_`
- [x] Unit: two DAGs same vars different models → different skip keys
- [x] Unit: identity var does not expand in paths
- [x] Unit: per-node — dirty dim, independent map skipped (`per_node_skip_dirty_dim_skips_independent_map`)
- [x] `cargo test -p rbt-datalake --lib` skip + engine suites green after fps/adapter follow-up
- [x] Pipeline: dirty hourly skips independent daily; dirty dim forces downstream facts
- [x] Pipeline builder: cycle / duplicate / unknown edge fail-closed

---

## Non-goals

- Domain kernels in rbt
- Temporal/Airflow
- N YAML models per slice
- Default content-hash of gold parquet
- Making `sql`/`parquet` features actually optional
- SoA of `ModelNode` / upsert columnar rewrite (separate review)

---

## Suggested skip algebra (generic)

```text
scope_key     = canonical(vars) + identity + pipeline_id + dag_identity
inputs_fp(n)  = bronze(n) ∪ output_fp(upstream(n)) ∪ contract ∪ content_id(n)
skip_self(n)  = last_ok(n, scope_key).inputs_fp == inputs_fp(n)
run(n)        = !skip_self(n) || any(run(upstream))
whole_skip    = run is empty
```
