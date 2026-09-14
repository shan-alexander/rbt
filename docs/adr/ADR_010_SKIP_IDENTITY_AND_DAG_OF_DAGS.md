---
tags: [adr, skip, receipts, embed, pipeline, identity]
node_type: adr
aliases: [ADR-010, skip identity, DAG of DAGs, pipeline_id]
status: accepted
---
# ADR-010: Skip identity, receipts, and DAG-of-DAGs

## Status

**Accepted**  
**Date:** 2026-09-14 · **Epic:** RBT-L0 skip identity  
**Related:** [[ADR-007 Lake ops façade]] · [[Partition work units and concurrent scheduler]] ·
host letter `rbt-datalake-host-learnings-and-recommendations-2026-09-14` ·
[[rbt-datalake skip identity and library surface]]

## Context

A library host (medallion lake, SQL staging + Design B, `features = ["sql", "parquet"]`)
reported that `plan_skip` / `execute_dag_with_scope` are **pipeline-level** but
documented and used as if they were dbt-style per-model incremental.

Findings (verified on this tree, including 0.12):

1. **Whole-DAG skip.** One bronze fingerprint (scan-contract files only) vs last
   `Ok` receipt for `scope_key`. Match → `models_executed = 0`. Miss → every node runs.
2. **`scope_key` is vars only.** Two DAGs that share `entity=…` and differ in nodes
   fight one `latest_{scope_key}.json`. Hosts salted unused vars (`pipeline=hourly`)
   and hoped those names never appeared in `{var}` path templates.
3. **Rust models have no scan contract** → they are not independently skippable.
   Code changes do not enter the fingerprint; hosts must bump `contract_version`.
4. **Shared dims in every slice DAG** dirty all slices, including map kernels that
   do not `ref()` the dim.
5. **`RunReceipt::write` copies `Skipped` onto `latest_`.** `plan_skip` only
   accepts `status == Ok`. Result: skip oscillates (Ok → Skip overwrites latest →
   next run sees Skipped → re-execute). Confirmed in `receipt.rs`.
6. RBT-C (in-DAG partition WorkUnits / `execute_partition`) does **not** replace
   skip identity or composing multiple DAGs. Complementary, not a redo.

Non-goals: Airflow/Temporal, domain kernels in rbt, content-hash of every parquet
byte as default, collapsing DAG-of-DAGs into `--jobs` on one mega DAG.

## Decision

### L0 — Skip identity (this ADR, shipped in the same change)

1. **Document skip as pipeline-level** in rustdoc + EMBEDDING: whole DAG unless
   per-node skip applies; vars + identity + `pipeline_id` + DAG model-set;
   scan-contract files + **upstream output** stats + optional Design B `content_id`;
   `contract_version` remains the coarse nuke.
2. **`latest_` is last `Ok` only.** A `Skipped` run may write `{run_id}.json` for
   audit and must not displace the skip baseline.
3. **`RunScope::pipeline_id`** participates in skip `scope_key`.
4. **Identity vars** (`with_identity`) participate in fingerprint + `scope_key`
   and **never** expand `{key}` / `${key}` in SQL/paths. Same key in both `vars`
   and identity is fail-closed (`E_RBT_IDENTITY`).
5. **DAG identity** (hash of sorted model names) is mixed into the skip key used
   by `plan_skip` / receipts (`skip_scope_key`). Same vars + different `--select`
   / `DagBuilder` subset do not share `latest_*`.
6. **Per-node skip algebra** (when `skip_if_fingerprint_match`):

   ```text
   inputs_fp(n)  = bronze scan files(n) ∪ output_fp(upstream(n))
                   ∪ contract ∪ rust_content_id(n) ∪ skip identity
   skip_self(n)  = last_ok(n).inputs_fp == inputs_fp(n)
   run(n)        = !skip_self(n) || any(run(upstream))
   ```

   Whole-DAG skip is `run` empty (today’s behaviour as the all-skip case).
   Legacy receipts without per-node `inputs_fp` fall back to whole-DAG bronze
   fingerprint compare.
7. **Design B `RustModel::content_id()`** (optional) plus
   `RunScope::model_content_ids` enter `inputs_fp`. Bumping `contract_version`
   remains the coarse nuke.

### L1 — Independent graphs (library, not a workflow product)

8. **`execute_independent`** — run N `(ModelDag, RunScope)` jobs. Sequential on
   one engine (memory-honest). Named graphs + opt-in inflight: [[ADR-012 Named Pipeline IR]].
9. **`Pipeline` / `PipelineBuilder` / `PipelineGraph`** — named DAG-of-DAGs with
   barriers and `max_inflight` (default 1). Graph skip: `run(G) = !skip(G) || any(run(upstream))`.

### Honesty

10. Tier logs must say **serial exec** unless L1/L2 concurrency is actually on
    (already mostly true on 0.11+; keep honest).
11. `SkipPlan` exposes **per-node** rows so hosts can print
    `slice=hourly skipped=true reason=…` without reimplementing fingerprints.

## Consequences

- Skip receipt filenames include DAG identity → existing `latest_s….json` files
  will not match after upgrade (pre-1.0; documented). Hosts who want the old
  vars-only key can set a stable `pipeline_id` and run the same model set.
- Per-node skip lets a dirty dim restage + re-run marts that `ref()` it without
  rebuilding independent map kernels.
- RBT-C partition fan-out still applies **inside** a dirty slice.

## Alternatives rejected

| Alt | Why not |
|-----|---------|
| Keep vars-only `scope_key`, document the salt | Hosts already invented this; it is a footgun |
| Content-hash every gold parquet by default | Too slow; `path_stat` is the right default |
| Mega DAG + `--jobs` instead of DAG-of-DAGs | Cannot skip a clean slice if skip is whole-DAG |
| Workflow engine | Out of product identity |
