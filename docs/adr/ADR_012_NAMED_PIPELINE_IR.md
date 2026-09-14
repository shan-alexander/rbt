---
tags: [adr, pipeline, embed, skip, inflight]
node_type: adr
aliases: [ADR-012, Pipeline IR, DAG of DAGs, max_inflight]
status: accepted
---
# ADR-012: Named Pipeline IR and parallel graph inflight

## Status

**Accepted**  
**Date:** 2026-09-14 · **Epic:** RBT-L1 DAG-of-DAGs  
**Related:** [[ADR-010 Skip identity, receipts, and DAG-of-DAGs]] ·
[[ADR-006 Programmatic DAG IR]] · [[ADR-007 Lake ops façade]]

## Context

ADR-010 shipped skip identity, per-node skip, and a sequential
`execute_independent` helper. Hosts still looped `execute_dag_with_scope` to
compose **named** graphs (`dim_daily` → `fact_hourly` / `fact_daily`) and
invented salts so slices did not fight one `latest_*`.

Needed:

1. A **named** graph-of-graphs IR (not a workflow product).
2. Graph skip algebra so a dirty dim rebuilds downstream slices, while an
   independent hourly fact does not rebuild daily.
3. Opt-in **inflight > 1** with the same isolation as RBT-C L1 (private
   `SessionContext`, disjoint write paths). Default remains serial.

Non-goals: Airflow/Temporal, collapsing this into `--jobs` on one mega DAG,
copying host ScalarUDFs onto private sessions.

## Decision

1. **`PipelineGraph`** — name + `ModelDag` + `RunScope` + optional `output_dir`.
   If `pipeline_id` is unset, it defaults to the graph name (skip identity).
2. **`Pipeline` / `PipelineBuilder`** — named graphs, `edge(upstream, downstream)`
   barriers, cycle / duplicate / unknown-edge **fail-closed** (`E_RBT_PIPELINE`).
3. **Graph skip** (`ops::plan_pipeline_skip`):

   ```text
   skip_self(G) = plan_skip(G.dag).should_skip
   run(G)       = !skip_self(G) || any(run(upstream graphs))
   ```

   Skip-disabled scopes (`skip_if_fingerprint_match = false`) always run.
   When `run(G)` is true only because an upstream ran, execute that graph with
   skip **off** so downstream slices rebuild.
4. **`max_inflight`** defaults to **1**: serial on the parent engine (same as
   `execute_independent`). Values `> 1` run ready graphs in a wave concurrently
   on **private** engines (clone Design B models + engine-owned adapters).
   Host ScalarUDFs registered only on the parent session are not copied.
5. **RBT-C WorkUnits** still apply **inside** a dirty graph. Pipeline inflight
   is graph-level, not partition-level.

## Consequences

- Hosts stop inventing `pipeline=` run vars as skip salts for named slices.
- Dirty shared dims propagate along pipeline edges; independent graphs skip.
- Inflight is opt-in and honest in logs (`serial exec` vs `private sessions`).
- Showcase: `examples/pipeline_graphs`.

## Alternatives rejected

| Alt | Why not |
|-----|---------|
| Only document looping `execute_dag_with_scope` | Hosts already did this; skip identity still collides |
| Default inflight = N | Session sharing is a footgun; serial is memory-honest |
| Mega DAG + `--jobs` | Cannot skip a clean slice if skip is whole-DAG |
| Workflow engine | Out of product identity |
