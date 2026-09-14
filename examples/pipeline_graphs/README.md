# pipeline_graphs — named DAG-of-DAGs (ADR-012)

Library-host showcase for **`Pipeline` / `PipelineBuilder` / `max_inflight`**.

```text
dim_daily ──┬─► fact_hourly
            └─► fact_daily
```

Each node is its own `ModelDag` with a skip-enabled `RunScope`. `pipeline_id`
defaults to the graph name (`dim_daily`, `fact_hourly`, `fact_daily`) so the
three graphs do not fight one `latest_*` receipt.

`max_inflight = 2`: after `dim_daily` finishes, the two fact graphs run
concurrently on **private** DataFusion sessions.

## Run

From the repository root:

```bash
cargo run -p pipeline-graphs-example
```

The binary:

1. First run — all three graphs materialize.
2. Second run — all skip (fingerprints match).
3. Dirty `hourly.jsonl` — **hourly runs, daily skips**.
4. Dirty `dim.jsonl` — dim runs and **forces** both facts (`run(G) = !skip(G) || any(run(upstream))`).

Outputs land under `lake/out/` (gitignored). Receipts under `.rbt/runs/`.

## API (same as the binary)

```rust
use rbt::prelude::*;

let pipeline = Pipeline::builder("medallion")
    .graph(PipelineGraph::new("dim_daily", dim_dag).with_scope(scope.clone()))
    .graph(PipelineGraph::new("fact_hourly", hourly_dag).with_scope(scope.clone()))
    .graph(PipelineGraph::new("fact_daily", daily_dag).with_scope(scope))
    .edge("dim_daily", "fact_hourly")
    .edge("dim_daily", "fact_daily")
    .max_inflight(2)
    .build()?;

let plan = plan_pipeline_skip(&pipeline, project, &cfg)?;
let summary = engine.execute_pipeline(&pipeline, project, output, &cfg).await?;
```

Default `max_inflight` is **1** (serial on the parent engine). Inflight > 1 is
opt-in. Disjoint write paths are the host's obligation.

See [ADR-012](../../docs/adr/ADR_012_NAMED_PIPELINE_IR.md) and
[EMBEDDING.md](../../docs/EMBEDDING.md).
