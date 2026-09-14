---
tags: [docs, library, embed, l1]
node_type: concept
aliases: [embedding rbt, single ABI, host migration]
---
# Embedding rbt-datalake (library hosts)

How to consume **`rbt-datalake`** as a library without dual-linking Arrow/DataFusion or
forking the CLI path.

Related: [ADR-004](adr/ADR_004_FEATURE_FLAGS.md) · [ADR-005](adr/ADR_005_DATA_STACK_REEXPORTS.md) ·
[PUBLISHING.md](PUBLISHING.md) · [library antipatterns](analysis/rbt-datalake-library-antipatterns.md)

## Single-ABI rule (P0)

**In any crate that enables rbt’s DAG/SQL path, depend on Arrow / Parquet / DataFusion only via rbt re-exports.**

```rust
use rbt::arrow;
use rbt::parquet;
use rbt::datafusion;
// optional:
// use rbt::iceberg;  // when feature "iceberg" is on
```

Do **not** also add `arrow = "54"` (or any other major) next to `rbt-datalake` in that crate.
Dual majors compile twice, break monomorphic `RecordBatch` boundaries, and waste disk/RAM.

### Workspace recipe (recommended)

Pin the **same** majors rbt uses in the workspace root, and use rbt re-exports in code:

```toml
# Cargo.toml (workspace root)
[workspace.dependencies]
# Keep these aligned with rbt-datalake's Cargo.toml [workspace.dependencies]
arrow = { version = "58.0" }
parquet = { version = "58.0", features = ["arrow"] }
datafusion = { version = "53.1" }

[workspace.dependencies.rbt-datalake]
version = "0.13"
default-features = false
features = ["sql", "parquet"]
# add "jshift", "iceberg", "cli" only where needed
```

```toml
# host crate that runs DAGs
[dependencies]
rbt-datalake = { workspace = true }
# Prefer NOT listing arrow/datafusion here — use rbt::arrow / rbt::datafusion in code.
# If you must list them (e.g. for a non-rbt leaf crate), use workspace = true only:
# arrow = { workspace = true }
```

### Split binaries

| Binary | Link rbt? | Notes |
|--------|-----------|--------|
| Lake worker / batch DAG | Yes | Full or slim features |
| Hot live path (market data, UI) | Prefer **no** | Keep heavy DF out of the hot process |

rbt does not ship a “DF-free” mode; DataFusion is the SQL engine. Slim means drop `iceberg` /
`jshift` / `cli`, not drop SQL.

### CI check (optional)

```bash
# Fail if the dag-enabled package pulls two arrow majors
cargo tree -p your-dag-crate -i arrow | head
```

## Feature profiles

```toml
# Full product (CLI + Iceberg + jshift) — default
rbt-datalake = "0.13"

# Embed / lake worker
rbt-datalake = { version = "0.13", default-features = false, features = ["sql", "parquet"] }
```

| Feature | Default | Role |
|---------|---------|------|
| `sql` | yes | Marker (DataFusion always linked today) |
| `parquet` | yes | Marker (Parquet materialize always linked) |
| `jshift` | yes | Selective JSON path extract |
| `iceberg` | yes | Iceberg catalog deps |
| `cli` | yes | Binary `rbt` |

## Host extension points

| Need | API |
|------|-----|
| Programmatic DAG | `DagBuilder`, `ModelSpec` |
| Named DAG-of-DAGs | `Pipeline`, `PipelineBuilder`, `execute_pipeline`, `plan_pipeline_skip` |
| Skip decision | `ops::plan_skip` / `plan_pipeline_skip` / `stage_plan_skip` |
| Typed errors | `RbtError` (`code()`, downcast from `anyhow`) |
| Host session | `TransformationEngine::from_session` / `session` / `into_session` |
| Stage re-entry | `stage_register_bronze`, `stage_execute_tiers`, `stage_write_receipt` |
| Bronze formats | `engine.register_host_adapter`, `register_named_adapter` |
| UDFs | `UdfPack`, `RbtEngineBuilder::with_udf_pack` |
| Design B Rust models | `RustModel`, `ModelSpec::rust`, `with_rust_model` |

### Design B sketch

**Prefer `RustModelOutput::Stream`** for large outputs (memory-honest materialize). Use
`Batches` / `df.collect()` only for small dimensions and tests.

**Partition-local (RBT-C Phase 2 / B6):** implement `parallel_contract()` +
`execute_partition()` so multi-value runs never build a mega batch. Pair with
`materialization: scoped_replace` and `execution.concurrency` (see below).

```rust
use rbt::{
    async_trait, ModelSpec, ParallelContract, PartitionInput, PartitionKey,
    RbtEngineBuilder, RustModel, RustModelContext, RustModelOutput,
};
use rbt::arrow::datatypes::{DataType, Field, Schema};
use std::sync::Arc;

struct MyNode;
#[async_trait]
impl RustModel for MyNode {
    fn name(&self) -> &str { "tf_my_node" }
    fn output_schema(&self) -> arrow::datatypes::SchemaRef {
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]))
    }
    fn parallel_contract(&self) -> ParallelContract {
        ParallelContract::PartitionLocal { keys: vec!["symbol".into()] }
    }
    async fn execute(&self, ctx: &RustModelContext<'_>) -> anyhow::Result<RustModelOutput> {
        let df = ctx.session.sql(r#"SELECT id FROM "stg_upstream""#).await?;
        Ok(RustModelOutput::Stream(df.execute_stream().await?))
    }
    async fn execute_partition(
        &self,
        _ctx: &RustModelContext<'_>,
        part: &PartitionKey,
        input: PartitionInput,
    ) -> anyhow::Result<RustModelOutput> {
        let _symbol = part.get("symbol");
        if let Some(stream) = input.into_stream() {
            return Ok(RustModelOutput::Stream(stream)); // map batches in real hosts
        }
        Ok(RustModelOutput::Batches(vec![]))
    }
}
// ModelSpec::rust("tf_my_node").refs(["stg_upstream"])
//   .materialization(Materialization::ScopedReplace) // for part layout
// RbtEngineBuilder::new().with_rust_model(MyNode).build().await?;
```

### Multi-value scope & concurrency (RBT-C)

Default: `RunScope::with_var_multi` is a **partition IN filter** (one plan).

Opt-in fan-out + concurrency:

```yaml
execution:
  concurrency:
    enabled: true
    max_workers: 8
    strategy: partition   # serial | model_tier | partition | auto
    multi_value_fanout_threshold: 4
```

```bash
rbt run -p proj --jobs 8 --execution-strategy partition --var-file symbol=list.txt
rbt explain -p proj --plan --jobs 8
rbt work-units -p proj --json --suggest-commands
```

Workers use **private sessions**; manifests merge under lock. See
[partition concurrent analysis](analysis/partition-concurrent-execution-user-feedback.md)
and the [RBT-C plan](plans/partition-work-units-and-concurrent-scheduler.md).

## `catalog_prefix` for library DAGs (L1.10)

`ModelSpec` defaults to **empty** `catalog_prefix`, so `{{ ref('stg_x') }}` → bare `stg_x`, matching
engine `ref()` registration. Prefer the default for library embeds.

```rust
// Default is correct for most embeds:
ModelSpec::sql("stg_x", "SELECT 1 AS id").output_path(...)

// Only if you intentionally use a catalog schema:
ModelSpec::sql("stg_x", "...").catalog_prefix("rbt")  // needs dual-register or DF catalog setup
```

File-based projects still use their project compiler / template engine prefix independently.

## Skip identity (ADR-010)

`plan_skip` / `--skip-if-match` are **pipeline skip**, not dbt per-model incremental.

| Fact | Meaning |
|------|---------|
| Whole-DAG skip | If every node is clean, `models_executed = 0`. Otherwise dirty nodes + downstream run. |
| `skip_scope_key` | vars + **identity** + **`pipeline_id`** + **DAG model-set hash**. Same vars + different `--select` / `DagBuilder` subset do **not** share `latest_*`. |
| Fingerprint inputs | Scan-contract bronze files + **upstream output** `path_stat` + `contract_version` + optional Design B `content_id` |
| `latest_` | Last **`Ok`** receipt only. A `Skipped` run writes `{run_id}.json` but does not evict the baseline. |
| Identity vars | `RunScope::with_identity` / `--identity KEY=VALUE` — skip salt that **never** expands `{key}` in paths. Do not reuse names you put in `scan_path`. |
| `pipeline_id` | `RunScope::with_pipeline_id` / `--pipeline-id` for named graphs (`facts_hourly`). |
| Design B | `RustModel::content_id()` (or `with_model_content_id`) so a formula change invalidates skip without a contract bump. |

```rust
use rbt::prelude::*;

let hourly = RunScope::new()
    .with_var("entity", "a.com")
    .with_pipeline_id("facts_hourly")
    .with_identity("slice", "hourly")?; // not expanded in {slice} paths
hourly.skip_if_fingerprint_match = true;

let plan = ops::plan_skip(&dag, project, &cfg, &hourly)?;
if plan.should_skip {
    // whole graph clean
} else {
    for n in &plan.nodes {
        println!("{} run={} {}", n.name, n.should_run, n.reason);
    }
}
```

`TransformationEngine::execute_independent(&[(dag_a, scope_a), (dag_b, scope_b)], …)` runs unnamed jobs **sequentially** on one engine (disjoint write paths).

Named DAG-of-DAGs (ADR-012):

```rust
use rbt::prelude::*;

let pipeline = Pipeline::builder("medallion")
    .graph(PipelineGraph::new("dim_daily", dim_dag).with_scope(dim_scope))
    .graph(PipelineGraph::new("fact_hourly", hourly_dag).with_scope(hourly_scope))
    .graph(PipelineGraph::new("fact_daily", daily_dag).with_scope(daily_scope))
    .edge("dim_daily", "fact_hourly")
    .edge("dim_daily", "fact_daily")
    .max_inflight(2) // default 1 = serial on the parent engine
    .build()?;

let plan = plan_pipeline_skip(&pipeline, project, &cfg)?;
// run(G) = !skip_self(G) || any(run(upstream))
let summary = engine
    .execute_pipeline(&pipeline, project, output, &cfg)
    .await?;
```

`max_inflight > 1` uses **private** DataFusion sessions (clone Design B models + engine adapters). Host ScalarUDFs on the parent session are not copied. Disjoint write paths remain the host's obligation (`PipelineGraph::with_output_dir` or per-model `output_path`). Showcase: `examples/pipeline_graphs`.

Bronze adapters: prefer `engine.register_host_adapter` / `register_named_adapter`. Those install on the engine (`ScanRequest.host_registry`) and still seed the process-global registry for `LakeScanner` without an engine.

RBT-C partition WorkUnits (`--jobs`, `execute_partition`) multiply this; they do **not** replace skip identity.

Prefer `use rbt::prelude::*`. Typed errors: `rbt::RbtError` (`code()`, downcast from `anyhow`). Host-owned DataFusion: `TransformationEngine::from_session(ctx)`.

## Anti-patterns

- Second Arrow major in the same package graph as rbt DAG code  
- Shelling out to `rbt run` from a long-lived daemon (use library + receipts)  
- Domain math formulas inside rbt core (register UDFs or Design B Rust models)  
- Product-specific examples in rbt (keep host SoT examples in the host repo)  
- Setting `.catalog_prefix("rbt")` without dual-registering tables (planning fails on `rbt.*`)
