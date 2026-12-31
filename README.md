# rbt — Rust lake build tool

**Medallion SQL DAGs** for filesystem / object-storage lakes: bronze files → silver → gold, with dbt-shaped models, frontmatter contracts, and in-process DataFusion execution.

> **Status:** **`0.13.1`.** One package: **library + CLI binary `rbt`** (`rbt-datalake` on crates.io). Medallion **SQL + Rust** DAGs: bronze → silver/gold Parquet (DataFusion), multi-value run scope, RBT-C WorkUnits/`--jobs`, scoped_replace, keyed_upsert, **surrogate keys** (hash + MIISK), skip identity, named **`Pipeline` IR**, alias materialize, bronze register reuse, receipts/`--json`, fingerprints, consolidate. **Embeddable** via `rbt::prelude`, `RbtError`, feature flags, `DagBuilder`, lake `ops`, host UDFs, bronze adapters, and **Design B** `RustModel` (+ `execute_partition`).

## Why rbt

| | |
|--|--|
| **Identity** | Data-engineering pipeline engine for data lakes |
| **Niche** | Bronze → silver → gold on lake files, with fast bronze adapters |
| **Stack** | Rust + Arrow + DataFusion + optional Iceberg-style FS tables + jshift |
| **UX** | Models, `ref` / `source`, frontmatter tests, CLI select, run vars |
| **Claim** | Replace ad-hoc scripts / Spark for one-machine medallion data engineering jobs |

## Install

```bash
cargo install rbt-datalake
rbt --help
```

**Library** (crate name differs from import path):

```toml
[dependencies]
rbt-datalake = "0.13"
# embed-only (no Iceberg catalog / no CLI binary):
# rbt-datalake = { version = "0.13", default-features = false, features = ["sql", "parquet"] }
```

```rust
use rbt::{DagBuilder, ModelSpec, RbtProjectConfig, RustModel}; // lib name is still `rbt`
// also: rbt::arrow / rbt::datafusion, ops::plan_skip, BronzeAdapter, UdfPack, …
// SK: sk() / surrogate_key() builtins; SurrogateKeyConfig / SkAlgo for stamps
// ModelSpec defaults to empty catalog_prefix (ref('x') → bare table x)
```

**Git / from source:**

```bash
cargo install --git https://github.com/shan-alexander/rbt --locked
```

**From this repo:**

```bash
git clone https://github.com/shan-alexander/rbt && cd rbt
cargo build -p rbt-datalake --release
# binary: ./target/release/rbt
```

Requires Rust 1.94 or newer and a matching `rustc`/`cargo` pair (see `rust-toolchain.toml`).

> **crates.io notes**
>
> - **Package name:** [`rbt-datalake`](https://crates.io/crates/rbt-datalake) (the short name [`rbt`](https://crates.io/crates/rbt) is an unrelated “Rust bot toolkit”). Binary and lib import path remain **`rbt`**.
> - Early `0.0.1` internals (`rbt-core`, `rbt-engine`, …) are **orphaned**. Each has a **0.0.4 deprecation stub** README pointing here. **Do not depend on them.**

## Quick start (smoke fixture)

Tiny JSONL bronze → staging → dim:

```bash
cargo build -p rbt-datalake --release
./target/release/rbt compile -p examples/smoke_fixture --bronze-check fail
./target/release/rbt run -p examples/smoke_fixture --select dim_ticker --format parquet
./target/release/rbt test -p examples/smoke_fixture --select dim_ticker
```

Full market example (large Arrow IPC bronze):

```bash
./target/release/rbt compile -p examples/full_e2e_rbt_example --bronze-check fail
./target/release/rbt run -p examples/full_e2e_rbt_example --format parquet
```

See [examples/smoke_fixture/README.md](examples/smoke_fixture/README.md) and
[examples/full_e2e_rbt_example/README.md](examples/full_e2e_rbt_example/README.md).

**Feature showcases (A1–A7):** [examples/README.md](examples/README.md)

```bash
bash scripts/smoke.sh              # CI baseline (smoke_fixture)
bash scripts/smoke_feat_a1_a7.sh   # multi-value + scoped_replace + keyed_upsert demos
```

## Library embed (0.13 / L1 + Design B + RBT-C + skip identity + Pipeline IR)

Full guide: **[docs/EMBEDDING.md](docs/EMBEDDING.md)** (single-ABI rule + workspace recipe + `catalog_prefix`).

| Surface | Entry points |
|---------|----------------|
| Feature flags | `sql`, `parquet`, `jshift`, `iceberg`, `cli` (see [ADR-004](docs/adr/ADR_004_FEATURE_FLAGS.md)) |
| Shared stack | `rbt::arrow`, `rbt::parquet`, `rbt::datafusion` only — never dual-link Arrow majors |
| Façade | `rbt::prelude`, `RbtError` ([ADR-011](docs/adr/ADR_011_LIBRARY_SURFACE_ERROR_AND_SESSION.md)) |
| Programmatic DAG | `DagBuilder`, `ModelSpec` ([ADR-006](docs/adr/ADR_006_DAG_BUILDER_IR.md)); empty `catalog_prefix` by default (L1.10) |
| Named pipelines | `Pipeline` / `PipelineBuilder` / `execute_pipeline` ([ADR-012](docs/adr/ADR_012_NAMED_PIPELINE_IR.md)); showcase `examples/pipeline_graphs` |
| Skip identity | `RunScope::pipeline_id` / `with_identity` / `skip_scope_key` ([ADR-010](docs/adr/ADR_010_SKIP_IDENTITY_AND_DAG_OF_DAGS.md)) |
| Lake ops | `ops::plan_skip`, `plan_pipeline_skip`, `stage_model_spec`, `upsert_registry` ([ADR-007](docs/adr/ADR_007_LAKE_OPS_FACADE.md)) |
| Stage re-entry | `stage_register_bronze`, `stage_execute_tiers`, `stage_write_receipt` |
| Host UDFs | `UdfPack`, `RbtEngineBuilder::with_udf_pack` ([ADR-008](docs/adr/ADR_008_UDF_HOST_SURFACE.md)) |
| Bronze adapters | builtins + `engine.register_host_adapter` / `register_named_adapter` — [BRONZE_ADAPTERS.md](docs/BRONZE_ADAPTERS.md) |
| Design B Rust models | `RustModel` + `ModelSpec::rust` — whole-node Arrow transforms ([ADR-003](docs/adr/ADR_003_UDF_RSMODELS.md)) |

## CLI

| Command | Purpose |
|---------|---------|
| `rbt compile -p <proj> [--select …]` | DAG + bronze path checks |
| `rbt validate -p <proj> [--json] [--contract-diff]` | Static validate (DAG, bronze, refs, optional enum registry vs bronze) |
| `rbt explain -s <model>` | Compiled SQL, deps, bronze contract |
| `rbt preview -s <model> [--limit N]` | Sample rows (ancestors materialize; target not written) |
| `rbt run -p <proj> [--select …] [--format parquet\|iceberg\|…]` | Execute subgraph (ancestors always included) |
| `rbt test -p <proj> [--select …]` | Run subgraph + frontmatter tests |
| `rbt measure --scenario smoke_pipeline\|stream_vs_collect\|whale_synthetic\|…` | Thesis measure packs (JSON report; P5c) |
| `rbt consolidate -s <model>` | Rebuild monolith parquet from `.parts/` (RBT-A5 ops) |
| `rbt bench` | In-memory throughput microbench |

### Run scope (partition binds + multi-value **A1**)

```bash
# Scalar binds (hive equality filters for partition_by keys)
rbt run -p proj --var report_date=2026-08-07 --var run_id=r1

# Multi-value: one process, several partition values (IN filter — not WorkUnit fan-out yet)
rbt run -p proj --var entity=a.com --var entity=b.com --var report_date=2026-08-07
rbt run -p proj --var-file entity=entities.txt --var report_date=2026-08-07
rbt run -p proj --var 'entity:=["a.com","b.com"]' --var report_date=2026-08-07
```

**RBT-C concurrency (opt-in):** multi-value defaults to an IN filter; enable
`execution.concurrency` or `rbt run --jobs N --execution-strategy partition` to fan out
`scoped_replace` models into partition WorkUnits (serial or concurrent). See
`rbt explain --plan` and `rbt work-units --json`.

Part layout: `parts_layout: parts` (default) or `hive` (`model/symbol=AAPL/data.parquet`).
Manifest v2 records grain, sort contract, per-part fps/stats; `rbt consolidate` still builds
one file for humans/BI.

Showcase: [examples/a1_multi_value_scope](examples/a1_multi_value_scope/). Details:
[docs/COMPLEX_BRONZE_AND_RUN_SCOPE.md](docs/COMPLEX_BRONZE_AND_RUN_SCOPE.md).

### Alias / zero-copy identity (**RBT-C Phase 0**)

Skip rewriting multi-GB pass-through marts:

```yaml
---
materialization: alias   # also: zero_copy_ref, zero_copy_clone
alias_of: tf_indicators_1m   # optional if exactly one {{ ref('…') }}
---
SELECT * FROM {{ ref('tf_indicators_1m') }}
```

Publishes a hardlink (preferred), symlink, or pointer sidecar — **no Parquet re-encode**.
`rbt doctor` / `rbt explain` warn on `SELECT *` identity models still using `table`.

### Scoped part replace (**A2**)

```yaml
# model frontmatter
materialization: scoped_replace
partition_by: [entity, report_date]
```

```bash
rbt run -p proj --var entity=a.com --var report_date=2026-08-07
# re-run same vars → replaces part-{scope_id}.parquet only; peer entities kept
```

Showcase: [examples/a2_scoped_replace](examples/a2_scoped_replace/).

### Run receipts + phase tags (**A3**)

```yaml
# model frontmatter — free-form host vocabulary
phase: inventory
tags: [stage, early]
```

```bash
rbt run -p proj --var report_date=2026-08-07 --json
# compact run summary JSON (models[].phase / tags / elapsed_ms) on stdout

rbt run -p proj --var report_date=2026-08-07 --receipt-json
# dump full on-disk receipt (also written under .rbt/runs/)
```

### Bronze fingerprint modes (**A4**)

```yaml
fingerprint:
  mode: path_stat       # default (size+mtime)
  # mode: content_hash  # hash bytes (mtime-safe)
  algo: blake3
```

```bash
rbt run -p proj --skip-if-match --fingerprint-mode content_hash
```

### Parts-only / consolidate (**A5**)

```yaml
materialize:
  consolidate: auto    # never | always | auto
```

```bash
# Ops rebuild of a single parquet from .parts/ (parts stay authoritative)
rbt consolidate -p proj -s stg_entity_events
```

### Declared schema emit (**A6**)

```yaml
# frontmatter — physical contract for empty bronze / zero-row materialize
columns:
  url: { dtype: utf8 }
  score: { dtype: int64 }
partition_by: [entity, report_date]
on_missing: empty   # bronze: zero-row typed frame when scan empty
```

Zero-row SQL and missing SELECT columns still publish declared fields (null-typed).
See [docs/COMPLEX_BRONZE_AND_RUN_SCOPE.md](docs/COMPLEX_BRONZE_AND_RUN_SCOPE.md) dtype map.

### Keyed upsert / entity registry (**A7**)

```yaml
materialization: keyed_upsert   # general entity-key merge (not Type-1-only)
grain: [entity_id]              # unique_key defaults to grain
touch_columns: [last_seen_at]
compare_columns: [status, tier]
```

```bash
# Multi-day playbook: insert → touch+keep → update+keep
./examples/entity_registry/scripts/demo_upsert.sh
rbt measure -p examples/entity_registry --scenario entity_registry_upsert
```

Pattern: **stg event log → tf latest candidates → dim keyed_upsert**.  
Peers absent from candidates are **kept** (unlike full `table` refresh).

### Surrogate keys (**A16** / [ADR-009](docs/adr/ADR_009_SURROGATE_KEYS.md))

Stable FK-facing keys from natural **grain**. Upsert still matches on NK — never on SK.

```yaml
grain: [entity_id]
surrogate_key: entity_sk
# optional:
surrogate_key_algo: balanced   # default blake3_128 binary
# surrogate_key_algo: integer  # durable MIISK Int64 (.rbt/sk_registry/)
# surrogate_key_algo: fast64   # xxh3→Int64 when distinct N is bounded
unknown_member: true           # all-zero Unknown row (SK = 0)
```

```sql
-- Explicit columns, or bare sk() when grain: is set (compile expands grain cols)
SELECT entity_id, sk() AS entity_sk, status
FROM {{ ref('tf_entity_latest') }}

-- Fact FK fallback
SELECT f.*, COALESCE(d.entity_sk, sk_unknown()) AS entity_sk
FROM {{ ref('stg_events') }} f
LEFT JOIN {{ ref('dim_entity') }} d USING (entity_id)
```

| Algo | Output | When |
|------|--------|------|
| `balanced` (default) | `FixedSizeBinary(16)` | Safe default, no registry |
| `integer` / MIISK | `Int64` | Fastest joins; durable registry |
| `fast64` | `Int64` | Hash Int64; keep distinct N ≲ ~1e7 |
| `safe256` / `compat_md5` | binary 32 / 16 | Paranoia / dbt parity |

```bash
# Criterion: generation + fact⋈dim join cost
RBT_SK_BENCH_QUICK=1 cargo bench -p rbt-datalake --bench surrogate_key
```

**Indicative quick-bench medians** (100k hash rows; join dim 10k × fact 200k):

| Generation | ~median |
|------------|--------:|
| `fast64` (xxh3 → Int64) | ~11.5 ms |
| `blake3_128` binary | ~20.6 ms |
| `blake3_128` hex | ~27.8 ms |
| MIISK registry assign (product path; bench also has dense seq baseline) | see criterion HTML |

| Join on SK | ~median |
|------------|--------:|
| MIISK / sequential Int64 | ~2.4 ms |
| `fast64` Int64 | ~4.2 ms |
| blake3 binary16 | ~5.6 ms |
| blake3 hex Utf8 | ~8.3 ms |

Prefer **binary** over hex; use **`integer`** when join width matters and you accept a project-local registry under `.rbt/sk_registry/`.

### Contracts registry (optional enums)

Closed vocabularies in `rbt_project.yml` (`contracts.enums`) + model
`accepted_values: works.source`. Pre-run check:

```bash
rbt validate -p proj --contract-diff --var report_date=… --var run_id=…
```

### `--select` (dbt-like)

| Spec | Meaning |
|------|---------|
| `dim_ticker` | That model **+ all ancestors** on `run`/`test` |
| `stg_trades+` | Model + descendants (+ ancestors on execute) |
| `+fact_x` | Model + ancestors |
| `a,b` | Union of selectors |

### `--format`

| Value | Output |
|-------|--------|
| `parquet` | Single `.parquet` file per model (default) |
| `iceberg` | Table dir: `data/part-*.parquet` + `metadata/v1.metadata.json` |
| `parquet-and-iceberg` | Flat parquet **and** sibling `.iceberg/` dir |
| `jsonl` / `csv` | Line/CSV files |

Iceberg here is a **filesystem table layout** written by rbt (full refresh), not Glue/REST multi-writer production yet.

## Project shape

```text
my_project/
  rbt_project.yml
  models/staging|transforms|marts/*.sql   # YAML frontmatter + SQL
  lake/bronze/…                           # external landing
  lake/silver/…                           # rbt outputs
  lake/gold/…
```

Staging frontmatter: `scan_path`, `source_format`, `path_glob`, `partition_by`, `grain`, `tests`,
`columns.*.description` / `context` / `dtype` (A6 physical schema).  
Multi-root lakes, absolute targets, glob semantics, protobuf bronze, and when `path_glob` disables DataFusion listing pushdown: [docs/MULTI_ROOT_AND_PATH_GLOB.md](docs/MULTI_ROOT_AND_PATH_GLOB.md).

Model SQL supports two template tags: `{{ ref('model') }}` and `{{ source('schema', 'table') }}`.
rbt does not evaluate other Jinja (`config`, `var`, `{% if %}`, `{{-` trim markers); such a tag fails
with `E_RBT_TEMPLATE_TAG`. Put model settings in frontmatter.

### Materialize + `ref()` (optional)

By default rbt **streams** model results to disk (`execute_stream` → atomic Parquet publish) and
**re-reads the lake file** for downstream `{{ ref() }}` (lake-as-truth; lower peak RSS).

```yaml
materialize:
  mode: stream                 # default; use collect only for emergency/debug
  # max_row_group_rows: 1000000
  # max_row_group_bytes: 134217728   # 128 MiB flush hint
  ref_strategy: parquet        # default lake re-read for ref()
  # ref_strategy: memtable
  # memtable_max_rows: 50000
```

Env: `RBT_MATERIALIZE_MODE=collect` forces legacy collect path.  
Tradeoffs: [docs/REF_STRATEGY.md](docs/REF_STRATEGY.md), [docs/STREAMING_MATERIALIZE_PLAN.md](docs/STREAMING_MATERIALIZE_PLAN.md).

### P4: incremental, WAP, UDFs, measure

```yaml
# frontmatter
materialization: incremental_append

# rbt_project.yml
materialize:
  wap: true                 # stage → audit → publish under .wap/
```

```sql
SELECT rbt_upper(ticker) AS t FROM {{ ref('stg_trades') }}
```

```bash
rbt measure -p examples/smoke_fixture --scenario smoke_pipeline
```

Details: [docs/P4_CAPABILITIES.md](docs/P4_CAPABILITIES.md).

## Package layout

Single workspace member: [`crates/rbt`](crates/rbt) (crates.io: **`rbt-datalake`**) — lib modules (`core`, `engine`, `scan`, `json`, `materializer`, `testing`) + bin/lib name **`rbt`**.

## Docs

- [CONTRIBUTING.md](CONTRIBUTING.md) — priorities and positioning  
- [thesis.md](thesis.md) — product thesis  
- [docs/README.md](docs/README.md) — ADR index, archive, publishing  
- [docs/adr/ADR_003_UDF_RSMODELS.md](docs/adr/ADR_003_UDF_RSMODELS.md) — polyglot roadmap  

## Benchmarks

```bash
cargo bench -p rbt-datalake --bench pipeline
# see crates/rbt/benches/README.md — uses smoke + full_e2e bronze when present
```

## CI

```bash
bash scripts/smoke.sh
```

GitHub Actions: [`.github/workflows/ci.yml`](.github/workflows/ci.yml).

## Version / publish

See [CHANGELOG.md](CHANGELOG.md) and [docs/PUBLISHING.md](docs/PUBLISHING.md).

## License

Apache-2.0 — see [LICENSE](LICENSE).
