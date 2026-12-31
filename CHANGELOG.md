# Changelog

All notable changes to this project are documented in this file.

## [Unreleased]

### Changed

- **Documentation and Cargo manifests** — fixed unresolved rustdoc links and removed unused
  and redundant manifest entries, including the unused direct `sqlparser` 0.47 dependency
  and the unused workspace `prost` declaration. The repository URL remains unchanged.

## [0.13.1] — 2026-12-30

Bronze listing and JSON correctness, fail-closed frontmatter, and faster `keyed_upsert`.

### Changed

- `keyed_upsert` merges a column at a time instead of building a map of
  one-row arrays per row. Merging 100,000 rows into 200,000 takes 39 ms instead of
  1.26 s, with about a ninth of the memory (`cargo bench --bench keyed_upsert`).

### Fixed

- **Bronze listings over `file://` and object stores** — URI paths now get the same checks as
  local paths, using the object store registered in the DataFusion session. `.ndjson`, `.pq`,
  `.tsv` and upper-case extensions are read; directories with no matching files, only
  zero-byte files, or files a listing would skip now fail instead of silently returning empty
  or partial tables. A missing object store or a listing error is reported as
  `E_RBT_BRONZE_IO`, even under `on_missing: empty`.
- **Bronze files that are all zero bytes** — fail with `E_RBT_BRONZE_SCAN_EMPTY`, or give
  the declared zero-row table under `on_missing: empty`. Before, a directory whose matching
  files were all zero bytes, or a single zero-byte file, listed as a table with no columns
  and the run reported success with 0 rows. A zero-byte file beside a file with data is
  still skipped.
- **`.tsv` bronze** — tab-separated files are now split on tabs. Before, a directory of
  `.tsv` files built an empty table and reported success, and a single `.tsv` file failed.
  Use `source_format: csv`, or omit it for a single `.tsv` file. A directory that mixes
  `.csv` and `.tsv` now fails with `E_RBT_BRONZE_PARTIAL_LISTING` instead of silently
  skipping the `.tsv` files; set `path_glob` or `force_scan: true` to say what to read.
- **Bronze directory with no matching files** — fails with `E_RBT_BRONZE_SCAN_EMPTY`, or gives
  the declared zero-row table under `on_missing: empty`. Before, `SELECT *` over an empty or
  wrongly typed directory built an empty table and reported success.
- **Empty `*.parts` directory under `on_missing: empty`** — a parts directory with no
  part yet (no `*.parquet`, or a manifest listing none) now gives the declared zero-row
  table, like an absent path. Before, it failed with `E_RBT_PARTS` even when the source was
  marked optional. Without `on_missing: empty` it still fails, and a manifest naming a part
  that is not on disk still fails either way. New `scan::parts::has_no_parts`.
- **Invalid JSON in bronze listings** — each file read with `source_format: json` must contain
  exactly one JSON array. Malformed documents, trailing content, whitespace-only files, and
  top-level objects or scalars now fail with `E_RBT_BRONZE_JSON`, which names the file. Before,
  the run could report success with missing rows. This applies to local paths, `file://` URIs,
  and object stores, and adds one streaming read per non-empty JSON file. Zero-byte files and
  local `force_scan: true` keep their existing behavior.
- **Malformed JSONL in a bronze directory** — the parse error now fails the run. Before, it was
  logged at debug level and the directory was read again as `.json`, which matched no files and
  built an empty table.
- **Bronze directory listings skip nothing silently** — `.ndjson`, `.pq` and upper-case
  extensions are read. A directory that mixes extensions of one format, or keeps files in
  subdirectories not named `key=value`, fails with `E_RBT_BRONZE_PARTIAL_LISTING`; those files
  were left out before. Set `force_scan: true` to read them all.
- **Bronze spill cache after scan settings change** — the Arrow IPC spill cache is reused only
  when the source files and the scan settings that shape the stored data are unchanged
  (`partition_by`, injected source columns, `scan_order`, and decoding settings). Before, a
  changed setting could silently reuse the old spill with missing or stale columns. Caches
  written by earlier versions are rebuilt once.
- **Unrendered template tags fail when the project compiles** (`E_RBT_TEMPLATE_TAG`). Only
  `{{ ref('model') }}` and `{{ source('schema', 'table') }}` are replaced in model SQL. Any
  other tag used to pass `compile` and reach the SQL engine as text; inside quotes
  (`'{{ var("day") }}'`) the run succeeded and used the tag itself as data. Comments, and
  braces in quotes that are not a call (`'{{name}}'`), are still accepted.
- `keyed_upsert` no longer fails when a NOT NULL column (a constant,
  `COALESCE(...)`) is added to or dropped from a model whose table already exists.
  Such a column is nullable in the table, and rows without a value hold NULL.
- `keyed_upsert` keeps two multi-column text keys apart when a value contains the
  control character `0x1f`; they could be taken for one key.
- **Unknown `parts_layout`** — a model `parts_layout` or project
  `materialize.default_parts_layout` that is not `parts`, `hive` or one of their aliases
  now fails with `E_RBT_LAYOUT` when the project is loaded or compiled. Before, the value
  was ignored and the default `parts` layout was written, with exit 0.
- A column whose type changed since the table was written is named in the error.
- **JSON / JSONL bronze with `paths:`** — `\uXXXX` escapes are decoded (`"caf\u00e9"` was
  landing as literal `caf\u00e9`, not `café`), and JSON `null` becomes SQL `NULL` instead of
  the text `null`. Both now match a scan without `paths:`. An invalid escape fails with
  `E_RBT_JSON_ESCAPE` and names the path and row. Tables already written keep the old text
  until they are rebuilt.
- **`source_format` frontmatter aliases** — `source_format: tsv` and the other aliases
  accepted by `SourceFormat::try_parse` (`pq`, `json_lines`, `feather`, `text`,
  `protobin`, `htm`, plus hyphen/case variants like `arrow-ipc`) now deserialize in SQL
  frontmatter instead of failing YAML parsing. Unknown `source_format` values in frontmatter
  now fail with `E_RBT_SOURCE_FORMAT`.

## [0.13.0] — 2026-09-14

Skip identity, typed library surface, and named DAG-of-DAGs (`Pipeline` IR).

### Added (RBT-L0 skip identity / ADR-010 + library surface / ADR-011)

- **`latest_` = last Ok only** — `Skipped` receipts no longer overwrite the skip baseline
  (fixes every-other-run rebuild with `write_receipt: true`).
- **`RunScope::pipeline_id`**, **`with_identity`**, **`skip_scope_key(dag)`** — skip receipts
  include identity vars (no `{var}` expansion) and DAG model-set hash so two graphs with
  the same hive vars do not fight one `latest_*`.
- **Per-node skip** when the last Ok receipt has `inputs_fp`: dirty bronze → node +
  downstream; dirty dim output → dim + `ref()` marts; independent maps skip.
- **`SkipPlan.nodes` / `run_models`** for host logging; `RustModel::content_id()`.
- **`execute_independent`** — sequential DAG-of-DAGs on one engine.
- **`rbt::prelude`**, **`RbtError`**, **`TransformationEngine::from_session`**.
- CLI: `--pipeline-id`, `--identity KEY=VALUE`.
- First Ok receipt **always stamps per-node `inputs_fp`** so the next run can skip
  independent subgraphs (not only whole-DAG bronze).
- `TransformationEngine::register_host_adapter` / `register_named_adapter` (engine-owned
  registry; `ScanRequest.host_registry` preferred over process global).
- Docs: [EMBEDDING.md](docs/EMBEDDING.md) skip identity; ADR-010, ADR-011.

### Added (RBT-L1 named Pipeline IR / ADR-012)

- **`Pipeline` / `PipelineBuilder` / `PipelineGraph`** — named DAG-of-DAGs with
  `edge(upstream, downstream)` barriers; cycle / duplicate / unknown edge fail-closed
  (`E_RBT_PIPELINE`). Unset `pipeline_id` defaults to the graph name.
- **`ops::plan_pipeline_skip`** — per-graph `plan_skip` plus
  `run(G) = !skip_self(G) || any(run(upstream))`. Downstream graphs forced by an
  upstream run disable skip for that execution.
- **`TransformationEngine::execute_pipeline`** — `max_inflight = 1` (default) is
  serial on the parent engine; `> 1` runs ready graphs concurrently on **private**
  sessions (clone rust models + engine adapters).
- Example: [`examples/pipeline_graphs`](examples/pipeline_graphs) — dim + hourly/daily
  facts, inflight 2, dirty hourly does not rebuild daily.
- Docs: [ADR-012](docs/adr/ADR_012_NAMED_PIPELINE_IR.md).

## [0.12.0] — 2026-08-27

First-class **surrogate keys** (RBT-A16 / ADR-009): hash SKs + durable MIISK, SQL helpers,
frontmatter stamp, and keyed_upsert integration.

### Added (RBT-A16 / ADR-009 — surrogate keys + MIISK)

- **SQL UDFs:** `sk(col, …)` (default blake3_128 binary), `surrogate_key(algo, col, …)`,
  `sk_unknown()` / `surrogate_key_unknown(algo?)`; aliases `rbt_sk`, `rbt_surrogate_key`,
  `rbt_sk_unknown`.
- **Algos:** `balanced` (blake3_128, default), `fast64` (xxh3_64 → Int64), `safe256`
  (blake3_256), `compat_md5`, **`integer` / MIISK** (durable NK→SK registry → Int64).
- **MIISK registry:** `{project}/.rbt/sk_registry/{model}.parquet`; SK `0` reserved Unknown;
  materialize-stamp only (not a pure SQL UDF).
- **Bare `sk()` / `surrogate_key('algo')`:** compile-time expansion from frontmatter `grain`.
- **Frontmatter stamp:** `surrogate_key:`, optional `surrogate_key_algo`,
  `surrogate_key_encoding`, `unknown_member: true` (all-zero Unknown row).
- **keyed_upsert × SK:** stamp after merge; compare default excludes `*_sk` / `_rbt_*`;
  receipts include `rows_kept`.
- **Bench:** `cargo bench -p rbt-datalake --bench surrogate_key`.
- **Docs:** `docs/adr/ADR_009_SURROGATE_KEYS.md`.

## [0.11.0] — 2026-08-15

RBT-C concurrent partition execution, Design B partition API, alias materialize,
bronze register reuse, and Parquet-preferred bronze path. Showcase example
`full_e2e_rbt_example` documents Arrow vs Parquet landing wall clocks.

### Added (bronze register path — Parquet preferred, Arrow spill reuse)

- **`scan.reuse_register`** (default **true**): reuse Arrow IPC (etc.) **spill Parquet** when
  the per-source bronze path fingerprint matches a sidecar
  (`.rbt/bronze_spill/{schema}__{table}.parquet.rbt_register.json`). Independent of
  `--skip-if-match` (whole-DAG skip). Still rematerializes silver/gold when forced.
- **CLI `--force-bronze-register`**: disable reuse for one run (also `RBT_BRONZE_REUSE_REGISTER=0`).
- **Parquet bronze listing fast path**: when `source_format: parquet` and landings need no
  path injects / require_partitions scan, register via **DataFusion listing** (no MemTable,
  no spill). Recommended for hive or `.parts/` Parquet bronze.
- **Docs**: preferred bronze = Parquet parts/hive; Arrow IPC remains fully supported via spill.

### Fixed (RBT-C Design B concurrency)

- L1/L2 private workers **clone the Rust model registry**
- L2 concurrent units pass **`partition_bindings`** into `execute_partition` (no mega re-scan)

### Examples

- **`examples/full_e2e_rbt_example`**: Design A/B/C/D; **`compare`** fair full-DAG wall clocks
  (Arrow+force-spill vs Parquet listing vs Parquet+RBT-C); `stg_ohlcv_bronzeparquet_1m.rs`;
  `land-parquet-bronze`, `spill-bench`, `diag`; `FINDINGS.md` generated by `compare`.
  Host package `full-e2e-rbt-example` (publish=false).

### Added (RBT-C Phase 3 — layout, manifest contract, cost heuristics)

- **Manifest v2 table contract:** `model`, `layout`, `grain`, `partition_by`, `part_key`,
  `sort_within_part`, `parallel_safe`; per-part `path`, `row_groups`, column `stats` min/max
  (parquet footer, best-effort)
- **`parts_layout: parts | hive`** on models (project `materialize.default_parts_layout`)
  - parts (default): `model.parts/part-{id}.parquet`
  - hive: `model/symbol=AAPL/data.parquet` (+ `_rbt_manifest.json` at table root)
- **Cost heuristics:** `large_parts_first` (default true), `max_inflight_bytes` (advisory);
  `enrich_plan_from_manifests` fills `estimated_bytes` / `estimated_rows` from existing parts
- **Doctor / explain:** concurrency config, parallel contracts, parts-manifest health;
  `explain --plan` shows est_bytes/est_rows
- **`rbt consolidate`** remains the human/BI monolith path (unchanged role)

### Added (RBT-C Phase 2 — Design B partition API / B6)

- **`RustModel::parallel_contract()`** — default `Unknown`; return `PartitionLocal { keys }`
  for per-partition kernels
- **`RustModel::execute_partition(ctx, part, input)`** — engine calls once per WorkUnit slice;
  default “not implemented” falls back to `execute()` with narrowed scope
- **`PartitionKey` / `PartitionInput`** — bindings + filtered stream and/or part paths from
  upstream `ref()` (manifest-aware when possible)
- **`build_partition_input`** helper; fail-closed `E_RBT_RUST_PARTITION`
- Prefer **`RustModelOutput::Stream`** (documented as default recommendation for large data)
- Verbose module docs on work units, concurrency config, alias, Design B

### Added (RBT-C Phase 1 — work units, concurrency, manifests)

- **`execution.concurrency`** in `rbt_project.yml`: `enabled`, `max_workers`, `strategy`
  (`serial` | `model_tier` | `partition` | `auto`), `multi_value_fanout_threshold`,
  `dirty_part_skip`
- **WorkUnit planner** (`plan_execution`): multi-value × `partition_by` → partition slices when
  model is `scoped_replace` + partition-local; else mega/IN plan
- **`ParallelContract` heuristic** + frontmatter `parallel_safe: true|false`
- **Serial fan-out** of partition units (N parts, not one multi-scope part)
- **L1 concurrent** independent models in a tier (private DataFusion sessions)
- **L2 concurrent** partition units (private sessions + atomic manifest merge)
- **Manifest v2 fields**: `part_meta` (rows, content_fp, source_fp, keys), `table_fp`, lockfile merge
- **Dirty-part skip** when `source_fp` matches current bronze fingerprint for that unit
- **CLI:** `rbt run --jobs N`, `--execution-strategy`, `rbt work-units --json`,
  `rbt explain --plan`
- **Spill dirs:** `.rbt/spill/{run_id}/worker_{i}/`
- Measure: `RBT_MEASURE_FANOUT=1` on `multi_value_in_vs_fanout` for fan-out path

### Added (RBT-C Phase 0 — honesty, alias, measure baselines)

Toward **0.11** concurrent partition execution ([plan](docs/plans/partition-work-units-and-concurrent-scheduler.md)).

- **Honest tier logs:** `Executing DAG Tier N with M independent model(s) (serial exec)`
  (no longer claims “parallel models” while the loop is serial)
- **`materialization: alias`** (aliases: `zero_copy_ref`, `zero_copy_clone`, `clone`, `zero_copy`)
  — hardlink / symlink / pointer sidecar; no Parquet re-encode. Optional `alias_of:` /
  `alias_ref:`. Fail-closed with `E_RBT_ALIAS` for lineage stamps, tests, missing upstream,
  multi-ref without `alias_of`, Design B nodes
- **Doctor / explain:** `W_RBT_ALIAS_CANDIDATE` when SQL looks like `SELECT *` identity but
  still rewrites; explain notes multi-value = filter and serial tiers
- **Measure packs:** `concurrent_tier_vs_serial`, `multi_value_in_vs_fanout` (serial / IN-filter
  baselines; concurrent and fan-out land in Phase 1)
- **Docs:** multi-value = filter (COMPLEX_BRONZE, README, EMBEDDING); Design B prefer Stream

### Analysis / plan

- [docs/analysis/partition-concurrent-execution-user-feedback.md](docs/analysis/partition-concurrent-execution-user-feedback.md)
- [docs/plans/partition-work-units-and-concurrent-scheduler.md](docs/plans/partition-work-units-and-concurrent-scheduler.md)

## [0.10.1] — 2026-08-13

### Added (diagnostics P0–P2)

- **CLI:** missing `rbt_project.yml` → `E_RBT_PROJECT_MISSING` with What failed / Context / How to fix
  (override: `RBT_ALLOW_DEFAULT_PROJECT=1` for intentional defaults)
- **`E_RBT_REF_MISSING`:** upstream model, expected path, parent/siblings, rebuild selects
- **`E_RBT_SQL_TABLE`:** wraps DataFusion table-not-found with registered tables + fix steps
- **`E_RBT_DEP_MISSING`:** missing `ref()` dependency lists models already in the DAG
- **`--error-json`:** global flag emits structured JSON error on failure
- **`rbt doctor -p`:** preflight yml/roots/layers/DAG/sample outputs (`--json` supported)
- Module: `core/diagnostics.rs`, `core/doctor.rs`

### Added

- **`materialize.wap_root`** — configurable WAP staging root (default `{project}/.wap`;
  absolute / project-relative / `$root` templates). Prefer same volume as lake outputs.
- **`atomic_publish` cross-volume fallback** — if rename fails across devices (Windows
  C:→F:), copy+delete with a warning (same-volume rename still preferred).

## [0.10.0] — 2026-08-13

### Added (Design B — Rust model nodes, ADR-003 B1–B5)

- **`ModelKind::Rust`** on `ModelNode`; SQL remains default for file projects
- **`RustModel` trait** (`async fn execute`) + `RustModelContext` /
  `RustModelOutput::{Batches, Stream}` + `batches_to_stream`
- **Registry:** `RbtEngineBuilder::with_rust_model`, `TransformationEngine::register_rust_model`
- **`ModelSpec::rust(name).refs([...]).sources([...])`** for programmatic DAGs
- Materialize: **table**, **keyed_upsert**, **scoped_replace**, **incremental_append**,
  table+parts (`consolidate:never`) → Parquet; same `ref()` registration as SQL
- Receipts (B4): `ModelRunResult.kind` (`sql`|`rust`) + `materialization`
- Fail-closed: `E_RBT_RUST_MODEL`, `E_RBT_RUST_SCHEMA`, `E_RBT_RUST_MAT`
- Re-export `async_trait` for host implementors
- Bench: `cargo bench -p rbt-datalake --bench design_b_sql_vs_rust` (window MA / lag at 10k–100k)
- Plan: [docs/plans/design-b-rust-models.md](docs/plans/design-b-rust-models.md)

### Added (embed polish after 0.9.0)

- **L1.6** — [docs/EMBEDDING.md](docs/EMBEDDING.md): single-ABI rule, workspace pin recipe, feature profiles
- **L1.9** — Stage re-entry: `stage_register_bronze`, `stage_execute_tiers` (`ExecuteTiersOptions`),
  `stage_write_receipt`
- **L1.10** — `ModelSpec` default `catalog_prefix` is **empty** (bare `ref()` matches engine tables)
- **A10.12** — Host bronze adapters: `register_host_adapter`, `register_named_adapter`,
  `NamedBronzeAdapter`; frontmatter `adapter:`; fail-closed `E_RBT_SOURCE_FORMAT` / `E_RBT_ADAPTER_DUP`
- **A10.13** — Multi-file scan order (`scan_order: path|mtime`) + optional `_ingest_seq` /
  `_source_mtime` for last-wins SQL
- Roadmap: deferred **schema_digest / contract_version convention** (consider later)

### Changed

- Library `ModelSpec` default catalog prefix: `"rbt"` → **empty** (breaking for embeds that
  relied on `rbt.`-prefixed `ref()` without dual-register; file projects unchanged)

## [0.9.0] — 2026-08-12

### Added (RBT-L1 — embeddable library surface)

First-class **library embed** path for hosts that do not want a `models/` tree or the full CLI/Iceberg default stack. ADRs: [ADR-004](docs/adr/ADR_004_FEATURE_FLAGS.md) … [ADR-008](docs/adr/ADR_008_UDF_HOST_SURFACE.md). Survey: [library-embedding-and-dag-crate-survey](docs/analysis/library-embedding-and-dag-crate-survey.md).

- **L1.1 — Cargo features** — `default = [sql, parquet, jshift, iceberg, cli]`. Embedders opt down:
  ```toml
  rbt-datalake = { version = "0.9", default-features = false, features = ["sql", "parquet"] }
  ```
  `cli` gates the `rbt` binary; `iceberg` / `jshift` gate optional deps.
- **L1.2 — Data stack re-exports** — `rbt::arrow`, `rbt::parquet`, `rbt::datafusion` (and `rbt::iceberg` when enabled) so hosts share one monomorphic ABI with the engine.
- **L1.3 — `DagBuilder` / `ModelSpec`** — programmatic `ModelDag` IR without a project directory; same execution path as file projects.
- **L1.4 — Lake ops façade** — `ops::plan_skip`, `stage_model_spec`, `upsert_registry` / `keyed_upsert_model_spec` for skip decisions and focused materialize helpers without owning the full CLI execute path.
- **L1.5 — Host UDFs** — `UdfPack` + `RbtEngineBuilder::with_udf_pack` / `register_udf_pack` so domain kernels register without subclassing `TransformationEngine`.

### Added (RBT-A10 — heterogeneous bronze adapters)

Make non-Parquet bronze a **documented, testable, registry-backed** path into Arrow for silver SQL.

- **`BronzeAdapter` trait** + `adapter_for` / `builtin_adapters` / `read_with_adapter` (`scan/adapter.rs`)
- Registry covers every `SourceFormat` variant; unknown formats fail closed with **`E_RBT_SOURCE_FORMAT`**
- Whole-file UTF-8 adapters: **`html`**, **`xml`**, **`robots`** (plus existing jsonl/json/csv/parquet/arrow_ipc/log/txt/toml/protobuf paths)
- **`ModelRole`** vocabulary (`stg_` / `ref_`·`lkp_` / `seed_` / `tf_`·`int_` / `dim_`·`fact_`·`obt_`) — intent for humans/agents; orthogonal to medallion layer (does not change materialization by itself)
- Named pipeline stages doc + thin Stage 1 façade: `engine/stages.rs` (`stage_plan_skip` → `ops::plan_skip`)
- Docs: [BRONZE_ADAPTER_MATRIX.md](docs/BRONZE_ADAPTER_MATRIX.md), [BRONZE_ADAPTERS.md](docs/BRONZE_ADAPTERS.md), [dag-pipeline-stages-and-storage](docs/concepts/dag-pipeline-stages-and-storage.md)
- Approach note: [a10-bronze-to-silver-approach…](docs/analysis/a10-bronze-to-silver-approach-adapters-silver-first-class.md) (A9 still deferred)

### Docs

- Publishing guide: feature table + embed profile ([PUBLISHING.md](docs/PUBLISHING.md))
- Roadmap: A10 microtasks marked Implemented; L1 pointer on dual-track plan

## [0.8.0] — 2026-08-08

### Added (RBT-A7 — keyed upsert / entity-grain merge)

- `materialization: keyed_upsert` (aliases: `upsert`, `scd1`, `type1`) — general merge
  primitive (not Type-1-only); Type-1 dims are a common consumer
- Frontmatter: `unique_key` (defaults to `grain` when omitted), `touch_columns`,
  `compare_columns`
- Pure in-memory upsert engine (`materializer/upsert.rs`) with NULL-safe compare
- Fail closed on **duplicate keys** in candidate batch (`E_RBT_UPSERT_KEY`)
- Hygiene: `W_RBT_UPSERT_HINT` for entity-grained mart/dim still using `table`
- v1: collect SQL + existing Parquet, atomic full rewrite; `RBT_UPSERT_MAX_ROWS`
- Receipt metrics: `rows_inserted`, `rows_updated`, `rows_touched`
- Example playbook: `examples/entity_registry` (stg log → tf latest → dim upsert;
  `scripts/demo_upsert.sh` multi-day insert/touch/update/keep)
- Measure: `entity_registry_upsert`
- Codes: `E_RBT_UPSERT_KEY`, `E_RBT_UPSERT_TOO_LARGE`, `E_RBT_UPSERT_SCHEMA`
- Roadmap: A16 grain/SK, A17 `latest_per`, A18 `model_type`, A19 SCD2, A20 fact/obt/tf

### Added (RBT-A6 — declared schema emit)

- `core/schema_emit`: shared helpers — `try_declared_schema`, `empty_batch_for_frontmatter`,
  `ensure_declared_columns`, `merge_stream_and_declared`, `SUPPORTED_LOGICAL_DTYPES`
- Zero-row SQL materialize writes Parquet with **declared** columns (not empty schema)
- Non-empty materialize: keep SQL columns; append missing declared cols as nulls
- Bronze `on_missing: empty` uses the same empty-batch helper (strict dtype on listed cols)
- Preview applies the same schema merge; docs-only columns (no `dtype`) are soft-skipped
- Docs: dtype map in `COMPLEX_BRONZE_AND_RUN_SCOPE.md`

### Added (RBT-A5 — parts-only publish / consolidate policy)

- `materialize.consolidate`: `auto` (default) | `never` | `always`
  - `auto`: table → monolith; incremental_append / scoped_replace → parts only
  - `never`: table also writes parts only (`part-full.parquet` under `.parts/`)
  - `always`: after parts strategies, rebuild monolith parquet from parts
- CLI **`rbt consolidate -s <model>`** (ops): rebuild monolith; parts remain authoritative
- Code: `E_RBT_CONSOLIDATE`; `ref()` registers parts dir for table+never

### Added (RBT-A4 — content-addressed bronze fingerprints)

- `fingerprint:` in `rbt_project.yml`: `mode` (`path_stat` \| `content_hash`), `algo`
  (`blake3` \| `sha256`), `max_bytes_per_file`
- Fingerprint prefixes: `path_stat:fnv1a64:…`, `content:blake3:…`, `content:sha256:…`
- Legacy bare `fnv1a64:…` still matches path_stat on skip
- Mode mismatch forces re-execute (no false skip)
- CLI `--fingerprint-mode`; env `RBT_FINGERPRINT_MODE` / `_ALGO` / `_MAX_BYTES`

### Added (RBT-A3 — phased publish metadata on receipts)

- Frontmatter `phase:` (optional free-form) + existing `tags:` flow into receipts
- Receipt `models[]` entries: `name`, `status`, `row_count`, `phase`, `tags`,
  `elapsed_ms`, `output_path` (JSON key renamed from `model_results`; still reads legacy)
- `schema_version: 2`; skip receipts keep empty `models`
- CLI **`rbt run --json`**: compact run summary to stdout (`models[]`, `wall_ms`, fingerprint)
- CLI `--receipt-json`: full on-disk receipt body (debug); prefer `--json` for orchestrators

### Added (RBT-A2 — scoped_replace materialization)

- `materialization: scoped_replace` — deterministic `part-{scope_id}.parquet` under
  `{model}.parts/`; re-run of the same scope **replaces** that part only
- `part_key:` frontmatter (default: `partition_by` ∩ run vars); `scope_part_id` FNV hex
- Manifest `part_rows` map for accurate totals after replace
- Peer scopes untouched; `ref()` still lists the parts directory

### Added (RBT-A1 — multi-value partition scope)

- **`ScopeValue`**: run vars are scalar or multi (`Single` / `Multi`)
- **Repeated `--var key=v`**, **`--var key:=["a","b"]`**, **`--var-file key=path`**
- Multi partition vars → `require_partitions_in` (hive path **IN** filter); scalar still equality
- Path templates refuse multi-value keys (`E_RBT_VAR_MULTI`); use partition filters instead
- Receipts serialize multi vars as JSON arrays; `scope_key` is multi-aware
- Limit: `DEFAULT_MULTI_VAR_LIMIT` (100_000) → `E_RBT_VAR_LIMIT`

### Added (P0 contracts + contract-diff)

- **`contracts.enums`** in `rbt_project.yml`: named value registries with `values`, `on_new`
  (`fail`|`warn`|`allow`), optional `labels`, optional `probe: { model, column }`
- Frontmatter `tests.accepted_values` may reference a contract by name
  (`source: works.source`) or keep an inline list
- **`rbt validate --contract-diff`**: sample bronze (jsonl/json) for registered enums and
  report `new_in_bronze` vs registry; optional `--var` partition filters
- Codes: `E_RBT_CONTRACT_NEW_VALUE`, `W_RBT_CONTRACT_NEW_VALUE`, `E_RBT_CONTRACT_UNKNOWN`, …

### Examples

- **`a1_multi_value_scope`** — multi-value `--var` / `--var-file` partition IN filter
- **`a2_scoped_replace`** — peer-safe part replace; `scripts/demo_scoped_replace.sh`
- **`entity_registry`** — multi-day keyed_upsert playbook (`scripts/demo_upsert.sh`)
- **`scripts/smoke_feat_a1_a7.sh`** — combined feature smoke (A1+A2+A7)
- **`examples/README.md`** — example catalog
- **`complex_bronze_landing`** research mini-lake v2: dual tracks (**AI × semiconductors** +
  **AI agritech**), polite APIs (PubMed XML, Crossref JSON, Europe PMC JSON, **OpenAlex**,
  **Semantic Scholar** + seed, arXiv Atom + seed), `assets.jsonl` inventory, richer works
  schema (`authors_json`, abstracts, keywords, `topic_track`), gold `tf_source_run_stats` +
  `dim_topic` + `fact_source_run`. Policy skips: Google Scholar + Examine.com (not free papers).
- Example uses `contracts.enums` for `works.source` / `works.topic_track`.
- Analysis: [docs/analysis/bronze-source-onboarding-friction.md](docs/analysis/bronze-source-onboarding-friction.md)
  — frictions + rbt product enhancements for bronze source growth.
- Analysis: [docs/analysis/a10-bronze-to-silver-approach-…](docs/analysis/a10-bronze-to-silver-approach-adapters-silver-first-class.md)
  — A10 approach (adapters + silver first-class roles); A9 deferred.

### Fixed

- `scripts/smoke.sh` medallion output paths (`lake/silver/stage`, `lake/gold/tf`)

## [0.7.3] — 2026-08-02

### Examples

- **`complex_bronze_landing`** rebuilt as a **research-papers mini lakehouse**
  (semiconductors + ML): polite bronze lander (`scripts/fetch_bronze.py`) for
  PubMed E-utilities (XML), Crossref JSON, arXiv Atom (when not rate-limited),
  `robots.txt`, and HTML abstract cards
- Mixed bronze filetypes under hive partitions; silver `stg_*` endpoints; gold
  `tf_paper_status` + dims/fact with SK + Unknown + relationships
- Measure scenario `complex_bronze` reads `lake/lz/LATEST_RUN.json`

## [0.7.2] — 2026-08-01

### Fixed (medallion topology)

- **Silver endpoints are `stg_*` only.** Never `stg_*` → silver/`tf_*` → gold.
- **Gold transforms** (`models/transforms` → `gold/tf`) may **only `ref` `stg_*`**.
- **Silver prep transforms** may only ref bronze/`tf_*`, then land `stg_*` (optional).
- Engine: `E_RBT_LAYER_TRANSFORM_BAND` if a `tf_*` refs both `stg_*` and `tf_*`.
- Staging may `ref` silver prep transforms; cannot ref other `stg_*` or marts.
- Examples (smoke, full_e2e, complex_bronze) use `silver/stage` + `gold/tf` + `gold`.
- Docs: [GOLD_DEFAULT.md](docs/GOLD_DEFAULT.md), ADR-001 layer decision updated.

## [0.7.1] — 2026-08-01

### Fixed / docs (Kimball gold hygiene)

- Rewrite [docs/GOLD_DEFAULT.md](docs/GOLD_DEFAULT.md): silver/`tf` allowed; gold transforms only touch silver **stage**; no `source()` of upstream `tf_*`
- Example `complex_bronze_landing`: `dim_site` SK + Unknown (−1); thin `fact_units` with `site_sk` FK + relationship on SK
- `rbt validate` modeling warnings: grain/unique, mart scan contracts, `source(tf_*)`, fact without relationships

## [0.7.0] — 2026-08-01

### Added (P6 — gold default surface)

- **Parts sources (G1):** `parts: true` / auto-detect `.parts` dirs and `_rbt_manifest.json`; multi-file parquet registration
- **Lineage stamps (G8):** frontmatter `lineage_stamp: true` → `_rbt_run_id`, `_rbt_contract_version`, `_rbt_model`, `_rbt_bronze_fingerprint`
- **Relationship tests (G6):** `tests.relationships` FK-ish checks vs already-materialised models
- Docs: [docs/GOLD_DEFAULT.md](docs/GOLD_DEFAULT.md) (parts, completeness filters, lineage, tests, env roots)
- Example gold models on `complex_bronze_landing`: `dim_site`, `fact_units`

## [0.6.0] — 2026-08-01

### Added (P5a — scoped lakes & optional bronze)

- **Run scope:** CLI `--var key=value` (repeatable), env `RBT_VAR_*` / `RBT_VARS`, library [`RunScope`](crates/rbt/src/core/run_scope.rs)
- Template expansion `{key}` / `${key}` in `scan_path`, `path_glob`, `require_partitions`
- Partition binds: vars merge into effective `require_partitions` for `partition_by` keys
- **`on_missing: empty|error`** on bronze frontmatter — optional artifact families register typed empty frames
- **`columns.*.dtype`** drives empty-frame Arrow schema (`utf8`, `int64`, `float64`, `bool`, …)
- Frontmatter **`stage_mode`** hint (`full_refresh` | `latest_only` | `append` | `mirror_bronze`)
- Project **`contract_version`** for fingerprint identity

### Added (P5b — job contract)

- **Bronze fingerprint** (fnv1a64 over filtered file set + contract version)
- **`RunReceipt`** JSON under `{project}/.rbt/runs/` (+ `latest_{scope_key}.json`)
- CLI `--skip-if-match`, `--run-id`, `--contract-version`, `--write-receipt`, `--receipt-json`
- `TransformationEngine::execute_dag_with_scope`
- Example: [examples/complex_bronze_landing](examples/complex_bronze_landing/) — multi-artifact outer reconciliation
- Docs: [docs/COMPLEX_BRONZE_AND_RUN_SCOPE.md](docs/COMPLEX_BRONZE_AND_RUN_SCOPE.md)

### Added (P5c — prove scale)

- Measure scenarios: `stream_vs_collect`, `whale_synthetic`, `complex_bronze`
- [`ModeCompare`](crates/rbt/src/measure/mod.rs) in JSON reports (stream vs collect wall + RSS)
- Synthetic whale generator: `RBT_MEASURE_ROWS` (default 100k), `RBT_MEASURE_PARTS` (default 20)
- Unit tests for small whale + stream_vs_collect on smoke fixture

### Notes

- RSS is Linux VmRSS after each pass (directional, not allocator peak)
- Host domain quarantine / Restate stays out of core (one scoped invoke per entity)
- P6+ gold/merge/remote still on dual-track roadmap

## [0.5.0] — 2026-07-31

### Added (P4 — measure, incremental, WAP, UDFs)

#### Built-in scalar UDFs (ADR-003 Design A)
- Auto-registered on every `TransformationEngine`: `rbt_upper`, `rbt_lower`, `rbt_trim`, `rbt_nullif_empty`
- API: `register_builtin_udfs`, `register_scalar_udf`, `BUILTIN_UDF_NAMES`

#### Incremental append (honest, part files)
- Frontmatter `materialization: incremental_append` (also `append` / `incremental`)
- Writes `model.parts/part-*.parquet` + `_rbt_manifest.json` (no full rewrite)
- `ref()` registers the **parts directory**
- **Not** row-level MERGE (`incremental_merge` errors with clear code)

#### Write-Audit-Publish (honest FS protocol)
- `materialize.wap: true` → stage under `.wap/{run_id}/`, audit, atomic publish
- Failed audit leaves production dest untouched; audit JSON retained
- **Not** Iceberg branch WAP theater

#### Measure packs
- `rbt measure --scenario smoke_pipeline|validate_dx|incremental_append`
- JSON report: wall_ms, rows, models, optional Linux VmRSS
- Default path: `{project}/.rbt/measure/{scenario}.json`

### Docs
- [docs/P4_CAPABILITIES.md](docs/P4_CAPABILITIES.md)

## [0.4.0] — 2026-07-31

### Added (P2 full — Iceberg catalog SoR proof gate)
- **Official Iceberg catalog materialize** for `--format iceberg` (default)
  - `MemoryCatalog` + **LocalFs** warehouse → `create_table` → `DataFileWriter` → `Transaction::fast_append` → **`commit`**
  - Post-commit **scan** asserts row count (same process)
  - Durable files: `data/rbt-*.parquet`, `metadata/*.metadata.json`, manifests/snap avro
  - `ref()` via `.rbt_iceberg_data` hint or first parquet under table root
- Config:
  ```yaml
  materialize:
    iceberg:
      mode: catalog      # default; use filesystem for hand-rolled vN layout
      namespace: rbt
  ```
- APIs: `write_iceberg_catalog_batches`, `write_iceberg_catalog_stream`, `verify_iceberg_catalog_table`

### Fixed (audit)
- MemoryCatalog default storage was **in-memory only** — forced `LocalFsStorageFactory` so SoR files persist
- Iceberg `ref()` registration for catalog UUID data files
- Smoke checks updated for official metadata layout

### Honesty
- Still **not** multi-writer REST/Glue OCC; in-process MemoryCatalog with FS warehouse is the proof gate
- Dual-write `parquet-and-iceberg` still uses filesystem sidecar layout

## [0.3.9] — 2026-07-31

### Added (P1 remainder + P2 lite + P3 DX)
- **Bronze Arrow IPC spill→Parquet** (`scan.spill_arrow_ipc`, default **true**)
  - Multi-file / hive Arrow IPC streams file-by-file into `.rbt/bronze_spill/{schema}__{table}.parquet`
  - Registers via DataFusion listing (`BronzeRegistrationMode::ScanSpillParquet`) — peak RAM ≈ one file + encoder
  - Config: `scan.spill_dir` (default `.rbt/bronze_spill`); set `spill_arrow_ipc: false` for legacy MemTable path
- **Iceberg FS multi-version metadata** (P2 lite, honest)
  - Full-refresh data file retained; `v{n}.metadata.json` history + `version-hint.text` increments
  - **Not** REST/Glue OCC — local snapshot log only
- **DX verbs (P3):**
  - `rbt validate` — DAG + bronze + ref hygiene; `--json` for CI
  - `rbt explain -s <model>` — compiled SQL, deps, bronze contract; `--json`
  - `rbt preview -s <model> [--limit N]` — ancestors materialize, target `LIMIT` (no target write)

### Tests
- Arrow IPC spill registration + spill file existence
- Iceberg stream metadata v1→v2 retention

## [0.3.8] — 2026-07-31

### Added (P1 — streaming materialize)
- **Default write path is stream**: `DataFrame::execute_stream` → batch write → drop batch → atomic publish
  - No full-result `Vec<RecordBatch>` retained for Parquet / JSONL / CSV / Iceberg FS
  - Atomic publish via `.name.ext.rbt-partial` → `rename` (same filesystem)
  - Partial artifacts deleted on stream/assert failure; last good dest retained until successful replace
- **`materialize.mode`**: `stream` (default) | `collect` (legacy emergency)
  - Env override: `RBT_MATERIALIZE_MODE=stream|collect` or `RBT_STREAM_MATERIALIZE=0|1`
- **`materialize.max_row_group_rows`** (default 1_000_000) and **`max_row_group_bytes`** (default 128 MiB) for Parquet flush
- **`StreamingAssertionRunner` / `UniqueKeyTracker`**: not_null, accepted_values, unique/grain across batches without holding all batches
- **`ref()` registration without in-memory result**: lake file path only; MemTable opt-in re-reads small files from lake
- Structured errors: `E_RBT_MATERIALIZE_*`, `E_RBT_REF_*`, `E_RBT_SQL`
- Docs: streaming plan status updated; [docs/STREAMING_MATERIALIZE_PLAN.md](docs/STREAMING_MATERIALIZE_PLAN.md)

### Tests
- Multi-batch stream Parquet write + unique fail cleans partial
- Streaming unique tracker cross-batch
- `materialize.mode` YAML parse

## [0.3.7] — 2026-07-31

### Added
- **`path_glob`** on staging frontmatter (string or list, OR match) via **globset**
  - **Strong semantics:** `literal_separator` — `*` / `?` stay in one path segment; use `**` for recursion
  - Basename-only patterns (no `/`) match any depth; path-shaped patterns match relative (and absolute when pattern starts with `/`)
- **`roots:`** map in `rbt_project.yml` with `$name` / `${name}` path templates
- Fallible absolute + multi-root path resolution with structured **`E_RBT_*`** errors
  (`E_RBT_ROOT_UNKNOWN`, `E_RBT_LAYER_PATH`, `E_RBT_MODEL_TARGET`, `E_RBT_PATH_GLOB_INVALID`, …)
- Engine **caches** project config (roots, materialize, scan limits) per `project_dir` for large DAGs
- **`source_format: protobuf`** opaque bronze (`_source_path`, `payload`, `payload_len`)
- **`scan.protobuf_max_payload_bytes`** — default **1 GiB** (`1024³`); optional override under `scan:` in `rbt_project.yml`
- Docs: [docs/MULTI_ROOT_AND_PATH_GLOB.md](docs/MULTI_ROOT_AND_PATH_GLOB.md) — multi-root, globs, protobuf cap, **DF listing pushdown disabled when `path_glob` is set**

### Changed
- Examples (`smoke_fixture`, `full_e2e_rbt_example`) use **`roots:` + `$lake/...`**, document `path_glob` / partition best practices for 0.3.7
- `RbtProjectConfig::load` errors use **`E_RBT_PROJECT_LOAD`** with parse hints

### Tests
- Workspace example project load + DAG build unit test
- Glob literal-separator / protobuf payload cap coverage

## [0.3.6] — 2026-07-31

### Added
- Configurable `ref()` registration via optional `materialize:` in `rbt_project.yml`
  - **Default:** lake-as-truth Parquet/file re-read (no config required)
  - **Opt-in:** `ref_strategy: memtable` with `memtable_max_rows` (default **50_000**)
- Docs: [docs/REF_STRATEGY.md](docs/REF_STRATEGY.md) with Criterion tradeoffs
- `TransformationEngine::execute_dag_with_materialize` for library/tests

### Changed
- Downstream `{{ ref() }}` no longer always retains a full-result MemTable

### Fixed
- Unique/grain key encoding for Parquet-sourced `Utf8View` / large strings (false duplicate failures after lake re-read)

## [0.0.3] — 2026-07-31

### Fixed
- Clippy clean under `-D warnings` (CI)
- Full e2e example README aligned to real 9-model DAG (`tf_bar_metrics*`, `tf_symbol`)
- Smoke fixture README: package name, select flags, output table

### Verified
- `cargo test -p rbt-datalake --lib` (41 tests)
- `bash scripts/smoke.sh`
- Full e2e: 9 models, ~3.1M 1m bars, 83 symbols, ~25s on workstation bronze snapshot

## [0.0.2] — 2026-07-31

### Changed
- **Single package `rbt-datalake`** (binary + lib import `rbt`): library + CLI binary in one crate (`crates/rbt` only)
- Workspace members reduced to `crates/rbt`; legacy `crates/rbt-*` trees removed
- Docs reorganized: active ADRs under `docs/adr/`, essays under `docs/archive/`
- Orphan crates on crates.io (`rbt-core`, `rbt-engine`, `rbt-scan`, `rbt-json`, `rbt-materializer`, `rbt-testing`) republished as **0.0.3 deprecation stubs** (README → use unified monorepo)

### Note
- crates.io package is **`rbt-datalake`** (`rbt` short name taken by unrelated crate). See [docs/CRATES_IO.md](docs/CRATES_IO.md).

## [0.0.1] — 2026-07-31

### Added
- CLI binary `rbt`: `compile`, `run`, `test`, `bench`
- `--select` with dbt-like `name` / `+name` / `name+` / `+name+` (execute mode always includes ancestors)
- Frontmatter-driven model tests on materialize; `rbt test` runs the selected subgraph
- Filesystem Iceberg-style table layout (`--format iceberg`, dual-write `parquet-and-iceberg`)
- Bronze scan: hive partitions, `require_partitions`, Arrow IPC stream auto-detect, `_source_path`
- Smoke fixture + `scripts/smoke.sh` + GitHub Actions CI workflow
- Column-level frontmatter (`description` / `context` / `dtype` / `unit`)

### Known limitations
- Iceberg path is full-refresh filesystem layout, not multi-catalog OCC / REST commit
- No `validate` / `explain` / `preview` yet
- Full in-memory collect for model execution
- API is `0.0.x` — may break
