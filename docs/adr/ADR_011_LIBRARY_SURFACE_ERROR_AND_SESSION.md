---
tags: [adr, library, error, prelude, session, embed]
node_type: adr
aliases: [ADR-011, RbtError, prelude, from_session]
status: accepted
---
# ADR-011: Library surface — prelude, typed errors, session ownership

## Status

**Accepted**  
**Date:** 2026-09-14 · **Epic:** library embed contract  
**Related:** [[ADR-005 Data stack re-exports]] · [[ADR-007 Lake ops façade]] ·
[[ADR-008 UDF host surface]] · [[rbt-datalake library antipatterns]] ·
[[rbt-datalake skip identity and library surface]]

## Context

`rbt-datalake` is a public library (`use rbt::…`). The crate-root re-export list is
on the order of 200 names; public APIs return `anyhow::Result`; `thiserror` is
unused; `is_partition_not_implemented` string-matches error text;
`TransformationEngine` always constructs a new `SessionContext`.

A 2026-09-14 host letter plus an internal DoD/patterns review agreed:

| # | Item | Priority |
|---|------|----------|
| 1 | Curate a façade / prelude for embedders | **P0** |
| 3 | Typed public errors (`RbtError`), stop parsing strings | **P0** |
| 2 | Private fields / `#[non_exhaustive]` on IR types | P2 (gradual; skip types first) |
| 4 | Engine-owned adapter registry (no library singleton as the *only* path) | P2 |
| 5 | `from_session(ctx)` | **P1** |

**Deferred (review item 6):** `sql` / `parquet` Cargo features are documentation
markers and do not strip DataFusion. That is a compile-time split, not this epic.
Do not advertise “slim = no DataFusion.”

## Decision

1. **`rbt::prelude`** — the documented embedder import. Contains DAG construction,
   engine, Design B, skip/ops, `RbtError`, `RunScope`. Crate-root re-exports remain
   for 0.12 compatibility; new docs point at prelude.
2. **`RbtError`** (`thiserror`, `#[non_exhaustive]`) with stable `E_RBT_*` codes
   and `code()`. New control-flow errors (partition-not-implemented, identity
   clash, skip/receipt) are this type. `anyhow::Error` still wraps at older
   boundaries; downcast works. `is_partition_not_implemented` downcasts first,
   string-match only as legacy fallback.
3. **`TransformationEngine::from_session` / `session` / `into_session`.** `ctx`
   stays accessible for 0.12 (`pub ctx`) but docs prefer `session()`.
4. **`RustModel::content_id()`** — optional host formula identity for skip
   (ADR-010). Default `None`.
5. Adapter process-global registry remains for `LakeScanner` without an engine;
   engine also owns a registry and `register_*_adapter` on the engine. Full
   retirement of the process singleton is a later minor.

## Consequences

- Embedders can `match` / downcast `RbtError` instead of scraping messages.
- Hosts that already own DataFusion can inject the session (ADR-005 ABI still
  applies: use `rbt::datafusion`).
- Crate-root soup is not deleted in this change (semver); prelude is the
  forward contract.

## Alternatives rejected

| Alt | Why not |
|-----|---------|
| Convert every `anyhow` call site in one PR | Too large; gradual with downcast |
| Split crates again (`rbt-core`, …) | Recreates 0.0.1 orphans |
| Make `sql` feature actually optional now | DataFusion is the SQL spine; marker honesty is a later compile split |
