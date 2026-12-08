# ADR-27 (ADR-027) — Cloud KV CAS Monotonic Commit Protocol

**Status:** Accepted
**Date:** 2026-12-02

## Context

Fastly Compute enforces a hard ceiling of **32 backend requests per Wasm execution** (`BackendBudget` in `compute/cloud/src/admin/transport.rs`), with one-shot synchronous admin endpoints capped at **30 budgeted calls** (`Context::call_cap`) where every `Context::get`, `Context::cas`, `Context::secret`, Fastly REST API call, and Fastly Object Storage (FOS) request consumes 1 call.

During Cloud disaster-recovery (`compute/cloud/src/admin/dr.rs::recover`, serving `POST /api/admin/provision/recover` and `/api/provision/recover`), a single synchronous invocation must validate credentials, inspect the Fastly service and FOS `meta/cloud_dr_state.json`, optionally scan the FOS Parquet catalog head, upsert `u` (`0..=3`) auxiliary KV records (`views:<service_id>`, `ingest:rum:watermark`, `ingest:watermark`), and then execute `commit_calls` (`pending_secret_puts + base_commit_writes`) mandatory tail writes (`put_secret`, `svc:<service_id>`, optional `logs:cursor:<service_id>` audit-outbox trim CAS, and `admin:install`), optionally followed by post-commit cursor seeding (`cursor_hold`) and front Edge Dictionary sync (`front_calls`).

Each of the `u` auxiliary KV keys can independently be in one of `3` prior states (`3^u` combinations):
1. **Absent** (`CAS(None)` succeeds in `1` call; `GET + CAS(None)` takes `2` calls).
2. **Present with identical payload** (`kv_payload_matches` is `true`: `GET` takes `1` call and skips `CAS`; optimistic `CAS(None)` fails with `409` in `1` call and still requires `GET` = `2` calls).
3. **Present with stale payload** (`GET + CAS(Some(gen))` takes `2` calls; optimistic `CAS(None)` fails with `409` and then requires `GET + CAS(Some(gen))` = `3` calls).

Unconditionally pre-reading all `u` keys (`2 * u` worst-case budget) wastes up to `u` calls on a genuinely empty cold-start KV store, starving optional catalog-scan depth, `cursor_hold`, or `front_calls`. Conversely, blindly issuing optimistic `CAS(None)` when `remaining_calls < commit_calls + 2 * u - 1` can write Key 0 and then run out of budget (`503 backend_budget`) if Keys `1..u-1` already exist, leaving partial KV writes behind on a failed recovery, or incur multiple `+1` `409` penalties across keys and violate budget monotonicity across the `3^u` state space.

## Decision

`recover` uses a budget-gated hybrid KV upsert protocol (`dr.rs:2505-2585`, paired with `plan_reserves` at `dr.rs:2202-2258`) that guarantees **zero partial KV writes on `503 backend_budget`** and **at most one `409` conflict call** across all `3^u` prior KV states:

1. **Hard pre-flight floor**:
   - Reject immediately with `503 backend_budget` if `remaining_calls < commit_calls + u` before issuing any KV read or write.
2. **Optimistic `CAS(None)` entry gate (`use_optimistic`)**:
   - Enter optimistic mode on Key 0 only when `u >= 1`, `remaining_calls >= commit_calls + 2 * u - 1`, and `remaining_calls < commit_calls + 2 * u + front_calls + cursor_hold` (excluding `base_upserts == 0 && remaining_calls == commit_calls + 2 * u`, where full pre-read already fits without displacing front-dictionary or cursor calls):
     - **Key 0 absent (`CAS(None)` succeeds, 1 call spent)**: Remaining budget is `>= commit_calls + 2 * (u - 1)`. Even if every remaining key `1..u-1` exists with a stale payload (`GET + CAS(Some(gen))` = `2` calls each), all remaining upserts and `commit_calls` are guaranteed to complete without a mid-upsert `503`. Subsequent key `i` (with `after` keys following it) attempts `CAS(None)` only while `all_absent` holds **and** `remaining_calls >= commit_calls + 3 + 2 * after` (reserving `3` calls for key `i`'s potential `409 + GET + CAS` plus `2 * after` for the tail). On the first `409`, `all_absent` becomes `false`, switching key `i` and all remaining keys to `GET` + conditional `CAS(Some(gen))` so at most **one** key in the entire phase can ever pay the `+1` `409` cost.
     - **Key 0 present (`CAS(None)` returns `409`, 0 KV writes performed)**: Immediately switch to a read-only pre-check (`context.get`) across all `u` keys (skipping keys that satisfy `kv_payload_matches`), verify `remaining_calls >= commit_calls + pending_writes.len()` before issuing the first write `CAS`, and return `503 backend_budget` with **zero KV mutations** if the remaining budget is insufficient.
3. **Deterministic pre-read path (`!use_optimistic`)**:
   - Whenever `remaining_calls < commit_calls + 2 * u - 1` (tight budget) or `remaining_calls >= commit_calls + 2 * u + front_calls + cursor_hold` (abundant budget), `context.get` reads all `u` keys up front, filters out no-op writes via `kv_payload_matches`, verifies `remaining_calls >= commit_calls + pending_writes.len()` prior to any `CAS`, and executes `pending_writes` with zero `409` waste and zero partial writes on `503`.

## Implementation & Code Pointers

- [`compute/cloud/src/admin/dr.rs`](../../compute/cloud/src/admin/dr.rs):
  - `recover` (`L1926-2745`) — end-to-end synchronous DR recovery orchestration.
  - `plan_reserves` (`L2202-2258`) — reserve budgeting (`safe_u = 2 * u - 1` on cold start for `u >= 1`, `2 * u` otherwise) so `scan_catalog_head` leaves enough calls for guaranteed upsert + commit completion.
  - Upsert commit phase (`L2505-2585`) — `use_optimistic` gate (`rem >= commit_calls + 2 * u - 1`), `all_absent` single-`409` cap (`rem >= commit_calls + 3 + 2 * after`), `kv_payload_matches` no-op elision, and pre-write `pending_writes` budget verification.
- [`compute/cloud/src/admin/transport.rs`](../../compute/cloud/src/admin/transport.rs):
  - `BackendBudget` (`L280-311`) and `Context::call_cap` / `Context::remaining_calls` (`L632-660`) — Fastly Compute 32-call ceiling and 30-call synchronous endpoint budget accounting.

## Consequences

- **Positive:** Cold-start recoveries with absent KV records save up to `u` backend calls (`u` calls instead of `2 * u`), preserving budget for FOS catalog scanning, cursor seeding, and front Edge Dictionary synchronization, while mathematically eliminating half-written KV state on `503 backend_budget` and preserving strict monotonicity across all `3^u` cold/warm KV combinations.
- **Trade-offs:** Adding a new auxiliary KV record to `planned_upserts` automatically scales `u_count` and `base_upserts`, tightening the calls available to `scan_catalog_head` under the fixed 32-call Fastly Compute ceiling; any new post-upsert write must be included in `commit_calls` before `plan_reserves` and `use_optimistic` run.
