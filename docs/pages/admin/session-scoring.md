# Session Scoring (`/admin/session-scoring`)

Admin console for edge session scoring: a 0 to 100 risk score per request (quantized to multiples of 5 in `[0..=100]`) that combines Cookie Schema `v3` (`59`-byte head + `prev_route_path`, sliding 20-entry dwell window with upper-trimmed outlier resistance dropping top 10% longest dwells when `dwell_len >= 8` and lock-free `REPLAY_WINDOW_S = 5` s sustained-replay protection in L1) with a Laplace-smoothed (`L2_LAPLACE_ALPHA = 0.5`) direct route-transition anomaly matrix (L2, failing closed `L2 = 100` on unseen transitions in a populated matrix; `L2_SKIPGRAM_BETA = 0.7` remains defined in `backend/scoring/__init__.py` helpers). The Rust scorer in [`compute/scorer/`](../../../compute/scorer/) runs on Fastly Compute and reads the binary `FSM1` matrix from KV at runtime (valid legacy `v2` cookies rotate cleanly as `"missing"` rather than `"tampered"`). Operational background is in the [session scoring runbook](../../session_scoring_runbook.md).

Source: [`frontend/app/admin/session-scoring/page.tsx`](../../../frontend/app/admin/session-scoring/page.tsx), [`_sections/SessionScoringClient.tsx`](../../../frontend/app/admin/session-scoring/_sections/SessionScoringClient.tsx) and [`frontend/components/SessionScoring/`](../../../frontend/components/SessionScoring/) (`StatusPanel.tsx`, threshold slider, exclude-regex, matrix versions, labels, health, evaluation and top-flagged components).

## UI & Edition Parity

Both **High-Scale** and **Cloud Serverless** render the full `SessionScoringClient` console:

- **Status panel:** enabled state, scorer service, matrix version, drift between deployed and expected edge configuration, and Enable / Redeploy / Disable actions (Cloud adds a **Teardown** action via `POST .../scoring/teardown` with `confirm_service_id` CAS check). Missing prerequisites show a preflight instructions dialog.
- **Attached capture mode (Cloud):** When a service uses Attached log capture rather than managed provisioning, management/retrain/rotate-key/threshold/L2/exclude-regex controls are hidden (`enable|disable|teardown` return `409 scoring_not_supported_in_attach_mode`), showing **Configure Log Fields** instead; analytics render when `scoring_fields_enabled === true`.
- **Tabs:** Overview (flag/enforce threshold slider, L2 enforcement card, exclude-regex card, scoring health, score distribution, compliance, ROC/PR curves, per-reason AUC, scorer latency/error and fail-open breakdown charts, top-flagged sessions table), Labels (ground-truth session labels created here or from `/sessions`), Matrix history (restore, **Retrain**, **Rotate key**), and Audit.
- **Bundles:** Loads `/scoring/config` and `/scoring/analytics` to seed child cards cleanly without request waterfalls.
- **L2 Enforcement:** L1/L2 scores are always computed and logged. L2 contributes to the enforced combined score only after an operator enables it (`l2-enforce`); enabling fades it in over three days, disabling returns it to observe-only (no clock-driven auto-ramp).

### High-Scale vs Cloud Serverless Internals
- **Control Plane & Auth:** High-Scale runs Python FastAPI (`backend/routers/session_scoring/`, `backend/provision/session_scoring/`) + PostgreSQL/FOS `meta/`, where `_ANALYST_BLOCKED_SCORING_SUFFIXES` blocks mutation/admin routes while leaving some read routes open. **Cloud** runs natively in Compute [`compute/cloud/src/admin/scoring.rs`](../../../compute/cloud/src/admin/scoring.rs) (generation CAS, `scoring:audit:{sid}`), and `compute/cloud/src/shell.rs` enforces **strict `Role::Admin` on all `/api/services/*/scoring/*` routes**.
- **Retraining:** High-Scale trains server-side over ClickHouse `request_facts`; **Cloud** trains in browser DuckDB-WASM (`retrainCloudScoring`, 250k row cap in `scoring-train.ts`) and posts matrix/stats/AUC to Compute (`POST .../scoring/retrain`), writing binary `FSM1` to the `scoring_matrix` KV Store and JSON to FOS `processed/scoring/matrices/*`.
- **Analytics & Labels:** High-Scale uses ClickHouse and PostgreSQL `scoring_labels`. Cloud runs DuckDB-WASM Parquet scans (`scoring-reads.ts`, `scoring-bridge.ts`) and stores labels in `fla_state` KV under `scoring:labels:{id}`. Compute mirrors writes to FOS `processed/scoring/labels.json` and reads that copy only when the KV record is absent. When `enrichment_partial === true` on `/scoring/analytics` or `/scoring/top-flagged`, `SessionScoringClient` and `TopFlaggedTable` display a `"Partial enrichment"` badge and `"Some rows could not be fully enriched within budget."` alert.

## Roles

- **High-Scale:** Admin only for control/config routes (`require_admin`, `_ANALYST_BLOCKED_SCORING_SUFFIXES`); `/evaluation`, `/curves` and `/evaluation/per-reason` plus the mutating and config suffixes return `403` for share analysts.
- **Cloud Serverless:** Strictly `Role::Admin` across every `/api/services/*/scoring/*` endpoint (`compute/cloud/src/shell.rs`).

## Backend

High-Scale routers in [`backend/routers/session_scoring/`](../../../backend/routers/session_scoring/) (prefix `/api/services`, paths `/{service_id}/scoring/...`): `scoring_admin.py`, `scoring_analytics.py`, `scoring_vcl.py`; Cloud native handlers in `compute/cloud/src/admin/scoring.rs` (bridged by [`frontend/lib/cloud-engine/scoring-bridge.ts`](../../../frontend/lib/cloud-engine/scoring-bridge.ts), `native-routes.ts`). Models in [`backend/models/analytics/sessions.py`](../../../backend/models/analytics/sessions.py).

| Group | Endpoints |
|---|---|
| Composites | `GET config`, `GET analytics` (`since_hours` 1 to 168, optional `end_time` / `clamp_end`) |
| Status and edge | `GET status`, `POST enable`, `POST disable`, `POST teardown` (Cloud native) |
| Thresholds | `GET`/`PUT threshold`, `GET`/`PUT enforce-threshold`, `GET`/`PUT l2-enforce`, `GET`/`PUT enforce-status-code`, `GET`/`PUT exclude-regex`, `POST exclude-regex/validate` |
| Matrix and keys | `GET matrix-versions` (`scoring/matrix/versions` on Cloud), `POST matrix-versions/{version}/restore` (`matrix/versions/restore` on Cloud), `POST retrain`, `POST rotate-key` |
| Analytics | `health`, `score-distribution`, `compliance-breakdown`, `latency-timeseries`, `evaluation`, `evaluation/per-reason`, `curves`, `threshold-preview`, `top-flagged` (`since_hours`, optional `end_time` / `clamp_end`), `sessions/{sid}/events` (all `GET`) |
| Labels and audit | `GET`/`POST labels`, `PATCH`/`DELETE labels/{label_id}`, `GET audit` (`limit`, `since`) |

Deploy and teardown orchestration is in [`backend/provision/session_scoring/`](../../../backend/provision/session_scoring/) (KV store, config store, secret store, Wasm deploy, VCL snippets). The internal scoring sub-fetch carries `x-sigsci-skip-inspection-once` so NGWAF does not inspect the internal call; the VCL does not retry the sub-fetch and fails open on timeout or error. Matrix and history are stored under `meta/` in FOS beside the admin state. CLI equivalents: `python -m backend.provision.cli enable-scoring|disable-scoring --service-id <id>`.

## Widgets and data

One row per data request the page makes. "Cloud" is the in-browser engine (`frontend/lib/cloud-engine/`); "summaries" are the v3 summary bundles written at ingest; "raw scan" is a DuckDB-WASM read of Parquet under the single-load browser scan limit (64 MiB, 256 files). Over-limit raw scans stream disjoint chunks via `queryCloudScoringChunked` (`streamCloudRange`) and merge results across the full range rather than narrowing.

| Widget | Request | Data needed | High-Scale source | Cloud source | Cloud over the scan limit |
|---|---|---|---|---|---|
| Service selector fallback | `GET /api/services` (`SessionScoringClient.tsx`, when `activeServiceId` and bootstrap `active_service_id` are unset) | Service list | `backend/routers/services/` | Compute `/api/services` | — |
| Health, top flagged (200), score distribution, compliance, latency timeseries, evaluation, per-reason | `GET /api/services/{id}/scoring/analytics?since_hours` (`scoringQueryOptions.ts`, optional `end_time`/`clamp_end`), which seeds the child cards' cache entries; children can also call their own routes | Hourly aggregates over the edge score columns; AUC and ROC against labels | `scoring_analytics.py`: the per-route handlers run in a thread pool over `request_facts`, anchored to `end_time` (or `clamp_end`, else `now`), cached 20 s | No summaries: a raw scan of `SCORING_CORE_COLUMNS` (`scoring-reads.ts`); `top-flagged` enriches pass 2 with `SCORING_ENRICH_COLUMNS` | Over the single-shot scan limit, `queryCloudScoringChunked` streams and merges chunks (`TDigest` quantiles, hourly buckets, health, evaluations, top-flagged). Top-flagged pass-2 bisects over-budget time clusters (up to depth 6) and sets `enrichment_partial: true` with null details (`[redacted]` if masked) for any cluster still over budget; `TopFlaggedTable` displays the partial-enrichment warning |
| Session events drill-down | `GET /api/services/{id}/scoring/sessions/{sid}/events` (`SessionFlagAndEvents.tsx`) | Per-request events for one session | `scoring_analytics.py` over `request_facts` | Raw scan of `SCORING_EVENTS_COLUMNS` (`scoring-reads.ts`) | `queryCloudScoringChunked` streams chunks and collects up to 500 events (`403` when client IPs are masked) |
| Status, threshold slider and preview, L2 card, exclude-regex, matrix versions, audit, labels | `GET /api/services/{id}/scoring/config` plus the individual `status`, `threshold`, `threshold-preview`, `enforce-threshold`, `l2-enforce`, `exclude-regex`, `matrix-versions`, `audit`, `labels` routes and mutations | Control-plane state; the threshold preview counts rows by score | `scoring_admin.py`, `scoring_vcl.py`; preview over `request_facts` | Compute (`compute/cloud/src/admin/scoring.rs`) through `scoring-bridge.ts`; the preview is a raw scan | Preview: as above |

## Tests

- E2E: `/admin/session-scoring — Admin Session Scoring Configuration Contract` in [`frontend/e2e/pages/admin-overview.spec.ts`](../../../frontend/e2e/pages/admin-overview.spec.ts)
- Backend: [`tests/routers/test_session_scoring_router.py`](../../../tests/routers/test_session_scoring_router.py), [`tests/scoring/test_scorer_and_matrix.py`](../../../tests/scoring/test_scorer_and_matrix.py), [`tests/provision/test_session_scoring_orchestrator.py`](../../../tests/provision/test_session_scoring_orchestrator.py)
