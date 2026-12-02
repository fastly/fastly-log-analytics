# Casebooks (`/casebooks`)

Incident investigation notebooks across both **High-Scale** and **Cloud Serverless**, storing summaries, status, confidence, coverage/limitations, hypotheses, unknowns, pinned charts, BubbleUp diffs, URL patterns, and sample request IDs.

Source: [`frontend/app/casebooks/page.tsx`](../../frontend/app/casebooks/page.tsx), High-Scale router [`backend/routers/casebooks.py`](../../backend/routers/casebooks.py) (`backend/repositories/casebooks.py`), and Cloud Compute handler [`compute/cloud/src/admin/casebooks.rs`](../../compute/cloud/src/admin/casebooks.rs).

## URL parameters

| Parameter | Meaning |
|---|---|
| `service` / `service_id` | Active service (logging service ID). |
| `id` | Optional casebook ID to open its detail view instead of the service list. |

## Roles

| Role | Access |
|---|---|
| Admin | List, read, create, update, and delete casebooks (`GET`/`POST` `/api/casebooks`, `GET`/`PATCH`/`DELETE` `/api/casebooks/{casebook_id}`). |
| Analyst (unmasked) | Read-only (`GET` only); writes return `403 role_not_authorized`, and `PinToCasebookButton` is hidden for analysts. |
| `analyst_masked` / `analyst_no_pii` | Read-only (`GET` only, with IPv4 addresses and PII keys scrubbed across text/JSON fields); writes return `403 role_not_authorized`. |

## Widgets and data

One row per data request the page makes.

| Widget | Request | Data needed | High-Scale source | Cloud source |
|---|---|---|---|---|
| Casebook list and detail (detail is picked from the list by `?id=`) | `GET /api/casebooks` (`lib/casebooks.ts`, `CasebooksClient.tsx`); writes through `POST`, `PATCH`, `DELETE` | Small JSON documents | Postgres `incident_casebooks` (`backend/repositories/casebooks.py`) | Compute KV `casebooks:{service_id}` (`compute/cloud/src/admin/casebooks.rs`) |
| Pin to casebook button on BubbleUp, Query and Insight cards | Same routes (`PinToCasebookButton.tsx`), fetched while the popover is open; shares the list's cache entry | Same | Same | Same |

Casebooks read no request logs, so the browser scan limit does not apply.

## Storage & Tests

- **High-Scale:** Persisted in PostgreSQL (`incident_casebooks`) scoped by `service_id`.
- **Cloud Serverless:** Persisted per service in generation-CAS Fastly KV Store (`casebooks:{service_id}` in `casebooks.rs`).
- **Tests:** [`frontend/__tests__/app/casebooks.test.tsx`](../../frontend/__tests__/app/casebooks.test.tsx), [`tests/routers/test_casebooks.py`](../../tests/routers/test_casebooks.py).
