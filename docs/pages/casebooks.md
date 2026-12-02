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
| Admin / Analyst | List, read, create, update, and delete casebooks (`GET`/`POST` `/api/casebooks`, `GET`/`PATCH`/`DELETE` `/api/casebooks/{casebook_id}`). |
| `analyst_masked` / `analyst_no_pii` | Read-only (`GET` only, with IPv4 addresses scrubbed across text fields); writes return `403 role_not_authorized`. |

## Storage & Tests

- **High-Scale:** Persisted in PostgreSQL (`incident_casebooks`) scoped by `service_id`.
- **Cloud Serverless:** Persisted per service in generation-CAS Fastly KV Store (`casebooks:{service_id}` in `casebooks.rs`).
- **Tests:** [`frontend/__tests__/app/casebooks.test.tsx`](../../frontend/__tests__/app/casebooks.test.tsx), [`tests/routers/test_casebooks.py`](../../tests/routers/test_casebooks.py).
