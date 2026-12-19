# ADR-10 — Schema Evolution Contract

**Status:** Accepted
**Decided by:** Engineering retrospective

## 1. Context

A v3 install has three schema surfaces:

- **Built-in log fields**, defined with `LogField(...)` entries in `LOG_FIELD_CATALOG` ([`backend/core/catalog.py`](../../backend/core/catalog.py)). Each logged field carries a VCL expression, types and a stable `wire_slot`.
- **Custom log fields**, per service in the service config (`log_fields.custom_fields`), checked by `validate_custom_field` in the same module and stored in ClickHouse's `custom_fields Map(String, String)` column, so adding one needs no DDL.
- **Storage schemas**: ClickHouse DDL in [`backend/high_scale/sql/`](../../backend/high_scale/sql/) and PostgreSQL DDL in [`backend/core/metadata/pg_schema.py`](../../backend/core/metadata/pg_schema.py) and `backend/high_scale/postgres_control/`. Both are created at startup. Every install is a fresh install, so these schemas support fresh installs only: a change edits the `CREATE` statements, with no `ALTER` or migration path.

The Rust session scorer in `compute/scorer/` reads log lines positionally, so the wire order is the part that breaks silently.

## 2. Decision

Log-field changes are **additive-only by default**. Field-slot stability is load-bearing for the Rust scorer; any change to the wire order needs a coordinated `compute/scorer/` change in the same PR.

### 2.1 Adding a built-in log field

1. Add a `LogField(...)` entry to `LOG_FIELD_CATALOG` with a **new** `wire_slot`. Never reuse or reorder an existing slot. See [CONTRIBUTING.md](../../CONTRIBUTING.md#adding-log-fields-and-insights) for the related catalog files.
2. Add the storage and query support each edition needs (a ClickHouse column in the `CREATE` statement if the field needs one, and the Cloud summary or query support).
3. Run [`tests/core/test_field_registry.py`](../../tests/core/test_field_registry.py); `test_wire_order_matches_legacy_emission_order` and `test_registry_invariants_and_parity` are the gates. If the scorer reads the field, update `compute/scorer/` and its fixtures in the same PR.

### 2.2 Removing or renaming a built-in field

Don't rename; add a new field and retire the old one. To retire a field, stop emitting it in the target release and keep its `wire_slot` reserved so no later field reuses it. Coordinate the `compute/scorer/` change in the same release and note it in CHANGELOG.md.

### 2.3 Custom fields

Custom fields go through the service-update API and `validate_custom_field` (VCL injection guards, type checks, name collisions). Their values land in the `custom_fields` map, so adding or disabling one never changes a table schema. Disabling a field stops its collection; values already stored stay until they age out.

### 2.4 Guarantees

- **Reads across a field addition**: rows written before the field existed return NULL or an empty value for it. Reading older data never breaks.
- **Frontend field catalog**: served via `/api/log-fields/catalog` (bootstrap endpoint). The frontend re-fetches on service switch.
- **OpenAPI / typed-client surface**: a Pydantic model addition produces an additive change to `frontend/types/api.generated.ts`. The pre-commit `regen-openapi` hook is the drift gate. See [ADR-12](12-api-versioning.md) for what counts as a breaking change at the HTTP surface.

## 3. Out of Scope

- **API versioning doctrine.** Field additions are additive at the HTTP surface; [ADR-12](12-api-versioning.md) covers what counts as breaking and how the OpenAPI client stays in sync.
- **Field-type changes.** Not supported. If a built-in field's type needs to change, hard-remove the old field, add a new one with the new type and a different name, run a data migration to backfill. We've never done this; the contract above defaults to "don't."
- **Rust scorer wire-format evolution beyond field additions.** Scorer changes are coordinated via the scorer's own version pinning in `compute/scorer/`. This ADR's contract ends at the catalog's `wire_slot` order.
- **Frontend per-field UI labelling / formatter assignment.** Lives in the field catalog as metadata but the UI behavior is the frontend's concern.
- **Cost-model implications of new fields** (storage growth, query cost). Covered by [ADR-07](07-feature-budgets.md) — every new endpoint that touches a new field declares a budget.

## 4. Failure Modes & Recovery

| Scenario | Behavior |
|---|---|
| Existing `wire_slot` reused or reordered | The scorer mis-attributes every later field; security scores become noise. `tests/core/test_field_registry.py` catches it. If shipped: revert the slot change. |
| Custom field added with name colliding with a built-in | `validate_custom_field` rejects at the service-update endpoint. |
| A custom field's producer changes the value's type | Values are stored as strings in the `custom_fields` map; readers that cast them (`toInt64OrNull` and friends) return NULL for values that no longer parse. Fix the producer's VCL expression. |

## 5. Verification

This ADR succeeds if:

- A new built-in field follows §2.1 without a review comment asking for a missing step.
- `test_field_registry.py` continues to pass on every PR (the parity guarantee).
- No "scorer parity broke silently" incident ever happens.
- Custom-field type changes are caught at validation, not in production.

It fails if a `wire_slot` is reused or reordered, or if someone adds another schema-evolution mechanism without amending this ADR.

## 6. Rollback

The schema-evolution code is load-bearing; the ADR documents existing behavior. Rollback = delete the doc.

A change to one of the rules above (e.g., decide we DO want to allow reusing a `wire_slot` via remapping logic) requires amending this ADR with the new rule, the trigger for the change, and a coordinated scorer change. Don't silently bend a rule.
