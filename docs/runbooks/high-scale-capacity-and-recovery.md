# High-Scale Capacity and Recovery

One install handles up to **45,000 requests per second** on the [hardware below](#rated-capacity). When more than that arrives, High-Scale falls behind and catches up later. It never silently samples or discards events.

If an install has to be replaced, it should accept new logs within two minutes and have the latest 24 hours usable within 15 minutes. Anything the archive has acknowledged is never lost.

## Watermarks and tiers

High-Scale tracks request, RUM vitals, RUM errors, and CMCD watermarks
independently. The ClickHouse serving watermark identifies the service, domain,
owner epoch, coverage bounds and last visible event, when present. It leaves
`last_accepted_cursor` and `last_archived_event_id` unset. Check the ingest
ledger and archive manifests for those positions.

Recent and warm queries use ClickHouse facts and aggregates. FOS holds the
cold archive. The fact-page API in `backend/high_scale/query_service.py` caps
pages at 500 rows and uses signed keyset cursors. Its `QueryResponseMetadata`
includes the domain watermark, exactness, coverage, freshness lag and error
state. This is not a common envelope for every dashboard response.

## Recovery

FOS is the durable source of truth and recovery authority. ClickHouse backups
may accelerate recovery but cannot replace the verified archive. Source
deletion requires an acknowledged source, a replayable archive, an elapsed
deletion deadline and a matching owner epoch. An active replay lease blocks
deletion when a lease checker is configured; the default is `NoReplayLease`.

## Late-arriving RUM source objects

RUM source listing (`rum_vitals` and `rum_errors`) maintains independent
forward and reinspection positions in `high_scale_source_cursors`:

- `source_cursor` is the forward cursor (opaque paginator tokens and
  `__terminal__:<key>`/S3 `StartAfter`).
- `reinspection_cursor` is a separate per-domain cursor for an occasional
  bounded pass over the RUM prefix.
- `forward_pages_since_reinspection` counts successful forward pages. After
  ten pages, the next worker listing inspects exactly one reinspection page,
  then returns to forward discovery. Multi-page sweeps resume after the last
  key with `StartAfter`; they do not restart at page one each tick.
- Reinspection uses the normal source-object ledger, claim, archive, and
  publication path. Its state is persisted separately and owner-epoch fenced;
  it never rewinds the forward cursor. A failed/transiently unreadable page
  advances neither position. Confirmed missing objects are durably recorded
  as `source_missing` and may be skipped, matching the forward-stream policy.

Both columns are part of the `high_scale_source_cursors` schema; a new cursor
row starts with an initial reinspection cursor and a zero page count. This is eventual
reconciliation, not a freshness SLA: each sweep page is bounded, but a large
RUM prefix can take many worker ticks to revisit. It does not promise that a
late object is found within 20 seconds. Request discovery is unchanged.

For a known, relevant missed object, prefer an exact-key idempotent reconcile:
read its current S3 metadata and payload, register the exact descriptor with
`discover_source`, claim it through `claim_sources_batch`, then pass that
single descriptor/payload to `HighScaleIngestController.ingest_batch` with no
next cursor. This uses the regular archive/publication path without changing
either discovery cursor or replaying unrelated objects. Verify the resulting
source-ledger and serving/archive records before declaring the reconciliation
complete; do not reset or rewind a shared cursor for a key-specific repair.

`rum_vitals` and `rum_errors` list the same `raw/rum/` objects, and the source
ledger is unique per `(service_id, object_key)`, so whichever domain discovers
an object first owns it. One beacon can carry both vitals and errors. The
ingest controller therefore also decodes the sibling domain from the claimed
payload and publishes the rows that pass `row_matches_serving_domain` under a
distinct batch id (`{manifest_id}:{sibling}`), before acknowledging the source.
Retained archive `raw_json` preserves the original beacon; repair, if ever needed, must be scoped and duplicate-checked, never a cursor reset.

### Publication failures after the archive commit

Workers default to `HIGH_SCALE_DEFER_ARCHIVE_FLUSH=1`: they publish to
ClickHouse first, mark sources `appended`, and archive them in a later
snapshot. A publication failure in that path goes back through source ingest,
not the archive retry described below.

When a ClickHouse fact, sibling or derived publication fails after the archive
manifest reached `manifest_committed`, the sources are bound to that manifest
(`status='archived'`, `archive_manifest_id` set, no owner or lease) instead of
returning to `discovered`. Discovery treats them as already handled, and raw
deletion waits for `acknowledged`. Each worker loop then retries bound manifests
every `HIGH_SCALE_PUBLICATION_RETRY_INTERVAL_SECONDS` (default 30), at most
`HIGH_SCALE_PUBLICATION_RETRY_LIMIT` (default 4) per service. A retry leases the
manifest's sources and reads the checksum-verified artifact. It re-decodes each
archived line at its original ordinal, so the rows still match the manifest's
canonical digest. Then it publishes under the original batch ids and generation
(`{manifest_id}`, `{manifest_id}:cmcd`, `{manifest_id}:{domain}_aggregate`, the
sibling id and so on) and acknowledges the sources. The raw object does not need
to exist. The NGWAF bot lookup made at ingest is stored in each request row's
`_ngwaf_enrichment` archive column and replayed, so a retried batch matches its
pending digest even after `ngwaf_bots` changes. A failed retry keeps the binding
and backs off exponentially, up to an hour per manifest. A transient read
failure logs `high-scale archive publication retry could not read archive` and
keeps the binding. If rebuilding the events raises `ValueError`, `KeyError` or
`TypeError`, the worker returns the sources to `discovered` with `last_error`
naming the manifest and logs
`high-scale archive publication retry cannot read archive; returning sources to raw ingest`.

### Diagnose mixed RUM archives before repairing them

The claimed domain describes source ownership, not every archived row's kind.
An error-owned manifest can contain vitals, including sources with no errors at
all. Subtracting error-fact counts from its archive count does not establish
error loss. Verify the artifact checksum, commit marker and canonical digest;
inspect each `sources_json` slice and the archive's recorded owner epoch.
Expanded rows can repeat the same original beacon. Reconstruct it once per
source version and line ordinal, preserving gaps in the original line numbers.

Compare the shared Faro parser's actual exceptions and measurements with both
fact tables. Empty-message exceptions are valid and use `Unknown error`.
Blank error columns on a vital are not an exception discriminator. The decoded
`_rum_kind` wins over the edge envelope's metric fields and query string, which
can otherwise fabricate a vital from an exception. Invalid metrics are
quarantined, not replaced with zero; unclassifiable flat records retain their
original bytes in dead letters. These changes affect only RUM decoding and
publication classification, not request ingestion.
Malformed sibling-domain records are counted separately even when the claimed
domain has a valid projection; the archive retains the original mixed beacon.
Do not turn an invalid exception message into an accepted, invisible row.

Validate Faro event semantics, not just an empty error column. The shared
standard extractor projects custom events as `event_<name>` with value `1.0`;
navigation events project their actual numeric attributes, and web-vitals
measurements can produce multiple metrics (excluding `delta`). An event-input
count is therefore not automatically a valid-vital row count. Review the
reconstructed actual projections; genuine exceptions never become zero/default
vitals.

## Rated capacity

One High-Scale install handles up to **45,000 requests per second**, on:

| Component | Replicas | CPU / memory each | CPU used at 45,000 requests per second |
|---|---:|---|---:|
| Ingest worker | 20 | 2 / 3 GiB | 1.1 |
| ClickHouse | 1 | 8 / 24 GiB | 7.5 |
| PostgreSQL | 1 | 4 / 6 GiB | 1.9 |
| Backend | 1 | 4 / 12 GiB | under 0.5 |

At that rate a request shows up in the app after about 45 seconds. Below 1,000 requests per second it takes about 25 seconds.

The workers and ClickHouse limit it together, so add to both when you need more. ClickHouse uses most of its CPU and over half its memory at this rate. Capacity doesn't grow in a straight line with the number of workers. Check ClickHouse headroom and page speed as you go, and count PostgreSQL connections across every replica: 20 workers with `METADATA_PG_POOL_MAX=6` can use 120 before the backend takes any.

Try your own traffic, history and number of users before you plan around the top of the range.

## Capacity profiles

The portable production profile uses two ClickHouse replicas per shard and
three Keeper members. Development profiles may use one replica and a reduced
Keeper topology, but must not claim production availability. Per-service
fairness is intended to guarantee minimum progress while allowing idle capacity
to be borrowed by active services.
