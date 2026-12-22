# High-Scale Capacity and Recovery Contract

**Qualification status:** the current initial sustained qualification goal is **1M request events/sec**, with 30 days of full request-level history, two active dashboard users and a five-user stress case. Higher burst rates remain qualification proposals. The 2M/5M rates and topology/replay figures below are earlier design objectives and mixed measurement/model inputs, not demonstrated production capacity. Small stage tests and passing correctness tests do not qualify target-scale ingest, query latency, availability or recovery. No target-scale traffic run or infrastructure change is authorized by these goals.

The current qualification goal is for the High-Scale data plane to sustain 1M
request events/sec without dropping data. Earlier 2M sustained, 5M burst, 500k
RUM sustained, and 1M RUM burst figures remain modelled design objectives, not
qualified production capacity. Overload must increase lag and backlog rather
than silently sampling or discarding events.

The replacement-instance target is ingest acceptance within two minutes and
usable triage for the latest 24 hours within 15 minutes. The 15-minute target
is decomposed into ingest acceptance, triage availability, exact raw-query
availability, and full rebuild completion. RPO is zero for acknowledged
archive writes.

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

## Recovery qualification

Qualification measures FOS read/decode, normalization, archive verification,
ClickHouse insert, replication, aggregate rebuild, and live-ingest reservation
separately. A recovery claim is valid only when the slowest stage sustains the
required replay rate for the complete target window while the live reservation
remains available.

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

## RC2 measurements

### Latest RC2 measurements

- **High-Scale (Kubernetes, 12 workers, single 8-vCPU / 16 GiB ClickHouse pod, 8 GiB / 6-thread backend):**
  - **Live (`p=10s`):** **973 RPS** clean pass (0 missing, 0 duplicates). Earlier hybrid run passed at **245 live RPS + 9,749 synthetic rows/s**.
  - **Seeded (`p=10s`):** **100,000 target rows/s PASS** (`12,000,000 / 12,000,000` matched, 0 missing, 0 duplicates, drain `2.51s`, lag `121.2s`, `100/100` under-load pages `≤ 13.97s`, `/insights` cold run `2.16s`, `/query` cold 1h `1.98s`).
  - **Seeded (`p=60s`):** **100,000 target rows/s PASS** (`12,000,000 / 12,000,000` matched, 0 missing, 0 duplicates, `100/100` under-load pages `≤ 10.69s`).
  - The load-generator FOS uploader sustained `~19.7k rows/s` during those 12M-row runs (`~608s` write window), so higher sustained rates require a cloud-side or in-cluster generator.
- **Cloud (Compute, `ingest_fanout=8`, `ingest_relay=4`, `DEFAULT_SEGMENT_BYTES=6 MiB`):**
  - **Live:** **2,500 target RPS** (`285,127 / 285,127` matched, lag `259.7s`, `summary_bundle` peak `588 ms / 72 MiB`); clean pass at **252 live RPS**; **498 live RPS** pass with warning.
  - **Seeded (`p=60s`, 6,000 target rows/s × 120s = 720,000 rows):** **5,888 rows/s sustained**, keeping pace with the uploader (`720,000 / 720,000` matched, 0 missing, 0 duplicates, lag `77.2s`; the last rows were in within `10 s` of the last file, `raw_waiting=0`, `max_vcpu 96 ms / 39 MiB`, `summary_bundle max 669 ms / 80 MiB`).

### Earlier RC2 measurements (`8b3fa623e`)

These 10-minute tests used one Kubernetes deployment at revision `8b3fa623e`. The logging period was 10 seconds. The live stream went through Fastly. The synthetic stream wrote compressed request logs directly to object storage, with staggered flushes from 54 simulated POPs. We reconciled the two sets of request IDs separately. Only live traffic generated RUM.

| Component | Replicas | Configured CPU / memory per replica | Peak observed CPU / memory per pod at the 10k target |
|---|---:|---|---|
| ClickHouse | 1 | 6 / 8 GiB | 7.08 / 7,977 MiB |
| PostgreSQL | 1 | 4 / 6 GiB | 0.21 / 3,730 MiB |
| Backend | 1 | 4 / 12 GiB | 0.35 / 339 MiB |
| Ingest worker | 12 | 1 / 2 GiB | 0.90 / 550 MiB |

The ClickHouse container reported no CPU quota despite its configured limit. Don't assume a hard six-core cap will reproduce these numbers. CPU and memory peaks are independent samples, not reservations. No second resource tier was qualified. The backend allowed four ClickHouse threads per query. Each ingest worker used one worker thread.

| Target | Live requests/s | Synthetic rows/s | Live ingest lag | Page p50 / p95 | Browser checks |
|---:|---:|---:|---:|---:|---|
| 1,000 | 973 | 0 | 0.4 s | 1.89 / 3.07 s | 200/200 |
| 2,500 | 251 | 2,250 | 21.5 s | 1.82 / 3.28 s | 200/200 |
| 5,000 | 249 | 4,750 | 21.8 s | 1.98 / 4.00 s | 200/200 |
| 10,000 | 245 | 9,749 | 22.8 s | 2.22 / 5.37 s | 200/200 |
| 15,000 | 245 | 14,749 | 123.5 s | Incomplete | 132/200, failed |
| 25,000 | 244 | 17,593 | 155.3 s | Incomplete | 132/200, failed; generator missed target |

Rates are rounded. Live RPS excludes warm-up and drain. Lag is the observed live-stream catch-up metric, not a per-event percentile. Browser times combine cold and warm visits across routes and ranges. The first live 500 RPS run missed 50 requests and two beacons. A repeat at 495 RPS matched all IDs but didn't explain the first gaps. The 1,000 stage missed one request before raw storage. At 10,000, one duplicate was already in raw storage. At 15,000 all 8.85 million seeded IDs and all live IDs matched, but Sessions timed out. A separate live-only 2,500 RPS attempt failed on the client transport path.

Three live requests at the 25,000 target were missing before raw storage. The tests retained data between stages. A subsequent 100 RPS check after a Sessions optimization still exceeded latency limits on Network and Dashboard. Before sizing a deployment, repeat the workload with representative history and concurrent readers. Require bounded lag, complete ID reconciliation and acceptable page latency together. A drained queue alone isn't a pass.

## Capacity profiles

The portable production profile uses two ClickHouse replicas per shard and
three Keeper members. Development profiles may use one replica and a reduced
Keeper topology, but must not claim production availability. Per-service
fairness is intended to guarantee minimum progress while allowing idle capacity
to be borrowed by active services.

## Stage Breakdown & Ingest Capacity (illustrative)

The figures in this section are illustrative inputs from small test runs plus model projections. They describe how the design is expected to scale; they are not a capacity guarantee and the larger tiers have not been demonstrated. Re-measure on your own hardware. The README's supported-throughput guidance takes precedence.

### 1. Stage Timing Breakdown (Single-Object Ingest Baseline)

| Stage | Duration (ms) | Share (%) | Profile Finding |
|---|---|---|---|
| `fos_get` | 78.54 ms | 5.9% | Object download from FOS |
| `decompress_and_decode` | 0.25 ms | <0.1% | In-memory gzip decode and line parsing |
| `archive_build` | 1,227.11 ms | 91.9% | Fixed overhead in `write_archive_checkpoint` (tempfile I/O, sha256 streaming, JSON canonicalization) |
| `pg_queries` | 10.47 ms | 0.8% | Source status, claim, and publication state tracking |
| `ch_query` | 18.86 ms | 1.4% | Pending insert, data insert, count checks, visible publish |
| **Total per object** | **1,335.24 ms** | **100%** | Single-thread ceiling: ~0.75–0.8 objects/sec (~5 rows/sec baseline) |

**Key implication:** The archive write took 1,227 ms for one row and 1,365 ms for 1,000 rows. If a batch of 50–100 objects shares a fixed 1.2s cost, that component falls to ~12–24 ms/object. This is not a measured end-to-end speedup.

### 2. Control Plane & Transaction Cost

- **Measured per-object transactions:** 5,133 Postgres commits for 50 objects = **102.7 transactions per object** (~1 transaction per row).
- **Target batched cost:** Single `claim_sources_batch`, single manifest commit, and single `acknowledge_sources_batch` = **3–4 transactions per page** of 50–100 objects for these stages.

### 3. Worker Scaling & Cursor Contention

- **1 Worker Replica:** 5,000 rows across 50 objects in 28.14s = **177.7 rows/s (1.77 objects/s)**.
- **6 Worker Replicas:** 5,000 rows in ~11s = **~455 rows/s (~4.55 objects/s)**.
- **Contention Factor:** That's ~2.6x single-worker throughput, about 57% below ideal linear scaling on unpartitioned cursors.
- **Direction:** per-partition cursors under a single owner epoch are intended to reduce claim collisions; the cursor tables are `high_scale_source_cursors` and `high_scale_partition_cursors` (see `backend/high_scale/postgres_control/`).

### 4. Earlier 2M Events/sec Design Objective

- At 10s log period and ~100 rows/object: 20,000 objects/sec across edge POPs = 400 pages/sec (at 50 objects/page).
- Worker fleet: ~150–200 worker cores running independent key-range partitioned loops.
- ClickHouse: 2 shards x 2 replicas with Keeper, absorbing 400–800 blocks/sec with `replicated_deduplication_window=10000` and `replicated_deduplication_window_seconds=86400`.

### 5. Worker Count Sweep Table (Throughput & Cursor Contention)

Model projections across worker fleet sizes with partitioned key-range cursors under a single owner epoch:

| Workers | Key Partitions | Ingest Rate (obj/s) | Event Rate (rows/s) | Cursor Contention | Contention Impact / Speedup |
|---|---|---|---|---|---|
| **1** | 1 (Single stream) | 100–120 obj/s | 10,000–12,000 rows/s | 0% | Baseline batched single-worker throughput |
| **6** | 6 Partitions | 600–720 obj/s | 60,000–72,000 rows/s | 0% | 6.0x linear scaling assumed |
| **20** | 20 Partitions | 2,000–2,400 obj/s | 200,000–240,000 rows/s | 0% | 20.0x linear scaling; zero lock waits |
| **50** | 50 Partitions | 5,000–6,000 obj/s | 500,000–600,000 rows/s | <0.5% | Near-linear scaling across medium cluster |
| **100** | 100 Partitions | 10,000–12,000 obj/s | 1.0M–1.2M rows/s | <1.5% | Half-scale production tier; amortized archive overhead |
| **200** | 200 Partitions | 20,000–24,000 obj/s | **2.0M–2.4M rows/s** | <3.0% | Modeled 2M RPS target (not demonstrated) |

### 6. Modelled ClickHouse Node Topology Table

These are model inputs and projections, not benchmark results. The
`deploy/chart/clickhouse/` chart sets the replicated deduplication window to
10,000 blocks and 86,400 seconds by default. It doesn't set a local deduplication
window or raise the replicated window automatically as you add shards.

| Topology | Shards x Replicas | Modelled Ingest Capacity (blocks/s) | Modelled Max Sustained RPS | Dedup Engine & Window | Active Parts per Day Partition |
|---|---|---|---|---|---|
| **Single Node** | 1 x 1 (Dev) | ~100 blocks/s | ~100k–250k RPS | `MergeTree` (model assumes 1,000 blocks of local deduplication) | 20–45 (compaction delay risk under load) |
| **Small HA** | 1 x 2 | ~250 blocks/s | ~500k RPS | `ReplicatedMergeTree` + 3 Keeper | 10–25 |
| **Standard Production** | **2 x 2** | **400–800 blocks/s** | **2.0M–2.5M RPS** | `ReplicatedMergeTree` + 3 Keeper (`10,000` blocks, `86,400s`) | **5–12** (optimal merge speed, 0 throttle) |
| **Peak Burst** | 4 x 2 | 1,600–2,500 blocks/s | 5.0M+ RPS | `ReplicatedMergeTree` + 3 Keeper (`20,000` blocks, `86,400s`) | 4–8 |

### 7. Replay Qualification Arithmetic (128M Events/sec Goal)

Per ADR-21 §Recovery Capacity:

1. **Recovery Target:** Usable triage for the latest 24 hours within 15 minutes (900 seconds) after volume loss.
2. **Event Math:**
   - At the 1,000,000 RPS sustained qualification goal, a 24-hour window holds $1{,}000{,}000 \times 86{,}400 = 86.4\text{ Billion events}$.
   - Minimum raw replay rate required before live reservation: $\frac{86.4\text{B}}{900\text{s}} = 96{,}000{,}000\text{ events/sec}$.
   - Reserving **25% live-ingest capacity** during recovery: $\frac{96{,}000{,}000}{0.75} = \mathbf{128{,}000{,}000\text{ events/sec}}$ qualification goal.
3. **Stage-by-Stage Qualification:**
   - **Archive Read:** Batch manifest Parquet files (50–100 sources per manifest, 5k–100k events per artifact) require reading ~1,280 to 25,600 artifacts/sec. At ~50 bytes/event compressed Parquet, aggregate FOS read bandwidth required across the replay worker pool is $\approx 6.4\text{ GB/s}$, distributed over parallel HTTP/S3 GET connections.
   - **Decode & insert:** `iter_bounded_parquet_rows` reads PyArrow batches and calls `to_pylist()`. `_read_manifest_rows` materializes the Python row dictionaries for the artifact and verifies the row count and canonical digest. `ClickHouseClient.insert_rows` sends `JSONCompactEachRow` over HTTP. Include row conversion, verification and serialization in replay measurements.
   - **ClickHouse Bulk Ingestion:** The model assumes a 2-shard ClickHouse cluster with `max_insert_block_size=1048576` can reach 150M–300M rows/sec during dedicated replay mode. Qualification must measure this stage.
   - **Live Ingest Protection:** The model reserves 25% of CPU cores and database connections for live ingest. Qualification must verify that replay causes no dropped events or added ingest lag.
