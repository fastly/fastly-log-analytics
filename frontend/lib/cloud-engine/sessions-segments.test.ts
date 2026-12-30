// @vitest-environment node
import { parquetWriteBuffer } from "hyparquet-writer";
import { beforeEach, describe, expect, it, vi } from "vitest";
vi.mock("./active-log-fields", () => ({
  cloudActiveLogFieldIds: async () => new Set(["tcp_rtt", "ja4", "edge", "edge_sid", "cmcd_sid", "url"]),
}));
import { getDuckDBEngine } from "./dashboard/duckdb";
import { fixtureSourceMarker } from "./dashboard/parquet-fixture";
import { type ManifestFile } from "./dashboard/manifest";
import { handleSessionsList, type SessionsListResponse } from "./sessions";
import {
  computeHourSourceDigest,
  handleSessionsListFromSegments,
  isSessionSegmentsEligible,
  parseSegmentName,
  planSegmentCoverage,
  SESSION_SEGMENT_SCALAR_SORTS,
  type SessionSegmentFile,
} from "./sessions-segments";

const engine = getDuckDBEngine();
beforeEach(async () => {
  await engine.reset();
});

const H0 = Date.UTC(2026, 0, 1, 0, 0, 0); // 1767225600000
const H1 = H0 + 3_600_000;
const H2 = H1 + 3_600_000;
const H3 = H2 + 3_600_000;
const H4 = H3 + 3_600_000;

type RawRow = {
  ts: number;
  ip: string;
  ja4: string | null;
  cmcd_sid: string | null;
  edge_sid: string | null;
  edge: boolean | null;
  asn: number | null;
  country: string | null;
  status: number | null;
  resp_bytes: number | null;
  tcp_rtt: number | null;
  ua: string | null;
  url: string | null;
  marker: string | null;
};

function writeRawParquet(rows: readonly RawRow[]): ArrayBuffer {
  return parquetWriteBuffer({
    columnData: [
      { name: "timestamp", type: "TIMESTAMP", data: rows.map((r) => new Date(r.ts)) },
      { name: "ts_ms", type: "INT64", data: rows.map((r) => BigInt(r.ts)) },
      { name: "ip", type: "STRING", data: rows.map((r) => r.ip) },
      { name: "ja4", type: "STRING", data: rows.map((r) => r.ja4) },
      { name: "cmcd_sid", type: "STRING", data: rows.map((r) => r.cmcd_sid) },
      { name: "edge_sid", type: "STRING", data: rows.map((r) => r.edge_sid) },
      { name: "edge", type: "BOOLEAN", data: rows.map((r) => r.edge) },
      { name: "asn", type: "INT64", data: rows.map((r) => (r.asn == null ? null : BigInt(r.asn))) },
      { name: "country", type: "STRING", data: rows.map((r) => r.country) },
      { name: "status", type: "INT32", data: rows.map((r) => r.status) },
      { name: "resp_bytes", type: "INT64", data: rows.map((r) => (r.resp_bytes == null ? null : BigInt(r.resp_bytes))) },
      { name: "tcp_rtt", type: "INT64", data: rows.map((r) => (r.tcp_rtt == null ? null : BigInt(r.tcp_rtt))) },
      { name: "ua", type: "STRING", data: rows.map((r) => r.ua) },
      { name: "url", type: "STRING", data: rows.map((r) => r.url) },
      { name: "_fla_source_fields_v1", type: "STRING", data: rows.map((r) => r.marker) },
    ],
  });
}

function writeSegmentParquet(
  hourS: number,
  fullDigest: string,
  segments: Array<{
    ip: string;
    ja4: string | null;
    first_ts: number;
    last_ts: number;
    req_count: number;
    streaming_reqs: number;
    edge_sid_max: string | null;
    edge_count: number;
    shield_count: number;
    asn_min: number | null;
    country_min: string | null;
    obs_4xx: number;
    obs_5xx: number;
    status_known: number;
    total_bytes: number;
    ua_min: string | null;
  }>,
): ArrayBuffer {
  return parquetWriteBuffer({
    kvMetadata: [
      { key: "flp_session_segments", value: "1" },
      { key: "flp_session_segments_hour", value: String(hourS) },
      { key: "flp_session_segments_source_digest", value: fullDigest },
      { key: "flp_session_segments_has_ja4", value: "1" },
      { key: "flp_session_segments_has_edge", value: "1" },
      { key: "flp_session_segments_has_status", value: "1" },
    ],
    columnData: [
      { name: "ip", type: "STRING", data: segments.map((s) => s.ip) },
      { name: "ja4", type: "STRING", data: segments.map((s) => s.ja4) },
      { name: "first_ts", type: "INT64", data: segments.map((s) => BigInt(s.first_ts)) },
      { name: "last_ts", type: "INT64", data: segments.map((s) => BigInt(s.last_ts)) },
      { name: "req_count", type: "INT64", data: segments.map((s) => BigInt(s.req_count)) },
      { name: "streaming_reqs", type: "INT64", data: segments.map((s) => BigInt(s.streaming_reqs)) },
      { name: "edge_sid_max", type: "STRING", data: segments.map((s) => s.edge_sid_max) },
      { name: "edge_count", type: "INT64", data: segments.map((s) => BigInt(s.edge_count)) },
      { name: "shield_count", type: "INT64", data: segments.map((s) => BigInt(s.shield_count)) },
      { name: "asn_min", type: "INT64", data: segments.map((s) => (s.asn_min == null ? null : BigInt(s.asn_min))) },
      { name: "country_min", type: "STRING", data: segments.map((s) => s.country_min) },
      { name: "obs_4xx", type: "INT64", data: segments.map((s) => BigInt(s.obs_4xx)) },
      { name: "obs_5xx", type: "INT64", data: segments.map((s) => BigInt(s.obs_5xx)) },
      { name: "status_known", type: "INT64", data: segments.map((s) => BigInt(s.status_known)) },
      { name: "total_bytes", type: "INT64", data: segments.map((s) => BigInt(s.total_bytes)) },
      { name: "ua_min", type: "STRING", data: segments.map((s) => s.ua_min) },
    ],
  });
}

function summarizeFromRows(rows: readonly RawRow[]) {
  const byClient = new Map<string, RawRow[]>();
  for (const r of rows) {
    const key = `${r.ip}\0${r.ja4 ?? "<null>"}`;
    const list = byClient.get(key) ?? [];
    list.push(r);
    byClient.set(key, list);
  }
  const segs: Parameters<typeof writeSegmentParquet>[2] = [];
  for (const list of byClient.values()) {
    list.sort((a, b) => a.ts - b.ts);
    let cur: typeof list = [];
    const flush = () => {
      if (cur.length === 0) return;
      const edgeSids = cur.map((r) => r.edge_sid).filter((v): v is string => v != null).sort();
      const asns = cur.map((r) => r.asn).filter((v): v is number => v != null);
      const countries = cur.map((r) => r.country).filter((v): v is string => v != null).sort();
      const uas = cur.map((r) => r.ua).filter((v): v is string => v != null).sort();
      const known = cur.filter((r) => r.marker === covered && r.status != null && r.status > 0);
      segs.push({
        ip: cur[0].ip,
        ja4: cur[0].ja4,
        first_ts: cur[0].ts,
        last_ts: cur[cur.length - 1].ts,
        req_count: cur.length,
        streaming_reqs: cur.filter((r) => r.cmcd_sid != null && r.cmcd_sid !== "").length,
        edge_sid_max: edgeSids.at(-1) ?? null,
        edge_count: cur.filter((r) => r.edge === true).length,
        shield_count: cur.filter((r) => r.edge === false).length,
        asn_min: asns.length ? Math.min(...asns) : null,
        country_min: countries[0] ?? null,
        obs_4xx: known.filter((r) => r.status! >= 400 && r.status! < 500).length,
        obs_5xx: known.filter((r) => r.status! >= 500).length,
        status_known: known.length,
        total_bytes: cur.reduce((s, r) => s + (r.resp_bytes ?? 0), 0),
        ua_min: uas[0] ?? null,
      });
      cur = [];
    };
    for (const r of list) {
      if (cur.length && r.ts - cur[cur.length - 1].ts > 1_800_000) flush();
      cur.push(r);
    }
    flush();
  }
  return segs;
}

const covered = fixtureSourceMarker(["timestamp", "ip", "status"]);
const missing = fixtureSourceMarker(["timestamp", "ip"]);

describe("Cloud session_segments lossless rollup", () => {
  it("gates eligibility strictly to unfiltered scalar sorts", () => {
    expect(isSessionSegmentsEligible({})).toBe(true);
    for (const sort of SESSION_SEGMENT_SCALAR_SORTS) {
      expect(isSessionSegmentsEligible({ sort_by: sort, sort_dir: "asc" })).toBe(true);
      expect(isSessionSegmentsEligible({ sort_by: sort, sort_dir: "desc" })).toBe(true);
    }
    expect(isSessionSegmentsEligible({ filters: {} })).toBe(true);
    expect(isSessionSegmentsEligible({ filters: { country: { mode: "include", values: [] } } })).toBe(true);
    expect(isSessionSegmentsEligible({ sort_by: "unique_urls" })).toBe(false);
    expect(isSessionSegmentsEligible({ sort_by: "median_rtt_ms" })).toBe(false);
    expect(isSessionSegmentsEligible({ filters: { country: ["US"] } })).toBe(false);
    expect(isSessionSegmentsEligible({ custom_filters: { tenant: ["a"] } })).toBe(false);
    expect(isSessionSegmentsEligible({ filters: [{ field: "host" }] })).toBe(false);
  });

  it("matches Rust source_digest ordering and hour coverage planning", async () => {
    const reqs: ManifestFile[] = [
      { key: "processed/request/year=2026/month=01/day=01/hour=00/window=1767225660-1767225720-b-n20.parquet", start: new Date(H0 + 60_000).toISOString(), end: new Date(H0 + 120_000).toISOString(), size: 1024, rows: 20 },
      { key: "processed/request/year=2026/month=01/day=01/hour=00/window=1767225600-1767225660-a-n10.parquet", start: new Date(H0).toISOString(), end: new Date(H0 + 60_000).toISOString(), size: 512, rows: 10 },
    ];
    const d = await computeHourSourceDigest(reqs);
    expect(d).toBe("06f04558bbc7d83d962e901a7ad335db1e014612c98d17ae93921b350f928515");
    const d16 = d.slice(0, 16);
    const segKey = `processed/request/session_segments/year=2026/month=01/day=01/hour=00/seg-${d16}-n5.parquet`;
    expect(parseSegmentName(segKey)).toEqual({ hourS: H0 / 1_000, digest16: d16, rows: 5 });

    const plan = await planSegmentCoverage(
      H0,
      H2 + 120_000,
      H2 + 120_000,
      [
        ...reqs,
        { key: "h1.parquet", start: new Date(H1).toISOString(), end: new Date(H2).toISOString(), size: 100, rows: 1 },
        { key: "h2.parquet", start: new Date(H2).toISOString(), end: new Date(H2 + 120_000).toISOString(), size: 100, rows: 1 },
      ],
      [
        { key: segKey, start: new Date(H0).toISOString(), end: new Date(H1).toISOString(), size: 200, rows: 5, hour: H0 / 1_000, digest16: d16 },
        // Stale digest for H1 must fall back to raw.
        { key: `processed/request/session_segments/year=2026/month=01/day=01/hour=01/seg-${"0".repeat(16)}-n1.parquet`, start: new Date(H1).toISOString(), end: new Date(H2).toISOString(), size: 200, rows: 1 },
      ],
    );
    expect(plan.segments.map((s) => s.hourMs)).toEqual([H0]);
    expect(plan.rawSpans).toEqual([{ fromMs: H1, toMs: H2 + 120_000 }]);
  });

  it("matches raw handleSessionsList identically across all 6 scalar sorts, cross-hour gaps, mid-hour boundaries, live tail, and footer mismatch", async () => {
    const startMs = H0 + 15 * 60_000; // mid-hour boundary in H0
    const endMs = H3 + 10 * 60_000; // live open hour H3
    const allRows: RawRow[] = [
      // H0 mid-hour boundary row that coalesces into H1 (gap = exact 1_800_000 ms).
      { ts: H0 + 40 * 60_000, ip: "192.0.2.1", ja4: "j1", cmcd_sid: "s1", edge_sid: "e1", edge: true, asn: 64510, country: "US", status: 200, resp_bytes: 100, tcp_rtt: 10_000, ua: "Z-ua", url: "/a", marker: covered },
      // H1 row continuing 192.0.2.1 at exact 30m gap -> MUST merge with H0.
      { ts: H1 + 10 * 60_000, ip: "192.0.2.1", ja4: "j1", cmcd_sid: "", edge_sid: "e9", edge: false, asn: 64500, country: "CA", status: 404, resp_bytes: 250, tcp_rtt: 30_000, ua: "A-ua", url: "/b", marker: covered },
      // H1 row + H2 row separated by 1_800_001 ms -> MUST split across hour boundary.
      { ts: H1 + 45 * 60_000, ip: "192.0.2.2", ja4: "j2", cmcd_sid: null, edge_sid: null, edge: true, asn: 100, country: "DE", status: 200, resp_bytes: 50, tcp_rtt: 5_000, ua: "U2", url: "/c", marker: covered },
      { ts: H2 + 15 * 60_000 + 1, ip: "192.0.2.2", ja4: "j2", cmcd_sid: null, edge_sid: null, edge: false, asn: 200, country: "FR", status: 500, resp_bytes: 75, tcp_rtt: 15_000, ua: "U1", url: "/c", marker: covered },
      // H2 missing-status client (nullable reqs_4xx/5xx/flagged).
      { ts: H2 + 5 * 60_000, ip: "192.0.2.3", ja4: null, cmcd_sid: null, edge_sid: null, edge: null, asn: 300, country: "JP", status: 404, resp_bytes: 40, tcp_rtt: 20_000, ua: "M", url: "/m", marker: missing },
      // H2->H3 live open-hour tail coalescing (gap = 20m).
      { ts: H2 + 45 * 60_000, ip: "192.0.2.4", ja4: "j4", cmcd_sid: "live", edge_sid: "es1", edge: true, asn: 400, country: "GB", status: 200, resp_bytes: 300, tcp_rtt: 40_000, ua: "L2", url: "/l1", marker: covered },
      { ts: H3 + 5 * 60_000, ip: "192.0.2.4", ja4: "j4", cmcd_sid: "live", edge_sid: "es2", edge: true, asn: 399, country: "AU", status: 400, resp_bytes: 200, tcp_rtt: 60_000, ua: "L1", url: "/l2", marker: covered },
    ];
    const h0Rows = allRows.filter((r) => r.ts >= H0 && r.ts < H1);
    const h1Rows = allRows.filter((r) => r.ts >= H1 && r.ts < H2);
    const h2Rows = allRows.filter((r) => r.ts >= H2 && r.ts < H3);
    const h3Rows = allRows.filter((r) => r.ts >= H3 && r.ts < H4);
    const rawByHour = new Map([
      [H0, writeRawParquet(h0Rows)],
      [H1, writeRawParquet(h1Rows)],
      [H2, writeRawParquet(h2Rows)],
      [H3, writeRawParquet(h3Rows)],
    ]);
    const reqFiles: ManifestFile[] = [H0, H1, H2, H3].map((h) => ({
      key: `processed/request/h-${h}.parquet`,
      start: new Date(h).toISOString(),
      end: new Date(h + 3_600_000).toISOString(),
      size: rawByHour.get(h)!.byteLength,
      rows: allRows.filter((r) => r.ts >= h && r.ts < h + 3_600_000).length,
    }));
    const h1Digest = await computeHourSourceDigest([reqFiles[1]]);
    const h2Digest = await computeHourSourceDigest([reqFiles[2]]);
    const h1SegKey = `processed/request/session_segments/year=2026/month=01/day=01/hour=01/seg-${h1Digest.slice(0, 16)}-n${h1Rows.length}.parquet`;
    const h2SegKey = `processed/request/session_segments/year=2026/month=01/day=01/hour=02/seg-${h2Digest.slice(0, 16)}-n${h2Rows.length}.parquet`;
    const segBuffers = new Map<string, ArrayBuffer>([
      [h1SegKey, writeSegmentParquet(H1 / 1_000, h1Digest, summarizeFromRows(h1Rows))],
      [h2SegKey, writeSegmentParquet(H2 / 1_000, h2Digest, summarizeFromRows(h2Rows))],
    ]);
    const segFiles: SessionSegmentFile[] = [
      { key: h1SegKey, start: new Date(H1).toISOString(), end: new Date(H2).toISOString(), size: segBuffers.get(h1SegKey)!.byteLength, rows: h1Rows.length, hour: H1 / 1_000, digest16: h1Digest.slice(0, 16) },
      { key: h2SegKey, start: new Date(H2).toISOString(), end: new Date(H3).toISOString(), size: segBuffers.get(h2SegKey)!.byteLength, rows: h2Rows.length, hour: H2 / 1_000, digest16: h2Digest.slice(0, 16) },
    ];

    const enrichSeenCols: Array<readonly string[] | null> = [];
    const loadRawSubset = async (fromMs: number, toMs: number, cols: readonly string[] | null) => {
      enrichSeenCols.push(cols);
      const overlapping = [H0, H1, H2, H3]
        .filter((h) => h < toMs && h + 3_600_000 > fromMs)
        .map((h) => ({ key: `raw-${h}`, bytes: rawByHour.get(h)! }));
      const lease = engine.lease([], "svc");
      for (const f of overlapping) {
        await lease.ingestFile(f.key, f.key, f.bytes, undefined, undefined, "request", { deferView: true });
      }
      await lease.publishView();
      const ctx = lease.readContext();
      return {
        runSql: (sql: string) => ctx.executeSql<Record<string, unknown>>(sql),
        presentColumns: () => ctx.getPresentColumns(),
        release: () => ctx.release?.(),
      };
    };

    const normalize = (res: SessionsListResponse) =>
      res.sessions.map(({ session_token: _tok, ...rest }) => rest);

    for (const sort_by of SESSION_SEGMENT_SCALAR_SORTS) {
      for (const sort_dir of ["asc", "desc"] as const) {
        const body = {
          start_time: new Date(startMs).toISOString(),
          end_time: new Date(endMs).toISOString(),
          sort_by,
          sort_dir,
          min_reqs_flag: 100,
          min_4xx_pct_flag: 50,
        };
        const rawRead = await loadRawSubset(startMs, endMs, null);
        const expected = await handleSessionsList(body, {
          serviceId: "svc",
          availableColumns: await rawRead.presentColumns(),
          runSql: rawRead.runSql,
        });
        rawRead.release?.();
        enrichSeenCols.length = 0;

        const actual = await handleSessionsListFromSegments(
          body,
          { serviceId: "svc", loadRange: loadRawSubset },
          {
            nowMs: () => endMs,
            fetchJson: async (path) => {
              if (path.includes("dataset=session_segments")) return { files: segFiles, complete: true, next_cursor: null };
              return { files: reqFiles, complete: true, next_cursor: null };
            },
            fetchFile: async (key) => ({ bytes: segBuffers.get(key)!.slice(0), cached: true }),
            loadRawRange: loadRawSubset,
          },
        );
        expect(actual).not.toBeNull();
        expect(normalize(actual!.body)).toEqual(normalize(expected.body as SessionsListResponse));
        expect(actual!.body.total).toBe((expected.body as SessionsListResponse).total);
        // Pass 2 enrichment must omit `ua` because Pass 1 segments already carried `ua_min`.
        const pass2Call = enrichSeenCols.at(-1);
        expect(pass2Call).not.toContain("ua");
      }
    }

    // Corrupt footer digest forces raw fallback for H2 while still returning exact results.
    const badSeg = new Map(segBuffers);
    badSeg.set(h2SegKey, writeSegmentParquet(H2 / 1_000, "f".repeat(64), summarizeFromRows(h2Rows)));
    const rawRead = await loadRawSubset(startMs, endMs, null);
    const expected = await handleSessionsList({
      start_time: new Date(startMs).toISOString(),
      end_time: new Date(endMs).toISOString(),
      sort_by: "session_start",
      sort_dir: "asc",
    }, { serviceId: "svc", availableColumns: await rawRead.presentColumns(), runSql: rawRead.runSql });
    rawRead.release?.();
    const fallbackRes = await handleSessionsListFromSegments(
      {
        start_time: new Date(startMs).toISOString(),
        end_time: new Date(endMs).toISOString(),
        sort_by: "session_start",
        sort_dir: "asc",
      },
      { serviceId: "svc", loadRange: loadRawSubset },
      {
        nowMs: () => endMs,
        fetchJson: async (path) => ({
          files: path.includes("dataset=session_segments") ? segFiles : reqFiles,
          complete: true,
          next_cursor: null,
        }),
        fetchFile: async (key) => ({ bytes: badSeg.get(key)!.slice(0), cached: true }),
        loadRawRange: loadRawSubset,
      },
    );
    expect(fallbackRes).not.toBeNull();
    expect(normalize(fallbackRes!.body)).toEqual(normalize(expected.body as SessionsListResponse));
  });

  it("parallelizes >20h session_segments probes and reuses fetchManifest cache for dataset=request", async () => {
    const startMs = Date.UTC(2026, 0, 1, 0, 0, 0);
    const endMs = startMs + 24 * 3_600_000;
    const segCalls: Array<{ path: string; resolved: boolean }> = [];
    const reqCalls: string[] = [];
    let releaseFirstSeg!: () => void;
    const firstSegGate = new Promise<void>((resolve) => {
      releaseFirstSeg = resolve;
    });
    let secondSegStarted = false;
    let firstSegSeen = false;

    const fetchJson = Object.assign(
      async (path: string) => {
        if (path.includes("dataset=session_segments")) {
          const entry = { path, resolved: false };
          segCalls.push(entry);
          if (!firstSegSeen) {
            firstSegSeen = true;
            await Promise.race([
              firstSegGate,
              new Promise<void>((resolve) => setTimeout(resolve, 150)),
            ]);
          } else {
            secondSegStarted = true;
            releaseFirstSeg();
          }
          entry.resolved = true;
          return { files: [], complete: true, next_cursor: null };
        }
        reqCalls.push(path);
        return { files: [], complete: true, next_cursor: null };
      },
      { manifestCacheScope: () => "test-sessions-segments-cache-scope" },
    );

    const body = {
      start_time: new Date(startMs).toISOString(),
      end_time: new Date(endMs).toISOString(),
      sort_by: "session_start",
      sort_dir: "desc" as const,
    };
    const deps = {
      nowMs: () => endMs,
      fetchJson,
      fetchFile: async () => {
        throw new Error("should not fetch files when empty");
      },
      loadRawRange: async () => {
        throw new Error("should not load raw when returning null");
      },
    };

    const first = await handleSessionsListFromSegments(body, { serviceId: "svc" }, deps);
    expect(first).toBeNull();
    expect(segCalls).toHaveLength(2);
    expect(secondSegStarted).toBe(true);
    expect(reqCalls).toHaveLength(1);

    const second = await handleSessionsListFromSegments(body, { serviceId: "svc" }, deps);
    expect(second).toBeNull();
    // Second pass reuses the cached request manifest instead of re-listing dataset=request.
    expect(reqCalls).toHaveLength(1);
  });

  it("returns null when fetchManifest returns an incomplete request listing", async () => {
    const startMs = Date.UTC(2026, 0, 1, 0, 0, 0);
    const endMs = startMs + 2 * 3_600_000;
    const res = await handleSessionsListFromSegments(
      {
        start_time: new Date(startMs).toISOString(),
        end_time: new Date(endMs).toISOString(),
        sort_by: "session_start",
        sort_dir: "desc",
      },
      { serviceId: "svc" },
      {
        nowMs: () => endMs,
        fetchJson: async (path) => {
          if (path.includes("dataset=session_segments")) {
            return {
              files: [{
                key: `processed/request/session_segments/year=2026/month=01/day=01/hour=00/seg-${"a".repeat(16)}-n1.parquet`,
                start: new Date(startMs).toISOString(),
                end: new Date(startMs + 3_600_000).toISOString(),
                size: 128,
                rows: 1,
              }],
              complete: true,
              next_cursor: null,
            };
          }
          return { files: [], complete: false, next_cursor: null };
        },
        fetchFile: async () => {
          throw new Error("must not fetch segment bytes when request listing is incomplete");
        },
        loadRawRange: async () => {
          throw new Error("must not load raw when returning null");
        },
      },
    );
    expect(res).toBeNull();
  });

  it("preserves newest-first early-stop with partial session_segments coverage without fetching old uncovered hours", async () => {
    const startMs = Date.UTC(2026, 0, 1, 0, 0, 0);
    const totalHours = 22;
    const endMs = startMs + totalHours * 3_600_000;
    const min = 60_000;

    // Only hour 5 has a session_segments file; the other 21 hours are uncovered raw files.
    const rawByHour = new Map<number, ArrayBuffer>();
    const allRows: RawRow[] = [];
    const reqFiles: ManifestFile[] = [];
    for (let h = 0; h < totalHours; h++) {
      const hourMs = startMs + h * 3_600_000;
      const rows: RawRow[] = [
        { ts: hourMs + 10 * min, ip: `192.0.2.${h}`, ja4: `j${h}`, cmcd_sid: null, edge_sid: null, edge: true, asn: 64500 + h, country: "US", status: 200, resp_bytes: 100, tcp_rtt: 10_000, ua: `ua-${h}`, url: `/h/${h}`, marker: covered },
        { ts: hourMs + 35 * min, ip: `198.51.100.${h}`, ja4: `k${h}`, cmcd_sid: null, edge_sid: null, edge: true, asn: 64500 + h, country: "US", status: 200, resp_bytes: 200, tcp_rtt: 12_000, ua: `ub-${h}`, url: `/k/${h}`, marker: covered },
        { ts: hourMs + 45 * min, ip: `203.0.113.${h}`, ja4: `m${h}`, cmcd_sid: null, edge_sid: null, edge: true, asn: 64500 + h, country: "US", status: 200, resp_bytes: 300, tcp_rtt: 14_000, ua: `uc-${h}`, url: `/m/${h}`, marker: covered },
      ];
      allRows.push(...rows);
      const buf = writeRawParquet(rows);
      rawByHour.set(hourMs, buf);
      reqFiles.push({
        key: `processed/request/h-${h}.parquet`,
        start: new Date(hourMs).toISOString(),
        end: new Date(hourMs + 3_600_000).toISOString(),
        size: buf.byteLength,
        rows: rows.length,
      });
    }
    const h5Ms = startMs + 5 * 3_600_000;
    const h5Rows = allRows.filter((r) => r.ts >= h5Ms && r.ts < h5Ms + 3_600_000);
    const h5Digest = await computeHourSourceDigest([reqFiles[5]]);
    const h5SegKey = `processed/request/session_segments/year=2026/month=01/day=01/hour=05/seg-${h5Digest.slice(0, 16)}-n${h5Rows.length}.parquet`;
    const h5SegBytes = writeSegmentParquet(h5Ms / 1_000, h5Digest, summarizeFromRows(h5Rows));
    const segFiles: SessionSegmentFile[] = [{
      key: h5SegKey,
      start: new Date(h5Ms).toISOString(),
      end: new Date(h5Ms + 3_600_000).toISOString(),
      size: h5SegBytes.byteLength,
      rows: h5Rows.length,
      hour: h5Ms / 1_000,
      digest16: h5Digest.slice(0, 16),
    }];

    const fetchedSegs: string[] = [];
    const loadedRawSpans: Array<{ fromMs: number; toMs: number }> = [];
    const loadRawSubset = async (fromMs: number, toMs: number) => {
      loadedRawSpans.push({ fromMs, toMs });
      const overlapping = reqFiles
        .map((f, idx) => ({ key: f.key, hourMs: startMs + idx * 3_600_000 }))
        .filter((f) => f.hourMs < toMs && f.hourMs + 3_600_000 > fromMs);
      const lease = engine.lease([], "svc");
      for (const f of overlapping) {
        await lease.ingestFile(f.key, f.key, rawByHour.get(f.hourMs)!, undefined, undefined, "request", { deferView: true });
      }
      await lease.publishView();
      const ctx = lease.readContext();
      return {
        runSql: (sql: string) => ctx.executeSql<Record<string, unknown>>(sql),
        presentColumns: () => ctx.getPresentColumns(),
        release: () => ctx.release?.(),
      };
    };

    const actual = await handleSessionsListFromSegments(
      {
        start_time: new Date(startMs).toISOString(),
        end_time: new Date(endMs).toISOString(),
        sort_by: "session_start",
        sort_dir: "desc",
        page: 1,
        limit: 2,
      },
      { serviceId: "svc" },
      {
        nowMs: () => endMs,
        fetchJson: async (path) => ({
          files: path.includes("dataset=session_segments") ? segFiles : reqFiles,
          complete: true,
          next_cursor: null,
        }),
        fetchFile: async (key) => {
          fetchedSegs.push(key);
          return { bytes: h5SegBytes.slice(0), cached: true };
        },
        loadRawRange: loadRawSubset,
      },
    );

    expect(actual).not.toBeNull();
    // Only the newest hour (hour 21) is scanned; hour 5 segment and hours 0..20 raw are untouched.
    expect(loadedRawSpans).toEqual([{ fromMs: endMs - 3_600_000, toMs: endMs }]);
    expect(fetchedSegs).toEqual([]);
    expect(actual!.body.total_scope).toBe("loaded_slice");
    expect(actual!.body.sessions.map((s) => s.ip)).toEqual(["203.0.113.21", "198.51.100.21"]);
    expect(actual!.body.total).toBe(2);
  });

  it("stitches sessions exactly across mixed raw and segment boundaries when stopping early, and skips raw fallback for corrupt older segments", async () => {
    const startMs = H0;
    const endMs = H4;
    const min = 60_000;
    // H0: raw; H1: corrupt segment; H2: valid segment; H3: raw.
    // H2->H3 has an exact 30m merge (1_800_000ms) and H1->H2 has a 1_800_001ms split.
    const allRows: RawRow[] = [
      { ts: H0 + 10 * min, ip: "192.0.2.1", ja4: "a", cmcd_sid: null, edge_sid: null, edge: true, asn: 1, country: "US", status: 200, resp_bytes: 10, tcp_rtt: 1_000, ua: "ua0", url: "/0", marker: covered },
      // Corrupt segment target (H1) must not trigger raw fallback once H2+H3 satisfy limit=3.
      { ts: H1 + 50 * min, ip: "192.0.2.2", ja4: "b", cmcd_sid: null, edge_sid: null, edge: true, asn: 2, country: "US", status: 200, resp_bytes: 20, tcp_rtt: 2_000, ua: "ua1", url: "/1", marker: covered },
      // Exact 1_800_001ms gap into H2 -> separate sessions.
      { ts: H2 + 20 * min + 1, ip: "192.0.2.2", ja4: "b", cmcd_sid: null, edge_sid: null, edge: true, asn: 2, country: "US", status: 200, resp_bytes: 30, tcp_rtt: 3_000, ua: "ua2", url: "/2", marker: covered },
      // Straddles H2->H3 with exact 30m gap -> MUST coalesce into one session starting at H2+40m.
      { ts: H2 + 40 * min, ip: "192.0.2.3", ja4: "c", cmcd_sid: null, edge_sid: null, edge: true, asn: 3, country: "US", status: 200, resp_bytes: 40, tcp_rtt: 4_000, ua: "uaZ", url: "/3a", marker: covered },
      { ts: H3 + 10 * min, ip: "192.0.2.3", ja4: "c", cmcd_sid: null, edge_sid: null, edge: true, asn: 2, country: "CA", status: 404, resp_bytes: 50, tcp_rtt: 5_000, ua: "uaA", url: "/3b", marker: covered },
      // Strictly newer than H2+30m cutoff -> complete after scanning H3 + H2.
      { ts: H3 + 35 * min, ip: "192.0.2.4", ja4: "d", cmcd_sid: null, edge_sid: null, edge: true, asn: 4, country: "US", status: 200, resp_bytes: 60, tcp_rtt: 6_000, ua: "ua4", url: "/4", marker: covered },
      { ts: H3 + 45 * min, ip: "192.0.2.5", ja4: "e", cmcd_sid: null, edge_sid: null, edge: true, asn: 5, country: "US", status: 200, resp_bytes: 70, tcp_rtt: 7_000, ua: "ua5", url: "/5", marker: covered },
    ];
    const hours = [H0, H1, H2, H3];
    const rawByHour = new Map(hours.map((h) => [h, writeRawParquet(allRows.filter((r) => r.ts >= h && r.ts < h + 3_600_000))]));
    const reqFiles: ManifestFile[] = hours.map((h) => ({
      key: `processed/request/h-${h}.parquet`,
      start: new Date(h).toISOString(),
      end: new Date(h + 3_600_000).toISOString(),
      size: rawByHour.get(h)!.byteLength,
      rows: allRows.filter((r) => r.ts >= h && r.ts < h + 3_600_000).length,
    }));
    const h1Digest = await computeHourSourceDigest([reqFiles[1]]);
    const h2Digest = await computeHourSourceDigest([reqFiles[2]]);
    const h1SegKey = `processed/request/session_segments/year=2026/month=01/day=01/hour=01/seg-${h1Digest.slice(0, 16)}-n1.parquet`;
    const h2SegKey = `processed/request/session_segments/year=2026/month=01/day=01/hour=02/seg-${h2Digest.slice(0, 16)}-n2.parquet`;
    const segBuffers = new Map<string, ArrayBuffer>([
      // Corrupt footer digest for H1.
      [h1SegKey, writeSegmentParquet(H1 / 1_000, "f".repeat(64), summarizeFromRows(allRows.filter((r) => r.ts >= H1 && r.ts < H2)))],
      [h2SegKey, writeSegmentParquet(H2 / 1_000, h2Digest, summarizeFromRows(allRows.filter((r) => r.ts >= H2 && r.ts < H3)))],
    ]);
    const segFiles: SessionSegmentFile[] = [
      { key: h1SegKey, start: new Date(H1).toISOString(), end: new Date(H2).toISOString(), size: segBuffers.get(h1SegKey)!.byteLength, rows: 1, hour: H1 / 1_000, digest16: h1Digest.slice(0, 16) },
      { key: h2SegKey, start: new Date(H2).toISOString(), end: new Date(H3).toISOString(), size: segBuffers.get(h2SegKey)!.byteLength, rows: 2, hour: H2 / 1_000, digest16: h2Digest.slice(0, 16) },
    ];

    const loadedRawSpans: Array<{ fromMs: number; toMs: number }> = [];
    const loadRawSubset = async (fromMs: number, toMs: number) => {
      loadedRawSpans.push({ fromMs, toMs });
      const overlapping = hours.filter((h) => h < toMs && h + 3_600_000 > fromMs);
      const lease = engine.lease([], "svc");
      for (const h of overlapping) {
        await lease.ingestFile(`raw-${h}`, `raw-${h}`, rawByHour.get(h)!, undefined, undefined, "request", { deferView: true });
      }
      await lease.publishView();
      const ctx = lease.readContext();
      return {
        runSql: (sql: string) => ctx.executeSql<Record<string, unknown>>(sql),
        presentColumns: () => ctx.getPresentColumns(),
        release: () => ctx.release?.(),
      };
    };

    const normalize = (res: SessionsListResponse) =>
      res.sessions.map(({ session_token: _tok, ...rest }) => rest);
    const body = {
      start_time: new Date(startMs).toISOString(),
      end_time: new Date(endMs).toISOString(),
      sort_by: "session_start",
      sort_dir: "desc" as const,
      page: 1,
      limit: 3,
      min_reqs_flag: 100,
      min_4xx_pct_flag: 50,
    };

    const fullRead = await loadRawSubset(startMs, endMs);
    const expected = await handleSessionsList(body, {
      serviceId: "svc",
      availableColumns: await fullRead.presentColumns(),
      runSql: fullRead.runSql,
    });
    fullRead.release?.();
    loadedRawSpans.length = 0;

    const actual = await handleSessionsListFromSegments(
      body,
      { serviceId: "svc", loadRange: loadRawSubset },
      {
        nowMs: () => endMs,
        fetchJson: async (path) => ({
          files: path.includes("dataset=session_segments") ? segFiles : reqFiles,
          complete: true,
          next_cursor: null,
        }),
        fetchFile: async (key) => ({ bytes: segBuffers.get(key)!.slice(0), cached: true }),
        loadRawRange: loadRawSubset,
      },
    );

    expect(actual).not.toBeNull();
    expect(actual!.body.total_scope).toBe("loaded_slice");
    // Pass 1 loads raw H3 (and NOT H1 or H0); Pass 2 enriches the page rows.
    expect(loadedRawSpans.filter((s) => s.toMs === H2)).toEqual([]);
    expect(loadedRawSpans.filter((s) => s.toMs === H1)).toEqual([]);
    expect(normalize(actual!.body)).toEqual(normalize(expected.body as SessionsListResponse));
  });

  it("parallelizes segment file fetches on non-newest-first scalar sorts", async () => {
    const startMs = H0;
    const endMs = H3;
    const hours = [H0, H1, H2];
    const reqFiles: ManifestFile[] = [];
    const segFiles: SessionSegmentFile[] = [];
    const segBuffers = new Map<string, ArrayBuffer>();
    for (let i = 0; i < hours.length; i++) {
      const h = hours[i];
      const rows: RawRow[] = [
        { ts: h + 10 * 60_000, ip: `192.0.2.${i}`, ja4: "j", cmcd_sid: null, edge_sid: null, edge: true, asn: 1, country: "US", status: 200, resp_bytes: (i + 1) * 100, tcp_rtt: 1_000, ua: "u", url: "/", marker: covered },
      ];
      const req: ManifestFile = {
        key: `processed/request/h-${h}.parquet`,
        start: new Date(h).toISOString(),
        end: new Date(h + 3_600_000).toISOString(),
        size: 100,
        rows: 1,
      };
      reqFiles.push(req);
      const digest = await computeHourSourceDigest([req]);
      const segKey = `processed/request/session_segments/year=2026/month=01/day=01/hour=0${i}/seg-${digest.slice(0, 16)}-n1.parquet`;
      const buf = writeSegmentParquet(h / 1_000, digest, summarizeFromRows(rows));
      segBuffers.set(segKey, buf);
      segFiles.push({
        key: segKey,
        start: new Date(h).toISOString(),
        end: new Date(h + 3_600_000).toISOString(),
        size: buf.byteLength,
        rows: 1,
        hour: h / 1_000,
        digest16: digest.slice(0, 16),
      });
    }

    let inFlight = 0;
    let maxInFlight = 0;
    const res = await handleSessionsListFromSegments(
      {
        start_time: new Date(startMs).toISOString(),
        end_time: new Date(endMs).toISOString(),
        sort_by: "total_bytes",
        sort_dir: "desc",
      },
      { serviceId: "svc" },
      {
        nowMs: () => endMs,
        fetchJson: async (path) => ({
          files: path.includes("dataset=session_segments") ? segFiles : reqFiles,
          complete: true,
          next_cursor: null,
        }),
        fetchFile: async (key) => {
          inFlight += 1;
          maxInFlight = Math.max(maxInFlight, inFlight);
          await new Promise((resolve) => setTimeout(resolve, 25));
          inFlight -= 1;
          return { bytes: segBuffers.get(key)!.slice(0), cached: true };
        },
        loadRawRange: async () => {
          throw new Error("all hours covered by segments");
        },
      },
    );

    expect(res).not.toBeNull();
    expect(maxInFlight).toBe(3);
    expect(res!.body.sessions.map((s) => s.total_bytes)).toEqual([300, 200, 100]);
  });
});
