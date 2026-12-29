// @vitest-environment node
import { parquetMetadata } from "hyparquet";
import { parquetWriteBuffer } from "hyparquet-writer";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { resetBotSourceCacheForTests } from "./bots/classify";
import { type DuckDBReadContext, DuckDBAnalyticalEngine as ParquetEngine } from "./dashboard/duckdb";
import { Hll } from "./dashboard/hll";
import * as manifestModule from "./dashboard/manifest";
import type { ManifestFile } from "./dashboard/manifest";
import { FIXTURE_START, fixturePage, loadSummaryFixtures } from "./dashboard/summary-fixtures";
import { MissingCloudFileError } from "./dashboard/file-errors";
import { FOOTER_PROBE_BYTES, LARGE_FOOTER_PROBE_BYTES } from "./dashboard/parquet-projection";
import { resetSharedFooterCache, wholeFileIdentity } from "./dashboard/projected-read";
import { editSummaryRows, withSummaryLayout } from "./dashboard/summary-layout-fixture";
import { defineSummarySpec, readSummaryProjection, summaryProjectionLimits, type SummarySpec } from "./dashboard/summary-projection";
import * as summaryProjectionModule from "./dashboard/summary-projection";
import type { RollupTelemetry } from "./dashboard/rollup-query";
import { fixtureSource, projectingSource } from "./dashboard/test-fixtures";
import { SECURITY_ROLLUP_SECTIONS } from "./rollup-sections";
import {
  executeSecurityAggregates,
  executeSecurityThreatIntel,
  type SecurityAggregatesResponse,
  type SecuritySectionName,
} from "./security";
import {
  clearSecurityRollupCache,
  decodeSecuritySummary,
  querySecurityRollup,
  SECURITY_SUMMARY_SPEC,
  SECURITY_THREAT_INTEL_SUMMARY_SPEC,
  SECURITY_TLS_SUMMARY_SPEC,
  securitySummarySpec,
  type SecurityRollup,
  securityAggregatesFromRollup,
  securityFromRollup,
  securityRollupEligible,
  threatIntelFromRollup,
} from "./security-rollup";
import { readSecurityResidual, securityResidualColumns } from "./security-residual";
import { rangedReadsOnly } from "./dashboard/test-fixtures";

const HOUR = 3_600_000;
const T0 = FIXTURE_START * 1000;
const T1 = T0 + 2 * HOUR;
const START = new Date(T0).toISOString();
const END = new Date(T1).toISOString();
const PATH = "/api/security/aggregates";

const RUST = loadSummaryFixtures("../dashboard/__fixtures__/summaries");
const RUST_RAW = RUST.files("raw");
const RUST_WINDOWS = RUST.files("window");
const RUST_HOURS = RUST.files("hour", (e) => e.key.includes("-c4-"));
const RUST_DAY = RUST.files("day");

type Row = {
  ts: number | null;
  ip: string | null;
  tls: string | null;
  cipher: string | null;
  hdr: number | null;
  conn: number | null;
  v6: boolean | null;
  ptype: string | null;
  waf: string | null;
};

function spread<T>(counts: [T, number][], n: number): T[] {
  const list = counts.flatMap(([value, count]) => Array<T>(count).fill(value));
  expect(list).toHaveLength(n);
  return list.map((_, i) => list[(i * 97) % n]);
}

/**
 * Security rows for the dashboard fixture's raw windows (same names and row
 * counts, so the Rust bundle names plan over them), with every bucket and
 * corner the sections read: null and '' values, case-mixed verified bots and
 * rows without a timestamp.
 */
function syntheticRows(windows: ManifestFile[]): Row[][] {
  const n = windows.reduce((sum, file) => sum + Number(/-n(\d+)\.parquet$/.exec(file.key)![1]), 0);
  const cipher = spread<string | null>([
    ["TLS_AES_128_GCM_SHA256", 900],
    ["TLS_CHACHA20_POLY1305_SHA256", 315],
    ["ECDHE-RSA-AES128-GCM-SHA256", 150],
    ["", 100],
    [null, 135],
  ], n);
  const tls = spread<string | null>([
    ...Array.from({ length: 22 }, (_, k) => [`fp-${String(k).padStart(2, "0")}`, (22 - k) * 5] as [string, number]),
    ["", 150], [null, 185],
  ], n);
  const ptype = spread<string | null>([["vpn", 500], ["tor", 330], ["hosting", 210], ["public", 120], ["", 140], [null, 300]], n);
  const hdr = [0, 256, 257, 1024, 1025, 4096, 5000, 8192, 9000, 32768, 40000, null];
  const conn = [0, 1, 1, 3, 5, 7, 20, 21, 100, 101, 500, null, -2];
  const waf = (i: number) => (i % 9 === 0 ? "VERIFIED-BOT.googlebot" : i % 9 === 3 ? "verified-bot.Bingbot"
    : i % 9 === 5 ? "SQLI" : i % 18 === 4 ? "Search VERIFIED-BOT.duckbot" : null);
  let i = 0;
  return windows.map((file) => {
    const start = Date.parse(file.start);
    const rows = Number(/-n(\d+)\.parquet$/.exec(file.key)![1]);
    return Array.from({ length: rows }, (_, j) => {
      const row: Row = {
        ts: i % 53 === 7 ? null : start + Math.floor((j * 900_000) / rows),
        ip: i % 61 === 0 ? null : `10.0.${i % 40}.${(i >> 3) % 9}`,
        tls: tls[i],
        cipher: cipher[i],
        hdr: hdr[i % hdr.length],
        conn: conn[i % conn.length],
        v6: i % 17 === 0 ? null : i % 5 === 0 || (i % 7 === 0 && start >= T0 + HOUR),
        ptype: ptype[i],
        waf: waf(i),
      };
      i++;
      return row;
    });
  });
}

function rawParquet(rows: Row[], customProxyType = false): ArrayBuffer {
  return parquetWriteBuffer({
    columnData: [
      { name: "timestamp", type: "TIMESTAMP", data: rows.map((r) => (r.ts === null ? null : new Date(r.ts))) },
      { name: "ts_ms", type: "INT64", data: rows.map((r) => (r.ts === null ? null : BigInt(r.ts))) },
      { name: "ip", type: "STRING", data: rows.map((r) => r.ip) },
      { name: "tls_ciphers_sha", type: "STRING", data: rows.map((r) => r.tls) },
      { name: "tls_cipher", type: "STRING", data: rows.map((r) => r.cipher) },
      { name: "req_header_bytes", type: "INT64", data: rows.map((r) => (r.hdr === null ? null : BigInt(r.hdr))) },
      { name: "conn_requests", type: "INT64", data: rows.map((r) => (r.conn === null ? null : BigInt(r.conn))) },
      { name: "is_ipv6", type: "BOOLEAN", data: rows.map((r) => r.v6) },
      { name: "p_type", type: "STRING", data: rows.map((r) => r.ptype) },
      { name: "waf_sig", type: "STRING", data: rows.map((r) => r.waf) },
      ...customProxyType ? [{ name: "proxy_type", type: "STRING" as const, data: rows.map(() => "relay") }] : [],
    ],
  });
}

const headerBin = (b: number) =>
  b <= 256 ? "0-256B" : b <= 1024 ? "256B-1KB" : b <= 4096 ? "1KB-4KB" : b <= 8192 ? "4KB-8KB" : b <= 32768 ? "8KB-32KB" : ">32KB";

type SummaryOptions = {
  stepMs?: number;
  topK?: number;
  ipTopK?: number;
  customFields?: string[];
  binsCut?: boolean;
};

/**
 * A v3 summary of these rows as `summary.rs` writes the rows /security reads:
 * live rows only, per-minute `time_series`, step `bins`, `field_totals`,
 * `all_fields` and the `tls_ciphers_sha` IP sketches.
 */
function summaryParquet(rows: Row[], options: SummaryOptions = {}): ArrayBuffer {
  const { stepMs = 300_000, topK = Infinity, ipTopK = Infinity, customFields = [], binsCut = false } = options;
  const live = rows.filter((r) => r.ts !== null);
  type Out = [string, number, string | null, string | null, boolean | null, number | null, number | null, Uint8Array | null];
  const out: Out[] = [["overview", T0, null, null, null, null, live.length, null]];
  const add = <K>(map: Map<K, number>, key: K) => map.set(key, (map.get(key) ?? 0) + 1);
  const minutes = new Map<number, number>();
  const bins = new Map<string, number>();
  for (const r of live) {
    add(minutes, Math.floor(r.ts! / 60_000) * 60_000);
    const step = Math.floor(r.ts! / stepMs) * stepMs;
    if (r.hdr !== null) add(bins, JSON.stringify(["req_header_size", step, headerBin(r.hdr)]));
    if (r.waf) {
      for (const tag of r.waf.split(",")) {
        const trimmed = tag.trim();
        if (trimmed.toLowerCase().startsWith("verified-bot.")) {
          add(bins, JSON.stringify(["verified_bot", step, trimmed.slice("VERIFIED-BOT.".length)]));
        }
      }
    }
  }
  for (const [minute, n] of minutes) out.push(["time_series", minute, null, null, null, null, n, null]);
  for (const [key, n] of bins) {
    const [field, step, value] = JSON.parse(key) as [string, number, string];
    out.push(["bins", step, field, value, null, null, n, null]);
  }
  out.push(["dim_totals", T0, "req_header_size", "bins", binsCut, null, null, null]);
  const fields: [string, (r: Row) => string | null][] = [
    ["ip", (r) => r.ip],
    ["tls_ciphers_sha", (r) => r.tls],
    ["tls_cipher", (r) => r.cipher],
    ["conn_requests", (r) => (r.conn === null ? null : String(r.conn))],
    ["is_ipv6", (r) => (r.v6 === null ? null : String(r.v6))],
    ["p_type", (r) => r.ptype],
  ];
  for (const [field, get] of fields) {
    const counts = new Map<string, number>();
    const sketches = new Map<string, Hll>();
    const ipCounts = new Map<string, number>();
    for (const r of live) {
      const value = get(r);
      if (value === null) continue;
      add(counts, value);
      if ((field === "tls_ciphers_sha" || field === "tls_cipher") && r.ip !== null) {
        add(ipCounts, value);
        const hll = sketches.get(value) ?? new Hll();
        hll.add(r.ip);
        sketches.set(value, hll);
      }
    }
    const kept = [...counts].sort((a, b) => b[1] - a[1] || (a[0] < b[0] ? -1 : 1)).slice(0, topK);
    out.push(["field_totals", T0, field, null, kept.length < counts.size, [...counts.values()].reduce((s, n) => s + n, 0), null, null]);
    if (field === "tls_ciphers_sha" || field === "tls_cipher") {
      const ipTotal = kept.slice(0, ipTopK).reduce((sum, [value]) => sum + (ipCounts.get(value) ?? 0), 0);
      out.push(["field_ip_totals", T0, field, null, kept.length > ipTopK, ipTotal, null, null]);
    }
    for (const [value, n] of kept) out.push(["all_fields", T0, field, value, null, n, null, null]);
    for (const [value] of kept.slice(0, ipTopK)) {
      const hll = sketches.get(value);
      if (hll) out.push(["all_fields_ip", T0, field, value, null, null, null, hll.toBytes()]);
    }
  }
  for (const field of customFields) out.push(["field_totals", T0, field, null, false, live.length, null, null]);
  return parquetWriteBuffer({
    columnData: [
      { name: "bundle", type: "STRING", data: out.map((r) => r[0]) },
      { name: "bucket", type: "TIMESTAMP", data: out.map((r) => new Date(r[1])) },
      { name: "field", type: "STRING", data: out.map((r) => r[2]) },
      { name: "value", type: "STRING", data: out.map((r) => r[3]) },
      { name: "truncated", type: "BOOLEAN", data: out.map((r) => r[4]) },
      { name: "count", type: "INT64", data: out.map((r) => (r[5] === null ? null : BigInt(r[5]))) },
      { name: "requests", type: "INT64", data: out.map((r) => (r[6] === null ? null : BigInt(r[6]))) },
      { name: "ip_sketch", type: "BYTE_ARRAY", data: out.map((r) => r[7]) },
    ],
    kvMetadata: [{ key: "flp_summary", value: "3" }],
  });
}

const WINDOW_ROWS = syntheticRows(RUST_RAW);
const hourRows = (h: number) => WINDOW_ROWS.filter((_, w) => Date.parse(RUST_RAW[w].start) < T0 + (h + 1) * HOUR &&
  Date.parse(RUST_RAW[w].start) >= T0 + h * HOUR).flat();
const SYNTH: Record<string, ArrayBuffer> = {
  ...Object.fromEntries(RUST_RAW.map((file, w) => [file.key, rawParquet(WINDOW_ROWS[w])])),
  ...Object.fromEntries(RUST_WINDOWS.map((file, w) => [file.key, summaryParquet(WINDOW_ROWS[w])])),
  ...Object.fromEntries(RUST_HOURS.map((file, h) => [file.key, summaryParquet(hourRows(h))])),
  [RUST_DAY[0].key]: summaryParquet(WINDOW_ROWS.flat(), { stepMs: HOUR }),
};

async function rollupOf(list: ManifestFile[], buffers = SYNTH): Promise<SecurityRollup> {
  const files = await Promise.all(list.map(async (f) => ({ key: f.key, summary: (await decodeSecuritySummary(buffers[f.key]))! })));
  return { files, dataFromMs: T0, dataThroughMs: T1 };
}

const SECTIONS: SecuritySectionName[] = [
  "ngwaf_verified_bots", "ngwaf_verified_bots_ts", "tls_fingerprints", "tls_ciphers", "fingerprint_coverage", "req_size_dist",
  "ipv6_adoption", "proxy_dist", "conn_reuse_dist", "verified_bots_ts",
];
const ROW_SECTIONS: SecuritySectionName[] = ["top_ips_header", "wellknown_bots", "bot_efficiency", "top_bots", "proxies"];
const body = (extra: Record<string, unknown> = {}) => ({ start_time: START, end_time: END, sections: SECTIONS, ...extra });

async function withRaw<T>(buffers: Record<string, ArrayBuffer>, raw: ManifestFile[], run: (read: DuckDBReadContext) => Promise<T>) {
  const engine = new ParquetEngine();
  const lease = engine.lease([]);
  try {
    for (const file of raw) {
      await lease.ingestFile(file.key, `${file.key}.parquet`, buffers[file.key], undefined, undefined, "request", { deferView: true });
    }
    await lease.publishView();
    return await run(lease.readContext());
  } finally {
    lease.release();
    await engine.reset();
  }
}

function rawAnswer(buffers: Record<string, ArrayBuffer>, raw: ManifestFile[], sections: string[], bucketSeconds = 300, maskIps = false) {
  return withRaw(buffers, raw, (read) => executeSecurityAggregates({
    start_time: START, end_time: END, bucket_seconds: bucketSeconds, sections: sections as SecuritySectionName[], mask_ips: maskIps,
  }, read));
}

/** Raw and rollup answers agree exactly, but fingerprint/cipher IP counts within HLL error. */
function expectParity(got: SecurityAggregatesResponse | null, want: SecurityAggregatesResponse) {
  expect(got).not.toBeNull();
  const { rollup: _meta, tls_fingerprints: gotFp, tls_ciphers: gotCiphers, ...rest } =
    got as SecurityAggregatesResponse & { rollup: unknown };
  const {
    tls_fingerprints: wantFp,
    tls_ciphers: wantCiphers,
    ngwaf_configured: _ngwafConfigured,
    ngwaf_verified_bots: _ngwafBots,
    ngwaf_verified_bots_ts: _ngwafBotsTs,
    ...wantRest
  } = want;
  expect(rest).toEqual(wantRest);
  expect(gotFp?.map(({ ip_count: _, ...r }) => r)).toEqual(wantFp?.map(({ ip_count: _, ...r }) => r));
  gotFp?.forEach((row, i) => expect(Math.abs(row.ip_count - wantFp![i].ip_count)).toBeLessThanOrEqual(1));
  expect(gotCiphers?.map(({ ip_count: _, ...r }) => r)).toEqual(wantCiphers?.map(({ ip_count: _, ...r }) => r));
  gotCiphers?.forEach((row, i) => expect(Math.abs(row.ip_count - wantCiphers![i].ip_count)).toBeLessThanOrEqual(1));
}

/** The fixture day's IPv6 share, counted from its hour bundles. */
function ipv6ByDay({ files }: SecurityRollup) {
  const count = (flag: string) => files.reduce((sum, { summary }) => sum + (summary.fields.get("is_ipv6")?.get(flag) ?? 0), 0);
  const [v6, v4] = [count("true"), count("false")];
  return [{ time: "2027-01-15T00:00:00.000Z", pct: Math.round((v6 * 10_000) / (v6 + v4)) / 100 }];
}

describe("security rollup vs raw DuckDB over the same rows", () => {
  let want: SecurityAggregatesResponse;
  beforeAll(async () => {
    want = await rawAnswer(SYNTH, RUST_RAW, [...SECTIONS], 3600);
  }, 60_000);

  it("refuses a globally leading fingerprint whose per-window IP sketches were capped", async () => {
    const target = "f".repeat(64);
    const parts = [0, 1].map((part) => {
      const makeRow = (tls: string, i: number): Row => ({
        ts: T0 + part * HOUR + i,
        ip: `192.0.${part}.${i % 250 + 1}`,
        tls,
        cipher: null,
        hdr: null,
        conn: null,
        v6: null,
        ptype: null,
        waf: null,
      });
      return [
        ...Array.from({ length: 500 }, (_, i) =>
          Array.from({ length: 3 }, (_, j) =>
            makeRow((part * 500 + i).toString(16).padStart(64, "0"), i * 3 + j)),
        ).flat(),
        makeRow(target, 1500),
        makeRow(target, 1501),
      ];
    });
    const files = RUST_RAW.slice(0, 2);
    const raw = Object.fromEntries(files.map((file, i) => [file.key, rawParquet(parts[i])]));
    const answer = await rawAnswer(raw, files, ["tls_fingerprints"]);
    expect(answer.tls_fingerprints![0]).toEqual({
      fingerprint: target, request_count: 4, ip_count: 4,
    });
    const summaries = await Promise.all(parts.map(async (rows, i) => ({
      key: RUST_WINDOWS[i].key,
      summary: (await decodeSecuritySummary(summaryParquet(rows, { ipTopK: 500 })))!,
    })));
    expect(summaries.every(({ summary }) =>
      summary.fields.get("tls_ciphers_sha")!.has(target) &&
      !summary.ipSketches.get("tls_ciphers_sha")!.has(target),
    )).toBe(true);
    expect(await securityAggregatesFromRollup(
      { files: summaries, dataFromMs: T0, dataThroughMs: T1 },
      body({ sections: ["tls_fingerprints"] }),
    )).toBeNull();
  });

  it("distinguishes known zero IPs from legacy summaries without sketch coverage", async () => {
    const rows: Row[] = [{
      ts: T0, ip: null, tls: "fingerprint-without-ip", cipher: "TLS_AES_128_GCM_SHA256",
      hdr: null, conn: null, v6: null, ptype: null, waf: null,
    }];
    const complete = summaryParquet(rows);
    const answer = async (data: ArrayBuffer) => securityAggregatesFromRollup({
      files: [{ key: RUST_WINDOWS[0].key, summary: (await decodeSecuritySummary(data))! }],
      dataFromMs: T0, dataThroughMs: T1,
    }, body({ sections: ["tls_fingerprints", "tls_ciphers"] }));
    expect(await answer(complete)).toMatchObject({
      tls_fingerprints: [{ fingerprint: "fingerprint-without-ip", request_count: 1, ip_count: 0 }],
      tls_ciphers: [{ cipher: "TLS_AES_128_GCM_SHA256", request_count: 1, ip_count: 0, share_pct: 100 }],
    });
    const legacy = await editSummaryRows(complete, (entries) =>
      entries.map((row) => row.bundle === "field_ip_totals" ? { ...row, truncated: null } : row),
    );
    expect(await answer(legacy)).toBeNull();
    const empty = summaryParquet(rows.map((row) => ({ ...row, tls: null, cipher: null })));
    expect(await answer(empty)).toMatchObject({ tls_fingerprints: [], tls_ciphers: [] });
  });

  it("excludes missing IPv6 observations without losing observed IPv4-only hours", async () => {
    const answer = async (flags: (boolean | null)[]) => {
      const rows = flags.map((v6) => ({
        ts: T0, ip: null, tls: null, cipher: null, hdr: null, conn: null, v6, ptype: null, waf: null,
      }));
      const summary = (await decodeSecuritySummary(summaryParquet(rows)))!;
      return securityAggregatesFromRollup({
        files: [{ key: RUST_WINDOWS[0].key, summary }], dataFromMs: T0, dataThroughMs: T1,
      }, body({ sections: ["ipv6_adoption"] }));
    };
    expect((await answer([true, false, null]))?.ipv6_adoption).toEqual([{ time: START, pct: 50 }]);
    expect((await answer([false, null]))?.ipv6_adoption).toEqual([{ time: START, pct: 0 }]);
    expect((await answer([null]))?.ipv6_adoption).toEqual([]);
  });

  it("covers every section with data, so a parity check can fail", () => {
    expect(want.tls_fingerprints).toHaveLength(20);
    expect(want.tls_ciphers).toHaveLength(3);
    expect(want.fingerprint_coverage!.tls_ciphers_sha).toBeGreaterThan(0);
    expect(want.req_size_dist).toHaveLength(6);
    expect(want.conn_reuse_dist).toHaveLength(5);
    expect(want.ipv6_adoption).toHaveLength(2);
    expect(want.proxy_dist).toHaveLength(4);
    expect(new Set(want.verified_bots_ts!.map((p) => p.bot_type)))
      .toEqual(new Set(["googlebot", "Bingbot"]));
    expect(want.ngwaf_configured).toBe(false);
  });

  it("matches every summary-backed section from windows and hour bundles", async () => {
    for (const list of [RUST_WINDOWS, RUST_HOURS]) {
      expectParity(await securityAggregatesFromRollup(await rollupOf(list), body({ bucket_seconds: 3600 })), want);
    }
  });

  it("matches every section from the day bundle, with the IPv6 share by day", async () => {
    expectParity(
      await securityAggregatesFromRollup(await rollupOf(RUST_DAY), body({ bucket_seconds: 3600 })),
      { ...want, ipv6_adoption: ipv6ByDay(await rollupOf(RUST_HOURS)) },
    );
  });

  it("matches the 5-minute verified-bot series from windows and refuses buckets the summaries can't tile", async () => {
    const raw = await rawAnswer(SYNTH, RUST_RAW, ["verified_bots_ts"], 600);
    const windows = await rollupOf(RUST_WINDOWS);
    expect((await securityAggregatesFromRollup(windows, body({ sections: ["verified_bots_ts"], bucket_seconds: 600 })))?.verified_bots_ts)
      .toEqual(raw.verified_bots_ts);
    for (const bucket of [450, 7 * 3600]) {
      expect(await securityAggregatesFromRollup(windows, body({ sections: ["verified_bots_ts"], bucket_seconds: bucket }))).toBeNull();
    }
    expect(await securityAggregatesFromRollup(await rollupOf(RUST_DAY), body({ sections: ["verified_bots_ts"], bucket_seconds: 600 })))
      .toBeNull();
  });
});

describe("securityAggregatesFromRollup", () => {
  it("leaves NGWAF fields to the configured raw side-read and reports the selected range", async () => {
    const rollup = await rollupOf(RUST_WINDOWS);
    rollup.dataFromMs = T0 - HOUR;
    rollup.dataThroughMs = T1 + HOUR;
    const out = await securityAggregatesFromRollup(rollup, body({
      start_time: new Date(T0 + 60_000).toISOString(),
      end_time: new Date(T1 - 60_000).toISOString(),
      sections: ["tls_fingerprints", "ngwaf_verified_bots"],
    }));
    expect(out).not.toHaveProperty("ngwaf_configured");
    expect(out).not.toHaveProperty("ngwaf_verified_bots");
    expect(out).not.toHaveProperty("ngwaf_verified_bots_ts");
    expect(out?.rollup).toEqual({
      data_from: new Date(T0 + 60_000).toISOString(),
      data_through: new Date(T1 - 60_000).toISOString(),
      approximate: ["tls_fingerprints.ip_count"],
      lower_bound: [],
    });
  });

  it("marks fingerprint IP counts approximate, and nothing a lower bound when no field was cut", async () => {
    const out = await securityAggregatesFromRollup(await rollupOf(RUST_WINDOWS), body());
    expect(out?.rollup).toEqual({
      data_from: START, data_through: END, approximate: ["tls_fingerprints.ip_count", "tls_ciphers.ip_count"], lower_bound: [],
    });
  });

  it("marks counts of cut fields lower bounds, and refuses coverage once '' may have been cut", async () => {
    const noEmpty = WINDOW_ROWS[0].map((r) => (r.tls === "" ? { ...r, tls: null } : r));
    const cut = { [RUST_WINDOWS[0].key]: summaryParquet(noEmpty, { topK: 3, binsCut: true }) };
    const rollup = await rollupOf(RUST_WINDOWS, { ...SYNTH, ...cut });
    expect(await securityAggregatesFromRollup(rollup, body())).toBeNull();
    const sections = SECTIONS.filter((s) => s !== "tls_fingerprints" && s !== "tls_ciphers" && s !== "fingerprint_coverage");
    expect((await securityAggregatesFromRollup(rollup, body({ sections })))?.rollup.lower_bound)
      .toEqual(["req_size_dist", "conn_reuse_dist", "proxy_dist"]);
    const rows = WINDOW_ROWS[0].map((r, i) => ({ ...r, tls: i % 3 === 0 ? "" : r.tls }));
    const keptEmpty = await rollupOf([RUST_WINDOWS[0]], { [RUST_WINDOWS[0].key]: summaryParquet(rows, { topK: 3 }) });
    expect((await securityAggregatesFromRollup(keptEmpty, body({ sections: ["tls_fingerprints"] })))?.rollup.lower_bound)
      .toEqual(["tls_fingerprints.request_count"]);
  });

  it("refuses custom proxy_type and client_ip columns, which raw reads instead of p_type and ip", async () => {
    for (const [field, section] of [["proxy_type", "proxy_dist"], ["client_ip", "tls_fingerprints"]]) {
      const custom = { [RUST_WINDOWS[2].key]: summaryParquet(WINDOW_ROWS[2], { customFields: [field] }) };
      const rollup = await rollupOf(RUST_WINDOWS, { ...SYNTH, ...custom });
      expect(await securityAggregatesFromRollup(rollup, body({ sections: [section] })), field).toBeNull();
      expect(await securityAggregatesFromRollup(rollup, body({ sections: ["req_size_dist"] }))).not.toBeNull();
    }
  });

  it("refuses the IPv6 share when a window's requests span two hours", async () => {
    const rows = WINDOW_ROWS[3].map((r, i) => (i === 0 ? { ...r, ts: T0 + HOUR + 60_000 } : r));
    const rollup = await rollupOf(RUST_WINDOWS, { ...SYNTH, [RUST_WINDOWS[3].key]: summaryParquet(rows) });
    expect(await securityAggregatesFromRollup(rollup, body({ sections: ["ipv6_adoption"] }))).toBeNull();
  });

  it("refuses a connection count that isn't a plain integer", async () => {
    const rows = WINDOW_ROWS[1].map((r, i) => (i === 0 ? { ...r, conn: 2.5 } : r));
    const rollup = await rollupOf(RUST_WINDOWS, { ...SYNTH, [RUST_WINDOWS[1].key]: summaryParquet(rows) });
    expect(await securityAggregatesFromRollup(rollup, body({ sections: ["conn_reuse_dist"] }))).toBeNull();
  });

  it("answers only the requested sections, with their raw companions", async () => {
    const out = await securityAggregatesFromRollup(await rollupOf(RUST_WINDOWS), body({ sections: ["tls_fingerprints", "ngwaf_verified_bots"] }));
    expect(Object.keys(out!).sort()).toEqual([
      "fingerprint_coverage", "rdns_verification_available", "rollup", "tls_fingerprints",
    ]);
  });
});

describe("IPv6 share from Rust-written summaries", () => {
  it("matches raw from windows and hour bundles, and answers a day-bundle-only range by day", async () => {
    const want = await rawAnswer(RUST.buffers, RUST_RAW, ["ipv6_adoption"]);
    expect(want.ipv6_adoption).toHaveLength(2);
    for (const list of [RUST_WINDOWS, RUST_HOURS]) {
      const got = await securityAggregatesFromRollup(await rollupOf(list, RUST.buffers), body({ sections: ["ipv6_adoption"] }));
      expect(got?.ipv6_adoption).toEqual(want.ipv6_adoption);
    }
    const dayOnly = fixtureSource([fixturePage(RUST_RAW)], RUST.buffers, { json: [], files: [] }, [fixturePage(RUST_DAY)]);
    const got = await securityFromRollup(PATH, body({ sections: ["ipv6_adoption"] }), dayOnly) as { ipv6_adoption: unknown };
    expect(got.ipv6_adoption).toEqual(ipv6ByDay(await rollupOf(RUST_HOURS, RUST.buffers)));
    expect(dayOnly.log.files).toEqual(RUST_DAY.map((f) => f.key));
  }, 60_000);
});

describe("securityFromRollup", () => {
  const listed = [...RUST_WINDOWS, ...RUST_DAY];
  const source = () => fixtureSource([fixturePage(RUST_RAW)], SYNTH, { json: [], files: [] }, [fixturePage(listed)]);

  it("answers unfiltered reads from the day bundle alone, IPv6 share included", async () => {
    const s = source();
    const params = body({ bucket_seconds: 3600 });
    const served = await securityFromRollup(PATH, params, s);
    expect(served).toEqual(await securityAggregatesFromRollup(await rollupOf(RUST_DAY), params));
    expect(s.log.files).toEqual(RUST_DAY.map((f) => f.key));
    const noIpv6 = source();
    const sections = SECTIONS.filter((x) => x !== "ipv6_adoption");
    expect(await securityFromRollup("/api/security/bundle", body({ sections, bucket_seconds: 3600, filters: { pop: { values: [] } } }), noIpv6))
      .not.toBeNull();
    expect(noIpv6.log.files).toEqual(RUST_DAY.map((f) => f.key));
  });

  it("plans around a listed day bundle whose object is gone, exactly from the windows", async () => {
    const s = source();
    const fetchFile = s.fetchFile;
    let goneReads = 0;
    s.fetchFile = async (key, signal, options) => {
      if (key === RUST_DAY[0].key && ++goneReads) throw new MissingCloudFileError(key);
      return fetchFile(key, signal, options);
    };
    const sections = SECTIONS.filter((x) => x !== "ipv6_adoption");
    const params = body({ sections, bucket_seconds: 3600 });
    expect(await securityFromRollup(PATH, params, s))
      .toEqual(await securityAggregatesFromRollup(await rollupOf(RUST_WINDOWS), params));
    expect(goneReads).toBe(1);
  });

  it("leaves filtered reads, unknown or unnamed sections, bad ranges and other routes to the raw scan", async () => {
    for (const params of [
      body({ custom_filters: { response_1: { values: ["vip"], mode: "include" } } }),
      body({ filters: { pop: { values: ["IAD"], mode: "include" } } }),
      body({ filters: { country: ["US"] } }),
      body({ sections: [...SECTIONS, "unknown"] }),
      body({ sections: undefined }),
      body({ sections: [] }),
      body({ start_time: undefined }),
      body({ end_time: START }),
    ]) {
      expect(securityRollupEligible(PATH, params) && await securityFromRollup(PATH, params, source()), JSON.stringify(params))
        .toBeFalsy();
    }
    for (const path of ["/api/security/proxies/export"]) {
      expect(securityRollupEligible(path, body())).toBe(false);
    }
    expect(securityRollupEligible("/api/security/threat-intel", { start_time: START, end_time: END })).toBe(true);
    expect(securityRollupEligible("/api/security/threat-intel", body({ filters: { pop: { values: ["IAD"] } } }))).toBe(false);
    expect(securityRollupEligible("/api/security/threat-intel", body({ custom_filters: { response_1: { values: ["vip"], mode: "include" } } }))).toBe(false);
  });
});

const SV = loadSummaryFixtures("security-value-summaries");
const SV_RAW = SV.files("raw");
const SV_LISTS: [string, ManifestFile[]][] = [
  ["windows", SV.files("window")],
  ["hours", SV.files("hour", (e) => e.key.includes("-c4-"))],
  ["day", SV.files("day")],
];

type Summary = SecurityRollup["files"][number]["summary"];

function patchFirst(rollup: SecurityRollup, patch: (summary: Summary) => void): SecurityRollup {
  return {
    ...rollup,
    files: rollup.files.map(({ key, summary }, i) => {
      if (i > 0) return { key, summary };
      const copy = { ...summary, totals: new Map(summary.totals), groups: new Set(summary.groups),
        groupsCut: new Set(summary.groupsCut) };
      patch(copy);
      return { key, summary: copy };
    }),
  };
}

const byKey = <T>(rows: T[] | undefined, key: (row: T) => string) =>
  [...rows ?? []].sort((a, b) => (key(a) < key(b) ? -1 : key(a) > key(b) ? 1 : 0));

function rowSections(out: SecurityAggregatesResponse) {
  return {
    wellknown_bots: byKey(out.wellknown_bots, (r) => r.id),
    bot_efficiency: byKey(out.bot_efficiency, (r) => r.bot_name)
      .map(({ referrals: _r, requests_per_referral: _q, bytes_per_referral: _b, ...rest }) => rest),
    bots: byKey(out.bots, (r) => r.id),
    ngwaf_bots: out.ngwaf_bots,
    active_proxies_count: out.active_proxies_count,
    tunnel_requests_count: out.tunnel_requests_count,
    distance_mismatches_count: out.distance_mismatches_count,
    traffic_quality: byKey(out.traffic_quality, (r) => r.label),
    suspicious_isps: byKey(out.suspicious_isps, (r) => `${r.isp}|${r.asn}`),
    active_clients: (out.active_clients ?? []).map((r) => `${r.risk_level}|${r.distance_km}`).sort(),
  };
}

function expectTopIps(got: SecurityAggregatesResponse["top_ips_header"], want: SecurityAggregatesResponse["top_ips_header"]) {
  expect(got!.map((r) => r.max_header)).toEqual(want!.map((r) => r.max_header));
  const last = want!.at(-1)!.max_header;
  const above = (rows: typeof want) => rows!.filter((r) => r.max_header > last).map((r) => r.ip).sort();
  expect(above(got)).toEqual(above(want));
}

describe("security row sections vs raw DuckDB over the same rows", () => {
  let want: SecurityAggregatesResponse;
  let masked: SecurityAggregatesResponse;
  beforeAll(async () => {
    want = await rawAnswer(SV.buffers, SV_RAW, ROW_SECTIONS);
    masked = await rawAnswer(SV.buffers, SV_RAW, ["top_ips_header", "proxies"], 300, true);
  }, 60_000);

  it("covers every row section with data, so a parity check can fail", () => {
    expect(want.top_ips_header).toHaveLength(10);
    expect(want.wellknown_bots!.length).toBeGreaterThan(2);
    expect(want.bot_efficiency!.length).toBeGreaterThan(1);
    expect(want.bot_efficiency!.some((r) => r.referrals > 0)).toBe(true);
    expect(want.bots!.length).toBeGreaterThan(2);
    expect(want.active_clients!.length).toBeGreaterThan(0);
    expect(want.suspicious_isps!.length).toBeGreaterThan(0);
    expect(masked.top_ips_header![0].ip).toMatch(/\.xxx$/);
  });

  it("matches every row section from windows and hour bundles, and returns null when proxies sample is cut on day bundles", async () => {
    for (const [label, list] of SV_LISTS) {
      const nonProxySections = ROW_SECTIONS.filter((s) => s !== "proxies");
      const got = (await securityAggregatesFromRollup(await rollupOf(list, SV.buffers), body({ sections: nonProxySections })))!;
      expect(got, label).not.toBeNull();
      expectTopIps(got.top_ips_header, want.top_ips_header);
      const { active_proxies_count: _a, tunnel_requests_count: _t, distance_mismatches_count: _d, traffic_quality: _q,
        suspicious_isps: _s, active_clients: _c, ...counts } = rowSections(got);
      const { active_proxies_count: _A, tunnel_requests_count: _T, distance_mismatches_count: _D, traffic_quality: _Q,
        suspicious_isps: _S, active_clients: _C, ...wantCounts } = rowSections(want);
      expect(counts, label).toEqual(wantCounts);
      expect(got.rollup.approximate, label).toEqual(["bot_efficiency.referrals"]);
      const proxiesGot = await securityAggregatesFromRollup(await rollupOf(list, SV.buffers), body({ sections: ["proxies"] }));
      if (label === "day") {
        expect(proxiesGot, label).toBeNull();
      } else {
        expect(proxiesGot, label).not.toBeNull();
        expect(rowSections(proxiesGot!), label).toMatchObject({
          active_proxies_count: want.active_proxies_count,
          tunnel_requests_count: want.tunnel_requests_count,
          distance_mismatches_count: want.distance_mismatches_count,
          traffic_quality: byKey(want.traffic_quality, (r) => r.label),
          suspicious_isps: byKey(want.suspicious_isps, (r) => `${r.isp}|${r.asn}`),
        });
      }
      expect(got.rollup.lower_bound, label).toEqual([]);
      const referrals = (out: SecurityAggregatesResponse) => byKey(out.bot_efficiency, (r) => r.bot_name).map((r) => r.referrals);
      referrals(got).forEach((n, i) => expect(Math.abs(n - referrals(want)[i]), label).toBeLessThanOrEqual(1));
    }
  });

  it("fetches /api/bot-sources/classifier at most once per rollup aggregates evaluation", async () => {
    resetBotSourceCacheForTests();
    const fetchMock = vi.fn(async () =>
      new Response(JSON.stringify({ enabled_ua_source_ids: ["well-known-bots"], generation: "r1" }), { status: 200 }),
    );
    vi.stubGlobal("fetch", fetchMock);
    try {
      const [, windows] = SV_LISTS[0];
      const got = (await securityAggregatesFromRollup(
        await rollupOf(windows, SV.buffers),
        body({ sections: ["wellknown_bots", "bot_efficiency", "top_bots"] }),
      ))!;
      expect(got).not.toBeNull();
      expect(got.wellknown_bots?.length).toBeGreaterThan(0);
      expect(got.bot_efficiency?.length).toBeGreaterThan(0);
      expect(got.bots?.length).toBeGreaterThan(0);
      expect(fetchMock).toHaveBeenCalledTimes(1);
    } finally {
      vi.unstubAllGlobals();
      resetBotSourceCacheForTests();
    }
  });

  it("masks IPs as the raw scan does", async () => {
    const [, windows] = SV_LISTS[0];
    const got = (await securityAggregatesFromRollup(await rollupOf(windows, SV.buffers),
      body({ sections: ["top_ips_header", "proxies"], mask_ips: true })))!;
    expectTopIps(got.top_ips_header, masked.top_ips_header);
    expect(rowSections(got).active_clients).toEqual(rowSections(masked).active_clients);
    expect(new Set(got.active_clients!.map((r) => r.ip.replace(/\.xxx$/, "")))).toEqual(
      new Set(masked.active_clients!.map((r) => r.ip.replace(/\.xxx$/, ""))));
  });

  it("marks cut user agents lower bounds, and leaves custom client_ip and summaries without the rows to the raw scan", async () => {
    const result = await rollupOf(SV_LISTS[0][1], SV.buffers);
    const files = (patch: (summary: Summary) => void) => patchFirst(result, patch);
    const cut = files((s) => {
      s.groupsCut.add("bot_ua/ua");
      s.totals.set("ua", { ...s.totals.get("ua")!, truncated: true });
    });
    expect((await securityAggregatesFromRollup(cut, body({ sections: ROW_SECTIONS })))!.rollup.lower_bound)
      .toEqual(["wellknown_bots", "bot_efficiency", "top_bots"]);
    const clientIp = files((s) => s.totals.set("client_ip", { count: 1, truncated: false }));
    for (const section of ["top_ips_header", "wellknown_bots", "bot_efficiency", "proxies"]) {
      expect(await securityAggregatesFromRollup(clientIp, body({ sections: [section] })), section).toBeNull();
    }
    expect(await securityAggregatesFromRollup(clientIp, body({ sections: ["top_bots"] }))).not.toBeNull();
    for (const [group, section] of [
      ["header_ip/ip", "top_ips_header"], ["bot_ua/ua", "wellknown_bots"], ["bot_ua/ua", "bot_efficiency"],
      ["proxy/sample", "proxies"],
    ]) {
      expect(await securityAggregatesFromRollup(files((s) => s.groups.delete(group)), body({ sections: [section] })), group)
        .toBeNull();
    }
    expect(await securityAggregatesFromRollup(files((s) => s.totals.delete("_ref_stem")), body({ sections: ["bot_efficiency"] })))
      .toBeNull();
  });

  it("omits unrelated groups and scopes per-group columns in securitySummarySpec for row sections", () => {
    const rawSpec = securitySummarySpec(["wellknown_bots", "bot_efficiency", "top_ips_header", "proxies"]);
    expect(rawSpec.groups.has("all_fields")).toBe(false);
    expect(rawSpec.groups.has("bins")).toBe(false);
    expect(rawSpec.groups.has("time_series")).toBe(false);
    expect([...(rawSpec.only.get("ip_sketch") ?? [])]).toEqual(["all_fields_ip"]);
    expect([...(rawSpec.only.get("value_max") ?? [])]).toEqual(["header_ip"]);
    expect([...(rawSpec.only.get("resp_bytes_sum") ?? [])]).toEqual(["bot_ua"]);
    expect([...(rawSpec.only.get("total_bandwidth_bytes") ?? [])]).toEqual(["overview"]);
    expect([...(rawSpec.only.get("ip") ?? [])]).toEqual(["proxy"]);
    expect([...(rawSpec.only.get("requests") ?? [])]).toContain("proxy");
    expect([...(rawSpec.only.get("requests") ?? [])]).not.toContain("dim_totals");
    expect(rawSpec.wholeBelowBytes).toBe(512 * 1024);
    expect(SECURITY_THREAT_INTEL_SUMMARY_SPEC.wholeBelowBytes).toBe(512 * 1024);
  });

  it("projects proxy/sample dim_totals requests when reading with securitySummarySpec(['proxies'])", async () => {
    const prevLimits = { ...summaryProjectionLimits };
    Object.assign(summaryProjectionLimits, { wholeBelowBytes: 0, wholeAboveShare: Infinity });
    try {
      const proxySpec = securitySummarySpec(["proxies"]);
      const buf = await withSummaryLayout(parquetWriteBuffer({
        kvMetadata: [{ key: "flp_summary", value: "3" }],
        columnData: [
          { name: "bundle", type: "STRING", data: ["dim_totals", "proxy"] },
          { name: "bucket", type: "TIMESTAMP", data: [new Date(T0), new Date(T0)] },
          { name: "field", type: "STRING", data: ["sample", "sample"] },
          { name: "value", type: "STRING", data: ["proxy", "k1"] },
          { name: "truncated", type: "BOOLEAN", data: [false, false] },
          { name: "requests", type: "INT64", data: [BigInt(42), BigInt(1)] },
          { name: "ip", type: "STRING", data: [null, "1.2.3.4"] },
          { name: "asn", type: "STRING", data: [null, "15169"] },
          { name: "rtt_min", type: "DOUBLE", data: [null, 10] },
          { name: "tcp_rtt", type: "DOUBLE", data: [null, 12] },
          { name: "lat_sum", type: "DOUBLE", data: [null, 37.7] },
          { name: "lon_sum", type: "DOUBLE", data: [null, -122.4] },
          { name: "pop", type: "STRING", data: [null, "SJC"] },
        ],
      }));
      const file: ManifestFile = {
        key: "processed/summary_bundle/request/year=2027/month=01/day=16/hour_bundle=00-c4-n1-h0000000000000001.parquet",
        start: START,
        end: END,
        size: buf.byteLength,
        rows: 2,
        kind: "hour",
        sources: 4,
      };
      const buffers = { [file.key]: buf };
      const src = projectingSource(fixtureSource([], buffers), buffers);
      const { parts } = await readSummaryProjection(src, file, proxySpec);
      const decoded = (await decodeSecuritySummary(parts, proxySpec))!;
      expect(decoded.proxyTotalRows).toBe(42);
    } finally {
      Object.assign(summaryProjectionLimits, prevLimits);
    }
  });
});

describe("threat intel from summaries", () => {
  let want: Awaited<ReturnType<typeof executeSecurityThreatIntel>>;
  const modes = new Map<string, string[]>();
  beforeAll(async () => {
    want = await withRaw(SV.buffers, SV_RAW, async (read) => {
      const rows = await read.querySql(`
        WITH c AS (
          SELECT COALESCE(NULLIF(CAST(ja3 AS VARCHAR), ''), NULLIF(CAST(ja4 AS VARCHAR), '')) AS fp,
                 CAST(country AS VARCHAR) AS country, COUNT(*) AS n
          FROM logs WHERE country IS NOT NULL GROUP BY 1, 2)
        SELECT fp, country FROM c WHERE fp IS NOT NULL
          AND n = (SELECT MAX(n) FROM c AS d WHERE d.fp = c.fp)`);
      for (const r of rows) modes.set(String(r.fp), [...modes.get(String(r.fp)) ?? [], String(r.country || "Unknown")]);
      return executeSecurityThreatIntel({ start_time: START, end_time: END }, read);
    });
  }, 60_000);

  const sorted = (rows: typeof want.data) => byKey(rows, (r) => r.tls_fingerprint).map(({ top_country, ...rest }) => {
    expect(modes.get(rest.tls_fingerprint) ?? ["Unknown"], rest.tls_fingerprint).toContain(top_country);
    return rest;
  });

  it("matches raw from windows, hour and day bundles", async () => {
    expect(want.data.length).toBeGreaterThan(3);
    expect(want.data.every((row) => row.matched_waf_rules_count === null)).toBe(true);
    expect(want.data.some((r) => r.is_anonymized_proxy)).toBe(true);
    expect(want.data.some((r) => !r.is_anonymized_proxy)).toBe(true);
    expect(new Set(want.data.map((r) => r.top_country)).size).toBeGreaterThan(1);
    expect([...modes.values()].some((tied) => tied.length === 1)).toBe(true);
    for (const [label, list] of SV_LISTS) {
      const got = threatIntelFromRollup(await rollupOf(list, SV.buffers))!;
      expect(sorted(got.data), label).toEqual(sorted(want.data));
      expect(got.rollup, label).toEqual({ data_from: START, data_through: END, approximate: [], lower_bound: [] });
    }
  });

  it("never invents bot counts or a clean proxy verdict for incomplete fingerprint summaries", async () => {
    const result = await rollupOf(SV_LISTS[0][1], SV.buffers);
    for (const { summary } of result.files) {
      summary.totals.set("p_type", { count: summary.requests, truncated: false });
      summary.fp = new Map([["negative", { requests: 1, proxied: 0 }], ["positive", { requests: 1, proxied: 1 }]]);
    }
    const signals = (rollup: SecurityRollup) => Object.fromEntries(threatIntelFromRollup(rollup)!.data
      .map((r) => [r.tls_fingerprint, [r.bot_percentage, r.is_anonymized_proxy]]));
    expect(signals(result)).toEqual({ negative: [null, false], positive: [null, true] });
    for (const partial of [
      patchFirst(result, (s) => s.totals.delete("p_type")),
      patchFirst(result, (s) => s.totals.set("p_type", { count: s.requests - 1, truncated: false })),
      patchFirst(result, (s) => s.groupsCut.add("tls_fp/fp")),
    ]) {
      expect(signals(partial)).toEqual({ negative: [null, null], positive: [null, true] });
    }
  });

  it("does not read a missing fingerprint proxy count as zero even when p_type covered the file", async () => {
    const file = SV_LISTS[0][1][0];
    const bytes = await editSummaryRows(SV.buffers[file.key], (rows) => rows.map((r) =>
      r.bundle === "tls_fp" && r.field === "fp" ? { ...r, count: null } : r));
    const summary = (await decodeSecuritySummary(bytes))!;
    summary.totals.set("p_type", { count: summary.requests, truncated: false });
    const result = threatIntelFromRollup({ files: [{ key: file.key, summary }], dataFromMs: T0, dataThroughMs: T1 })!;
    expect(result.data.length).toBeGreaterThan(0);
    expect(result.data.every((r) => r.is_anonymized_proxy === null)).toBe(true);
  });

  it("marks cut fingerprints and countries, and leaves WAF rule, bot columns and older summaries to the raw scan", async () => {
    const result = await rollupOf(SV_LISTS[0][1], SV.buffers);
    const first = (patch: (summary: Summary) => void) => patchFirst(result, patch);
    expect(threatIntelFromRollup(first((s) => {
      s.groupsCut.add("tls_fp/fp");
      s.groupsCut.add("tls_fp/fp_country");
    }))!.rollup).toMatchObject({ approximate: ["threat_intel.top_country"], lower_bound: ["threat_intel.requests"] });
    for (const field of ["waf_logged_rules", "waf_blocked_rules", "is_bot"]) {
      expect(threatIntelFromRollup(first((s) => s.totals.set(field, { count: 0, truncated: false }))), field).toBeNull();
    }
    expect(threatIntelFromRollup(first((s) => s.groups.delete("tls_fp/fp_country")))).toBeNull();
  });

  it("reads the field totals that name WAF rule columns, which no fixture has, to leave them to the raw scan", async () => {
    const list = SV_LISTS[0][1];
    const buffers = { ...SV.buffers };
    for (const file of list) {
      buffers[file.key] = await editSummaryRows(SV.buffers[file.key], (rows) => {
        const total = rows.find((row) => row.bundle === "field_totals");
        if (!total) throw new Error(`${file.key} has no field totals`);
        return [...rows, { ...total, field: "waf_logged_rules" }];
      });
    }
    const listed = list.map((file) => ({ ...file, size: buffers[file.key].byteLength }));
    const read = (spec: SummarySpec) => {
      const source = fixtureSource([fixturePage(SV_RAW)], buffers, { json: [], files: [] }, [fixturePage(listed)]);
      return securityFromRollup("/api/security/threat-intel", { start_time: START, end_time: END },
        projectingSource(source, buffers), undefined, spec);
    };
    expect(await read(SECURITY_THREAT_INTEL_SUMMARY_SPEC)).toBeNull();
    expect(await read(defineSummarySpec({ groups: ["tls_fp", "dim_totals"], columns: ["count", "requests"] }))).not.toBeNull();
  });

  it("answers the page's unfiltered read from summaries without raw files", async () => {
    const s = fixtureSource([fixturePage(SV_RAW)], SV.buffers, { json: [], files: [] }, [fixturePage(SV_LISTS[0][1])]);
    const served = await securityFromRollup("/api/security/threat-intel", { start_time: START, end_time: END }, s);
    expect(served).toEqual(threatIntelFromRollup(await rollupOf(SV_LISTS[0][1], SV.buffers)));
    expect(s.log.files.every((key) => SV_LISTS[0][1].some((f) => f.key === key))).toBe(true);
    const all = await securityFromRollup(PATH, body({ sections: [...SECURITY_ROLLUP_SECTIONS], bucket_seconds: 3600 }), s);
    expect(all).not.toBeNull();
    expect(s.log.files.every((key) => SV_LISTS[0][1].some((f) => f.key === key))).toBe(true);
  });
});

describe("securityFromRollup on projected summaries", () => {
  const LIMITS = { ...summaryProjectionLimits };
  // The fixtures are a few KiB and mostly footer, which a projection would otherwise read whole.
  beforeAll(() => Object.assign(summaryProjectionLimits, { wholeBelowBytes: 0, wholeAboveShare: Infinity }));
  afterAll(() => Object.assign(summaryProjectionLimits, LIMITS));

  const NO_TLS = SECTIONS.filter((section) => section !== "tls_fingerprints" && section !== "tls_ciphers");
  const CUT = { ...SYNTH, [RUST_WINDOWS[0].key]: summaryParquet(WINDOW_ROWS[0], { binsCut: true }) };
  type Listing = { listed: ManifestFile[]; buffers: Record<string, ArrayBuffer> };
  const listing = async (list: ManifestFile[], layout: boolean, buffers = CUT): Promise<Listing> => {
    const out = { ...buffers };
    const listed = await Promise.all(list.map(async (file) => {
      if (layout) out[file.key] = await withSummaryLayout(buffers[file.key]);
      return { ...file, size: out[file.key].byteLength };
    }));
    return { listed, buffers: out };
  };
  const ANSWERS = [
    { path: PATH, body: body({ bucket_seconds: 3600 }) },
    { path: PATH, body: body({ sections: NO_TLS, bucket_seconds: 3600 }) },
    { path: "/api/security/bundle", body: body({ sections: SECTIONS.filter((x) => x !== "ipv6_adoption"), bucket_seconds: 3600 }) },
    { path: PATH, body: body({ sections: ["tls_fingerprints"] }) },
    { path: PATH, body: body({ sections: ["tls_ciphers"] }) },
  ];
  const run = async ({ listed, buffers }: Listing, path: string, params: ReturnType<typeof body>, spec?: SummarySpec | null) => {
    const source = projectingSource(fixtureSource([fixturePage(RUST_RAW)], buffers, { json: [], files: [] }, [fixturePage(listed)]), buffers);
    // The column names of each stored projection; these files fit the footer probe, so ranges can't tell.
    const projections: string[][] = [];
    const write = source.writeDerivedFile;
    source.writeDerivedFile = async (key, identity, bytes, meta) => {
      const lengths = (JSON.parse(meta) as { parts?: number[] }).parts;
      let offset = 0;
      for (const length of lengths ?? []) {
        projections.push(parquetMetadata(bytes.slice(offset, (offset += length))).schema.slice(1).map((f) => f.name));
      }
      return write(key, identity, bytes, meta);
    };
    const value = await securityFromRollup(path, params, source, undefined, spec);
    return { value, files: source.log.files, projections };
  };

  it.each([false, true])("answers as from whole files, reading the IP sketches only for the TLS fingerprints (layout %s)", async (layout) => {
    for (const list of [[...RUST_WINDOWS, ...RUST_DAY], RUST_HOURS]) {
      const files = await listing(list, layout);
      for (const { path, body: params } of ANSWERS) {
        const whole = await run(files, path, params, null);
        expect(whole.value, JSON.stringify(params.sections)).not.toBeNull();
        const projected = await run(files, path, params);
        expect(projected.value, JSON.stringify(params.sections)).toEqual(whole.value);
        expect(projected.files).toEqual([]);
        expect(projected.projections.length).toBeGreaterThan(0);
        expect(projected.projections.some((columns) => columns.includes("ip_sketch")), JSON.stringify(params.sections))
          .toBe(params.sections.includes("tls_fingerprints") || params.sections.includes("tls_ciphers"));
      }
    }
  });

  it.each([
    ["with", SECURITY_TLS_SUMMARY_SPEC, SECTIONS],
    ["without", SECURITY_SUMMARY_SPEC, NO_TLS],
  ] as const)("needs every group and column of its spec %s the TLS fingerprints", async (_name, spec, sections) => {
    const files = await listing(RUST_WINDOWS, false);
    const whole = await run(files, PATH, body({ sections }), null);
    const only = Object.fromEntries([...spec.only].map(([column, of]) => [column, [...of]]));
    const BASE = new Set(["bundle", "bucket", "field", "value", "truncated"]);
    const reduced = [
      ...[...spec.groups].map((group) => [`group ${group}`, defineSummarySpec({
        groups: [...spec.groups].filter((g) => g !== group), columns: [...spec.columns], only,
      })] as const),
      ...[...spec.columns].filter((column) => !BASE.has(column)).map((column) => [`column ${column}`, defineSummarySpec({
        groups: [...spec.groups],
        columns: [...spec.columns].filter((c) => c !== column),
        only: Object.fromEntries(Object.entries(only).filter(([c]) => c !== column)),
      })] as const),
    ];
    const unchanged: string[] = [];
    for (const [name, without] of reduced) {
      const got = await run(files, PATH, body({ sections }), without).catch((error) => ({ value: String(error) }));
      try {
        expect(got.value).toEqual(whole.value);
        unchanged.push(name);
      } catch {
      }
    }
    expect(unchanged).toEqual([]);
  });

  it("clears decoded SecuritySummary RAM and aborts in-flight summary projection across clearSecurityRollupCache and clearDashboardData", async () => {
    const secMod = await import("./security-rollup");
    const { clearDashboardData } = await import("./dashboard/client");
    const clearFn = (secMod as Record<string, unknown>).clearSecurityRollupCache as (() => void) | undefined;
    expect(typeof clearFn).toBe("function");

    const { listed, buffers } = await listing(RUST_WINDOWS, true);
    let rangeReads = 0;
    let derivedWrites = 0;
    let pauseFirstDerived = false;
    let notifyPaused!: () => void;
    let releasePaused!: () => void;

    const base = projectingSource(
      fixtureSource([fixturePage(RUST_RAW)], buffers, { json: [], files: [] }, [fixturePage(listed)]),
      buffers,
    );
    const tracked = {
      ...base,
      cacheScope: "alice-sec-scope:svc-alice",
      fetchRange: async (file: ManifestFile, start: number, end: number, sig?: AbortSignal) => {
        sig?.throwIfAborted();
        rangeReads += 1;
        return base.fetchRange(file, start, end, sig);
      },
      readDerivedFile: async (key: string, id: string) => {
        if (pauseFirstDerived) {
          pauseFirstDerived = false;
          notifyPaused?.();
          await new Promise<void>((r) => { releasePaused = r; });
        }
        return base.readDerivedFile?.(key, id) ?? null;
      },
      writeDerivedFile: async () => {
        derivedWrites += 1;
      },
    };

    const initial = await secMod.querySecurityRollup(tracked, {
      fromMs: T0,
      toMs: T1,
      spec: SECURITY_SUMMARY_SPEC,
    });
    expect(initial).not.toBeNull();
    expect(rangeReads).toBeGreaterThan(0);

    rangeReads = 0;
    await clearDashboardData();
    const replay = await secMod.querySecurityRollup(tracked, {
      fromMs: T0,
      toMs: T1,
      spec: SECURITY_SUMMARY_SPEC,
    });
    expect(replay).not.toBeNull();
    expect(rangeReads).toBeGreaterThan(0);

    // 2. Caller signal abort mid-projection stops range fetches and derived writes:
    clearFn!();
    rangeReads = 0;
    derivedWrites = 0;
    pauseFirstDerived = true;
    const paused1 = new Promise<void>((r) => { notifyPaused = r; });
    const caller = new AbortController();
    const pendingCallerAbort = secMod.querySecurityRollup(tracked, {
      fromMs: T0,
      toMs: T1,
      spec: SECURITY_SUMMARY_SPEC,
      signal: caller.signal,
    }).then(() => "RESOLVED", () => "REJECTED");
    await paused1;
    caller.abort(new DOMException("Caller aborted", "AbortError"));
    releasePaused();
    expect(await pendingCallerAbort).toBe("REJECTED");
    expect(rangeReads).toBe(0);
    expect(derivedWrites).toBe(0);

    // 3. Un-signaled querySecurityRollup aborted by clearSecurityRollupCache() alone:
    pauseFirstDerived = true;
    const paused2 = new Promise<void>((r) => { notifyPaused = r; });
    const pendingClearAbort = secMod.querySecurityRollup(tracked, {
      fromMs: T0,
      toMs: T1,
      spec: SECURITY_SUMMARY_SPEC,
    }).then(() => "RESOLVED", () => "REJECTED");
    await paused2;
    clearFn!();
    releasePaused();
    expect(await pendingClearAbort).toBe("REJECTED");
    expect(rangeReads).toBe(0);
    expect(derivedWrites).toBe(0);
  });

  it("rolls up unsummarized residual raw files alongside summaries with full parity", async () => {
    const partialSummaries = RUST_WINDOWS.slice(0, -1);
    const partialSource = fixtureSource(
      [fixturePage(RUST_RAW)],
      RUST.buffers,
      { json: [], files: [] },
      [fixturePage(partialSummaries)],
    );
    const got = await securityFromRollup(PATH, body({ sections: SECTIONS }), partialSource);
    const raw = await rawAnswer(RUST.buffers, RUST_RAW, SECTIONS);
    expectParity(got as SecurityAggregatesResponse | null, raw);
    expect(partialSource.log.files).toContain(RUST_RAW[RUST_RAW.length - 1].key);
    expect(partialSource.log.files).toContain(partialSummaries[0].key);
  });

  it("answers threat-intel from summaries plus unsummarized residual raw files with parity", async () => {
    const partialSummaries = SV_LISTS[0][1].slice(0, -1);
    const partialSource = fixtureSource(
      [fixturePage(SV_RAW)],
      SV.buffers,
      { json: [], files: [] },
      [fixturePage(partialSummaries)],
    );
    const got = await securityFromRollup("/api/security/threat-intel", body(), partialSource);
    expect(got).not.toBeNull();
    const full = await securityFromRollup("/api/security/threat-intel", body(),
      fixtureSource([fixturePage(SV_RAW)], SV.buffers, { json: [], files: [] }, [fixturePage(SV_LISTS[0][1])]));
    expect(got).toMatchObject({ data: (full as { data: unknown }).data });
  });
});

describe("security rollup 24h day_compact residual & manifest dedup", () => {
  afterEach(() => {
    clearSecurityRollupCache();
  });

  it("plans 24h hour_bundles plus a bridging 20 MiB day_compact via residualWindows without double-counting bundled rows", async () => {
    const day0 = Date.UTC(2027, 0, 15, 0, 0, 0);
    const dayEnd = day0 + 24 * HOUR;
    const summaryFiles: ManifestFile[] = [];
    const buffers: Record<string, ArrayBuffer> = {};

    for (let h = 0; h < 23; h++) {
      const hStart = day0 + h * HOUR;
      const hh = String(h).padStart(2, "0");
      const key = `processed/summary_bundle/request/year=2027/month=01/day=15/hour_bundle=${hh}-c4-n1-h0000000000000001.parquet`;
      const row: Row = {
        ts: hStart + 60_000,
        ip: `10.1.0.${h + 1}`,
        tls: `fp-hour-${hh}`,
        cipher: "TLS_AES_128_GCM_SHA256",
        hdr: 512,
        conn: 1,
        v6: false,
        ptype: "public",
        waf: null,
      };
      const buf = summaryParquet([row]);
      buffers[key] = buf;
      summaryFiles.push({
        key,
        start: new Date(hStart).toISOString(),
        end: new Date(hStart + HOUR).toISOString(),
        size: buf.byteLength,
        rows: 1,
        kind: "hour",
        sources: 4,
      });
    }

    const compactKey = `processed/request/year=2027/month=01/day=15/compact=${day0 / 1000}-${dayEnd / 1000}-c24-n6-abc.parquet`;
    const compactRows: Row[] = [
      // Hours already covered by hour_bundles: must NOT be double-counted.
      { ts: day0 + 60_000, ip: "10.9.0.1", tls: "fp-bundled-dup", cipher: "TLS_AES_128_GCM_SHA256", hdr: 512, conn: 1, v6: false, ptype: "public", waf: null },
      { ts: day0 + 12 * HOUR + 60_000, ip: "10.9.0.2", tls: "fp-bundled-dup", cipher: "TLS_AES_128_GCM_SHA256", hdr: 512, conn: 1, v6: false, ptype: "public", waf: null },
      // Hour 23 uncovered by hour_bundles: MUST be counted.
      { ts: day0 + 23 * HOUR + 60_000, ip: "10.9.0.3", tls: "fp-uncovered-h23", cipher: "TLS_AES_128_GCM_SHA256", hdr: 512, conn: 1, v6: true, ptype: "vpn", waf: null },
      { ts: day0 + 23 * HOUR + 120_000, ip: "10.9.0.4", tls: "fp-uncovered-h23", cipher: "TLS_AES_128_GCM_SHA256", hdr: 512, conn: 1, v6: true, ptype: "vpn", waf: null },
    ];
    const compactBuf = rawParquet(compactRows);
    buffers[compactKey] = compactBuf;
    const rawFiles: ManifestFile[] = [{
      key: compactKey,
      start: new Date(day0).toISOString(),
      end: new Date(dayEnd).toISOString(),
      size: 20 * 1024 * 1024,
      rows: compactRows.length,
    }];

    const src = fixtureSource([fixturePage(rawFiles)], buffers, { json: [], files: [] }, [fixturePage(summaryFiles)]);
    const rollup = await querySecurityRollup(src, {
      fromMs: day0,
      toMs: dayEnd,
    });
    expect(rollup).not.toBeNull();
    const out = await securityAggregatesFromRollup(rollup!, {
      start_time: new Date(day0).toISOString(),
      end_time: new Date(dayEnd).toISOString(),
      bucket_seconds: 3600,
      sections: ["tls_fingerprints", "ipv6_adoption"],
    });
    expect(out).not.toBeNull();
    const fpCounts = new Map(out!.tls_fingerprints!.map((r) => [r.fingerprint, r.request_count]));
    expect(fpCounts.get("fp-bundled-dup")).toBeUndefined();
    expect(fpCounts.get("fp-uncovered-h23")).toBe(2);
    expect(fpCounts.get("fp-hour-00")).toBe(1);
    expect(fpCounts.get("fp-hour-17")).toBe(1);
    expect(out!.ipv6_adoption).toHaveLength(24);
    expect(out!.ipv6_adoption![23].pct).toBe(100);

    // Also verify readSecurityResidual uses residualWindows range projection on multi-row-group day_compact.
    rangedReadsOnly();
    const multiRgBuf = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: compactRows.map((r) => new Date(r.ts!)) },
        { name: "ts_ms", type: "INT64", data: compactRows.map((r) => BigInt(r.ts!)) },
        { name: "ip", type: "STRING", data: compactRows.map((r) => r.ip) },
        { name: "tls_ciphers_sha", type: "STRING", data: compactRows.map((r) => r.tls) },
      ],
      rowGroupSize: 2,
    });
    const rangedFile: ManifestFile = {
      key: compactKey,
      start: new Date(day0).toISOString(),
      end: new Date(dayEnd).toISOString(),
      size: multiRgBuf.byteLength,
      rows: compactRows.length,
    };
    const rangedSrc = projectingSource(
      fixtureSource([fixturePage([rangedFile])], { [compactKey]: multiRgBuf }),
      { [compactKey]: multiRgBuf },
    );
    const residualWindows = new Map([[compactKey, [{ startMs: day0 + 23 * HOUR, endMs: dayEnd }]]]);
    const residualParts = await (readSecurityResidual as (...args: unknown[]) => Promise<{ key: string; summary: SecurityRollup["files"][number]["summary"] }[]>)(
      rangedSrc,
      [rangedFile],
      day0,
      dayEnd,
      SECURITY_TLS_SUMMARY_SPEC,
      new AbortController().signal,
      () => {},
      residualWindows,
    );
    expect(residualParts).toHaveLength(1);
    expect(residualParts[0].summary.requests).toBe(2);
    expect(residualParts[0].summary.fields.get("tls_ciphers_sha")?.get("fp-uncovered-h23")).toBe(2);
    expect(residualParts[0].summary.fields.get("tls_ciphers_sha")?.get("fp-bundled-dup")).toBeUndefined();
  });

  it("deduplicates concurrent fetchManifestWithSummaries calls across simultaneous securityFromRollup waves", async () => {
    const fetchManifestSpy = vi.spyOn(manifestModule, "fetchManifestWithSummaries");
    try {
      let releaseManifest!: () => void;
      const manifestGate = new Promise<void>((resolve) => { releaseManifest = resolve; });
      const base = fixtureSource([fixturePage(SV_RAW)], SV.buffers, { json: [], files: [] }, [fixturePage(SV_LISTS[0][1])]);
      const origFetchJson = base.fetchJson;
      let jsonCalls = 0;
      base.fetchJson = async (url, signal) => {
        jsonCalls += 1;
        await manifestGate;
        signal?.throwIfAborted();
        return origFetchJson(url, signal);
      };

      const ac1 = new AbortController();
      const ac2 = new AbortController();
      const wave1 = securityFromRollup(
        PATH,
        body({ sections: ["wellknown_bots", "bot_efficiency", "top_ips_header"] }),
        base,
        ac1.signal,
      );
      const wave2 = securityFromRollup(
        PATH,
        body({ sections: ["tls_fingerprints", "ipv6_adoption"] }),
        base,
        ac2.signal,
      );

      await vi.waitFor(() => expect(jsonCalls).toBe(1));
      // Aborting wave1 while wave2 is still waiting must not abort the shared manifest fetch.
      ac1.abort();
      await expect(wave1).rejects.toThrow();
      releaseManifest();
      const res2 = await wave2;
      expect(res2).not.toBeNull();
      expect(fetchManifestSpy).toHaveBeenCalledTimes(1);
      expect(jsonCalls).toBe(1);
    } finally {
      fetchManifestSpy.mockRestore();
    }
  });

  it("deduplicates residual and summary reads across concurrent securityFromRollup waves with distinct section specs and narrows residual columns", async () => {
    expect(securityResidualColumns(securitySummarySpec(["tls_fingerprints"]))).not.toContain("referer");
    expect(securityResidualColumns(securitySummarySpec(["top_ips_header"]))).not.toContain("tls_ciphers_sha");
    expect(securityResidualColumns(securitySummarySpec(["top_ips_header"]))).not.toContain("referer");

    const rawOnlyFile = SV_RAW[0];
    const summaryFile = SV_LISTS[0][1][1];
    const residualKey = rawOnlyFile.key;
    const base = fixtureSource(
      [fixturePage(SV_RAW)],
      SV.buffers,
      { json: [], files: [] },
      [fixturePage(SV_LISTS[0][1].slice(1))],
    );
    let residualReads = 0;
    let summaryReads = 0;
    const origFetchFile = base.fetchFile.bind(base);
    const origFetchRange = base.fetchRange?.bind(base);
    base.fetchFile = async (key, signal, opts) => {
      if (key === residualKey) residualReads += 1;
      if (key === summaryFile.key) summaryReads += 1;
      return origFetchFile(key, signal, opts);
    };
    if (origFetchRange) {
      base.fetchRange = async (file, start, end, signal, priority) => {
        if (file.key === residualKey) residualReads += 1;
        if (file.key === summaryFile.key) summaryReads += 1;
        return origFetchRange(file, start, end, signal, priority);
      };
    }

    const [botsRes, summaryRes] = await Promise.all([
      securityFromRollup(
        PATH,
        body({ sections: ["wellknown_bots", "bot_efficiency", "top_ips_header"] }),
        base,
      ),
      securityFromRollup(
        PATH,
        body({ sections: ["tls_fingerprints", "ipv6_adoption"] }),
        base,
      ),
    ]);
    expect(botsRes).not.toBeNull();
    expect(summaryRes).not.toBeNull();
    expect(residualReads).toBe(1);
    expect(summaryReads).toBeLessThanOrEqual(2);
  });

  it("keeps shared fetchWholeSummaryBytes alive when one concurrent caller aborts and keys cache by etag", async () => {
    const summaryFile = SV_LISTS[0][1][1];
    const base = fixtureSource(
      [fixturePage(SV_RAW)],
      SV.buffers,
      { json: [], files: [] },
      [fixturePage([summaryFile])],
    );
    let releaseSummary!: () => void;
    const summaryGate = new Promise<void>((resolve) => {
      releaseSummary = resolve;
    });
    const origFetchFile = base.fetchFile.bind(base);
    let summaryFetches = 0;
    base.fetchFile = async (key, signal, opts) => {
      if (key === summaryFile.key) {
        summaryFetches += 1;
        await summaryGate;
        signal?.throwIfAborted();
      }
      return origFetchFile(key, signal, opts);
    };

    const fromMs = Date.parse(summaryFile.start);
    const toMs = Date.parse(summaryFile.end);
    const ac1 = new AbortController();
    const ac2 = new AbortController();
    const r1 = querySecurityRollup(base, {
      fromMs,
      toMs,
      signal: ac1.signal,
    });
    const r2 = querySecurityRollup(base, {
      fromMs,
      toMs,
      signal: ac2.signal,
    });

    await vi.waitFor(() => expect(summaryFetches).toBe(1));
    ac1.abort();
    await expect(r1).rejects.toThrow();
    releaseSummary();
    const res2 = await r2;
    expect(res2).not.toBeNull();
    expect(summaryFetches).toBe(1);

    // Updating etag must not collide with cached rawSummaryFiles bytes.
    const nextFile: ManifestFile = { ...summaryFile, etag: "v2-etag" };
    const nextSrc = fixtureSource(
      [fixturePage(SV_RAW)],
      { ...SV.buffers, [summaryFile.key]: SV.buffers[SV_LISTS[0][1][0].key] },
      { json: [], files: [] },
      [fixturePage([nextFile])],
    );
    nextSrc.cacheScope = base.cacheScope;
    const origNextFetch = nextSrc.fetchFile.bind(nextSrc);
    let etagFetches = 0;
    nextSrc.fetchFile = async (key, signal, opts) => {
      if (key === summaryFile.key) etagFetches += 1;
      return origNextFetch(key, signal, opts);
    };
    const r3 = await querySecurityRollup(nextSrc, {
      fromMs,
      toMs,
    });
    expect(r3).not.toBeNull();
    expect(etagFetches).toBe(1);
  });

  it("checks hasFile and passes canonical wholeFileIdentity and expectedEtag on whole summary reads", async () => {
    const cases: Array<{ label: string; cacheScope?: string; etag?: string; cached: boolean }> = [
      { label: "cache miss with strong etag and scope", cacheScope: "sec-scope:svc-1", etag: '"etag-1"', cached: false },
      { label: "cache hit with strong etag and scope", cacheScope: "sec-scope:svc-1", etag: '"etag-2"', cached: true },
      { label: "missing etag and cacheScope", cacheScope: undefined, etag: undefined, cached: false },
    ];
    for (const tc of cases) {
      clearSecurityRollupCache();
      const summaryFile: ManifestFile = {
        ...SV_LISTS[0][1][0],
        ...(tc.etag !== undefined ? { etag: tc.etag } : { etag: undefined }),
      };
      const expectedIdentity = wholeFileIdentity(tc.cacheScope, summaryFile);
      const base = fixtureSource(
        [fixturePage(SV_RAW)],
        SV.buffers,
        { json: [], files: [] },
        [fixturePage([summaryFile])],
      );
      base.cacheScope = tc.cacheScope;
      const calls: string[] = [];
      const hasFileSpy = vi.fn(async (key: string, mode?: { identity?: string; expectedEtag?: string }) => {
        calls.push(`hasFile:${key}`);
        expect(mode).toEqual({ identity: expectedIdentity, expectedEtag: tc.etag });
        return tc.cached;
      });
      const origFetchFile = base.fetchFile.bind(base);
      const fetchFileSpy = vi.fn(async (
        key: string,
        signal?: AbortSignal,
        mode?: Parameters<typeof origFetchFile>[2],
      ) => {
        calls.push(`fetchFile:${key}`);
        if (key === summaryFile.key) {
          expect(mode).toEqual({ priority: "high", identity: expectedIdentity, expectedEtag: tc.etag });
        }
        return origFetchFile(key, signal, mode);
      });
      base.hasFile = hasFileSpy;
      base.fetchFile = fetchFileSpy;

      const res = await querySecurityRollup(base, {
        fromMs: Date.parse(summaryFile.start),
        toMs: Date.parse(summaryFile.end),
      });
      expect(res, tc.label).not.toBeNull();
      expect(hasFileSpy, tc.label).toHaveBeenCalledTimes(1);
      expect(fetchFileSpy, tc.label).toHaveBeenCalledTimes(1);
      expect(calls, tc.label).toEqual([`hasFile:${summaryFile.key}`, `fetchFile:${summaryFile.key}`]);
    }
  });

  it("reads raw only for the truncated hour when fingerprint_coverage drops empty tls_ciphers_sha", async () => {
    const h10 = Date.UTC(2026, 11, 22, 10, 0, 0);
    const h11 = h10 + HOUR;
    const h12 = h11 + HOUR;
    const row = (ts: number, tls: string, ip: string): Row => ({
      ts,
      ip,
      tls,
      cipher: "TLS_AES_128_GCM_SHA256",
      hdr: 256,
      conn: 1,
      v6: false,
      ptype: "public",
      waf: null,
    });
    const h10Rows: Row[] = [
      row(h10 + 60_000, "fp-a", "10.0.0.1"),
      row(h10 + 120_000, "", "10.0.0.2"),
    ];
    const h11Rows: Row[] = [
      row(h11 + 60_000, "fp-hot", "10.0.1.1"),
      row(h11 + 120_000, "fp-hot", "10.0.1.2"),
      row(h11 + 180_000, "fp-hot", "10.0.1.3"),
      row(h11 + 240_000, "fp-rare", "10.0.1.4"),
      row(h11 + 300_000, "", "10.0.1.5"),
    ];
    // Bridge file spans 10:55–11:05: only the 11:05 row belongs to the truncated 11Z hour.
    const bridgeRows: Row[] = [
      row(h10 + 55 * 60_000, "fp-bridge-h10", "10.0.2.1"),
      row(h11 + 5 * 60_000, "fp-bridge-h11", "10.0.2.2"),
    ];
    const h10RawKey = "processed/request/year=2026/month=12/day=22/hour=10/part-0.parquet";
    const h11RawKey = "processed/request/year=2026/month=12/day=22/hour=11/part-0.parquet";
    const bridgeRawKey = "processed/request/year=2026/month=12/day=22/hour=10/bridge-1055-1105.parquet";
    const h10SumKey = "processed/summary_bundle/request/year=2026/month=12/day=22/hour_bundle=10-c4-n1-h0000000000000001.parquet";
    const h11SumKey = "processed/summary_bundle/request/year=2026/month=12/day=22/hour_bundle=11-c4-n1-h0000000000000002.parquet";

    const h10RawBuf = rawParquet(h10Rows);
    const h11RawBuf = rawParquet(h11Rows);
    const bridgeRawBuf = rawParquet(bridgeRows);
    const h10SumBuf = summaryParquet([...h10Rows, bridgeRows[0]]);
    // topK: 1 keeps only "fp-hot" (count 3) and drops "" and the rare ciphers, marking tls_ciphers_sha truncated.
    const h11SumBuf = summaryParquet([...h11Rows, bridgeRows[1]], { topK: 1 });

    const rawFiles: ManifestFile[] = [
      { key: h10RawKey, start: new Date(h10).toISOString(), end: new Date(h11).toISOString(), size: h10RawBuf.byteLength, rows: h10Rows.length },
      { key: h11RawKey, start: new Date(h11).toISOString(), end: new Date(h12).toISOString(), size: h11RawBuf.byteLength, rows: h11Rows.length },
      { key: bridgeRawKey, start: new Date(h10 + 55 * 60_000).toISOString(), end: new Date(h11 + 6 * 60_000).toISOString(), size: bridgeRawBuf.byteLength, rows: bridgeRows.length },
    ];
    const sumFiles: ManifestFile[] = [
      { key: h10SumKey, start: new Date(h10).toISOString(), end: new Date(h11).toISOString(), size: h10SumBuf.byteLength, rows: h10Rows.length + 1, kind: "hour", sources: 4 },
      { key: h11SumKey, start: new Date(h11).toISOString(), end: new Date(h12).toISOString(), size: h11SumBuf.byteLength, rows: h11Rows.length + 1, kind: "hour", sources: 4 },
    ];
    const buffers: Record<string, ArrayBuffer> = {
      [h10RawKey]: h10RawBuf,
      [h11RawKey]: h11RawBuf,
      [bridgeRawKey]: bridgeRawBuf,
      [h10SumKey]: h10SumBuf,
      [h11SumKey]: h11SumBuf,
    };
    const s = fixtureSource([fixturePage(rawFiles)], buffers, { json: [], files: [] }, [fixturePage(sumFiles)]);
    const got = await securityFromRollup(
      PATH,
      { start_time: new Date(h10).toISOString(), end_time: new Date(h12).toISOString(), sections: ["fingerprint_coverage", "tls_fingerprints"] },
      s,
    );
    expect(got).not.toBeNull();
    // 9 total rows: h10 has 2 populated (fp-a, fp-bridge-h10) + 1 empty; h11 has 5 populated (3 fp-hot, fp-rare, fp-bridge-h11) + 1 empty.
    expect((got as SecurityAggregatesResponse).fingerprint_coverage).toEqual({ tls_ciphers_sha: 7 / 9 });
    expect(s.log.files).toContain(h11RawKey);
    expect(s.log.files).toContain(bridgeRawKey);
    expect(s.log.files).not.toContain(h10RawKey);
  });

  it("excludes hour_bundle files from the unbundled 512 KiB projection cliff", async () => {
    const prevLimits = { ...summaryProjectionLimits };
    Object.assign(summaryProjectionLimits, { wholeBelowBytes: 1024 * 1024, wholeAboveShare: 0.6 });
    try {
      const day0 = Date.UTC(2027, 0, 16, 0, 0, 0);
      const summaryFiles: ManifestFile[] = [];
      const buffers: Record<string, ArrayBuffer> = {};
      for (let h = 0; h < 9; h++) {
        const hStart = day0 + h * HOUR;
        const hh = String(h).padStart(2, "0");
        const key = `processed/summary_bundle/request/year=2027/month=01/day=16/hour_bundle=${hh}-c4-n1-h0000000000000001.parquet`;
        const buf = summaryParquet([{
          ts: hStart + 60_000, ip: `10.2.0.${h + 1}`, tls: `fp-h-${hh}`, cipher: "TLS_AES_128_GCM_SHA256",
          hdr: 256, conn: 1, v6: false, ptype: "public", waf: null,
        }]);
        buffers[key] = buf;
        summaryFiles.push({
          key,
          start: new Date(hStart).toISOString(),
          end: new Date(hStart + HOUR).toISOString(),
          size: 700 * 1024,
          rows: 1,
          kind: "hour",
          sources: 4,
        });
      }
      const base = fixtureSource([fixturePage([])], buffers, { json: [], files: [] }, [fixturePage(summaryFiles)]);
      const rangeCalls: string[] = [];
      const src = {
        ...base,
        cacheScope: "sec-hour-bundle-no-cliff",
        fetchRange: async (file: ManifestFile, start: number, end: number) => {
          rangeCalls.push(file.key);
          return buffers[file.key].slice(start, end);
        },
        readDerivedFile: async () => null,
        writeDerivedFile: async () => {},
      };
      const res = await querySecurityRollup(src, {
        fromMs: day0,
        toMs: day0 + 9 * HOUR,
        spec: { ...securitySummarySpec(["tls_fingerprints"]), wholeBelowBytes: undefined },
      });
      expect(res).not.toBeNull();
      expect(rangeCalls).toEqual([]);
      expect(base.log.files).toHaveLength(9);
    } finally {
      Object.assign(summaryProjectionLimits, prevLimits);
    }
  });

  it("merges conn_reuse bins from new summaries with legacy all_fields/conn_requests", async () => {
    const legacy = await decodeSecuritySummary(summaryParquet([
      { ts: Date.UTC(2027, 0, 16, 0, 1, 0), ip: "10.0.0.1", tls: "fp", cipher: "c", hdr: 128, conn: 1, v6: false, ptype: "", waf: null },
      { ts: Date.UTC(2027, 0, 16, 0, 2, 0), ip: "10.0.0.2", tls: "fp", cipher: "c", hdr: 128, conn: 25, v6: false, ptype: "", waf: null },
    ]));
    const binned = await decodeSecuritySummary(summaryParquet([
      { ts: Date.UTC(2027, 0, 16, 1, 1, 0), ip: "10.0.0.3", tls: "fp", cipher: "c", hdr: 128, conn: null, v6: false, ptype: "", waf: null },
    ]));
    expect(legacy).not.toBeNull();
    expect(binned).not.toBeNull();
    binned!.groups.add("bins/conn_reuse");
    binned!.bins.set("conn_reuse", new Map([
      ["1 (New)", new Map([[Date.UTC(2027, 0, 16, 1, 0, 0), 3]])],
      [">100", new Map([[Date.UTC(2027, 0, 16, 1, 0, 0), 2]])],
    ]));
    const out = await securityAggregatesFromRollup(
      {
        files: [
          { key: "legacy.parquet", summary: legacy! },
          { key: "binned.parquet", summary: binned! },
        ],
        dataFromMs: Date.UTC(2027, 0, 16, 0, 0, 0),
        dataThroughMs: Date.UTC(2027, 0, 16, 2, 0, 0),
      },
      { sections: ["conn_reuse_dist"] },
    );
    expect(out?.conn_reuse_dist).toEqual([
      { bucket: "1 (New)", count: 4 },
      { bucket: "21-100", count: 1 },
      { bucket: ">100", count: 2 },
    ]);
    expect(out?.rollup.lower_bound).toEqual([]);
  });
});

describe("security +status:<val> PIVOT_FIELDS slices", () => {
  type PivotRow = {
    ts: number;
    status: number | null;
    tls: string | null;
    ptype: string | null;
    ua: string | null;
    v6: boolean | null;
    ip: string;
  };

  const SLICE_SECTIONS: SecuritySectionName[] = [
    "fingerprint_coverage",
    "proxy_dist",
    "top_bots",
    "ipv6_adoption",
  ];
  const STATUS_200_FILTER = { status: { mode: "include" as const, values: ["200"] } };
  const RAW_ONLY_SECTIONS: SecuritySectionName[] = [
    "verified_bots_ts",
    "proxies",
  ];
  const FILTERED_SEC_ALL_SECTIONS: SecuritySectionName[] = [
    "ngwaf_verified_bots",
    "ngwaf_verified_bots_ts",
    "tls_fingerprints",
    "tls_ciphers",
    "fingerprint_coverage",
    "req_size_dist",
    "conn_reuse_dist",
    "top_ips_header",
    "wellknown_bots",
    "bot_efficiency",
    "proxy_dist",
    "top_bots",
    "ipv6_adoption",
  ];

  const writePivotRaw = (rows: PivotRow[]): ArrayBuffer =>
    parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: rows.map((r) => new Date(r.ts)) },
        { name: "ts_ms", type: "INT64", data: rows.map((r) => BigInt(r.ts)) },
        { name: "status", type: "INT64", data: rows.map((r) => (r.status === null ? null : BigInt(r.status))) },
        { name: "tls_ciphers_sha", type: "STRING", data: rows.map((r) => r.tls) },
        { name: "p_type", type: "STRING", data: rows.map((r) => r.ptype) },
        { name: "ua", type: "STRING", data: rows.map((r) => r.ua) },
        { name: "is_ipv6", type: "BOOLEAN", data: rows.map((r) => r.v6) },
        { name: "ip", type: "STRING", data: rows.map((r) => r.ip) },
      ],
    });

  const writePivotSummary = (
    rows: PivotRow[],
    bucketMsVal: number,
    opts: {
      includeSlices?: boolean;
      pivotTruncated?: boolean;
      fieldTruncated?: Partial<Record<string, boolean>>;
      dropEmptyTls?: boolean;
      customProxyType?: boolean;
      skipSliceTs?: boolean;
      extraMinuteMs?: number;
    } = {},
  ): ArrayBuffer => {
    const {
      includeSlices = true,
      pivotTruncated = false,
      fieldTruncated = {},
      dropEmptyTls = false,
      customProxyType = false,
      skipSliceTs = false,
      extraMinuteMs,
    } = opts;
    type OutRow = {
      bundle: string;
      bucket: number;
      pivot: string | null;
      pivot_value: string | null;
      field: string | null;
      value: string | null;
      truncated: boolean | null;
      count: number | null;
      requests: number | null;
    };
    const out: OutRow[] = [
      { bundle: "overview", bucket: bucketMsVal, pivot: null, pivot_value: null, field: null, value: null, truncated: null, count: null, requests: rows.length },
    ];
    if (customProxyType) {
      out.push({ bundle: "field_totals", bucket: bucketMsVal, pivot: null, pivot_value: null, field: "proxy_type", value: null, truncated: false, count: rows.length, requests: null });
    }
    if (includeSlices) {
      const byStatus = new Map<string, PivotRow[]>();
      for (const r of rows) {
        if (r.status === null) continue;
        const key = String(r.status);
        const list = byStatus.get(key) ?? [];
        list.push(r);
        byStatus.set(key, list);
      }
      const totalNonNull = [...byStatus.values()].reduce((s, list) => s + list.length, 0);
      out.push({ bundle: "pivot_totals", bucket: bucketMsVal, pivot: "status", pivot_value: null, field: null, value: null, truncated: pivotTruncated, count: totalNonNull, requests: null });
      const extractors: [string, (r: PivotRow) => string | null][] = [
        ["tls_ciphers_sha", (r) => r.tls],
        ["p_type", (r) => r.ptype],
        ["ua", (r) => r.ua],
        ["is_ipv6", (r) => (r.v6 === null ? null : String(r.v6))],
      ];
      for (const [statusVal, list] of byStatus) {
        out.push({ bundle: "slice_overview", bucket: bucketMsVal, pivot: "status", pivot_value: statusVal, field: null, value: null, truncated: null, count: null, requests: list.length });
        if (!skipSliceTs) {
          const mins = new Map<number, number>();
          for (const r of list) {
            const m = Math.floor(r.ts / 60_000) * 60_000;
            mins.set(m, (mins.get(m) ?? 0) + 1);
          }
          if (extraMinuteMs !== undefined) mins.set(extraMinuteMs, 1);
          for (const [m, reqs] of mins) {
            out.push({ bundle: "slice_ts", bucket: m, pivot: "status", pivot_value: statusVal, field: null, value: null, truncated: null, count: null, requests: reqs });
          }
        }
        for (const [field, get] of extractors) {
          const counts = new Map<string, number>();
          for (const r of list) {
            const v = get(r);
            if (v === null) continue;
            counts.set(v, (counts.get(v) ?? 0) + 1);
          }
          const total = [...counts.values()].reduce((s, n) => s + n, 0);
          if (total === 0) continue;
          const trunc = fieldTruncated[field] === true;
          out.push({ bundle: "slice_totals", bucket: bucketMsVal, pivot: "status", pivot_value: statusVal, field, value: null, truncated: trunc, count: total, requests: null });
          for (const [val, cnt] of counts) {
            if (dropEmptyTls && field === "tls_ciphers_sha" && val === "") continue;
            out.push({ bundle: "slice_fields", bucket: bucketMsVal, pivot: "status", pivot_value: statusVal, field, value: val, truncated: null, count: cnt, requests: null });
          }
        }
      }
    }
    return parquetWriteBuffer({
      kvMetadata: [{ key: "flp_summary", value: "3" }],
      columnData: [
        { name: "bundle", type: "STRING", data: out.map((r) => r.bundle) },
        { name: "bucket", type: "TIMESTAMP", data: out.map((r) => new Date(r.bucket)) },
        { name: "pivot", type: "STRING", data: out.map((r) => r.pivot) },
        { name: "pivot_value", type: "STRING", data: out.map((r) => r.pivot_value) },
        { name: "field", type: "STRING", data: out.map((r) => r.field) },
        { name: "value", type: "STRING", data: out.map((r) => r.value) },
        { name: "truncated", type: "BOOLEAN", data: out.map((r) => r.truncated) },
        { name: "count", type: "INT64", data: out.map((r) => (r.count === null ? null : BigInt(r.count))) },
        { name: "requests", type: "INT64", data: out.map((r) => (r.requests === null ? null : BigInt(r.requests))) },
      ],
    });
  };

  it("checks securityRollupEligible strictly for +status:<val> slice sections", () => {
    for (const path of ["/api/security/aggregates", "/api/security/bundle"]) {
      expect(securityRollupEligible(path, body({ filters: STATUS_200_FILTER, sections: SLICE_SECTIONS }))).toBe(true);
      expect(securityRollupEligible(path, body({ filters: STATUS_200_FILTER, sections: FILTERED_SEC_ALL_SECTIONS }))).toBe(true);
      expect(securityRollupEligible(path, body({ filters: STATUS_200_FILTER, sections: ["proxy_dist"] }))).toBe(true);
      for (const rawSection of RAW_ONLY_SECTIONS) {
        expect(securityRollupEligible(path, body({ filters: STATUS_200_FILTER, sections: [rawSection] })), rawSection).toBe(false);
        expect(securityRollupEligible(path, body({ filters: STATUS_200_FILTER, sections: ["proxy_dist", rawSection] })), rawSection).toBe(false);
      }
      expect(securityRollupEligible(path, body({ filters: { status: { mode: "exclude", values: ["200"] } }, sections: SLICE_SECTIONS }))).toBe(false);
      expect(securityRollupEligible(path, body({ filters: { status: { mode: "include", values: ["200", "201"] } }, sections: SLICE_SECTIONS }))).toBe(false);
      expect(securityRollupEligible(path, body({ filters: { status: { mode: "include", values: ["2*"] } }, sections: SLICE_SECTIONS }))).toBe(false);
      expect(securityRollupEligible(path, body({ filters: { status: { mode: "include", values: ["0200"] } }, sections: SLICE_SECTIONS }))).toBe(false);
      expect(securityRollupEligible(path, body({ filters: { ...STATUS_200_FILTER, pop: { mode: "include", values: ["IAD"] } }, sections: SLICE_SECTIONS }))).toBe(false);
      expect(securityRollupEligible(path, body({ filters: STATUS_200_FILTER, custom_filters: { response_1: { mode: "include", values: ["vip"] } }, sections: SLICE_SECTIONS }))).toBe(false);
    }
    expect(securityRollupEligible("/api/security/threat-intel", { start_time: START, end_time: END, filters: STATUS_200_FILTER })).toBe(false);
  });

  it("matches raw DuckDB for +status:200 across all 4 slice sections including a window with zero 200 rows", async () => {
    const h0 = Date.UTC(2027, 0, 17, 0, 0, 0);
    const h1 = h0 + HOUR;
    const h2 = h0 + 2 * HOUR;
    const start = new Date(h0).toISOString();
    const end = new Date(h2).toISOString();

    const h0Rows: PivotRow[] = [
      { ts: h0 + 60_000, status: 200, tls: "fp-1", ptype: "vpn", ua: "Googlebot/2.1", v6: true, ip: "10.0.0.1" },
      { ts: h0 + 120_000, status: 200, tls: "", ptype: "tor", ua: "Googlebot/2.1", v6: false, ip: "10.0.0.2" },
      { ts: h0 + 180_000, status: 200, tls: null, ptype: "", ua: "Mozilla/5.0", v6: null, ip: "10.0.0.3" },
      { ts: h0 + 240_000, status: 200, tls: "fp-2", ptype: null, ua: "bingbot/2.0", v6: true, ip: "10.0.0.4" },
      { ts: h0 + 300_000, status: 404, tls: "fp-404", ptype: "hosting", ua: "BadBot/1.0", v6: false, ip: "10.0.0.5" },
      { ts: h0 + 360_000, status: null, tls: "fp-null", ptype: "public", ua: "NullBot/1.0", v6: false, ip: "10.0.0.6" },
    ];
    const h1Rows: PivotRow[] = [
      { ts: h1 + 60_000, status: 200, tls: "fp-3", ptype: "vpn", ua: "bingbot/2.0", v6: false, ip: "10.0.0.7" },
      { ts: h1 + 120_000, status: 200, tls: "fp-4", ptype: "hosting", ua: "", v6: false, ip: "10.0.0.8" },
      { ts: h1 + 180_000, status: 500, tls: "fp-500", ptype: "tor", ua: "ErrBot/1.0", v6: true, ip: "10.0.0.9" },
    ];
    const h2OnlyOtherStatus: PivotRow[] = [
      { ts: h1 + 600_000, status: 404, tls: "fp-other", ptype: "public", ua: "OtherBot/1.0", v6: true, ip: "10.0.0.10" },
    ];

    const raw0Key = "raw/year=2027/month=01/day=17/hour=00/r0.parquet";
    const raw1Key = "raw/year=2027/month=01/day=17/hour=01/r1.parquet";
    const raw2Key = "raw/year=2027/month=01/day=17/hour=01/r2.parquet";
    const sum0Key = "processed/summary_bundle/request/year=2027/month=01/day=17/hour_bundle=00-c1-n6-h1.parquet";
    const sum1Key = "processed/summary_bundle/request/year=2027/month=01/day=17/hour_bundle=01-c2-n4-h2.parquet";

    const buffers: Record<string, ArrayBuffer> = {
      [raw0Key]: writePivotRaw(h0Rows),
      [raw1Key]: writePivotRaw(h1Rows),
      [raw2Key]: writePivotRaw(h2OnlyOtherStatus),
      [sum0Key]: writePivotSummary(h0Rows, h0),
      [sum1Key]: writePivotSummary([...h1Rows, ...h2OnlyOtherStatus], h1),
    };
    const rawFiles: ManifestFile[] = [
      { key: raw0Key, start: new Date(h0).toISOString(), end: new Date(h1).toISOString(), size: buffers[raw0Key].byteLength, rows: h0Rows.length },
      { key: raw1Key, start: new Date(h1).toISOString(), end: new Date(h2).toISOString(), size: buffers[raw1Key].byteLength, rows: h1Rows.length },
      { key: raw2Key, start: new Date(h1).toISOString(), end: new Date(h2).toISOString(), size: buffers[raw2Key].byteLength, rows: h2OnlyOtherStatus.length },
    ];
    const sumFiles: ManifestFile[] = [
      { key: sum0Key, start: new Date(h0).toISOString(), end: new Date(h1).toISOString(), size: buffers[sum0Key].byteLength, rows: h0Rows.length, kind: "hour", sources: 1 },
      { key: sum1Key, start: new Date(h1).toISOString(), end: new Date(h2).toISOString(), size: buffers[sum1Key].byteLength, rows: h1Rows.length + h2OnlyOtherStatus.length, kind: "hour", sources: 2 },
    ];

    const want = await withRaw(buffers, rawFiles, (read) =>
      executeSecurityAggregates({ start_time: start, end_time: end, filters: STATUS_200_FILTER, sections: SLICE_SECTIONS }, read),
    );
    const src = fixtureSource([fixturePage(rawFiles)], buffers, { json: [], files: [] }, [fixturePage(sumFiles)]);
    const got = (await securityFromRollup(
      PATH,
      { start_time: start, end_time: end, filters: STATUS_200_FILTER, sections: SLICE_SECTIONS },
      src,
    )) as (SecurityAggregatesResponse & { rollup: { lower_bound: string[] } }) | null;
    expect(got).not.toBeNull();
    expect(got!.fingerprint_coverage).toEqual(want.fingerprint_coverage);
    expect(got!.proxy_dist).toEqual(want.proxy_dist);
    expect(got!.bots).toEqual(want.bots);
    expect(got!.ngwaf_bots).toEqual(want.ngwaf_bots);
    expect(got!.ipv6_adoption).toEqual(want.ipv6_adoption);
    expect(got!.rollup.lower_bound).toEqual([]);
    expect(src.log.files).toEqual([sum0Key, sum1Key]);

    const zero200Summary = await decodeSecuritySummary(writePivotSummary(h2OnlyOtherStatus, h1));
    const zero200Out = await securityAggregatesFromRollup(
      { files: [{ key: sum1Key, summary: zero200Summary! }], dataFromMs: h1, dataThroughMs: h2 },
      { start_time: new Date(h1).toISOString(), end_time: end, filters: STATUS_200_FILTER, sections: SLICE_SECTIONS },
    );
    expect(zero200Out).not.toBeNull();
    expect(zero200Out!.fingerprint_coverage).toEqual({ tls_ciphers_sha: 0 });
    expect(zero200Out!.proxy_dist).toEqual([]);
    expect(zero200Out!.bots).toEqual([]);
    expect(zero200Out!.ngwaf_bots).toEqual([]);
    expect(zero200Out!.ipv6_adoption).toEqual([]);
  }, 60_000);

  it("falls back to null for raw-only sections, missing/truncated slices, custom fields, and bad ipv6 steps", async () => {
    const h0 = Date.UTC(2027, 0, 18, 0, 0, 0);
    const h1 = h0 + HOUR;
    const rows: PivotRow[] = [
      { ts: h0 + 60_000, status: 200, tls: "fp-1", ptype: "vpn", ua: "Googlebot/2.1", v6: true, ip: "10.0.0.1" },
      { ts: h0 + 120_000, status: 200, tls: "", ptype: "tor", ua: "Mozilla/5.0", v6: false, ip: "10.0.0.2" },
    ];
    const mk = async (opts: Parameters<typeof writePivotSummary>[2]): Promise<SecurityRollup> => ({
      files: [{ key: "processed/summary_bundle/request/hour_bundle=00.parquet", summary: (await decodeSecuritySummary(writePivotSummary(rows, h0, opts)))! }],
      dataFromMs: h0,
      dataThroughMs: h1,
    });
    const baseReq = { start_time: new Date(h0).toISOString(), end_time: new Date(h1).toISOString(), filters: STATUS_200_FILTER };

    const full = await mk({});
    for (const rawSection of RAW_ONLY_SECTIONS) {
      expect(await securityAggregatesFromRollup(full, { ...baseReq, sections: [rawSection] }), rawSection).toBeNull();
    }
    expect(await securityAggregatesFromRollup(await mk({ includeSlices: false }), { ...baseReq, sections: SLICE_SECTIONS })).toBeNull();
    expect(await securityAggregatesFromRollup(await mk({ pivotTruncated: true }), { ...baseReq, sections: SLICE_SECTIONS })).toBeNull();
    expect(await securityAggregatesFromRollup(await mk({ customProxyType: true }), { ...baseReq, sections: ["proxy_dist"] })).toBeNull();
    expect(await securityAggregatesFromRollup(await mk({ fieldTruncated: { is_ipv6: true } }), { ...baseReq, sections: ["ipv6_adoption"] })).toBeNull();
    expect(await securityAggregatesFromRollup(await mk({ skipSliceTs: true }), { ...baseReq, sections: ["ipv6_adoption"] })).toBeNull();
    expect(await securityAggregatesFromRollup(await mk({ extraMinuteMs: h1 + 60_000 }), { ...baseReq, sections: ["ipv6_adoption"] })).toBeNull();

    const rawTlsFallback = vi.fn(async () => 1);
    expect(
      await securityAggregatesFromRollup(
        await mk({ fieldTruncated: { tls_ciphers_sha: true }, dropEmptyTls: true }),
        { ...baseReq, sections: ["fingerprint_coverage"] },
      ),
    ).toBeNull();
    const recoveredTls = await securityAggregatesFromRollup(
      await mk({ fieldTruncated: { tls_ciphers_sha: true }, dropEmptyTls: true }),
      { ...baseReq, sections: ["fingerprint_coverage"] },
      rawTlsFallback,
    );
    expect(recoveredTls?.fingerprint_coverage).toEqual({ tls_ciphers_sha: 0.5 });
    expect(rawTlsFallback).toHaveBeenCalledTimes(1);
    expect(rawTlsFallback).toHaveBeenCalledWith(expect.any(Array), "200");

    const tlsWithEmpty = await securityAggregatesFromRollup(
      await mk({ fieldTruncated: { tls_ciphers_sha: true }, dropEmptyTls: false }),
      { ...baseReq, sections: ["fingerprint_coverage"] },
    );
    expect(tlsWithEmpty?.fingerprint_coverage).toEqual({ tls_ciphers_sha: 0.5 });

    const cutDist = await securityAggregatesFromRollup(
      await mk({ fieldTruncated: { p_type: true, ua: true } }),
      { ...baseReq, sections: ["proxy_dist", "top_bots"] },
    );
    expect(cutDist?.rollup.lower_bound).toEqual(["proxy_dist", "top_bots"]);
  });

  it("uses daily steps for ipv6_adoption when a day bundle answers +status:200", async () => {
    const d0 = Date.UTC(2027, 0, 19, 0, 0, 0);
    const d1 = d0 + 24 * HOUR;
    const rows: PivotRow[] = [
      { ts: d0 + 60_000, status: 200, tls: "fp-1", ptype: "vpn", ua: "Googlebot/2.1", v6: true, ip: "10.0.0.1" },
      { ts: d0 + 2 * HOUR + 60_000, status: 200, tls: "fp-2", ptype: "vpn", ua: "Googlebot/2.1", v6: false, ip: "10.0.0.2" },
    ];
    const dayKey = "processed/summary_bundle/request/year=2027/month=01/day=19/day_bundle=19-c24-n2-h1.parquet";
    const summary = (await decodeSecuritySummary(writePivotSummary(rows, d0)))!;
    const out = await securityAggregatesFromRollup(
      { files: [{ key: dayKey, summary }], dataFromMs: d0, dataThroughMs: d1 },
      { start_time: new Date(d0).toISOString(), end_time: new Date(d1).toISOString(), filters: STATUS_200_FILTER, sections: ["ipv6_adoption"] },
    );
    expect(out?.ipv6_adoption).toEqual([{ time: new Date(d0).toISOString(), pct: 50 }]);
  });
});

describe("security-rollup fallback diagnostics", () => {
  afterEach(() => {
    clearSecurityRollupCache();
    vi.restoreAllMocks();
  });

  it("logs exact deduplicated gate names for querySecurityRollup and securityFromRollup fallbacks", async () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    const t0 = Date.UTC(2027, 0, 20, 0, 0, 0);
    const t1 = t0 + HOUR;
    const t2 = t1 + HOUR;
    const sumKey = "processed/summary_bundle/request/year=2027/month=01/day=20/hour_bundle=00-c1-n1-h1.parquet";
    const sumBuf = summaryParquet(WINDOW_ROWS[0].slice(0, 1));
    const sumFile: ManifestFile = {
      key: sumKey,
      start: new Date(t0).toISOString(),
      end: new Date(t1).toISOString(),
      size: sumBuf.byteLength,
      rows: 1,
      kind: "hour",
      sources: 1,
    };
    const rawFile = (size: number): ManifestFile => ({
      key: "raw/hour01.parquet",
      start: new Date(t1).toISOString(),
      end: new Date(t2).toISOString(),
      size,
      rows: 1,
    });
    const src = fixtureSource([], { [sumKey]: sumBuf });

    expect(await querySecurityRollup(src, {
      fromMs: t0,
      toMs: t2,
      manifest: {
        raw: { files: [rawFile(1024)], complete: false },
        summaries: { files: [sumFile], complete: true },
      },
    })).toBeNull();
    expect(await querySecurityRollup(src, {
      fromMs: t0,
      toMs: t2,
      manifest: {
        raw: { files: [rawFile(1024)], complete: false },
        summaries: { files: [sumFile], complete: true },
      },
    })).toBeNull();

    expect(await querySecurityRollup(src, {
      fromMs: t0,
      toMs: t2,
      manifest: {
        raw: { files: [rawFile(256 * 1024 * 1024 + 1)], complete: true },
        summaries: { files: [sumFile], complete: true },
      },
    })).toBeNull();

    expect(await querySecurityRollup(src, {
      fromMs: t0,
      toMs: t2,
      manifest: {
        raw: { files: [], complete: true },
        summaries: { files: [], complete: true },
      },
    })).toBeNull();

    expect(await securityFromRollup(
      PATH,
      { start_time: new Date(t1).toISOString(), end_time: new Date(t0).toISOString(), sections: ["proxy_dist"] },
      src,
    )).toBeNull();

    const messages = warn.mock.calls.map(([msg]) => String(msg));
    expect(messages).toHaveLength(4);
    expect(messages[0]).toContain("manifest_incomplete");
    expect(messages[1]).toContain("residual_budget");
    expect(messages[2]).toContain("plan_null");
    expect(messages[3]).toContain("invalid_range");
  });

  it("logs exact gate names for securityAggregatesFromRollup fallbacks", async () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    const t0 = Date.UTC(2027, 0, 21, 0, 0, 0);
    const t1 = t0 + HOUR;
    const baseSummary = (await decodeSecuritySummary(
      summaryParquet([
        { ts: t0 + 60_000, ip: "10.0.0.1", tls: "fp-1", cipher: "c1", hdr: 100, conn: 1, v6: true, ptype: "vpn", waf: null },
      ]),
    ))!;
    const makeRollup = (summary = baseSummary): SecurityRollup => ({
      files: [{ key: "processed/summary_bundle/request/hour_bundle=00.parquet", summary }],
      dataFromMs: t0,
      dataThroughMs: t1,
    });
    const reqBase = { start_time: new Date(t0).toISOString(), end_time: new Date(t1).toISOString() };

    const tlsTruncated = {
      ...baseSummary,
      fields: new Map(baseSummary.fields),
      totals: new Map(baseSummary.totals),
    };
    tlsTruncated.fields.set("tls_ciphers_sha", new Map([["fp-1", 1]]));
    tlsTruncated.totals.set("tls_ciphers_sha", { count: 1, truncated: true });
    expect(await securityAggregatesFromRollup(makeRollup(tlsTruncated), { ...reqBase, sections: ["fingerprint_coverage"] })).toBeNull();

    const badConn = { ...baseSummary, fields: new Map(baseSummary.fields), groups: new Set(baseSummary.groups) };
    badConn.groups.delete("bins/conn_reuse");
    badConn.fields.set("conn_requests", new Map([["not-a-number", 1]]));
    expect(await securityAggregatesFromRollup(makeRollup(badConn), { ...reqBase, sections: ["conn_reuse_dist"] })).toBeNull();

    const badIpv6 = { ...baseSummary, totals: new Map(baseSummary.totals) };
    badIpv6.totals.set("is_ipv6", { count: 1, truncated: true });
    expect(await securityAggregatesFromRollup(makeRollup(badIpv6), { ...reqBase, sections: ["ipv6_adoption"] })).toBeNull();

    expect(await securityAggregatesFromRollup(makeRollup(), { ...reqBase, sections: ["verified_bots_ts"], bucket_seconds: 120 })).toBeNull();
    expect(await securityAggregatesFromRollup(makeRollup(), { ...reqBase, sections: ["bot_efficiency"] })).toBeNull();
    expect(await securityAggregatesFromRollup(makeRollup(), { ...reqBase, sections: ["proxies"] })).toBeNull();

    const customProxy = { ...baseSummary, totals: new Map(baseSummary.totals) };
    customProxy.totals.set("proxy_type", { count: 1, truncated: false });
    expect(await securityAggregatesFromRollup(makeRollup(customProxy), { ...reqBase, sections: ["proxy_dist"] })).toBeNull();

    const customClientIp = { ...baseSummary, totals: new Map(baseSummary.totals) };
    customClientIp.totals.set("client_ip", { count: 1, truncated: false });
    expect(await securityAggregatesFromRollup(makeRollup(customClientIp), { ...reqBase, sections: ["top_ips_header"] })).toBeNull();

    const missingRefStem = { ...baseSummary, groups: new Set([...baseSummary.groups, "bot_ua/ua"]), totals: new Map(baseSummary.totals) };
    missingRefStem.totals.delete("_ref_stem");
    expect(await securityAggregatesFromRollup(makeRollup(missingRefStem), { ...reqBase, sections: ["bot_efficiency"] })).toBeNull();

    const messages = warn.mock.calls.map(([msg]) => String(msg));
    expect(messages.some((m) => m.includes("(tls_populated)"))).toBe(true);
    expect(messages.some((m) => m.includes("(conn_reuse)"))).toBe(true);
    expect(messages.some((m) => m.includes("(ipv6)"))).toBe(true);
    expect(messages.some((m) => m.includes("(verified_bots)"))).toBe(true);
    expect(messages.some((m) => m.includes("(bot_ua)"))).toBe(true);
    expect(messages.some((m) => m.includes("(proxy_sample:missing_group)"))).toBe(true);
    expect(messages.some((m) => m.includes("(custom_field:proxy_type)"))).toBe(true);
    expect(messages.some((m) => m.includes("(custom_field:client_ip)"))).toBe(true);
    expect(messages.some((m) => m.includes("(ref_stem)"))).toBe(true);
  });

  it("recovers only missing ipCoverage breakdown entries while serving other sections from summaries", async () => {
    const t0 = Date.UTC(2027, 0, 21, 0, 0, 0);
    const t1 = t0 + HOUR;
    const t2 = t1 + HOUR;
    const goodSummary = (await decodeSecuritySummary(
      summaryParquet([
        { ts: t0 + 60_000, ip: "10.0.0.1", tls: "fp-a", cipher: "TLS_A", hdr: 100, conn: 1, v6: true, ptype: "vpn", waf: null },
      ]),
    ))!;
    const missingIpSummary = {
      ...(await decodeSecuritySummary(
        summaryParquet([
          { ts: t1 + 60_000, ip: "10.0.0.2", tls: "fp-a", cipher: "TLS_B", hdr: 200, conn: 2, v6: false, ptype: "vpn", waf: null },
          { ts: t1 + 120_000, ip: "10.0.0.3", tls: "fp-b", cipher: "TLS_B", hdr: 200, conn: 2, v6: false, ptype: "vpn", waf: null },
        ]),
      ))!,
    };
    missingIpSummary.ipCoverage = new Map(missingIpSummary.ipCoverage);
    missingIpSummary.ipCoverage.set("tls_ciphers_sha", false);

    const rollup: SecurityRollup = {
      files: [
        { key: "processed/summary_bundle/request/hour_bundle=00.parquet", summary: goodSummary },
        { key: "processed/summary_bundle/request/hour_bundle=01.parquet", summary: missingIpSummary },
      ],
      dataFromMs: t0,
      dataThroughMs: t2,
    };
    const req = {
      start_time: new Date(t0).toISOString(),
      end_time: new Date(t2).toISOString(),
      sections: ["tls_fingerprints", "req_size_dist", "proxy_dist"],
    };
    const recoveryCalls: Array<{ key: string; fields: readonly string[] }> = [];
    const { Hll } = await import("./dashboard/hll");
    const hllA = new Hll();
    hllA.add("10.0.0.2");
    const hllB = new Hll();
    hllB.add("10.0.0.3");
    const out = await securityAggregatesFromRollup(
      rollup,
      req,
      undefined,
      async (requests) => {
        for (const r of requests) recoveryCalls.push({ key: r.entry.key, fields: r.fields });
        return new Map([[
          0,
          {
            fields: new Map([["tls_ciphers_sha", new Map([["fp-a", 1], ["fp-b", 1]])]]),
            totals: new Map([["tls_ciphers_sha", { count: 2, truncated: false }]]),
            ipSketches: new Map([["tls_ciphers_sha", new Map([["fp-a", hllA], ["fp-b", hllB]])]]),
            ipCoverage: new Map([["tls_ciphers_sha", true]]),
          },
        ]]);
      },
    );
    expect(recoveryCalls).toEqual([
      { key: "processed/summary_bundle/request/hour_bundle=01.parquet", fields: ["tls_ciphers_sha"] },
    ]);
    expect(out).not.toBeNull();
    expect(out!.tls_fingerprints).toEqual([
      { fingerprint: "fp-a", request_count: 2, ip_count: 2 },
      { fingerprint: "fp-b", request_count: 1, ip_count: 1 },
    ]);
    expect(out!.proxy_dist).toEqual([{ type: "vpn", count: 3 }]);
    expect(out!.req_size_dist?.reduce((sum, b) => sum + b.count, 0)).toBe(3);
    // Cached summary must remain untouched.
    expect(missingIpSummary.ipCoverage.get("tls_ciphers_sha")).toBe(false);

    // When targeted recovery cannot resolve, fall back with exact gate+reason warning.
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    try {
      expect(await securityAggregatesFromRollup(rollup, req, undefined, async () => null)).toBeNull();
      expect(warn.mock.calls.some(([msg]) => String(msg).includes("(breakdown:tls_fingerprints: ip_coverage)"))).toBe(true);
    } finally {
      warn.mockRestore();
    }
  });
});

describe("security +status:<val> filtered_sec rollups", () => {
  afterEach(() => {
    clearSecurityRollupCache();
  });

  const STATUS_200 = { status: { mode: "include", values: ["200"] } };
  const WAF_PLUS_CIPHERS: SecuritySectionName[] = [
    "ngwaf_verified_bots",
    "ngwaf_verified_bots_ts",
    "wellknown_bots",
    "bot_efficiency",
    "tls_fingerprints",
    "tls_ciphers",
    "fingerprint_coverage",
    "req_size_dist",
    "top_ips_header",
    "ipv6_adoption",
    "proxy_dist",
    "conn_reuse_dist",
    "top_bots",
  ];

  type SecFullRow = {
    ts: number;
    status: number | null;
    ip: string | null;
    resp_bytes: number;
    hdr: number | null;
    conn: number | null;
    ua: string | null;
    referer: string | null;
    tls: string | null;
    cipher: string | null;
    ptype: string | null;
    v6: boolean | null;
  };

  const writeFullRaw = (rows: SecFullRow[]): ArrayBuffer =>
    parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: rows.map((r) => new Date(r.ts)) },
        { name: "ts_ms", type: "INT64", data: rows.map((r) => BigInt(r.ts)) },
        { name: "status", type: "INT64", data: rows.map((r) => (r.status === null ? null : BigInt(r.status))) },
        { name: "ip", type: "STRING", data: rows.map((r) => r.ip) },
        { name: "resp_bytes", type: "INT64", data: rows.map((r) => BigInt(r.resp_bytes)) },
        { name: "req_header_bytes", type: "INT64", data: rows.map((r) => (r.hdr === null ? null : BigInt(r.hdr))) },
        { name: "conn_requests", type: "INT64", data: rows.map((r) => (r.conn === null ? null : BigInt(r.conn))) },
        { name: "ua", type: "STRING", data: rows.map((r) => r.ua) },
        { name: "referer", type: "STRING", data: rows.map((r) => r.referer) },
        { name: "tls_ciphers_sha", type: "STRING", data: rows.map((r) => r.tls) },
        { name: "tls_cipher", type: "STRING", data: rows.map((r) => r.cipher) },
        { name: "p_type", type: "STRING", data: rows.map((r) => r.ptype) },
        { name: "is_ipv6", type: "BOOLEAN", data: rows.map((r) => r.v6) },
      ],
    });

  const writeFilteredSecSummary = (
    rows: SecFullRow[],
    bucketMsVal: number,
    options: { cutFields?: readonly string[]; omitFilteredSec?: boolean; customFields?: readonly string[] } = {},
  ): ArrayBuffer => {
    const { cutFields = [], omitFilteredSec = false, customFields = [] } = options;
    type Rec = {
      bundle: string;
      bucket: number;
      pivot: string | null;
      pivot_value: string | null;
      field: string | null;
      value: string | null;
      truncated: boolean | null;
      count: number | null;
      requests: number | null;
      resp_bytes_sum: number | null;
      total_bandwidth_bytes: number | null;
      value_max: number | null;
      ip_sketch: Uint8Array | null;
    };
    const base = (): Rec => ({
      bundle: "", bucket: bucketMsVal, pivot: null, pivot_value: null, field: null, value: null,
      truncated: null, count: null, requests: null, resp_bytes_sum: null, total_bandwidth_bytes: null,
      value_max: null, ip_sketch: null,
    });
    const out: Rec[] = [];
    const byStatus = new Map<string, SecFullRow[]>();
    for (const r of rows) {
      if (r.status === null) continue;
      const k = String(r.status);
      const list = byStatus.get(k) ?? [];
      list.push(r);
      byStatus.set(k, list);
    }
    const nonNullCount = [...byStatus.values()].reduce((s, list) => s + list.length, 0);
    out.push({ ...base(), bundle: "pivot_totals", pivot: "status", count: nonNullCount, truncated: false });
    for (const [st, list] of byStatus) {
      out.push({ ...base(), bundle: "slice_overview", pivot: "status", pivot_value: st, requests: list.length });
      const mins = new Map<number, number>();
      for (const r of list) {
        const m = Math.floor(r.ts / 60_000) * 60_000;
        mins.set(m, (mins.get(m) ?? 0) + 1);
      }
      for (const [m, n] of mins) {
        out.push({ ...base(), bundle: "slice_ts", bucket: m, pivot: "status", pivot_value: st, requests: n });
      }
      const getters: [string, (r: SecFullRow) => string | null][] = [
        ["tls_ciphers_sha", (r) => r.tls],
        ["tls_cipher", (r) => r.cipher],
        ["p_type", (r) => r.ptype],
        ["ua", (r) => r.ua],
        ["is_ipv6", (r) => (r.v6 === null ? null : String(r.v6))],
      ];
      for (const [field, get] of getters) {
        const counts = new Map<string, number>();
        for (const r of list) {
          const v = get(r);
          if (v !== null) counts.set(v, (counts.get(v) ?? 0) + 1);
        }
        const total = [...counts.values()].reduce((a, b) => a + b, 0);
        out.push({ ...base(), bundle: "slice_totals", pivot: "status", pivot_value: st, field, count: total, truncated: false });
        for (const [v, n] of counts) {
          out.push({ ...base(), bundle: "slice_fields", pivot: "status", pivot_value: st, field, value: v, count: n });
        }
      }
    }
    for (const cf of customFields) {
      out.push({ ...base(), bundle: "field_totals", field: cf, count: rows.length, truncated: false });
    }
    if (!omitFilteredSec) {
      const cutSet = new Set(cutFields);
      const emitTotal = (field: string, total: number) =>
        out.push({ ...base(), bundle: "dim_totals", field, value: "filtered_sec", requests: total, truncated: cutSet.has(field) });
      const ov = new Map<string, { reqs: number; bw: number }>();
      const hdrBins = new Map<string, number>();
      const crBins = new Map<string, number>();
      const headerIp = new Map<string, number>();
      const botUa = new Map<string, { bytes: number; reqs: number; withIp: number }>();
      const shaIp = new Map<string, Hll>();
      const cipherIp = new Map<string, Hll>();
      const refIp = new Map<string, Hll>();
      for (const [st, list] of byStatus) {
        for (const r of list) {
          const o = ov.get(st) ?? { reqs: 0, bw: 0 };
          o.reqs += 1;
          o.bw += r.resp_bytes;
          ov.set(st, o);
          if (r.hdr !== null) {
            const label = r.hdr <= 256 ? "0-256B" : r.hdr <= 1024 ? "256B-1KB" : r.hdr <= 4096 ? "1KB-4KB" : r.hdr <= 8192 ? "4KB-8KB" : r.hdr <= 32768 ? "8KB-32KB" : ">32KB";
            const k = JSON.stringify([st, label]);
            hdrBins.set(k, (hdrBins.get(k) ?? 0) + 1);
            if (r.ip) {
              const hk = JSON.stringify([st, r.ip]);
              headerIp.set(hk, Math.max(headerIp.get(hk) ?? -Infinity, r.hdr));
            }
          }
          if (r.conn !== null && r.conn > 0) {
            const label = r.conn <= 1 ? "1 (New)" : r.conn <= 5 ? "2-5" : r.conn <= 20 ? "6-20" : r.conn <= 100 ? "21-100" : ">100";
            const k = JSON.stringify([st, label]);
            crBins.set(k, (crBins.get(k) ?? 0) + 1);
          }
          if (r.ua) {
            const uk = JSON.stringify([st, r.ua]);
            const u = botUa.get(uk) ?? { bytes: 0, reqs: 0, withIp: 0 };
            u.bytes += r.resp_bytes;
            u.reqs += 1;
            if (r.ip) u.withIp += 1;
            botUa.set(uk, u);
          }
          if (r.ip) {
            if (r.tls) {
              const sk = JSON.stringify([st, r.tls]);
              const h = shaIp.get(sk) ?? new Hll();
              h.add(r.ip);
              shaIp.set(sk, h);
            }
            if (r.cipher) {
              const ck = JSON.stringify([st, r.cipher]);
              const h = cipherIp.get(ck) ?? new Hll();
              h.add(r.ip);
              cipherIp.set(ck, h);
            }
            if (r.referer && r.referer !== "-" && !(r.ua ?? "").toLowerCase().includes("bot")) {
              const m = /^https?:\/\/(?:www\.)?([^/.:;\s]+)/i.exec(r.referer);
              if (m) {
                const rk = JSON.stringify([st, m[1].toLowerCase()]);
                const h = refIp.get(rk) ?? new Hll();
                h.add(r.ip);
                refIp.set(rk, h);
              }
            }
          }
        }
      }
      emitTotal("status:overview_bw", nonNullCount);
      for (const [st, o] of ov) {
        out.push({ ...base(), bundle: "filtered_sec", field: "status:overview_bw", value: JSON.stringify([st, ""]), requests: o.reqs, total_bandwidth_bytes: o.bw });
      }
      emitTotal("status:req_header_size", [...hdrBins.values()].reduce((a, b) => a + b, 0));
      for (const [k, n] of hdrBins) out.push({ ...base(), bundle: "filtered_sec", field: "status:req_header_size", value: k, requests: n });
      emitTotal("status:conn_reuse", [...crBins.values()].reduce((a, b) => a + b, 0));
      for (const [k, n] of crBins) out.push({ ...base(), bundle: "filtered_sec", field: "status:conn_reuse", value: k, requests: n });
      emitTotal("status:header_ip", headerIp.size);
      for (const [k, maxH] of headerIp) out.push({ ...base(), bundle: "filtered_sec", field: "status:header_ip", value: k, value_max: maxH });
      emitTotal("status:bot_ua", [...botUa.values()].reduce((a, b) => a + b.reqs, 0));
      for (const [k, u] of botUa) out.push({ ...base(), bundle: "filtered_sec", field: "status:bot_ua", value: k, resp_bytes_sum: u.bytes, requests: u.reqs, count: u.withIp });
      for (const [field, map] of [
        ["status:tls_ciphers_sha_ip", shaIp],
        ["status:tls_cipher_ip", cipherIp],
        ["status:ref_stem_ip", refIp],
      ] as const) {
        emitTotal(field, map.size);
        for (const [k, h] of map) out.push({ ...base(), bundle: "filtered_sec", field, value: k, requests: 1, count: 1, ip_sketch: h.toBytes() });
      }
    }
    return parquetWriteBuffer({
      kvMetadata: [{ key: "flp_summary", value: "3" }],
      columnData: [
        { name: "bundle", type: "STRING", data: out.map((r) => r.bundle) },
        { name: "bucket", type: "TIMESTAMP", data: out.map((r) => new Date(r.bucket)) },
        { name: "pivot", type: "STRING", data: out.map((r) => r.pivot) },
        { name: "pivot_value", type: "STRING", data: out.map((r) => r.pivot_value) },
        { name: "field", type: "STRING", data: out.map((r) => r.field) },
        { name: "value", type: "STRING", data: out.map((r) => r.value) },
        { name: "truncated", type: "BOOLEAN", data: out.map((r) => r.truncated) },
        { name: "count", type: "INT64", data: out.map((r) => (r.count === null ? null : BigInt(r.count))) },
        { name: "requests", type: "INT64", data: out.map((r) => (r.requests === null ? null : BigInt(r.requests))) },
        { name: "resp_bytes_sum", type: "INT64", data: out.map((r) => (r.resp_bytes_sum === null ? null : BigInt(r.resp_bytes_sum))) },
        { name: "total_bandwidth_bytes", type: "INT64", data: out.map((r) => (r.total_bandwidth_bytes === null ? null : BigInt(r.total_bandwidth_bytes))) },
        { name: "value_max", type: "INT64", data: out.map((r) => (r.value_max === null ? null : BigInt(r.value_max))) },
        { name: "ip_sketch", type: "BYTE_ARRAY", data: out.map((r) => r.ip_sketch) },
      ],
    });
  };

  it("matches raw DuckDB on +status:200 across WAF_ACTIVITY_SECTIONS + tls_ciphers and preserves fallback rules", async () => {
    const h0 = Date.UTC(2027, 0, 18, 0, 0, 0);
    const h1 = h0 + HOUR;
    const h2 = h0 + 2 * HOUR;
    const start = new Date(h0).toISOString();
    const end = new Date(h2).toISOString();
    const h0Rows: SecFullRow[] = [
      { ts: h0 + 60_000, status: 200, ip: "10.0.0.1", resp_bytes: 500, hdr: 120, conn: 1, ua: "Mozilla/5.0", referer: "https://www.google.com/search?q=1", tls: "sha-1", cipher: "TLS_AES_128_GCM_SHA256", ptype: "vpn", v6: true },
      { ts: h0 + 120_000, status: 200, ip: "10.0.0.2", resp_bytes: 1200, hdr: 2048, conn: 4, ua: "Mozilla/5.0", referer: "https://www.google.com/search?q=2", tls: "sha-1", cipher: "TLS_AES_128_GCM_SHA256", ptype: "tor", v6: false },
      { ts: h0 + 180_000, status: 200, ip: "10.0.0.3", resp_bytes: 800, hdr: 40000, conn: 150, ua: "Googlebot/2.1", referer: null, tls: "sha-2", cipher: "TLS_CHACHA20_POLY1305_SHA256", ptype: "", v6: null },
      { ts: h0 + 240_000, status: 200, ip: null, resp_bytes: 100, hdr: 0, conn: 0, ua: "Googlebot/2.1", referer: null, tls: "", cipher: "", ptype: null, v6: true },
      { ts: h0 + 300_000, status: 404, ip: "10.9.9.9", resp_bytes: 99999, hdr: 65000, conn: 200, ua: "BadBot/1.0", referer: "https://evil.example/", tls: "sha-404", cipher: "TLS_AES_256_GCM_SHA384", ptype: "hosting", v6: false },
    ];
    const h1Rows: SecFullRow[] = [
      { ts: h1 + 60_000, status: 200, ip: "10.0.0.4", resp_bytes: 700, hdr: 9000, conn: 12, ua: "bingbot/2.0", referer: null, tls: "sha-1", cipher: "TLS_AES_128_GCM_SHA256", ptype: "vpn", v6: false },
      { ts: h1 + 120_000, status: 500, ip: "10.8.8.8", resp_bytes: 5000, hdr: 50000, conn: 50, ua: "Scanner/1.0", referer: null, tls: "sha-500", cipher: "TLS_AES_256_GCM_SHA384", ptype: "vpn", v6: true },
    ];
    const raw0 = writeFullRaw(h0Rows);
    const raw1 = writeFullRaw(h1Rows);
    const rawFiles: ManifestFile[] = [
      { key: "raw/h0.parquet", start: new Date(h0).toISOString(), end: new Date(h1).toISOString(), size: raw0.byteLength, rows: h0Rows.length },
      { key: "raw/h1.parquet", start: new Date(h1).toISOString(), end: new Date(h2).toISOString(), size: raw1.byteLength, rows: h1Rows.length },
    ];
    const buffers: Record<string, ArrayBuffer> = {
      "raw/h0.parquet": raw0,
      "raw/h1.parquet": raw1,
    };
    const rawOut = await withRaw(buffers, rawFiles, (read) =>
      executeSecurityAggregates(
        { start_time: start, end_time: end, filters: STATUS_200, sections: WAF_PLUS_CIPHERS },
        read,
      ),
    );
    expect(rawOut.ngwaf_verified_bots).toEqual([]);
    expect(rawOut.ngwaf_verified_bots_ts).toEqual([]);

    const sum0 = writeFilteredSecSummary(h0Rows, h0);
    const sum1 = writeFilteredSecSummary(h1Rows, h1);
    const sumFiles: ManifestFile[] = [
      { key: "processed/summary_bundle/request/year=2027/month=01/day=18/hour_bundle=00-c1-n5-h1.parquet", start: new Date(h0).toISOString(), end: new Date(h1).toISOString(), size: sum0.byteLength, rows: h0Rows.length, kind: "hour", sources: 1 },
      { key: "processed/summary_bundle/request/year=2027/month=01/day=18/hour_bundle=01-c1-n2-h1.parquet", start: new Date(h1).toISOString(), end: new Date(h2).toISOString(), size: sum1.byteLength, rows: h1Rows.length, kind: "hour", sources: 1 },
    ];
    const mkSource = (s0: ArrayBuffer, s1: ArrayBuffer) =>
      fixtureSource(
        [fixturePage(rawFiles)],
        { ...buffers, [sumFiles[0].key]: s0, [sumFiles[1].key]: s1 },
        { json: [], files: [] },
        [fixturePage(sumFiles)],
      );
    const got = (await securityFromRollup(
      PATH,
      { start_time: start, end_time: end, filters: STATUS_200, sections: WAF_PLUS_CIPHERS },
      mkSource(sum0, sum1),
    )) as (SecurityAggregatesResponse & { rollup: { approximate: string[]; lower_bound: string[] } }) | null;
    expect(got).not.toBeNull();
    expect(got).not.toHaveProperty("ngwaf_verified_bots");
    expect(got).not.toHaveProperty("ngwaf_verified_bots_ts");
    expect(got!.tls_fingerprints).toEqual(rawOut.tls_fingerprints);
    expect(got!.tls_ciphers).toEqual(rawOut.tls_ciphers);
    expect(got!.fingerprint_coverage).toEqual(rawOut.fingerprint_coverage);
    expect(got!.req_size_dist).toEqual(rawOut.req_size_dist);
    expect(got!.conn_reuse_dist).toEqual(rawOut.conn_reuse_dist);
    expect(got!.top_ips_header).toEqual(rawOut.top_ips_header);
    expect(got!.wellknown_bots).toEqual(rawOut.wellknown_bots);
    expect(got!.bot_efficiency).toEqual(rawOut.bot_efficiency);
    expect(got!.proxy_dist).toEqual(rawOut.proxy_dist);
    expect(got!.ipv6_adoption).toEqual(rawOut.ipv6_adoption);
    expect(got!.bots).toEqual(rawOut.bots);
    expect(got!.rollup.approximate).toEqual([
      "tls_fingerprints.ip_count",
      "tls_ciphers.ip_count",
      "bot_efficiency.referrals",
    ]);
    expect(got!.rollup.lower_bound).toEqual([]);

    // Missing filtered_sec or truncated no-overflow fields recover only the offending hour from raw.
    const mkTrackedSource = (s0: ArrayBuffer, s1: ArrayBuffer, fetchedRaw: string[], telemetry: RollupTelemetry[]) => {
      const base = mkSource(s0, s1);
      return {
        ...base,
        onRollupTelemetry: (sample: RollupTelemetry) => telemetry.push(sample),
        async fetchFile(key: string, signal?: AbortSignal, mode?: Parameters<typeof base.fetchFile>[2]) {
          if (key.startsWith("raw/")) fetchedRaw.push(key);
          return base.fetchFile(key, signal, mode);
        },
      };
    };
    const oldBuf = writeFilteredSecSummary(h1Rows, h1, { omitFilteredSec: true });
    const oldFetchedRaw: string[] = [];
    const oldTelemetry: RollupTelemetry[] = [];
    const oldRecovered = (await securityFromRollup(
      PATH,
      { start_time: start, end_time: end, filters: STATUS_200, sections: WAF_PLUS_CIPHERS },
      mkTrackedSource(sum0, oldBuf, oldFetchedRaw, oldTelemetry),
    )) as (SecurityAggregatesResponse & { rollup: { approximate: string[]; lower_bound: string[] } }) | null;
    expect(oldRecovered).not.toBeNull();
    expect(oldFetchedRaw).toEqual(["raw/h1.parquet"]);
    expect(oldRecovered!.tls_fingerprints).toEqual(rawOut.tls_fingerprints);
    expect(oldRecovered!.tls_ciphers).toEqual(rawOut.tls_ciphers);
    expect(oldRecovered!.fingerprint_coverage).toEqual(rawOut.fingerprint_coverage);
    expect(oldRecovered!.req_size_dist).toEqual(rawOut.req_size_dist);
    expect(oldRecovered!.conn_reuse_dist).toEqual(rawOut.conn_reuse_dist);
    expect(oldRecovered!.top_ips_header).toEqual(rawOut.top_ips_header);
    expect(oldRecovered!.wellknown_bots).toEqual(rawOut.wellknown_bots);
    expect(oldRecovered!.bot_efficiency).toEqual(rawOut.bot_efficiency);
    expect(oldRecovered!.proxy_dist).toEqual(rawOut.proxy_dist);
    expect(oldRecovered!.ipv6_adoption).toEqual(rawOut.ipv6_adoption);
    expect(oldRecovered!.bots).toEqual(rawOut.bots);
    expect(oldTelemetry.some((t) => t.rejectedCount === 1 && t.rejectedReason === "missing_parts" && t.rejectedKinds?.hour === 1 && t.replanCount === 1)).toBe(true);

    for (const cutField of ["status:overview_bw", "status:req_header_size", "status:conn_reuse", "status:tls_ciphers_sha_ip", "status:tls_cipher_ip"]) {
      const cutBuf = writeFilteredSecSummary(h1Rows, h1, { cutFields: [cutField] });
      const fetchedRaw: string[] = [];
      const telemetry: RollupTelemetry[] = [];
      const cutRecovered = (await securityFromRollup(
        PATH,
        { start_time: start, end_time: end, filters: STATUS_200, sections: WAF_PLUS_CIPHERS },
        mkTrackedSource(sum0, cutBuf, fetchedRaw, telemetry),
      )) as SecurityAggregatesResponse | null;
      expect(cutRecovered, cutField).not.toBeNull();
      expect(fetchedRaw, cutField).toEqual(["raw/h1.parquet"]);
      expect(cutRecovered!.tls_fingerprints, cutField).toEqual(rawOut.tls_fingerprints);
      expect(cutRecovered!.tls_ciphers, cutField).toEqual(rawOut.tls_ciphers);
      expect(cutRecovered!.req_size_dist, cutField).toEqual(rawOut.req_size_dist);
      expect(cutRecovered!.conn_reuse_dist, cutField).toEqual(rawOut.conn_reuse_dist);
      expect(cutRecovered!.top_ips_header, cutField).toEqual(rawOut.top_ips_header);
      expect(cutRecovered!.wellknown_bots, cutField).toEqual(rawOut.wellknown_bots);
      expect(cutRecovered!.bot_efficiency, cutField).toEqual(rawOut.bot_efficiency);
      expect(cutRecovered!.proxy_dist, cutField).toEqual(rawOut.proxy_dist);
      expect(cutRecovered!.ipv6_adoption, cutField).toEqual(rawOut.ipv6_adoption);
      expect(cutRecovered!.bots, cutField).toEqual(rawOut.bots);
      expect(telemetry.some((t) => t.rejectedCount === 1 && t.rejectedReason === "missing_parts" && t.rejectedKinds?.hour === 1 && t.replanCount === 1), cutField).toBe(true);
    }

    // Without raw coverage, missing filtered_sec falls back to null and emits telemetry.
    const noRawTelemetry: RollupTelemetry[] = [];
    const noRawBase = mkSource(sum0, oldBuf);
    const noRawOut = await securityFromRollup(
      PATH,
      { start_time: start, end_time: end, filters: STATUS_200, sections: WAF_PLUS_CIPHERS },
      {
        ...noRawBase,
        onRollupTelemetry: (sample) => noRawTelemetry.push(sample),
        async fetchFile(key, signal, mode) {
          if (key.startsWith("raw/")) throw new MissingCloudFileError(key);
          return noRawBase.fetchFile(key, signal, mode);
        },
      },
    ).catch(() => null);
    expect(noRawOut).toBeNull();
    expect(noRawTelemetry.some((t) => t.rejectedCount === 1 && t.rejectedReason === "missing_parts" && t.rejectedKinds?.hour === 1)).toBe(true);

    // 3-hour mixed fixture: valid h0 + missing filtered_sec h1 + cut status:tls_ciphers_sha_ip h2.
    const h3 = h2 + HOUR;
    const h2Rows: SecFullRow[] = [
      { ts: h2 + 60_000, status: 200, ip: "10.0.0.5", resp_bytes: 600, hdr: 512, conn: 3, ua: "Mozilla/5.0", referer: "https://www.google.com/search?q=3", tls: "sha-1", cipher: "TLS_AES_128_GCM_SHA256", ptype: "hosting", v6: true },
      { ts: h2 + 120_000, status: 403, ip: "10.7.7.7", resp_bytes: 333, hdr: 12000, conn: 22, ua: "EvilBot/1.0", referer: null, tls: "sha-403", cipher: "TLS_AES_256_GCM_SHA384", ptype: "tor", v6: false },
    ];
    const raw2 = writeFullRaw(h2Rows);
    const mixedRawFiles: ManifestFile[] = [
      ...rawFiles,
      { key: "raw/h2.parquet", start: new Date(h2).toISOString(), end: new Date(h3).toISOString(), size: raw2.byteLength, rows: h2Rows.length },
    ];
    const mixedBuffers = { ...buffers, "raw/h2.parquet": raw2 };
    const mixedRawOut = await withRaw(mixedBuffers, mixedRawFiles, (read) =>
      executeSecurityAggregates(
        { start_time: start, end_time: new Date(h3).toISOString(), filters: STATUS_200, sections: WAF_PLUS_CIPHERS },
        read,
      ),
    );
    const sum2Cut = writeFilteredSecSummary(h2Rows, h2, { cutFields: ["status:tls_ciphers_sha_ip"] });
    const mixedSumFiles: ManifestFile[] = [
      ...sumFiles,
      { key: "processed/summary_bundle/request/year=2027/month=01/day=18/hour_bundle=02-c1-n2-h1.parquet", start: new Date(h2).toISOString(), end: new Date(h3).toISOString(), size: sum2Cut.byteLength, rows: h2Rows.length, kind: "hour", sources: 1 },
    ];
    const mixedFetchedRaw: string[] = [];
    const mixedTelemetry: RollupTelemetry[] = [];
    const mixedBase = fixtureSource(
      [fixturePage(mixedRawFiles)],
      { ...mixedBuffers, [mixedSumFiles[0].key]: sum0, [mixedSumFiles[1].key]: oldBuf, [mixedSumFiles[2].key]: sum2Cut },
      { json: [], files: [] },
      [fixturePage(mixedSumFiles)],
    );
    const mixedGot = (await securityFromRollup(
      PATH,
      { start_time: start, end_time: new Date(h3).toISOString(), filters: STATUS_200, sections: WAF_PLUS_CIPHERS },
      {
        ...mixedBase,
        onRollupTelemetry: (sample) => mixedTelemetry.push(sample),
        async fetchFile(key, signal, mode) {
          if (key.startsWith("raw/")) mixedFetchedRaw.push(key);
          return mixedBase.fetchFile(key, signal, mode);
        },
      },
    )) as SecurityAggregatesResponse | null;
    expect(mixedGot).not.toBeNull();
    expect(mixedFetchedRaw.sort()).toEqual(["raw/h1.parquet", "raw/h2.parquet"]);
    expect(mixedGot!.tls_fingerprints).toEqual(mixedRawOut.tls_fingerprints);
    expect(mixedGot!.tls_ciphers).toEqual(mixedRawOut.tls_ciphers);
    expect(mixedGot!.fingerprint_coverage).toEqual(mixedRawOut.fingerprint_coverage);
    expect(mixedGot!.req_size_dist).toEqual(mixedRawOut.req_size_dist);
    expect(mixedGot!.conn_reuse_dist).toEqual(mixedRawOut.conn_reuse_dist);
    expect(mixedGot!.top_ips_header).toEqual(mixedRawOut.top_ips_header);
    expect(mixedGot!.wellknown_bots).toEqual(mixedRawOut.wellknown_bots);
    expect(mixedGot!.bot_efficiency).toEqual(mixedRawOut.bot_efficiency);
    expect(mixedGot!.proxy_dist).toEqual(mixedRawOut.proxy_dist);
    expect(mixedGot!.ipv6_adoption).toEqual(mixedRawOut.ipv6_adoption);
    expect(mixedGot!.bots).toEqual(mixedRawOut.bots);
    expect(mixedTelemetry.some((t) => t.rejectedCount === 2 && t.rejectedReason === "missing_parts" && t.rejectedKinds?.hour === 2 && t.replanCount === 1)).toBe(true);

    // Truncated status:bot_ua marks lower_bound; truncated status:header_ip stays exact.
    const botCutBuf = writeFilteredSecSummary(h1Rows, h1, { cutFields: ["status:bot_ua", "status:header_ip"] });
    const botCutOut = (await securityFromRollup(
      PATH,
      { start_time: start, end_time: end, filters: STATUS_200, sections: ["top_ips_header", "wellknown_bots", "bot_efficiency"] },
      mkSource(sum0, botCutBuf),
    )) as (SecurityAggregatesResponse & { rollup: { lower_bound: string[] } }) | null;
    expect(botCutOut).not.toBeNull();
    expect(botCutOut!.top_ips_header).toEqual(rawOut.top_ips_header);
    expect(botCutOut!.rollup.lower_bound).toEqual(["wellknown_bots", "bot_efficiency"]);

    // Custom client_ip still refuses rollup serving.
    const customIpBuf = writeFilteredSecSummary(h1Rows, h1, { customFields: ["client_ip"] });
    expect(await securityFromRollup(
      PATH,
      { start_time: start, end_time: end, filters: STATUS_200, sections: ["top_ips_header"] },
      mkSource(sum0, customIpBuf),
    )).toBeNull();

    // Residual window path matches raw as well and cuts when >16 statuses exist.
    const residualOut = await readSecurityResidual(
      {
        fetchFile: async (key) => ({ bytes: (key === "raw/h0.parquet" ? raw0 : raw1).slice(0), cached: true }),
      },
      rawFiles,
      h0,
      h2,
      undefined,
      new AbortController().signal,
      () => {},
    );
    expect(residualOut).toHaveLength(2);
    expect(residualOut[0].summary.filteredSec?.overview.get("200")).toEqual({ requests: 4, bandwidth: 2600 });
    expect(residualOut[0].summary.filteredSec?.reqHeaderBins.get("200")?.get("0-256B")).toBe(2);
    expect(residualOut[0].summary.groupsCut.has("filtered_sec/status:overview_bw")).toBe(false);

    const manyStatusRows: SecFullRow[] = Array.from({ length: 17 }, (_, idx) => ({
      ts: h0 + idx * 1000, status: 200 + idx, ip: `10.0.0.${idx}`, resp_bytes: 100, hdr: 100, conn: 1,
      ua: "Mozilla/5.0", referer: null, tls: "sha-1", cipher: "TLS_AES_128_GCM_SHA256", ptype: null, v6: false,
    }));
    const manyRaw = writeFullRaw(manyStatusRows);
    const manyRes = await readSecurityResidual(
      { fetchFile: async () => ({ bytes: manyRaw.slice(0), cached: true }) },
      [{ key: "raw/many.parquet", start: new Date(h0).toISOString(), end: new Date(h1).toISOString(), size: manyRaw.byteLength, rows: manyStatusRows.length }],
      h0,
      h1,
      undefined,
      new AbortController().signal,
      () => {},
    );
    expect(manyRes[0].summary.groupsCut.has("filtered_sec/status:overview_bw")).toBe(true);
  });

  const buildLargeLayoutSummary = (groups: readonly string[]) => {
    const padSize = 600 * 1024;
    const rows = groups.map((g, idx) => ({
      bundle: g,
      bucket: new Date(Date.UTC(2027, 0, 18, 0, 0, 0)),
      pivot: g === "pivot_totals" ? "status" : null,
      pivot_value: null as string | null,
      field: g === "dim_totals" ? "status:req_header_size" : g === "filtered_sec" ? "status:req_header_size" : null,
      value: g === "dim_totals" ? "filtered_sec" : g === "filtered_sec" ? JSON.stringify(["200", "0-256B"]) : null,
      truncated: g === "pivot_totals" || g === "dim_totals" ? false : null,
      count: BigInt(1),
      requests: BigInt(idx + 1),
      payload: idx === 0 ? "x".repeat(padSize) : "y",
    }));
    return parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: 1,
      kvMetadata: [
        { key: "flp_summary", value: "3" },
        { key: "flp_summary_layout", value: JSON.stringify({ v: 1, rg: groups.map((g) => [g]) }) },
      ],
      columnData: [
        { name: "bundle", type: "STRING", data: rows.map((r) => r.bundle) },
        { name: "bucket", type: "TIMESTAMP", data: rows.map((r) => r.bucket) },
        { name: "pivot", type: "STRING", data: rows.map((r) => r.pivot) },
        { name: "pivot_value", type: "STRING", data: rows.map((r) => r.pivot_value) },
        { name: "field", type: "STRING", data: rows.map((r) => r.field) },
        { name: "value", type: "STRING", data: rows.map((r) => r.value) },
        { name: "truncated", type: "BOOLEAN", data: rows.map((r) => r.truncated) },
        { name: "count", type: "INT64", data: rows.map((r) => r.count) },
        { name: "requests", type: "INT64", data: rows.map((r) => r.requests) },
        { name: "payload", type: "STRING", data: rows.map((r) => r.payload) },
      ],
    });
  };

  function makeRangeTrackingSource(
    cacheScope: string,
    rawFiles: ManifestFile[],
    sumFile: ManifestFile,
    sumBytes: ArrayBuffer,
    options: { onManifest?: () => Promise<void> } = {},
  ) {
    const net = { whole: [] as string[], ranges: [] as [number, number][] };
    const writes: { key: string; identity: string; meta: string }[] = [];
    const derived = new Map<string, { bytes: ArrayBuffer; meta: string }>();
    const footerStart = sumBytes.byteLength - parquetMetadata(sumBytes).metadata_length - 8;
    const source = {
      cacheScope,
      async fetchJson(url: string) {
        const params = new URL(url, "http://x").searchParams;
        if (params.get("view") === "summary") {
          await options.onManifest?.();
          return fixturePage([sumFile]);
        }
        const page = fixturePage(rawFiles);
        if (params.get("summaries") === "1") {
          await options.onManifest?.();
          return { ...page, summary_files: [sumFile] };
        }
        return page;
      },
      async fetchFile(key: string) {
        net.whole.push(key);
        return { bytes: sumBytes.slice(0), cached: false };
      },
      async hasFile() {
        return false;
      },
      async fetchRange(_file: ManifestFile, start: number, end: number) {
        net.ranges.push([start, end]);
        return sumBytes.slice(start, end);
      },
      async readDerivedFile(key: string, identity: string) {
        const hit = derived.get(`${key}|${identity}`);
        return hit ? { byteLength: hit.bytes.byteLength, meta: hit.meta, bytes: async () => hit.bytes.slice(0) } : null;
      },
      async writeDerivedFile(key: string, identity: string, data: ArrayBuffer, meta: string) {
        writes.push({ key, identity, meta });
        derived.set(`${key}|${identity}`, { bytes: data.slice(0), meta });
      },
    };
    const dataRanges = () => net.ranges.filter(([start, end]) => end !== sumBytes.byteLength && start < footerStart);
    return { net, writes, source, dataRanges };
  }

  it("returns null from decodeSecuritySummary when parts is empty", async () => {
    const spec = defineSummarySpec({
      groups: ["filtered_sec", "dim_totals"],
      columns: ["requests"],
      requiredGroups: ["filtered_sec"],
    });
    expect(await decodeSecuritySummary([], spec)).toBeNull();
  });

  it("rejects pre-R4 hour and day bundles at the footer for +status filtered_sec and caches null to skip repeat probes", async () => {
    const h0 = Date.UTC(2027, 0, 18, 0, 0, 0);
    const h1 = h0 + HOUR;
    const d1 = h0 + 24 * HOUR;
    const preR4 = buildLargeLayoutSummary(["overview", "dims", "pivot_totals", "dim_totals"]);
    expect(preR4.byteLength).toBeGreaterThan(512 * 1024);

    for (const [label, key, endMs] of [
      ["hour", "processed/summary_bundle/request/year=2027/month=01/day=18/hour_bundle=00-c1-n1-h1.parquet", h1],
      ["day", "processed/summary_day_bundle/request/year=2027/month=01/day=18/day_bundle=18-c1-n1-d1.parquet", d1],
    ] as const) {
      clearSecurityRollupCache();
      resetSharedFooterCache();
      const rawFiles: ManifestFile[] = [
        { key: `raw/${label}.parquet`, start: new Date(h0).toISOString(), end: new Date(endMs).toISOString(), size: 100, rows: 1 },
      ];
      const sumFile: ManifestFile = {
        key,
        start: new Date(h0).toISOString(),
        end: new Date(endMs).toISOString(),
        size: preR4.byteLength,
        rows: 4,
        kind: label,
        sources: 1,
        etag: `"pre-r4-${label}"`,
      };
      const tracked = makeRangeTrackingSource(`sec-pre-r4-${label}`, rawFiles, sumFile, preR4);
      const body = {
        start_time: new Date(h0).toISOString(),
        end_time: new Date(endMs).toISOString(),
        filters: STATUS_200,
        sections: ["req_size_dist"] as SecuritySectionName[],
      };

      expect(await securityFromRollup(PATH, body, tracked.source)).toBeNull();
      expect(tracked.net.whole).toEqual([]);
      expect(tracked.dataRanges()).toEqual([]);
      expect(tracked.writes.filter((w) => w.identity.includes("summary-proj-v2") || w.identity.includes("summary-whole-v2"))).toEqual([]);
      const footerReadsAfterFirst = tracked.net.ranges.length;
      expect(footerReadsAfterFirst).toBeGreaterThan(0);

      // Even after clearing the shared footer cache, decoded null prevents a repeat footer probe.
      resetSharedFooterCache();
      expect(await securityFromRollup(PATH, body, tracked.source)).toBeNull();
      expect(tracked.net.ranges).toHaveLength(footerReadsAfterFirst);
    }
  });

  it("caps hour_bundle= preflight footer probes at FOOTER_PROBE_BYTES while keeping LARGE_FOOTER_PROBE_BYTES for day_bundle=", async () => {
    const h0 = Date.UTC(2027, 0, 18, 0, 0, 0);
    const h1 = h0 + HOUR;
    const d1 = h0 + 24 * HOUR;
    const preR4 = buildLargeLayoutSummary(["overview", "dims", "pivot_totals", "dim_totals"]);
    const fakeSize = 5 * 1024 * 1024;
    const probeFor = async (label: "hour" | "day", key: string, endMs: number) => {
      clearSecurityRollupCache();
      resetSharedFooterCache();
      const rawFiles: ManifestFile[] = [
        { key: `raw/probe-${label}.parquet`, start: new Date(h0).toISOString(), end: new Date(endMs).toISOString(), size: 100, rows: 1 },
      ];
      const sumFile: ManifestFile = {
        key,
        start: new Date(h0).toISOString(),
        end: new Date(endMs).toISOString(),
        size: fakeSize,
        rows: 4,
        kind: label,
        sources: 1,
        etag: `"probe-cap-${label}"`,
      };
      const rangeSizes: number[] = [];
      const source = {
        cacheScope: `sec-probe-cap-${label}`,
        async fetchJson(url: string) {
          const params = new URL(url, "http://x").searchParams;
          if (params.get("view") === "summary") return fixturePage([sumFile]);
          const page = fixturePage(rawFiles);
          return params.get("summaries") === "1" ? { ...page, summary_files: [sumFile] } : page;
        },
        async fetchFile() {
          return { bytes: preR4.slice(0), cached: false };
        },
        async hasFile() {
          return false;
        },
        async fetchRange(_file: ManifestFile, start: number, end: number) {
          rangeSizes.push(end - start);
          return preR4.slice(preR4.byteLength - (end - start));
        },
        async readDerivedFile() {
          return null;
        },
        async writeDerivedFile() {},
      };
      await securityFromRollup(PATH, {
        start_time: new Date(h0).toISOString(),
        end_time: new Date(endMs).toISOString(),
        filters: STATUS_200,
        sections: ["req_size_dist"] as SecuritySectionName[],
      }, source);
      return rangeSizes[0];
    };

    const hourKey = "processed/summary_bundle/request/year=2027/month=01/day=18/hour_bundle=00-c1-n1-h9.parquet";
    const dayKey = "processed/summary_day_bundle/request/year=2027/month=01/day=18/day_bundle=18-c1-n1-d9.parquet";
    expect(await probeFor("hour", hourKey, h1)).toBe(FOOTER_PROBE_BYTES);
    expect(await probeFor("day", dayKey, d1)).toBe(LARGE_FOOTER_PROBE_BYTES);
  });

  it("intersects requiredGroups in mergeSummarySpecs so filtered + unfiltered batches never reject unfiltered callers", async () => {
    const h0 = Date.UTC(2027, 0, 18, 0, 0, 0);
    const h1 = h0 + HOUR;
    const preR4 = buildLargeLayoutSummary(["overview", "dims", "dim_totals"]);
    const rawFiles: ManifestFile[] = [
      { key: "raw/merge.parquet", start: new Date(h0).toISOString(), end: new Date(h1).toISOString(), size: 100, rows: 1 },
    ];
    const sumFile: ManifestFile = {
      key: "processed/summary_bundle/request/year=2027/month=01/day=18/hour_bundle=00-c1-n1-h2.parquet",
      start: new Date(h0).toISOString(),
      end: new Date(h1).toISOString(),
      size: preR4.byteLength,
      rows: 3,
      kind: "hour",
      sources: 1,
      etag: '"merge-pre-r4"',
    };

    const filteredSpec = defineSummarySpec({
      groups: ["filtered_sec", "dim_totals"],
      columns: ["requests"],
      requiredGroups: ["filtered_sec"],
      wholeBelowBytes: 512 * 1024,
    });
    const unfilteredSpec = defineSummarySpec({
      groups: ["overview"],
      columns: ["requests"],
      wholeBelowBytes: 512 * 1024,
    });

    // Mixed batch: filtered + unfiltered -> intersection is empty, so unfiltered caller succeeds.
    clearSecurityRollupCache();
    resetSharedFooterCache();
    const mixed = makeRangeTrackingSource("merge-mixed", rawFiles, sumFile, preR4);
    const [a, b] = await Promise.all([
      querySecurityRollup(mixed.source, { fromMs: h0, toMs: h1, spec: filteredSpec }),
      querySecurityRollup(mixed.source, { fromMs: h0, toMs: h1, spec: unfilteredSpec }),
    ]);
    expect(a).not.toBeNull();
    expect(b).not.toBeNull();
    expect(mixed.dataRanges().length).toBeGreaterThan(0);

    // Filtered + filtered batch: intersection retains "filtered_sec", rejecting at the footer.
    clearSecurityRollupCache();
    resetSharedFooterCache();
    const filteredSpec2 = defineSummarySpec({
      groups: ["filtered_sec", "dim_totals"],
      columns: ["requests", "count"],
      requiredGroups: ["filtered_sec"],
      wholeBelowBytes: 512 * 1024,
    });
    const bothFiltered = makeRangeTrackingSource("merge-both-filtered", rawFiles, sumFile, preR4);
    const [c, d] = await Promise.all([
      querySecurityRollup(bothFiltered.source, { fromMs: h0, toMs: h1, spec: filteredSpec }),
      querySecurityRollup(bothFiltered.source, { fromMs: h0, toMs: h1, spec: filteredSpec2 }),
    ]);
    expect(c).toBeNull();
    expect(d).toBeNull();
    expect(bothFiltered.dataRanges()).toEqual([]);
  });

  it("treats fewer/no requiredGroups as covering more in specCovers, not vice versa", async () => {
    const h0 = Date.UTC(2027, 0, 18, 0, 0, 0);
    const h1 = h0 + HOUR;
    const preR4 = buildLargeLayoutSummary(["overview", "dims", "dim_totals"]);
    const rawFiles: ManifestFile[] = [
      { key: "raw/cover.parquet", start: new Date(h0).toISOString(), end: new Date(h1).toISOString(), size: 100, rows: 1 },
    ];
    const sumFile: ManifestFile = {
      key: "processed/summary_bundle/request/year=2027/month=01/day=18/hour_bundle=00-c1-n1-h3.parquet",
      start: new Date(h0).toISOString(),
      end: new Date(h1).toISOString(),
      size: preR4.byteLength,
      rows: 3,
      kind: "hour",
      sources: 1,
      etag: '"cover-pre-r4"',
    };

    const reqSpec = defineSummarySpec({
      groups: ["overview", "filtered_sec", "dim_totals"],
      columns: ["requests"],
      requiredGroups: ["filtered_sec"],
      wholeBelowBytes: 512 * 1024,
    });
    const unreqSpec = defineSummarySpec({
      groups: ["overview", "filtered_sec", "dim_totals"],
      columns: ["requests"],
      wholeBelowBytes: 512 * 1024,
    });

    // In-flight WITH requiredGroups must NOT cover a later caller WITHOUT requiredGroups.
    clearSecurityRollupCache();
    resetSharedFooterCache();
    let releaseManifest!: () => void;
    const gateA = new Promise<void>((resolve) => {
      releaseManifest = resolve;
    });
    const trackedA = makeRangeTrackingSource("cover-req-first", rawFiles, sumFile, preR4, {
      onManifest: () => gateA,
    });
    const pReq = querySecurityRollup(trackedA.source, { fromMs: h0, toMs: h1, spec: reqSpec });
    await Promise.resolve();
    await Promise.resolve();
    const pUnreq = querySecurityRollup(trackedA.source, { fromMs: h0, toMs: h1, spec: unreqSpec });
    await Promise.resolve();
    await Promise.resolve();
    releaseManifest();
    const [resReq, resUnreq] = await Promise.all([pReq, pUnreq]);
    expect(resReq).toBeNull();
    expect(resUnreq).not.toBeNull();

    // In-flight WITHOUT requiredGroups DOES cover a later caller WITH requiredGroups.
    clearSecurityRollupCache();
    resetSharedFooterCache();
    let releaseManifestB!: () => void;
    const gateB = new Promise<void>((resolve) => {
      releaseManifestB = resolve;
    });
    const trackedB = makeRangeTrackingSource("cover-unreq-first", rawFiles, sumFile, preR4, {
      onManifest: () => gateB,
    });
    const pUnreqFirst = querySecurityRollup(trackedB.source, { fromMs: h0, toMs: h1, spec: unreqSpec });
    await Promise.resolve();
    await Promise.resolve();
    const pReqSecond = querySecurityRollup(trackedB.source, { fromMs: h0, toMs: h1, spec: reqSpec });
    await Promise.resolve();
    await Promise.resolve();
    releaseManifestB();
    const [resUnreqFirst, resReqSecond] = await Promise.all([pUnreqFirst, pReqSecond]);
    expect(resUnreqFirst).not.toBeNull();
    expect(resReqSecond).toBe(resUnreqFirst);
  });

  it("rejects all_fields_ip rows lacking field_ip_totals when field_ip_totals is read, while allowing bot_efficiency spec", async () => {
    const hll = new Hll();
    hll.add("198.51.100.1");
    const buf = parquetWriteBuffer({
      kvMetadata: [{ key: "flp_summary", value: "3" }],
      columnData: [
        { name: "bundle", type: "STRING", data: ["all_fields_ip"] },
        { name: "bucket", type: "TIMESTAMP", data: [new Date(T0)] },
        { name: "field", type: "STRING", data: ["_ref_stem"] },
        { name: "value", type: "STRING", data: ["example"] },
        { name: "ip_sketch", type: "BYTE_ARRAY", data: [hll.toBytes()] },
      ],
    });
    expect(await decodeSecuritySummary(buf)).toBeNull();
    expect(await decodeSecuritySummary(buf, securitySummarySpec(["bot_efficiency"]))).not.toBeNull();
  });

  it("recovers a decode_null summary file via residual while keeping healthy sibling summaries", async () => {
    clearSecurityRollupCache();
    const h0 = T0;
    const h1 = T0 + HOUR;
    const h2 = T0 + 2 * HOUR;
    const goodRows = WINDOW_ROWS[0];
    const goodBuf = summaryParquet(goodRows);
    const badBuf = parquetWriteBuffer({
      kvMetadata: [{ key: "flp_summary", value: "2" }],
      columnData: [
        { name: "bundle", type: "STRING", data: ["overview"] },
        { name: "bucket", type: "TIMESTAMP", data: [new Date(h1)] },
        { name: "field", type: "STRING", data: [""] },
        { name: "value", type: "STRING", data: [""] },
        { name: "requests", type: "INT64", data: [BigInt(1)] },
      ],
    });
    const rawBufAt = (tsMs: number) => parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(tsMs + 1000)] },
        { name: "status", type: "INT64", data: [BigInt(200)] },
        { name: "ua", type: "STRING", data: ["Mozilla/5.0"] },
      ],
    });
    const rawH0Buf = rawBufAt(h0);
    const rawH1Buf = rawBufAt(h1);
    const rawH0File: ManifestFile = {
      key: "processed/request/year=2027/month=01/day=16/hour=00/window=decode-h0.parquet",
      start: new Date(h0).toISOString(),
      end: new Date(h1).toISOString(),
      size: rawH0Buf.byteLength,
      rows: 1,
    };
    const rawH1File: ManifestFile = {
      key: "processed/request/year=2027/month=01/day=16/hour=01/window=decode-h1.parquet",
      start: new Date(h1).toISOString(),
      end: new Date(h2).toISOString(),
      size: rawH1Buf.byteLength,
      rows: 1,
    };
    const rawH0Key = rawH0File.key;
    const rawH1Key = rawH1File.key;
    const sumH0: ManifestFile = {
      key: "processed/summary_bundle/request/year=2027/month=01/day=16/hour_bundle=00-decode-ok.parquet",
      start: new Date(h0).toISOString(),
      end: new Date(h1).toISOString(),
      size: goodBuf.byteLength,
      rows: goodRows.length,
      kind: "hour",
      sources: 1,
      etag: '"decode-ok"',
    };
    const sumH1: ManifestFile = {
      key: "processed/summary_bundle/request/year=2027/month=01/day=16/hour_bundle=01-decode-null.parquet",
      start: new Date(h1).toISOString(),
      end: new Date(h2).toISOString(),
      size: badBuf.byteLength,
      rows: 1,
      kind: "hour",
      sources: 1,
      etag: '"decode-null"',
    };
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    try {
      const src = fixtureSource(
        [fixturePage([rawH0File, rawH1File])],
        { [rawH0Key]: rawH0Buf, [rawH1Key]: rawH1Buf, [sumH0.key]: goodBuf, [sumH1.key]: badBuf },
        { json: [], files: [] },
        [fixturePage([sumH0, sumH1])],
      );
      const got = await querySecurityRollup({ ...src, cacheScope: "decode-null-recover" }, {
        fromMs: h0,
        toMs: h2,
      });
      expect(got).not.toBeNull();
      expect(src.log.files).toContain(sumH0.key);
      expect(src.log.files).toContain(rawH1Key);
      expect(src.log.files).not.toContain(rawH0Key);
      expect(warn.mock.calls.some(([msg]) => String(msg).includes("decode_null"))).toBe(true);
    } finally {
      warn.mockRestore();
    }
  });

  it("keeps multi-section /security on summaries when proxy/sample is truncated and marks proxies approximate", async () => {
    const [, dayList] = SV_LISTS.find(([label]) => label === "day")!;
    const dayRollup = await rollupOf(dayList, SV.buffers);
    const got = await securityAggregatesFromRollup(dayRollup, body({ sections: ["top_bots", "proxies"] }));
    expect(got).not.toBeNull();
    expect(got!.bots?.length).toBeGreaterThan(0);
    expect(got!.active_proxies_count).toBeGreaterThan(0);
    expect(got!.rollup.approximate).toContain("proxies");
  });
});

describe("round 9 security dual-read, minSampleProb, and p_type epsilon", () => {
  const writeSecSummary = (
    kvMetadata: { key: string; value: string }[],
    pTypeCount = 10,
  ) => parquetWriteBuffer({
    kvMetadata,
    columnData: [
      { name: "bundle", type: "STRING", data: ["overview", "dim_totals", "dim_totals", "field_totals", "tls_fp", "tls_fp"] },
      { name: "bucket", type: "TIMESTAMP", data: Array.from({ length: 6 }, () => new Date(T0)) },
      { name: "field", type: "STRING", data: ["", "fp", "fp_country", "p_type", "fp", "fp_country"] },
      { name: "value", type: "STRING", data: ["", "tls_fp", "tls_fp", "", "ja4-a", JSON.stringify(["ja4-a", "US"])] },
      { name: "truncated", type: "BOOLEAN", data: [false, false, false, false, false, false] },
      { name: "requests", type: "DOUBLE", data: [10, 0, 0, 0, 10, 10] },
      { name: "count", type: "DOUBLE", data: [0, 0, 0, pTypeCount, 0, 0] },
      { name: "total_bandwidth_bytes", type: "DOUBLE", data: [100, 0, 0, 0, 0, 0] },
    ],
  });

  it("dual-reads v3/v4, rejects v2/v5, merges minSampleProb, and emits _approx + sampling", async () => {
    expect(await decodeSecuritySummary(writeSecSummary([{ key: "flp_summary", value: "2" }]))).toBeNull();
    expect(await decodeSecuritySummary(writeSecSummary([{ key: "flp_summary", value: "5" }]))).toBeNull();

    const sV3 = (await decodeSecuritySummary(
      writeSecSummary([
        { key: "flp_summary", value: "3" },
        { key: "flp_summary_min_sample_prob", value: "0.5" },
      ]),
    ))!;
    const sV4 = (await decodeSecuritySummary(
      writeSecSummary([
        { key: "flp_summary", value: "4" },
        { key: "flp_summary_min_sample_prob", value: "0.25" },
      ], 10 - 5e-10),
    ))!;
    const sBad = (await decodeSecuritySummary(
      writeSecSummary([
        { key: "flp_summary", value: "4" },
        { key: "flp_summary_min_sample_prob", value: "1" },
      ], 9),
    ))!;
    expect(sV3.minSampleProb).toBe(0.5);
    expect(sV4.minSampleProb).toBe(0.25);
    expect(sBad.minSampleProb).toBeUndefined();

    const merged: SecurityRollup = {
      files: [
        { key: "v3", summary: sV3 },
        { key: "v4", summary: sV4 },
      ],
      dataFromMs: T0,
      dataThroughMs: T0 + HOUR,
    };
    const agg = await securityAggregatesFromRollup(merged, body({ sections: ["fingerprint_coverage"] }));
    expect(agg?._approx).toBe(true);
    expect(agg?.sampling).toEqual({ weighted: true, min_sample_prob: 0.25 });

    const unsampledAgg = await securityAggregatesFromRollup(
      { files: [{ key: "bad", summary: sBad }], dataFromMs: T0, dataThroughMs: T0 + HOUR },
      body({ sections: ["fingerprint_coverage"] }),
    );
    expect(unsampledAgg?._approx).toBeUndefined();
    expect(unsampledAgg?.sampling).toBeUndefined();

    const tiEps = threatIntelFromRollup({ files: [{ key: "v4", summary: sV4 }], dataFromMs: T0, dataThroughMs: T0 + HOUR });
    expect(tiEps?._approx).toBe(true);
    expect(tiEps?.sampling).toEqual({ weighted: true, min_sample_prob: 0.25 });
    expect(tiEps?.data[0]?.is_anonymized_proxy).toBe(false);

    const tiShort = threatIntelFromRollup({ files: [{ key: "bad", summary: sBad }], dataFromMs: T0, dataThroughMs: T0 + HOUR });
    expect(tiShort?.sampling).toBeUndefined();
    expect(tiShort?.data[0]?.is_anonymized_proxy).toBeNull();
  });
});

describe("r17 security preflight, single-pass decode, and rollup telemetry", () => {
  const STATUS_200 = { status: { mode: "include" as const, values: ["200"] } };

  function buildLargeLayoutBundle(groups: string[]): ArrayBuffer {
    const pad = "x".repeat(600 * 1024);
    const rows = groups.map((bundle, idx) => ({
      bundle,
      bucket: new Date(T0),
      field: bundle === "filtered_sec" ? "status:overview_bw" : "",
      value: bundle === "filtered_sec" ? JSON.stringify(["200", ""]) : bundle === "dim_totals" ? "filtered_sec" : "",
      truncated: false,
      count: BigInt(0),
      requests: BigInt(10),
      total_bandwidth_bytes: BigInt(100),
      payload: idx === 0 ? pad : "y",
    }));
    return parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: 1,
      kvMetadata: [
        { key: "flp_summary", value: "3" },
        { key: "flp_summary_layout", value: JSON.stringify({ v: 1, rg: groups.map((g) => [g]) }) },
      ],
      columnData: [
        { name: "bundle", type: "STRING", data: rows.map((r) => r.bundle) },
        { name: "bucket", type: "TIMESTAMP", data: rows.map((r) => r.bucket) },
        { name: "field", type: "STRING", data: rows.map((r) => r.field) },
        { name: "value", type: "STRING", data: rows.map((r) => r.value) },
        { name: "truncated", type: "BOOLEAN", data: rows.map((r) => r.truncated) },
        { name: "count", type: "INT64", data: rows.map((r) => r.count) },
        { name: "requests", type: "INT64", data: rows.map((r) => r.requests) },
        { name: "total_bandwidth_bytes", type: "INT64", data: rows.map((r) => r.total_bandwidth_bytes) },
        { name: "payload", type: "STRING", data: rows.map((r) => r.payload) },
      ],
    });
  }

  it("preflights requiredGroups across all bundles before fetching data ranges on healthy filtered_sec bundles", async () => {
    clearSecurityRollupCache();
    resetSharedFooterCache();
    const h0 = Date.UTC(2027, 0, 19, 0, 0, 0);
    const h1 = h0 + HOUR;
    const h2 = h1 + HOUR;
    const healthyBuf = buildLargeLayoutBundle(["filtered_sec", "dim_totals"]);
    const preR4Buf = buildLargeLayoutBundle(["overview", "dim_totals"]);
    expect(healthyBuf.byteLength).toBeGreaterThan(512 * 1024);
    expect(preR4Buf.byteLength).toBeGreaterThan(512 * 1024);

    const healthyKey = "processed/summary_bundle/request/year=2027/month=01/day=19/hour_bundle=00-c1-n1-ok.parquet";
    const preR4Key = "processed/summary_bundle/request/year=2027/month=01/day=19/hour_bundle=01-c1-n1-old.parquet";
    const rawFiles: ManifestFile[] = [
      { key: "raw/h0.parquet", start: new Date(h0).toISOString(), end: new Date(h1).toISOString(), size: 100, rows: 1 },
      { key: "raw/h1.parquet", start: new Date(h1).toISOString(), end: new Date(h2).toISOString(), size: 300 * 1024 * 1024, rows: 1 },
    ];
    const sumFiles: ManifestFile[] = [
      { key: healthyKey, start: new Date(h0).toISOString(), end: new Date(h1).toISOString(), size: healthyBuf.byteLength, rows: 10, kind: "hour", sources: 1, etag: '"r17-ok"' },
      { key: preR4Key, start: new Date(h1).toISOString(), end: new Date(h2).toISOString(), size: preR4Buf.byteLength, rows: 10, kind: "hour", sources: 1, etag: '"r17-old"' },
    ];
    const byKey: Record<string, ArrayBuffer> = { [healthyKey]: healthyBuf, [preR4Key]: preR4Buf };
    const rangesByKey = new Map<string, [number, number][]>();
    const derived = new Map<string, { bytes: ArrayBuffer; meta: string }>();
    const telemetrySamples: RollupTelemetry[] = [];
    const source = {
      cacheScope: "r17-preflight-mixed",
      onRollupTelemetry: (sample: RollupTelemetry) => telemetrySamples.push(sample),
      async fetchJson(url: string) {
        const params = new URL(url, "http://x").searchParams;
        if (params.get("view") === "summary") return fixturePage(sumFiles);
        return fixturePage(rawFiles);
      },
      async fetchFile(key: string) {
        return { bytes: byKey[key].slice(0), cached: false };
      },
      async hasFile() {
        return false;
      },
      async fetchRange(file: ManifestFile, start: number, end: number) {
        const list = rangesByKey.get(file.key) ?? [];
        list.push([start, end]);
        rangesByKey.set(file.key, list);
        return byKey[file.key].slice(start, end);
      },
      async readDerivedFile(key: string, identity: string) {
        const hit = derived.get(`${key}|${identity}`);
        return hit ? { byteLength: hit.bytes.byteLength, meta: hit.meta, bytes: async () => hit.bytes.slice(0) } : null;
      },
      async writeDerivedFile(key: string, identity: string, data: ArrayBuffer, meta: string) {
        derived.set(`${key}|${identity}`, { bytes: data.slice(0), meta });
      },
    };
    const footerStart = healthyBuf.byteLength - parquetMetadata(healthyBuf).metadata_length - 8;
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    try {
      const got = await securityFromRollup(
        PATH,
        { start_time: new Date(h0).toISOString(), end_time: new Date(h2).toISOString(), filters: STATUS_200, sections: ["req_size_dist"] },
        source,
      );
      expect(got).toBeNull();
      const healthyDataRanges = (rangesByKey.get(healthyKey) ?? []).filter(
        ([start, end]) => end !== healthyBuf.byteLength && start < footerStart,
      );
      expect(healthyDataRanges).toEqual([]);
      expect(telemetrySamples.length).toBeGreaterThan(0);
      expect(telemetrySamples.some((s) => s.rejectedCount === 1 && s.rejectedReason === "missing_parts" && s.replanCount === 1 && s.rejectedKinds?.hour === 1)).toBe(true);
    } finally {
      warn.mockRestore();
    }
  });

  it("decodes ip_sketch and string columns in a single readSummaryColumns pass and handles escaped status pairs", async () => {
    const hll = new Hll();
    hll.add("203.0.113.5");
    const escapedKey = JSON.stringify(["200", 'a"b\\c']);
    const buf = parquetWriteBuffer({
      kvMetadata: [{ key: "flp_summary", value: "3" }],
      columnData: [
        { name: "bundle", type: "STRING", data: ["filtered_sec", "filtered_sec"] },
        { name: "bucket", type: "TIMESTAMP", data: [new Date(T0), new Date(T0)] },
        { name: "field", type: "STRING", data: ["status:overview_bw", "status:tls_ciphers_sha_ip"] },
        { name: "value", type: "STRING", data: [JSON.stringify(["200", ""]), escapedKey] },
        { name: "truncated", type: "BOOLEAN", data: [false, false] },
        { name: "count", type: "INT64", data: [BigInt(0), BigInt(2)] },
        { name: "requests", type: "INT64", data: [BigInt(2), BigInt(2)] },
        { name: "total_bandwidth_bytes", type: "INT64", data: [BigInt(200), BigInt(0)] },
        { name: "ip_sketch", type: "BYTE_ARRAY", data: [null, hll.toBytes()] },
      ],
    });
    const spy = vi.spyOn(summaryProjectionModule, "readSummaryColumns");
    try {
      const decoded = await decodeSecuritySummary(buf);
      expect(spy).toHaveBeenCalledTimes(1);
      expect(decoded?.filteredSec?.overview.get("200")).toEqual({ requests: 2, bandwidth: 200 });
      expect(decoded?.filteredSec?.ipSketches.get("tls_ciphers_sha")?.get("200")?.get('a"b\\c')?.count()).toBeCloseTo(1, 0);
    } finally {
      spy.mockRestore();
    }
  });

  it("emits onRollupTelemetry on successful securityFromRollup reads", async () => {
    clearSecurityRollupCache();
    const samples: RollupTelemetry[] = [];
    const base = fixtureSource(
      [fixturePage(RUST_RAW)],
      SYNTH,
      { json: [], files: [] },
      [fixturePage(RUST_HOURS)],
    );
    const got = await securityFromRollup(
      PATH,
      body({ sections: ["req_size_dist"] }),
      { ...base, cacheScope: "r17-sec-telemetry-ok", onRollupTelemetry: (sample) => samples.push(sample) },
    );
    expect(got).not.toBeNull();
    expect(samples.length).toBeGreaterThanOrEqual(1);
    const totalDecode = samples.reduce((sum, s) => sum + s.decodeMs, 0);
    const totalMerge = samples.reduce((sum, s) => sum + s.mergeMs, 0);
    expect(totalDecode).toBeGreaterThanOrEqual(0);
    expect(totalMerge).toBeGreaterThanOrEqual(0);
    expect(samples.every((s) => s.rejectedCount === 0 && s.rejectedReason === null)).toBe(true);
  });

  it("reports wall-clock union for concurrent fetchWaitMs and cacheLookupMs instead of summing overlaps", async () => {
    clearSecurityRollupCache();
    resetSharedFooterCache();
    const h0 = Date.UTC(2027, 0, 21, 0, 0, 0);
    const count = 6;
    const hEnd = h0 + count * HOUR;
    const bundleBuf = buildLargeLayoutBundle(["filtered_sec", "dim_totals"]);
    const sumFiles: ManifestFile[] = Array.from({ length: count }, (_, idx) => {
      const s = h0 + idx * HOUR;
      return {
        key: `processed/summary_bundle/request/year=2027/month=01/day=21/hour_bundle=${String(idx).padStart(2, "0")}-c1-n1-ok.parquet`,
        start: new Date(s).toISOString(),
        end: new Date(s + HOUR).toISOString(),
        size: bundleBuf.byteLength,
        rows: 10,
        kind: "hour" as const,
        sources: 1,
        etag: `"r18-par-${idx}"`,
      };
    });
    let arrivedHasFile = 0;
    let releaseHasFile!: () => void;
    const hasFileBarrier = new Promise<void>((resolve) => {
      releaseHasFile = resolve;
    });
    let arrivedProbe = 0;
    let releaseProbe!: () => void;
    const probeBarrier = new Promise<void>((resolve) => {
      releaseProbe = resolve;
    });
    const probeDurations: number[] = [];
    const cacheDurations: number[] = [];
    const telemetrySamples: RollupTelemetry[] = [];
    const derived = new Map<string, { bytes: ArrayBuffer; meta: string }>();
    const source = {
      cacheScope: "r18-sec-parallel-telemetry",
      onRollupTelemetry: (sample: RollupTelemetry) => telemetrySamples.push(sample),
      async fetchJson(url: string) {
        const params = new URL(url, "http://x").searchParams;
        if (params.get("view") === "summary") return fixturePage(sumFiles);
        return fixturePage([]);
      },
      async fetchFile() {
        return { bytes: bundleBuf.slice(0), cached: false };
      },
      async hasFile() {
        const t0 = performance.now();
        arrivedHasFile += 1;
        if (arrivedHasFile === count) setTimeout(releaseHasFile, 40);
        await hasFileBarrier;
        cacheDurations.push(performance.now() - t0);
        return false;
      },
      async fetchRange(_file: ManifestFile, start: number, end: number) {
        const t0 = performance.now();
        arrivedProbe += 1;
        if (arrivedProbe === count) setTimeout(releaseProbe, 60);
        await probeBarrier;
        probeDurations.push(performance.now() - t0);
        return bundleBuf.slice(start, end);
      },
      async readDerivedFile(key: string, identity: string) {
        const hit = derived.get(`${key}|${identity}`);
        return hit ? { byteLength: hit.bytes.byteLength, meta: hit.meta, bytes: async () => hit.bytes.slice(0) } : null;
      },
      async writeDerivedFile(key: string, identity: string, data: ArrayBuffer, meta: string) {
        derived.set(`${key}|${identity}`, { bytes: data.slice(0), meta });
      },
    };
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    try {
      const wallStart = performance.now();
      await securityFromRollup(
        PATH,
        {
          start_time: new Date(h0).toISOString(),
          end_time: new Date(hEnd).toISOString(),
          filters: STATUS_200,
          sections: ["req_size_dist"],
        },
        source,
      );
      const wallMs = performance.now() - wallStart;
      const totalFetchWaitMs = telemetrySamples.reduce((sum, s) => sum + s.fetchWaitMs, 0);
      const totalCacheLookupMs = telemetrySamples.reduce((sum, s) => sum + s.cacheLookupMs, 0);
      const summedProbes = probeDurations.reduce((sum, d) => sum + d, 0);
      const summedCache = cacheDurations.reduce((sum, d) => sum + d, 0);
      expect(probeDurations.length).toBeGreaterThanOrEqual(count);
      expect(cacheDurations.length).toBeGreaterThanOrEqual(count);
      expect(totalFetchWaitMs).toBeGreaterThanOrEqual(50);
      expect(totalFetchWaitMs).toBeLessThanOrEqual(wallMs + 10);
      expect(totalFetchWaitMs).toBeLessThan(summedProbes * 0.6);
      expect(totalCacheLookupMs).toBeGreaterThanOrEqual(30);
      expect(totalCacheLookupMs).toBeLessThanOrEqual(wallMs + 10);
      expect(totalCacheLookupMs).toBeLessThan(summedCache * 0.6);
    } finally {
      warn.mockRestore();
    }
  });

  it("records rollup telemetry on invalid_range, manifest_incomplete, and filtered breakdown recovery", async () => {
    clearSecurityRollupCache();
    const invalidTelemetry: RollupTelemetry[] = [];
    const invalidOut = await securityFromRollup(
      PATH,
      { start_time: "bad", end_time: "worse", sections: ["req_size_dist"] },
      {
        fetchJson: async () => fixturePage([]),
        fetchFile: async () => ({ bytes: new ArrayBuffer(0), cached: false }),
        onRollupTelemetry: (sample) => invalidTelemetry.push(sample),
      },
    );
    expect(invalidOut).toBeNull();
    expect(invalidTelemetry).toHaveLength(1);
    expect(invalidTelemetry[0].rejectedCount).toBe(1);
    expect(invalidTelemetry[0].rejectedReason).toBe("missing_parts");

    const incompleteTelemetry: RollupTelemetry[] = [];
    const incompleteOut = await securityFromRollup(
      PATH,
      body({ sections: ["req_size_dist"] }),
      {
        cacheScope: "r24-incomplete",
        fetchJson: async () => ({ files: [], next_cursor: null, complete: true }),
        fetchFile: async () => ({ bytes: new ArrayBuffer(0), cached: false }),
        onRollupTelemetry: (sample) => incompleteTelemetry.push(sample),
      },
      undefined,
      undefined,
      {
        rollupManifest: {
          raw: { files: [], complete: false },
          summaries: { files: [], complete: true },
        },
      },
    );
    expect(incompleteOut).toBeNull();
    expect(incompleteTelemetry.some((s) => s.rejectedCount === 1 && s.rejectedReason === "missing_parts")).toBe(true);

    const h0 = Date.UTC(2027, 0, 22, 0, 0, 0);
    const h1 = h0 + HOUR;
    const rawFallback = vi.fn(async () => new Map([[0, {
      fields: new Map([["tls_cipher", new Map([["TLS_AES_128_GCM_SHA256", 2], ["TLS_CHACHA20_POLY1305_SHA256", 1]])]]),
      totals: new Map([["tls_cipher", { count: 3, truncated: false }]]),
      ipSketches: new Map([["tls_cipher", new Map([["TLS_AES_128_GCM_SHA256", new Hll()], ["TLS_CHACHA20_POLY1305_SHA256", new Hll()]])]]),
      ipCoverage: new Map([["tls_cipher", true]]),
    }]]));
    const truncatedBuf = parquetWriteBuffer({
      kvMetadata: [{ key: "flp_summary", value: "3" }],
      columnData: [
        { name: "bundle", type: "STRING", data: ["pivot_totals", "slice_overview", "slice_totals", "slice_fields", "dim_totals", "dim_totals"] },
        { name: "bucket", type: "TIMESTAMP", data: Array(6).fill(new Date(h0)) },
        { name: "pivot", type: "STRING", data: ["status", "status", "status", "status", null, null] },
        { name: "pivot_value", type: "STRING", data: [null, "200", "200", "200", null, null] },
        { name: "field", type: "STRING", data: [null, null, "tls_cipher", "tls_cipher", "status:overview_bw", "status:tls_cipher_ip"] },
        { name: "value", type: "STRING", data: [null, null, null, "TLS_AES_128_GCM_SHA256", "filtered_sec", "filtered_sec"] },
        { name: "truncated", type: "BOOLEAN", data: [false, null, true, null, false, false] },
        { name: "count", type: "INT64", data: [BigInt(3), null, BigInt(3), BigInt(2), null, null] },
        { name: "requests", type: "INT64", data: [null, BigInt(3), null, null, BigInt(3), BigInt(1)] },
      ],
    });
    const decodedTrunc = (await decodeSecuritySummary(truncatedBuf))!;
    const bdOut = await securityAggregatesFromRollup(
      { files: [{ key: "hour_bundle=00.parquet", summary: decodedTrunc }], dataFromMs: h0, dataThroughMs: h1 },
      { start_time: new Date(h0).toISOString(), end_time: new Date(h1).toISOString(), filters: STATUS_200, sections: ["tls_ciphers"] },
      undefined,
      rawFallback,
    );
    expect(bdOut).not.toBeNull();
    expect(rawFallback).toHaveBeenCalledTimes(1);
    expect(rawFallback).toHaveBeenCalledWith(expect.any(Array), "200");
    expect(bdOut!.tls_ciphers?.[0].share_pct).toBe(66.67);
  });
});
