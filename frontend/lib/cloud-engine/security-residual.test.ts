// @vitest-environment node
import { parquetWriteBuffer } from "hyparquet-writer";
import { describe, expect, it, vi } from "vitest";
import { clearManifestCache, type ManifestFile } from "./dashboard/manifest";
import { wholeFileIdentity } from "./dashboard/projected-read";
import type { SummaryProjectionSource } from "./dashboard/summary-projection";
import { LARGE_WHOLE_MIN_BYTES } from "./fetch-lanes";
import { toFiniteNumber } from "./residual-primitives";
import {
  matchesStatus,
  readBreakdownFieldsForEntries,
  readFilteredSecurityEntries,
  readSecurityResidual,
  readTlsPopulatedForIntervals,
  SECURITY_RESIDUAL_MAX_BYTES,
  toNum,
} from "./security-residual";
import { planSummaryFirstRollup } from "./dashboard/rollup-query";

const INVALID_DATE = new Date(Number.NaN);

describe("security-residual toNum", () => {
  it.each<[string, unknown, number | null, number | null]>([
    ["bigint", BigInt(42), 42, 42],
    ["number", 1.5, 1.5, 1.5],
    ["NaN", Number.NaN, null, null],
    ["Infinity", Number.POSITIVE_INFINITY, null, null],
    ["valid Date", new Date(1_700_000_000_000), 1_700_000_000_000, 1_700_000_000_000],
    ["invalid Date", INVALID_DATE, Number.NaN, null],
    ["empty string", "", null, null],
    ["blank string", "  ", 0, null],
    ["padded number string", " 12 ", 12, 12],
    ["exponent string", "1e3", 1000, 1000],
    ["hex string", "0x10", 16, 16],
    ["non-numeric string", "abc", null, null],
    ["null", null, null, null],
    ["undefined", undefined, null, null],
    ["boolean", true, null, null],
    ["object", { valueOf: () => 3 }, null, null],
  ])("%s", (_label, value, own, shared) => {
    expect(toNum(value)).toBe(own);
    expect(toFiniteNumber(value)).toBe(shared);
  });
});

describe("security-residual whole-file cache identity", () => {
  const t0 = Date.UTC(2026, 11, 22, 10, 0, 0);
  const t1 = t0 + 3_600_000;
  const parquetBytes = parquetWriteBuffer({
    columnData: [
      { name: "timestamp", type: "TIMESTAMP", data: [new Date(t0 + 1_000)] },
      { name: "ts_ms", type: "INT64", data: [BigInt(t0 + 1_000)] },
      { name: "tls_ciphers_sha", type: "STRING", data: ["abc123"] },
    ],
  });

  function makeSource(cacheScope: string, cached: boolean) {
    const calls: string[] = [];
    const hasFile = vi.fn<NonNullable<SummaryProjectionSource["hasFile"]>>(async (key) => {
      calls.push(`hasFile:${key}`);
      return cached;
    });
    const fetchFile = vi.fn<SummaryProjectionSource["fetchFile"]>(async (key) => {
      calls.push(`fetchFile:${key}`);
      return { bytes: parquetBytes.slice(0), cached };
    });
    const source: SummaryProjectionSource = { cacheScope, hasFile, fetchFile };
    return { source, hasFile, fetchFile, calls };
  }

  it.each([
    { label: "small uncached", size: parquetBytes.byteLength, cached: false, expectedPriority: undefined },
    { label: "large cached", size: LARGE_WHOLE_MIN_BYTES + 1, cached: true, expectedPriority: "low" as const },
  ])("passes identity, expectedEtag, and checks hasFile in readSecurityResidual ($label)", async ({ size, cached, expectedPriority }) => {
    const file: ManifestFile = {
      key: `raw/residual-${size}.parquet`,
      start: new Date(t0).toISOString(),
      end: new Date(t1).toISOString(),
      size,
      rows: 1,
      etag: '"etag-res-1"',
    };
    const cacheScope = "svc-residual-scope";
    const expectedIdentity = wholeFileIdentity(cacheScope, file);
    const expectedMode = {
      identity: expectedIdentity,
      expectedEtag: file.etag,
      ...(expectedPriority ? { priority: expectedPriority } : {}),
    };
    const { source, hasFile, fetchFile, calls } = makeSource(cacheScope, cached);

    const out = await readSecurityResidual(
      source,
      [file],
      t0,
      t1,
      undefined,
      new AbortController().signal,
      () => {},
    );
    expect(out).toHaveLength(1);
    expect(out[0].summary.requests).toBe(1);
    expect(hasFile).toHaveBeenCalledWith(file.key, { identity: expectedIdentity, expectedEtag: file.etag });
    expect(fetchFile).toHaveBeenCalledWith(file.key, expect.any(AbortSignal), expectedMode);
    expect(calls).toEqual([`hasFile:${file.key}`, `fetchFile:${file.key}`]);
  });

  it("passes identity, expectedEtag, and checks hasFile in readTlsPopulatedForIntervals", async () => {
    const file: ManifestFile = {
      key: "raw/tls-fallback.parquet",
      start: new Date(t0).toISOString(),
      end: new Date(t1).toISOString(),
      size: parquetBytes.byteLength,
      rows: 1,
      etag: '"etag-tls-1"',
    };
    const cacheScope = "svc-tls-scope";
    const expectedIdentity = wholeFileIdentity(cacheScope, file);
    const { source, hasFile, fetchFile, calls } = makeSource(cacheScope, false);

    const count = await readTlsPopulatedForIntervals(
      source,
      [{ covers: [file] }],
      [file],
      t0,
      t1,
      "tls_ciphers_sha",
      new AbortController().signal,
    );
    expect(count).toBe(1);
    expect(hasFile).toHaveBeenCalledWith(file.key, { identity: expectedIdentity, expectedEtag: file.etag });
    expect(fetchFile).toHaveBeenCalledWith(file.key, expect.any(AbortSignal), {
      identity: expectedIdentity,
      expectedEtag: file.etag,
    });
    expect(calls).toEqual([`hasFile:${file.key}`, `fetchFile:${file.key}`]);
  });

  it("fetches view=raw when rawFiles omits a covered summaryFirst bundle instead of returning null or 0", async () => {
    const bundle: ManifestFile = {
      key: "processed/summary_bundle/request/year=2026/month=12/day=22/hour_bundle=10-c1-n2-h1.parquet",
      start: new Date(t0).toISOString(),
      end: new Date(t1).toISOString(),
      size: 512,
      rows: 2,
      kind: "hour",
    };
    const otherHourRaw: ManifestFile = {
      key: "raw/hour11.parquet",
      start: new Date(t1).toISOString(),
      end: new Date(t1 + 3_600_000).toISOString(),
      size: 512,
      rows: 1,
    };
    const rawH10: ManifestFile = {
      key: "raw/hour10.parquet",
      start: new Date(t0).toISOString(),
      end: new Date(t1).toISOString(),
      size: parquetBytes.byteLength,
      rows: 1,
      etag: '"etag-h10"',
    };
    const fetchJsonUrls: string[] = [];
    const fetchedKeys: string[] = [];
    const source = {
      cacheScope: "svc-tls-summary-first",
      fetchJson: async (url: string) => {
        fetchJsonUrls.push(url);
        return { files: [rawH10], next_cursor: null, complete: true };
      },
      fetchFile: async (key: string) => {
        fetchedKeys.push(key);
        return { bytes: parquetBytes.slice(0), cached: false };
      },
    };

    // Empty rawFiles (fully bundled summaryFirst window)
    const fromEmpty = await readTlsPopulatedForIntervals(
      source,
      [{ covers: [bundle] }],
      [],
      t0 + 500,
      t1 - 500,
      "tls_ciphers_sha",
      new AbortController().signal,
    );
    expect(fromEmpty).toBe(1);
    expect(fetchJsonUrls.length).toBe(1);
    expect(fetchJsonUrls[0]).not.toContain("summaries=1");
    expect(fetchedKeys).toEqual([rawH10.key]);

    // Non-empty rawFiles containing only a different hour must NOT silently return 0.
    clearManifestCache();
    fetchJsonUrls.length = 0;
    fetchedKeys.length = 0;
    const partialSource = {
      cacheScope: "svc-tls-summary-first-partial",
      fetchJson: async (url: string) => {
        fetchJsonUrls.push(url);
        return { files: [rawH10], next_cursor: null, complete: true };
      },
      fetchFile: async (key: string) => {
        fetchedKeys.push(key);
        return { bytes: parquetBytes.slice(0), cached: false };
      },
    };
    const fromPartial = await readTlsPopulatedForIntervals(
      partialSource,
      [{ covers: [bundle] }],
      [otherHourRaw],
      t0,
      t1,
      "tls_ciphers_sha",
      new AbortController().signal,
    );
    expect(fromPartial).toBe(1);
    expect(fetchJsonUrls.length).toBe(1);
    expect(fetchedKeys).toEqual([rawH10.key]);

    // Without fetchJson, missing coverage must return null rather than silently returning 0.
    const withoutFetchJson = await readTlsPopulatedForIntervals(
      { fetchFile: source.fetchFile },
      [{ covers: [bundle] }],
      [otherHourRaw],
      t0,
      t1,
      "tls_ciphers_sha",
      new AbortController().signal,
    );
    expect(withoutFetchJson).toBeNull();
  });

  it("rebuilds exact breakdown counts and HLL IP sketches in readBreakdownFieldsForEntries and refuses client_ip", async () => {
    const rawBuf = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(t0 + 1_000), new Date(t0 + 2_000), new Date(t0 + 3_000)] },
        { name: "ts_ms", type: "INT64", data: [BigInt(t0 + 1_000), BigInt(t0 + 2_000), BigInt(t0 + 3_000)] },
        { name: "ip", type: "STRING", data: ["1.1.1.1", "2.2.2.2", "3.3.3.3"] },
        { name: "tls_ciphers_sha", type: "STRING", data: ["sha-a", "sha-a", ""] },
      ],
    });
    const rawFile: ManifestFile = {
      key: "raw/bd-h10.parquet",
      start: new Date(t0).toISOString(),
      end: new Date(t1).toISOString(),
      size: rawBuf.byteLength,
      rows: 3,
      etag: '"etag-bd"',
    };
    const bundle: ManifestFile = {
      key: "processed/summary_bundle/request/year=2026/month=12/day=22/hour_bundle=10-c1-n3-h1.parquet",
      start: new Date(t0).toISOString(),
      end: new Date(t1).toISOString(),
      size: 256,
      rows: 3,
      kind: "hour",
    };
    const fetchJson = vi.fn(async () => ({ files: [rawFile], next_cursor: null, complete: true }));
    const fetchFile = vi.fn(async () => ({ bytes: rawBuf.slice(0), cached: false }));
    const recovered = await readBreakdownFieldsForEntries(
      { cacheScope: "bd-test", fetchJson, fetchFile },
      [{ entry: { covers: [bundle] }, fields: ["tls_ciphers_sha"] }],
      [],
      t0,
      t1,
      new AbortController().signal,
    );
    expect(recovered).not.toBeNull();
    const patch = recovered!.get(0)!;
    expect(patch.ipCoverage.get("tls_ciphers_sha")).toBe(true);
    expect(patch.totals.get("tls_ciphers_sha")).toEqual({ count: 3, truncated: false });
    expect(patch.fields.get("tls_ciphers_sha")?.get("sha-a")).toBe(2);
    expect(patch.fields.get("tls_ciphers_sha")?.get("")).toBe(1);
    expect(patch.ipSketches.get("tls_ciphers_sha")?.get("sha-a")?.count()).toBe(2);
    expect(patch.ipSketches.get("tls_ciphers_sha")?.has("")).toBe(false);
    expect(fetchJson).toHaveBeenCalledTimes(1);

    const customIpBuf = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(t0 + 1_000)] },
        { name: "ts_ms", type: "INT64", data: [BigInt(t0 + 1_000)] },
        { name: "ip", type: "STRING", data: ["1.1.1.1"] },
        { name: "client_ip", type: "STRING", data: ["9.9.9.9"] },
        { name: "tls_ciphers_sha", type: "STRING", data: ["sha-a"] },
      ],
    });
    const refused = await readBreakdownFieldsForEntries(
      {
        cacheScope: "bd-client-ip",
        fetchJson,
        fetchFile: async () => ({ bytes: customIpBuf.slice(0), cached: false }),
      },
      [{ entry: { covers: [bundle] }, fields: ["tls_ciphers_sha"] }],
      [],
      t0,
      t1,
      new AbortController().signal,
    );
    expect(refused).toBeNull();
  });
});

describe("SECURITY_RESIDUAL_MAX_BYTES", () => {
  it("matches the 256 MiB residual budget and keeps 32-256 MiB residual plans summary-first", () => {
    expect(SECURITY_RESIDUAL_MAX_BYTES).toBe(256 * 1024 * 1024);

    const t0 = Date.UTC(2026, 11, 22, 10, 0, 0);
    const t1 = t0 + 3_600_000;
    const t2 = t1 + 3_600_000;
    const sumKey = "processed/summary_bundle/request/year=2026/month=12/day=22/hour_bundle=10-c1-n10-h1.parquet";
    const summaryFiles: ManifestFile[] = [
      { key: sumKey, start: new Date(t0).toISOString(), end: new Date(t1).toISOString(), size: 1024, rows: 10, kind: "hour", sources: 1 },
    ];
    const residualBytes = 40 * 1024 * 1024;
    const rawFiles: ManifestFile[] = [
      { key: "raw/hour10.parquet", start: new Date(t0).toISOString(), end: new Date(t1).toISOString(), size: 2048, rows: 10 },
      { key: "raw/hour11.parquet", start: new Date(t1).toISOString(), end: new Date(t2).toISOString(), size: residualBytes, rows: 100 },
    ];

    const plan = planSummaryFirstRollup(rawFiles, summaryFiles, t0, t2, {
      residualBytes: SECURITY_RESIDUAL_MAX_BYTES,
    });
    expect(plan).not.toBeNull();
    expect(plan!.files.map((use) => use.file.key)).toEqual([sumKey]);
    expect(plan!.residual?.map((file) => file.key)).toEqual(["raw/hour11.parquet"]);

    const overBudget = planSummaryFirstRollup(
      [rawFiles[0], { ...rawFiles[1], size: SECURITY_RESIDUAL_MAX_BYTES + 1 }],
      summaryFiles,
      t0,
      t2,
      { residualBytes: SECURITY_RESIDUAL_MAX_BYTES },
    );
    expect(overBudget).toBeNull();
  });
});

describe("security-residual filtered status recovery", () => {
  const t0 = Date.UTC(2026, 11, 22, 10, 0, 0);
  const t1 = t0 + 3_600_000;

  it("matches exact integer status values across bigint, number, and string inputs", () => {
    expect(matchesStatus(BigInt(200), "200")).toBe(true);
    expect(matchesStatus(200, "200")).toBe(true);
    expect(matchesStatus("200", "200")).toBe(true);
    expect(matchesStatus(BigInt(404), "200")).toBe(false);
    expect(matchesStatus(200.5, "200")).toBe(false);
    expect(matchesStatus(null, "200")).toBe(false);
    expect(matchesStatus(undefined, "200")).toBe(false);
    expect(matchesStatus("200x", "200")).toBe(false);
  });

  it("pushes statusFilter down in readTlsPopulatedForIntervals and readBreakdownFieldsForEntries", async () => {
    const rawBuf = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(t0 + 1_000), new Date(t0 + 2_000), new Date(t0 + 3_000)] },
        { name: "ts_ms", type: "INT64", data: [BigInt(t0 + 1_000), BigInt(t0 + 2_000), BigInt(t0 + 3_000)] },
        { name: "status", type: "INT64", data: [BigInt(200), BigInt(404), BigInt(200)] },
        { name: "ip", type: "STRING", data: ["1.1.1.1", "2.2.2.2", "3.3.3.3"] },
        { name: "tls_ciphers_sha", type: "STRING", data: ["sha-200", "sha-404", ""] },
      ],
    });
    const rawFile: ManifestFile = {
      key: "raw/status-push.parquet",
      start: new Date(t0).toISOString(),
      end: new Date(t1).toISOString(),
      size: rawBuf.byteLength,
      rows: 3,
    };
    const source: SummaryProjectionSource = {
      cacheScope: "sec-res-status-push",
      fetchFile: async () => ({ bytes: rawBuf.slice(0), cached: false }),
    };

    const tlsPopulated = await readTlsPopulatedForIntervals(
      source,
      [{ covers: [rawFile] }],
      [rawFile],
      t0,
      t1,
      "tls_ciphers_sha",
      new AbortController().signal,
      "200",
    );
    expect(tlsPopulated).toBe(1);

    const bd = await readBreakdownFieldsForEntries(
      source,
      [{ entry: { covers: [rawFile] }, fields: ["tls_ciphers_sha"] }],
      [rawFile],
      t0,
      t1,
      new AbortController().signal,
      "200",
    );
    const patch = bd!.get(0)!;
    expect(patch.totals.get("tls_ciphers_sha")).toEqual({ count: 2, truncated: false });
    expect(patch.fields.get("tls_ciphers_sha")?.get("sha-200")).toBe(1);
    expect(patch.fields.get("tls_ciphers_sha")?.get("")).toBe(1);
    expect(patch.fields.get("tls_ciphers_sha")?.has("sha-404")).toBe(false);
    expect(patch.ipSketches.get("tls_ciphers_sha")?.get("sha-200")?.count()).toBe(1);

    const noStatusBuf = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(t0 + 1_000)] },
        { name: "ts_ms", type: "INT64", data: [BigInt(t0 + 1_000)] },
        { name: "ip", type: "STRING", data: ["1.1.1.1"] },
        { name: "tls_ciphers_sha", type: "STRING", data: ["sha-200"] },
      ],
    });
    const noStatusSource: SummaryProjectionSource = {
      cacheScope: "sec-res-no-status",
      fetchFile: async () => ({ bytes: noStatusBuf.slice(0), cached: false }),
    };
    expect(
      await readTlsPopulatedForIntervals(
        noStatusSource,
        [{ covers: [rawFile] }],
        [rawFile],
        t0,
        t1,
        "tls_ciphers_sha",
        new AbortController().signal,
        "200",
      ),
    ).toBe(0);
  });

  it("rebuilds filtered security entries with exact buckets, custom column flags, missing-ip refusal, and residual covers", async () => {
    const rawBuf = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(t0 + 60_000), new Date(t0 + 120_000)] },
        { name: "ts_ms", type: "INT64", data: [BigInt(t0 + 60_000), BigInt(t0 + 120_000)] },
        { name: "status", type: "INT64", data: [BigInt(200), BigInt(500)] },
        { name: "ip", type: "STRING", data: ["10.0.0.1", "10.0.0.9"] },
        { name: "resp_bytes", type: "INT64", data: [BigInt(400), BigInt(999)] },
        { name: "req_header_bytes", type: "INT64", data: [BigInt(0), BigInt(4096)] },
        { name: "conn_requests", type: "INT64", data: [BigInt(0), BigInt(5)] },
        { name: "ua", type: "STRING", data: ["Mozilla/5.0", "BadBot/1.0"] },
        { name: "referer", type: "STRING", data: ["https://www.google.com/search?q=x", null] },
        { name: "tls_ciphers_sha", type: "STRING", data: ["sha-200", "sha-500"] },
        { name: "tls_cipher", type: "STRING", data: ["TLS_AES_128_GCM_SHA256", "TLS_AES_256_GCM_SHA384"] },
        { name: "p_type", type: "STRING", data: ["vpn", "tor"] },
        { name: "is_ipv6", type: "BOOLEAN", data: [true, false] },
      ],
    });
    const rawFile: ManifestFile = {
      key: "raw/filtered-entry.parquet",
      start: new Date(t0).toISOString(),
      end: new Date(t1).toISOString(),
      size: rawBuf.byteLength,
      rows: 2,
    };
    const source: SummaryProjectionSource = {
      cacheScope: "sec-res-filtered-entry",
      fetchFile: async () => ({ bytes: rawBuf.slice(0), cached: false }),
    };

    const residual = await readSecurityResidual(
      source,
      [rawFile],
      t0,
      t1,
      undefined,
      new AbortController().signal,
      () => {},
    );
    expect(residual[0].covers).toHaveLength(1);
    expect(residual[0].covers?.[0].key).toBe(rawFile.key);

    const sections = new Set([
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
    ] as const);
    const recovered = await readFilteredSecurityEntries(
      source,
      [{ key: "hour_bundle=10.parquet", covers: [rawFile], summary: residual[0].summary }],
      [rawFile],
      t0,
      t1,
      "200",
      sections,
      new AbortController().signal,
    );
    const s = recovered!.get(0)!.summary;
    expect(s.requests).toBe(1);
    expect(s.bandwidth).toBe(400);
    expect(s.bins.get("req_header_size")?.get("0-256B")?.get(0)).toBe(1);
    expect(s.bins.has("conn_reuse")).toBe(false);
    expect(s.headerIp.get("10.0.0.1")).toBe(0);
    expect(s.ipSketches.get("tls_ciphers_sha")?.get("sha-200")?.count()).toBe(1);
    expect(s.ipSketches.get("tls_cipher")?.get("TLS_AES_128_GCM_SHA256")?.count()).toBe(1);
    expect(s.ipSketches.get("_ref_stem")?.get("google")?.count()).toBe(1);
    expect(s.fields.get("p_type")?.get("vpn")).toBe(1);
    expect(s.fields.get("is_ipv6")?.get("true")).toBe(1);

    const customProxyBuf = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(t0 + 60_000)] },
        { name: "ts_ms", type: "INT64", data: [BigInt(t0 + 60_000)] },
        { name: "status", type: "INT64", data: [BigInt(200)] },
        { name: "p_type", type: "STRING", data: ["vpn"] },
        { name: "proxy_type", type: "STRING", data: ["custom"] },
      ],
    });
    const proxyFlagged = await readFilteredSecurityEntries(
      { cacheScope: "sec-res-proxy-custom", fetchFile: async () => ({ bytes: customProxyBuf.slice(0), cached: false }) },
      [{ key: "hour_bundle=10.parquet", covers: [rawFile], summary: residual[0].summary }],
      [rawFile],
      t0,
      t1,
      "200",
      new Set(["proxy_dist"] as const),
      new AbortController().signal,
    );
    expect(proxyFlagged!.get(0)!.summary.totals.has("proxy_type")).toBe(true);

    const noIpBuf = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(t0 + 60_000)] },
        { name: "ts_ms", type: "INT64", data: [BigInt(t0 + 60_000)] },
        { name: "status", type: "INT64", data: [BigInt(200)] },
        { name: "tls_ciphers_sha", type: "STRING", data: ["sha-200"] },
      ],
    });
    const refused = await readFilteredSecurityEntries(
      { cacheScope: "sec-res-no-ip", fetchFile: async () => ({ bytes: noIpBuf.slice(0), cached: false }) },
      [{ key: "hour_bundle=10.parquet", covers: [rawFile], summary: residual[0].summary }],
      [rawFile],
      t0,
      t1,
      "200",
      new Set(["tls_fingerprints"] as const),
      new AbortController().signal,
    );
    expect(refused).toBeNull();
  });
});

describe("security residual pipelining", () => {
  it("reads multiple residual files concurrently while preserving serialized aggregation", async () => {
    const t0 = Date.parse("2026-01-01T00:00:00.000Z");
    const files = Array.from({ length: 10 }, (_, i) => ({
      key: `raw/sec-${i}.parquet`,
      start: new Date(t0 + i * 60_000).toISOString(),
      end: new Date(t0 + (i + 1) * 60_000).toISOString(),
      size: 100,
      rows: 1,
      etag: `"se${i}"`,
    }));
    const bufs = new Map(files.map((f, i) => [f.key, parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(t0 + i * 60_000 + 1000)] },
        { name: "ts_ms", type: "INT64", data: [BigInt(t0 + i * 60_000 + 1000)] },
        { name: "status", type: "INT64", data: [BigInt(200)] },
        { name: "ip", type: "STRING", data: [`192.0.2.${i + 1}`] },
      ],
    })]));
    let activeFetches = 0;
    let maxActiveFetches = 0;
    const out = await readSecurityResidual(
      {
        cacheScope: "sec-pipe-test",
        fetchFile: async (key) => {
          activeFetches++;
          maxActiveFetches = Math.max(maxActiveFetches, activeFetches);
          await new Promise((r) => setTimeout(r, 15));
          activeFetches--;
          return { bytes: bufs.get(key)!.slice(0), cached: false };
        },
      },
      files,
      t0,
      t0 + 10 * 60_000,
      undefined,
      new AbortController().signal,
      () => {},
    );
    expect(maxActiveFetches).toBe(8);
    expect(out.reduce((s, e) => s + e.summary.requests, 0)).toBe(10);
  });
});
