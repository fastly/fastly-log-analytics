// @vitest-environment node
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
  CloudBudgetError,
  cloudFileSource,
  ensureCloudRange,
  packFileChunks,
  resetRangeLoaderCache,
  scopedFetchJson,
} from "./range-loader";
import {
  clearManifestCache,
  fetchManifest,
  filesOverlapping,
  IncompleteManifestError,
  observeManifestCommit,
  type ManifestFile,
} from "./dashboard/manifest";
import { drainCatalogManifestStore, ManifestRequestError } from "./dashboard/catalog-manifest";
import { manifestSnapshotUrl } from "./dashboard/manifest-store";
import { getDuckDBEngine } from "./dashboard/duckdb";
import { cloudLoadingStore } from "./loading-progress";
import { fixtureSourceMarker, parquetFixture } from "./dashboard/test-fixtures";
import { parquetWriteBuffer } from "hyparquet-writer";
import { cloudRumAnalytics, cloudRumLiveEvents, cloudRumUsage } from "./rum-wire";
import { executePerformanceAggregates } from "./performance";
import { handleCloudAnalyticalRequest } from "./adapter";

const settings = vi.hoisted(() => ({ ids: new Set<string>(), asked: [] as (string | undefined)[] }));
vi.mock("./active-log-fields", () => ({
  cloudActiveLogFieldIds: vi.fn(async (serviceId: string | undefined) => {
    settings.asked.push(serviceId);
    return settings.ids;
  }),
}));
import { handleInsightAvailability, INSIGHT_DEFINITIONS } from "./insights";
import * as sqlBuilder from "../sqlBuilder";
import { insightsBaselineFromRollup, insightsFromRollup } from "./insights-rollup";
import { clearRollupQueryCache, emptyAgg, mergeRollups } from "./dashboard/rollup-query";
import { dashboardManifestCacheScope } from "./dashboard/sources";
import {
  MAX_PASS1_FALLBACK_RANGES,
  parquetFooterIdentity,
  planParquetProjection,
  readWholeParquetFooter,
  shouldFallbackToWhole,
  wholeReadLimits,
} from "./dashboard/parquet-projection";
import {
  derivedProjectionIdentity,
  derivedWholeIdentity,
  MIN_PERSISTENT_RANGE_BYTES,
  persistentRangeIdentity,
  projectedReader,
  wholeFileIdentity,
} from "./dashboard/projected-read";
import { queryRumWireFromRollup } from "./rum-rollup";
import { valueScanColumns } from "./value";
import { assetsScanColumns } from "./assets";
import { MAX_REGISTERED_BYTES } from "./dashboard/budget";
import { insightScanColumns } from "./insight-scans";
import { UNSAMPLED_INSIGHT_COVERAGE } from "./insights-residual";
import { resetCloudMetadataCache } from "./metadata-cache";
import { setCloudModeRuntime } from "./mode";
import { client } from "../api";
import { answerFromRollup } from "./rollup-answer";
import * as dashboardClient from "./dashboard/client";
import { BaseWorkerRpcClient, createWorkerRpcHost } from "./worker-rpc";

const DEFAULT_WHOLE_READ_LIMITS = { ...wholeReadLimits };

const { source, scopeState } = vi.hoisted(() => {
  const mock = {
    fetchJson: vi.fn(), fetchFile: vi.fn(), fetchRange: vi.fn(), readDerivedFile: vi.fn(), writeDerivedFile: vi.fn(),
    withOptions: vi.fn(),
  };
  mock.withOptions.mockReturnValue(mock);
  return { source: mock, scopeState: { value: "fixture-session" } };
});
const derived = new Map<string, { bytes: ArrayBuffer; meta: string }>();
vi.mock("./dashboard/sources", async (importOriginal) => ({
  ...await importOriginal<typeof import("./dashboard/sources")>(),
  browserSource: () => source,
  dashboardCacheScope: () => scopeState.value,
}));
vi.mock("./insights-rollup", async (importOriginal) => {
  const actual = await importOriginal<typeof import("./insights-rollup")>();
  return {
    ...actual,
    insightsBaselineFromRollup: vi.fn(async () => null),
    insightsFromRollup: vi.fn(actual.insightsFromRollup),
  };
});
// Lets a test stand in footer-planned sizes for large files without allocating them.
const planned = vi.hoisted(() => ({ projectedBytes: null as number | null }));
vi.mock("./dashboard/parquet-projection", async (importOriginal) => {
  const actual = await importOriginal<typeof import("./dashboard/parquet-projection")>();
  return {
    ...actual,
    planParquetProjection: (...args: Parameters<typeof actual.planParquetProjection>) => {
      const plan = actual.planParquetProjection(...args);
      return planned.projectedBytes === null ? plan : { ...plan, projectedBytes: planned.projectedBytes };
    },
  };
});
vi.mock("./dashboard/manifest", async (importOriginal) => ({
  ...await importOriginal<typeof import("./dashboard/manifest")>(),
  fetchManifest: vi.fn(),
}));

const from = "2026-11-01T00:00:00Z";
const to = "2026-11-02T00:00:00Z";
const signal = new AbortController().signal;
const file = { key: "processed/request/fixture.parquet", start: from, end: to, size: 100, rows: 1 };

beforeEach(async () => {
  settings.ids = new Set([
    ...INSIGHT_DEFINITIONS.flatMap((d) => d.required_fields), "edge", "rid", "prid", "pop", "ttfb", "ottfb", "edge_score",
  ]);
  settings.asked = [];
  // Fixtures are small closed-hour files, so tests of footer-planned ranges opt out of whole reads.
  Object.assign(wholeReadLimits, { anyUpToBytes: 0, closedHourUpToBytes: 0 });
  scopeState.value = "fixture-session";
  clearManifestCache();
  await getDuckDBEngine().reset();
  vi.mocked(fetchManifest).mockClear();
  source.fetchFile.mockClear();
  source.fetchRange.mockReset();
  source.withOptions.mockReset().mockImplementation((opts?: { serviceId?: string }) => {
    const sid = opts?.serviceId;
    if (!sid) return source;
    return {
      ...source,
      fetchJson: Object.assign(
        (path: string, reqSignal?: AbortSignal) => {
          const url = new URL(path, globalThis.location?.origin ?? "http://localhost");
          url.searchParams.set("service_id", sid);
          return source.fetchJson(`${url.pathname}${url.search}`, reqSignal);
        },
        { manifestCacheScope: () => dashboardManifestCacheScope("", sid) },
      ),
    };
  });
  derived.clear();
  source.readDerivedFile.mockReset().mockImplementation(async (key: string, identity: string) => {
    const hit = derived.get(JSON.stringify([key, identity]));
    return hit ? { byteLength: hit.bytes.byteLength, meta: hit.meta, bytes: async () => hit.bytes.slice(0) } : null;
  });
  source.writeDerivedFile.mockReset().mockImplementation(async (key: string, identity: string, bytes: ArrayBuffer, meta: string) => {
    derived.set(JSON.stringify([key, identity]), { bytes: bytes.slice(0), meta });
  });
  cloudLoadingStore.reset();
  vi.mocked(fetchManifest).mockResolvedValue({ files: [file], complete: true });
});
afterEach(() => { Object.assign(wholeReadLimits, DEFAULT_WHOLE_READ_LIMITS); vi.restoreAllMocks(); vi.unstubAllGlobals(); clearManifestCache(); resetCloudMetadataCache(); cloudLoadingStore.reset(); });
afterEach(() => setCloudModeRuntime(false));

async function analyticalFiles(fixtures: (ManifestFile & { bytes: ArrayBuffer })[], serviceId = "fixture-service") {
  const entries = fixtures.map((entry) => ({ ...entry, size: entry.bytes.byteLength }));
  source.fetchRange.mockImplementation(async (entry: ManifestFile, start: number, end: number) =>
    entries.find((candidate) => candidate.key === entry.key)!.bytes.slice(start, end));
  const actual = await vi.importActual<typeof import("./dashboard/manifest")>("./dashboard/manifest");
  vi.mocked(fetchManifest).mockImplementation(actual.fetchManifest);
  source.fetchJson.mockImplementation(async (path: string) => {
    const url = new URL(path, "http://localhost");
    expect(url.searchParams.get("service_id")).toBe(serviceId);
    const nativeSeconds = (name: string) => Math.floor(Date.parse(url.searchParams.get(name)!) / 1000) * 1000;
    return {
      files: filesOverlapping(entries.map(({ bytes: _bytes, ...entry }) => entry),
        nativeSeconds("from"), nativeSeconds("to")),
      complete: true, next_cursor: null,
    };
  });
  source.fetchFile.mockImplementation(async (key: string) => ({
    bytes: entries.find((entry) => entry.key === key)!.bytes, cached: true,
  }));
  vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL) =>
    String(input) === "/api/log-extents" ? Response.json({ latest_log_at: "2026-11-06T00:00:00Z" })
      : String(input) === "/api/services" ? Response.json({ services: [{ service_id: serviceId }] })
        : Response.json({ fields: [], groups: [] })));
}

async function analyticalPost(path: string, body: Record<string, unknown>) {
  const response = await handleCloudAnalyticalRequest(new Request(`http://localhost${path}`, {
    method: "POST", headers: { "x-service-id": "fixture-service" }, body: JSON.stringify(body),
  }));
  expect(response?.status).toBe(200);
  return response!.json();
}

describe("Cloud first-page analytical range loading", () => {
  const wideFile = (index: number, rows = 1600) => {
    let seed = index + 1;
    const noise = () => Array.from({ length: 300 }, () => {
      seed ^= seed << 13; seed ^= seed >>> 17; seed ^= seed << 5;
      return String.fromCharCode(33 + (seed >>> 0) % 90);
    }).join("");
    return parquetWriteBuffer({ codec: "SNAPPY", rowGroupSize: 400, columnData: [
      { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: rows }, (_, i) => new Date(Date.parse(from) + index * 1000 + i)) },
      { name: "ua", type: "STRING", data: Array.from({ length: rows }, noise) },
      { name: "status", type: "INT32", data: Array.from({ length: rows }, (_, i) => i % 7 ? 200 : 503) },
      { name: "cache", type: "STRING", data: Array.from({ length: rows }, (_, i) => i % 3 ? "HIT" : "MISS") },
      { name: "referer", type: "STRING", data: Array.from({ length: rows }, noise) },
    ] });
  };
  const projectedFiles = (count: number) => {
    const entries = Array.from({ length: count }, (_, i) => {
      const bytes = wideFile(i);
      return { ...file, key: `processed/request/w${i}.parquet`, size: bytes.byteLength, bytes };
    });
    vi.mocked(fetchManifest).mockResolvedValue({ files: entries.map(({ bytes: _bytes, ...entry }) => entry), complete: true });
    let inFlight = 0;
    const ranges = { count: 0, bytes: 0, peak: 0 };
    source.fetchRange.mockImplementation(async (entry: ManifestFile, start: number, end: number) => {
      inFlight++;
      ranges.peak = Math.max(ranges.peak, inFlight);
      ranges.count++;
      ranges.bytes += end - start;
      await new Promise((resolve) => setTimeout(resolve, 1));
      inFlight--;
      return entries.find((candidate) => candidate.key === entry.key)!.bytes.slice(start, end);
    });
    return { entries, ranges, fullBytes: entries.reduce((total, entry) => total + entry.size, 0) };
  };
  const projection = (maxBytes: number) => ({ projection: { columns: ["timestamp", "status", "cache"], maxBytes } });

  it("loads only the needed column chunks, budgeted on their bytes, with exact results", async () => {
    const { ranges, fullBytes } = projectedFiles(4);
    const read = await ensureCloudRange(from, to, signal, ["request"], projection(fullBytes / 4));
    expect(source.fetchFile).not.toHaveBeenCalled();
    expect(ranges.peak).toBeGreaterThan(6);
    expect(ranges.peak).toBeLessThanOrEqual(16);
    expect(ranges.bytes).toBeLessThan(fullBytes / 2);
    expect(await read.executeSql(
      "SELECT count(*) AS n, count(*) FILTER (WHERE status = 503) AS errors, count(*) FILTER (WHERE cache = 'HIT') AS hits FROM requests",
    )).toEqual([{ n: 6400, errors: 4 * 229, hits: 4 * 1066 }]);
    expect([...await read.getPresentColumns()]).toEqual(expect.arrayContaining(["ua", "referer", "status"]));
    read.release?.();
  });

  it("reports the bytes a projected load is budgeted on, and nothing when it is over budget", async () => {
    const { fullBytes } = projectedFiles(4);
    const measured = vi.fn();
    const read = await ensureCloudRange(from, to, signal, ["request"], {
      projection: { columns: ["timestamp", "status", "cache"], maxBytes: fullBytes / 4, onMeasured: measured },
    });
    read.release?.();
    expect(measured).toHaveBeenCalledTimes(1);
    const bytes = measured.mock.calls[0][0] as number;
    expect(bytes).toBeGreaterThan(0);
    expect(bytes).toBeLessThanOrEqual(fullBytes / 4);

    const rejected = vi.fn();
    await expect(ensureCloudRange(from, to, signal, ["request"], {
      projection: { columns: ["timestamp", "status", "cache", "ua", "referer"], maxBytes: 4096, onMeasured: rejected },
    })).rejects.toBeInstanceOf(CloudBudgetError);
    expect(rejected).not.toHaveBeenCalled();

    // Resident files in DuckDB still count toward byteLimit enforcement, but are deducted from onMeasured.
    const residentRead = await ensureCloudRange(from, to, signal, ["request"], {
      projection: { columns: ["timestamp", "status", "cache"], maxBytes: fullBytes },
    });
    residentRead.release?.();
    const secondMeasured = vi.fn();
    const overlapRead = await ensureCloudRange(from, to, signal, ["request"], {
      projection: { columns: ["timestamp", "status", "cache"], maxBytes: fullBytes, onMeasured: secondMeasured },
    });
    overlapRead.release?.();
    expect(secondMeasured).toHaveBeenCalledWith(0);
  });

  it("reads small closed-hour files whole in one request each, without footer or column ranges", async () => {
    Object.assign(wholeReadLimits, DEFAULT_WHOLE_READ_LIMITS);
    const { entries, ranges, fullBytes } = projectedFiles(3);
    expect(Math.max(...entries.map((entry) => entry.size))).toBeLessThan(DEFAULT_WHOLE_READ_LIMITS.closedHourUpToBytes);
    source.fetchFile.mockImplementation(async (key: string) => ({
      bytes: entries.find((entry) => entry.key === key)!.bytes.slice(0), cached: false,
    }));
    const read = await ensureCloudRange(from, to, signal, ["request"], projection(fullBytes));
    expect(ranges.count).toBe(0);
    expect(source.fetchFile.mock.calls.map(([key]) => key).sort()).toEqual(entries.map((entry) => entry.key).sort());
    expect(await read.executeSql(
      "SELECT count(*) AS n, count(*) FILTER (WHERE status = 503) AS errors, count(*) FILTER (WHERE cache = 'HIT') AS hits FROM requests",
    )).toEqual([{ n: 4800, errors: 3 * 229, hits: 3 * 1066 }]);
    read.release?.();
  });

  it("keeps footer-planned ranges for open-hour files above the small-file size, and reads tiny ones whole", async () => {
    Object.assign(wholeReadLimits, DEFAULT_WHOLE_READ_LIMITS);
    const { entries, ranges } = projectedFiles(2);
    const tiny = wideFile(9, 100);
    expect(tiny.byteLength).toBeLessThan(DEFAULT_WHOLE_READ_LIMITS.anyUpToBytes);
    expect(entries[0].size).toBeGreaterThan(DEFAULT_WHOLE_READ_LIMITS.anyUpToBytes);
    const open = new Date(Date.now() + 600_000).toISOString();
    const listed = [
      ...entries.map(({ bytes: _bytes, ...entry }) => ({ ...entry, end: open })),
      { ...file, key: "processed/request/tiny.parquet", end: open, size: tiny.byteLength },
    ];
    vi.mocked(fetchManifest).mockResolvedValue({ files: listed, complete: true });
    source.fetchFile.mockImplementation(async (key: string) => {
      expect(key).toBe("processed/request/tiny.parquet");
      return { bytes: tiny.slice(0), cached: false };
    });
    const read = await ensureCloudRange(from, to, signal, ["request"], projection(1 << 30));
    expect(source.fetchFile).toHaveBeenCalledTimes(1);
    expect(source.fetchRange.mock.calls.every(([entry]) => (entry as ManifestFile).key !== "processed/request/tiny.parquet"))
      .toBe(true);
    expect(ranges.count).toBeGreaterThan(2);
    expect(await read.executeSql("SELECT count(*) AS n FROM requests")).toEqual([{ n: 3300 }]);
    read.release?.();
  });

  it("rejects a projection over its byte budget after reading only footers, keeping resident files", async () => {
    source.fetchFile.mockResolvedValue({ cached: true, bytes: parquetFixture([
      { timestamp: Date.parse(from), status: 201, cache: "HIT", resp_bytes: 1 },
    ]) });
    (await ensureCloudRange(from, to, signal)).release?.();
    const engine = getDuckDBEngine();
    const resident = [...(await engine.getPresentColumns())];
    const { ranges, entries } = projectedFiles(3);
    await expect(ensureCloudRange(from, to, signal, ["request"], projection(4096)))
      .rejects.toBeInstanceOf(CloudBudgetError);
    expect(ranges.count).toBe(entries.length);
    expect([...await engine.getPresentColumns()]).toEqual(resident);
  });

  it("budgets a projection on what DuckDB can register, whatever larger budget the caller asks for", async () => {
    const { ranges, entries } = projectedFiles(3);
    planned.projectedBytes = Math.ceil(MAX_REGISTERED_BYTES * 0.4);
    try {
      const error = await ensureCloudRange(from, to, signal, ["request"], projection(96 * 1024 * 1024)).catch((e: unknown) => e);
      expect(error).toBeInstanceOf(CloudBudgetError);
      expect((error as CloudBudgetError).detail).toEqual({ unit: "bytes", needed: 3 * planned.projectedBytes, limit: MAX_REGISTERED_BYTES });
      expect(ranges.count).toBe(entries.length);
    } finally {
      planned.projectedBytes = null;
    }
  });

  it("rejects a projection whose >=65% whole-file wire download exceeds the byte budget even when projectedBytes fits", async () => {
    // Reproduces /assets-shield and /fastly-value (filtered) downloading ~240 MB across 30+ compacted
    // files: projectedBytes fits under the 64 MiB DuckDB budget, but coalesced ranges cover >=65% of
    // each file so fetchProjected would fall back to fetchWhole and pull the entire files over HTTP.
    const { entries } = projectedFiles(3);
    const totalWire = entries.reduce((sum, entry) => sum + entry.size, 0);
    const budget = Math.floor(totalWire * 0.5);
    planned.projectedBytes = Math.floor(budget * 0.25);
    try {
      const error = await ensureCloudRange(from, to, signal, ["request"], {
        projection: { columns: ["timestamp", "ua", "status", "cache", "referer"], maxBytes: budget },
      }).catch((e: unknown) => e);
      expect(error).toBeInstanceOf(CloudBudgetError);
      expect((error as CloudBudgetError).detail).toEqual({
        unit: "bytes",
        needed: expect.any(Number),
        limit: budget,
      });
      expect((error as CloudBudgetError).detail!.needed).toBeGreaterThan(budget);
      expect(source.fetchFile).not.toHaveBeenCalled();
    } finally {
      planned.projectedBytes = null;
    }
  });

  it("names the needed and allowed size when a projection is over budget", async () => {
    const { fullBytes } = projectedFiles(3);
    const error = await ensureCloudRange(from, to, signal, ["request"], projection(4096)).catch((e: unknown) => e);
    expect(error).toBeInstanceOf(CloudBudgetError);
    expect((error as CloudBudgetError).message).toMatch(/needs \d+\.\d MiB .*budget is \d+\.\d MiB; choose a shorter time range/);
    expect((error as CloudBudgetError).detail).toEqual({ unit: "bytes", needed: expect.any(Number), limit: 4096 });
    expect((error as CloudBudgetError).detail!.needed).toBeGreaterThan(4096);
    expect((error as CloudBudgetError).detail!.needed).toBeLessThan(fullBytes);
  });

  it("exposes the manifest service in default and projected log queries without replacing stored IDs", async () => {
    const bytes = parquetFixture([
      { timestamp: Date.parse(from) + 1000, status: 200, cache: "HIT", resp_bytes: 10 },
    ]);
    const stored = parquetWriteBuffer({ columnData: [
      { name: "timestamp", type: "TIMESTAMP", data: [new Date(Date.parse(from) + 2000), new Date(from)] },
      { name: "service_id", type: "STRING", data: ["stored", null] },
    ] });
    await analyticalFiles([
      { ...file, bytes },
      { ...file, key: "processed/request/second.parquet", bytes },
      { ...file, key: "processed/request/stored.parquet", rows: 2, bytes: stored },
    ]);
    const query = (sql: string) => analyticalPost("/api/query", { sql, start_time: from, end_time: to, max_rows: 100 });
    const result = await query("SELECT * FROM logs ORDER BY timestamp DESC LIMIT 100");
    expect(result.data.map((row: { service_id: string }) => row.service_id))
      .toEqual(["stored", "fixture-service", "fixture-service", "fixture-service"]);
    expect((await query("SELECT service_id, count(*) AS n FROM logs WHERE service_id = 'fixture-service' GROUP BY service_id")).data)
      .toEqual([{ service_id: "fixture-service", n: 3 }]);
  });

  it("loads only the columns an arbitrary SQL query reads", async () => {
    const entries = Array.from({ length: 3 }, (_, i) => {
      const bytes = wideFile(i);
      return { ...file, key: `processed/request/q${i}.parquet`, bytes };
    });
    const fullBytes = entries.reduce((total, entry) => total + entry.bytes.byteLength, 0);
    await analyticalFiles(entries);
    const result = await analyticalPost("/api/query", {
      sql: "SELECT status, count(*) AS requests FROM logs GROUP BY status ORDER BY status",
      start_time: from, end_time: to, max_rows: 10,
    });
    expect(result.data).toEqual([{ status: 200, requests: 3 * 1371 }, { status: 503, requests: 3 * 229 }]);
    expect(source.fetchFile).not.toHaveBeenCalled();
    const fetched = source.fetchRange.mock.calls.reduce((total, [, start, end]) => total + end - start, 0);
    expect(fetched).toBeLessThan(fullBytes / 2);
    expect(source.fetchRange.mock.calls.map((call) => call[4])).toEqual(source.fetchRange.mock.calls.map(() => "low"));
  });

  it("reuses persisted projections on the next page load without range reads, and footers for another projection", async () => {
    const { ranges, fullBytes, entries } = projectedFiles(4);
    (await ensureCloudRange(from, to, signal, ["request"], projection(fullBytes))).release?.();
    const cold = ranges.count;
    expect(cold).toBeGreaterThan(0);

    await getDuckDBEngine().reset();
    const read = await ensureCloudRange(from, to, signal, ["request"], projection(fullBytes));
    expect(ranges.count).toBe(cold);
    expect(await read.executeSql(
      "SELECT count(*) AS n, count(*) FILTER (WHERE status = 503) AS errors, count(*) FILTER (WHERE cache = 'HIT') AS hits FROM requests",
    )).toEqual([{ n: 6400, errors: 4 * 229, hits: 4 * 1066 }]);
    expect([...await read.getPresentColumns()]).toEqual(expect.arrayContaining(["ua", "referer", "status"]));
    read.release?.();

    await getDuckDBEngine().reset();
    source.fetchRange.mockClear();
    (await ensureCloudRange(from, to, signal, ["request"], { projection: { columns: ["timestamp", "ua"], maxBytes: fullBytes } }))
      .release?.();
    const footerReads = source.fetchRange.mock.calls.filter(([entry, , end]) =>
      end === entries.find((candidate) => candidate.key === (entry as ManifestFile).key)!.size);
    expect(source.fetchRange).toHaveBeenCalled();
    expect(footerReads).toEqual([]);
  });

  it("serves a persisted footer longer than the tail probe without reading it again", async () => {
    const rows = 4000;
    const bytes = parquetWriteBuffer({ codec: "SNAPPY", rowGroupSize: 2, columnData: [
      { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: rows }, (_, i) => new Date(Date.parse(from) + i)) },
      { name: "status", type: "INT32", data: Array.from({ length: rows }, (_, i) => i % 7 ? 200 : 503) },
      { name: "cache", type: "STRING", data: Array.from({ length: rows }, (_, i) => i % 3 ? "HIT" : "MISS") },
    ] });
    const entry = { ...file, key: "processed/request/long-footer.parquet", size: bytes.byteLength };
    vi.mocked(fetchManifest).mockResolvedValue({ files: [entry], complete: true });
    source.fetchRange.mockImplementation(async (_entry: ManifestFile, start: number, end: number) => bytes.slice(start, end));
    (await ensureCloudRange(from, to, signal, ["request"], { projection: { columns: ["timestamp", "status"] } })).release?.();
    const footerStart = bytes.byteLength - 8 - new DataView(bytes).getUint32(bytes.byteLength - 8, true);
    expect(bytes.byteLength - footerStart).toBeGreaterThan(64 * 1024);

    await getDuckDBEngine().reset();
    source.fetchRange.mockClear();
    const read = await ensureCloudRange(from, to, signal, ["request"], { projection: { columns: ["timestamp", "cache"] } });
    expect(source.fetchRange.mock.calls.filter(([, , end]) => (end as number) > footerStart)).toEqual([]);
    expect(await read.executeSql("SELECT count(*) FILTER (WHERE cache = 'HIT') AS hits FROM requests"))
      .toEqual([{ hits: 2666 }]);
    read.release?.();
  });

  it("keeps the file-count limit for projected ranges", async () => {
    projectedFiles(1);
    vi.mocked(fetchManifest).mockResolvedValue({ complete: true,
      files: Array.from({ length: 257 }, (_, i) => ({ ...file, key: `processed/request/x${i}.parquet` })) });
    await expect(ensureCloudRange(from, to, signal, ["request"], projection(1 << 30)))
      .rejects.toBeInstanceOf(CloudBudgetError);
    expect(source.fetchRange).not.toHaveBeenCalled();
  });

  it("aborts in-flight range reads when the request is cancelled", async () => {
    projectedFiles(4);
    const controller = new AbortController();
    const seen: AbortSignal[] = [];
    source.fetchRange.mockImplementation((_entry: ManifestFile, _start: number, _end: number, rangeSignal: AbortSignal) => {
      seen.push(rangeSignal);
      if (seen.length === 3) controller.abort(new Error("page left"));
      return new Promise((_resolve, reject) => {
        rangeSignal.addEventListener("abort", () => reject(rangeSignal.reason), { once: true });
      });
    });
    await expect(ensureCloudRange(from, to, controller.signal, ["request"], projection(1 << 30)))
      .rejects.toThrow(/page left/);
    expect(seen.length).toBeLessThanOrEqual(6);
    expect(seen.every((rangeSignal) => rangeSignal.aborted)).toBe(true);
  });

  it("downloads a cold range with bounded concurrency and publishes its view once", async () => {
    const files = Array.from({ length: 24 }, (_, i) => ({ ...file, key: `processed/request/f${i}.parquet` }));
    vi.mocked(fetchManifest).mockResolvedValue({ files, complete: true });
    let inFlight = 0, peak = 0;
    source.fetchFile.mockImplementation(async (key: string) => {
      inFlight++;
      peak = Math.max(peak, inFlight);
      await new Promise((resolve) => setTimeout(resolve, 5));
      inFlight--;
      const index = Number(key.match(/f(\d+)\.parquet$/)![1]);
      return { cached: false, bytes: parquetFixture([
        { timestamp: Date.parse(from) + index, status: 200 + index, cache: "HIT", resp_bytes: 1 },
      ]) };
    });
    const engine = getDuckDBEngine();
    const lease = engine.lease.bind(engine);
    const ingested: string[] = [];
    let publishes = 0;
    vi.spyOn(engine, "lease").mockImplementation((fields) => {
      const inner = lease(fields);
      return { ...inner,
        ingestFile: (...args: Parameters<typeof inner.ingestFile>) => {
          ingested.push(args[1]);
          expect(args[6]).toEqual({ deferView: true });
          return inner.ingestFile(...args);
        },
        publishView: (...args: Parameters<typeof inner.publishView>) => { publishes++; return inner.publishView(...args); },
      };
    });
    const read = await ensureCloudRange(from, to, signal);
    expect(peak).toBeGreaterThan(1);
    expect(peak).toBeLessThanOrEqual(6);
    expect(ingested).toEqual(files.map((entry) => entry.key));
    expect(publishes).toBe(1);
    expect(await read.executeSql("SELECT count(*) AS count, count(DISTINCT status) AS statuses FROM requests"))
      .toEqual([{ count: 24, statuses: 24 }]);
    read.release?.();
  });

  it("starts DuckDB while the range is still listing", async () => {
    const engine = getDuckDBEngine();
    const prewarm = vi.spyOn(engine, "prewarm");
    let warmedBeforeListing = false;
    vi.mocked(fetchManifest).mockImplementation(async () => {
      warmedBeforeListing = prewarm.mock.calls.length > 0;
      return { files: [], complete: true };
    });
    const read = await ensureCloudRange(from, to, signal);
    read.release?.();
    expect(warmedBeforeListing).toBe(true);
  });

  it("aborts the prefetched downloads when the request is cancelled", async () => {
    const files = Array.from({ length: 12 }, (_, i) => ({ ...file, key: `processed/request/f${i}.parquet` }));
    vi.mocked(fetchManifest).mockResolvedValue({ files, complete: true });
    const controller = new AbortController();
    const seen: AbortSignal[] = [];
    source.fetchFile.mockImplementation((_key: string, fileSignal: AbortSignal) => {
      seen.push(fileSignal);
      if (seen.length === 3) controller.abort(new Error("page left"));
      return new Promise((_resolve, reject) => {
        fileSignal.addEventListener("abort", () => reject(fileSignal.reason), { once: true });
      });
    });
    await expect(ensureCloudRange(from, to, controller.signal)).rejects.toThrow(/page left/);
    expect(seen.length).toBeGreaterThan(1);
    expect(seen.length).toBeLessThanOrEqual(6);
    expect(seen.every((fileSignal) => fileSignal.aborted)).toBe(true);
  });

  it("holds its exact selected bindings until the owning request releases them", async () => {
    source.fetchFile.mockResolvedValue({ cached: true, bytes: parquetFixture([
      { timestamp: Date.parse(from), status: 201, cache: "HIT", resp_bytes: 1 },
    ]) });
    const read = await ensureCloudRange(from, to, signal);
    await getDuckDBEngine().retainFiles({ request: [], vitals: [], errors: [] });
    expect(await read.executeSql("SELECT count(*) AS count FROM requests")).toEqual([{ count: 1 }]);
    read.release?.();
    await expect(read.executeSql("SELECT count(*) FROM requests")).rejects.toThrow(/expired/i);
  });

  it("rejects a request invalidated while awaiting healthy backend readiness", async () => {
    const pending = ensureCloudRange(from, to, signal);
    const rejected = expect(pending).rejects.toThrow(/generation|expired/i);
    await getDuckDBEngine().reset();
    await rejected;
    expect(fetchManifest).not.toHaveBeenCalled();
    expect(source.fetchFile).not.toHaveBeenCalled();
  });

  it("binds load-to-query metadata to the loaded generation rather than a replacement database", async () => {
    source.fetchFile.mockResolvedValue({ bytes: parquetFixture([
      { timestamp: Date.parse(from), status: 200, cache: "HIT", resp_bytes: 1 },
    ]), cached: true });
    const read = await ensureCloudRange(from, to, signal);
    await getDuckDBEngine().reset();
    await ensureCloudRange(from, to, signal);
    await expect(read.executeSql("SELECT count(*) FROM requests")).rejects.toThrow(/generation|expired/i);
    await expect(read.getPresentColumns()).rejects.toThrow(/generation|expired/i);
  });

  it("rejects a listing that completes after its generation was reset", async () => {
    let resume!: () => void, entered!: () => void;
    const waiting = new Promise<void>((resolve) => { resume = resolve; });
    const started = new Promise<void>((resolve) => { entered = resolve; });
    vi.mocked(fetchManifest).mockImplementationOnce(async () => {
      entered();
      await waiting;
      return { files: [file], complete: true };
    });
    source.fetchFile.mockResolvedValue({ bytes: parquetFixture([
      { timestamp: Date.parse(from), status: 200, cache: "HIT", resp_bytes: 1 },
    ]), cached: true });
    const loaded = ensureCloudRange(from, to, signal).then(
      () => "unexpected success", (error: Error) => error.message,
    );
    await started;
    await getDuckDBEngine().reset();
    resume();
    expect(await loaded).toMatch(/generation|expired/i);
    expect(await getDuckDBEngine().executeSql("SELECT count(*) AS count FROM requests"))
      .toEqual([{ count: 0 }]);
  });

  it("carries the selected historical Query window independently of generated SQL", async () => {
    const recentFrom = "2026-11-05T00:00:00Z", recentTo = "2026-11-06T00:00:00Z";
    await analyticalFiles([
      { ...file, bytes: parquetFixture([{ timestamp: Date.parse(from) + 1000, status: 200, cache: "HIT", resp_bytes: 10 }]) },
      { ...file, key: "recent.parquet", start: recentFrom, end: recentTo,
        bytes: parquetFixture([{ timestamp: Date.parse(recentFrom) + 1000, status: 200, cache: "HIT", resp_bytes: 10 }]) },
    ]);
    const body = sqlBuilder.buildQueryRequest({
      sql: sqlBuilder.buildStructuredSql({}, from, to, [], 10), max_rows: 10, explain: false,
    }, "fixture-service", from, to);
    expect((await analyticalPost("/api/query", body)).row_count).toBe(1);
    const rawSql = `SELECT count(*) AS count FROM logs WHERE timestamp >= '${recentFrom}' AND timestamp <= '${recentTo}'`;
    const explicit = sqlBuilder.buildQueryRequest({
      sql: rawSql, max_rows: 10, explain: false, service_id: "fixture-service",
      start_time: recentFrom, end_time: recentTo,
    }, "ignored-service", from, to);
    expect((await analyticalPost("/api/query", explicit)).data).toEqual([{ count: 1 }]);
  });

  it("answers ORDER BY timestamp DESC LIMIT from the newest window, widening across overlapping files", async () => {
    const day = "2026-11-05T", at = (time: string) => Date.parse(`${day}${time}Z`);
    const row = (time: string, status: number) => ({ timestamp: at(time), status, cache: "HIT", resp_bytes: 1 });
    const hour = (key: string, startTime: string, rows: ReturnType<typeof row>[]) => ({
      ...file, key, start: `${day}${startTime}Z`, end: new Date(at(startTime) + 3_600_000).toISOString(),
      bytes: parquetFixture(rows),
    });
    await analyticalFiles([
      // A compacted day file overlaps every window; its 10:00 row must not leak into the newest one.
      { ...file, key: "processed/request/day.parquet", start: `${day}00:00:00Z`, end: "2026-11-06T00:00:00Z",
        bytes: parquetFixture([row("10:00:00", 1), row("23:30:00", 2)]) },
      hour("processed/request/h23.parquet", "23:00:00", [row("23:10:00", 3), row("23:50:00", 4)]),
      hour("processed/request/h20.parquet", "20:00:00", [row("20:30:00", 5)]),
      hour("processed/request/h03.parquet", "03:00:00", [row("03:15:00", 6)]),
    ]);
    const fetchedKeys = () => new Set([
      ...source.fetchFile.mock.calls.map(([key]) => key as string),
      ...source.fetchRange.mock.calls.map(([entry]) => (entry as ManifestFile).key),
    ]);
    const query = async (limit: number) => (await analyticalPost("/api/query", {
      sql: `SELECT status FROM logs ORDER BY timestamp DESC LIMIT ${limit}`,
      start_time: `${day}00:00:00Z`, end_time: "2026-11-06T00:00:00Z", max_rows: 100,
    })).data.map((r: { status: number }) => r.status);

    expect(await query(3)).toEqual([4, 2, 3]);
    expect(fetchedKeys()).not.toContain("processed/request/h20.parquet");
    expect(await query(4)).toEqual([4, 2, 3, 5]);
    expect(fetchedKeys()).not.toContain("processed/request/h03.parquet");
    expect(await query(10)).toEqual([4, 2, 3, 5, 1, 6]);
  });

  it("downloads the Insights window once across the summary pass and its raw follow-up", async () => {
    const windowStart = Date.parse("2026-11-05T00:00:00Z");
    // Distinct URLs put the url chunk ahead of the footer probe, so reading it takes its own range request.
    const hourFile = (key: string, start: string) => {
      const startMs = Date.parse(start);
      const rows = 2000;
      const columnData = [
        { name: "timestamp", type: "TIMESTAMP" as const, data: Array.from({ length: rows }, (_, i) => new Date(startMs + 1000 + i)) },
        { name: "url", type: "STRING" as const, data: Array.from({ length: rows }, () => `/${crypto.randomUUID()}${crypto.randomUUID()}`) },
        { name: "status", type: "INT32" as const, data: Array.from({ length: rows }, () => 503) },
        { name: "cache", type: "STRING" as const, data: Array.from({ length: rows }, () => "MISS") },
        { name: "resp_bytes", type: "INT64" as const, data: Array.from({ length: rows }, () => BigInt(10)) },
        { name: "country", type: "STRING" as const, data: Array.from({ length: rows }, () => "US") },
      ];
      return { ...file, key, start, end: new Date(startMs + 3_600_000).toISOString(), bytes: parquetWriteBuffer({ columnData }) };
    };
    const windowFile = hourFile("processed/request/window.parquet", "2026-11-05T12:00:00Z");
    const baselineFile = hourFile("processed/request/baseline.parquet", "2026-11-04T12:00:00Z");
    await analyticalFiles([windowFile, baselineFile]);
    const reads = (key: string) => source.fetchRange.mock.calls.filter(([entry]) => (entry as ManifestFile).key === key).length;
    vi.mocked(insightsFromRollup).mockResolvedValueOnce(null);
    vi.mocked(insightsBaselineFromRollup).mockResolvedValueOnce({
      rollup: mergeRollups([]), dataFromMs: windowStart - 24 * 3_600_000, dataThroughMs: windowStart,
    });
    const body = { window_size_hrs: 24, baseline_hours: 24, filters: {} };

    const first = await analyticalPost("/api/insights", body);
    expect(first.rollup).toBeDefined();
    const windowReads = reads(windowFile.key);
    expect(windowReads).toBeGreaterThan(0);
    expect(reads(baselineFile.key)).toBe(0);

    await analyticalPost("/api/insights", { ...body, end_time: first.window_end,
      detectors: ["error_spikes", "pop_latency_regression"] });
    expect(reads(windowFile.key)).toBe(windowReads);
    expect(reads(baselineFile.key)).toBeGreaterThan(0);
  });

  it.each([
    { megabytes: 1, overBudget: false },
    { megabytes: 7, overBudget: true },
  ])("shares the real projected-byte budget across a $megabytes MiB window and low-and-slow retry", async ({ megabytes, overBudget }) => {
    resetCloudMetadataCache();
    vi.mocked(insightsBaselineFromRollup).mockReset().mockResolvedValue(null);
    Object.assign(wholeReadLimits, DEFAULT_WHOLE_READ_LIMITS);
    const serviceId = `insight-budget-${megabytes}`;
    const end = Date.parse("2026-11-06T00:00:00Z");
    const hour = 3_600_000;
    const marker = fixtureSourceMarker(["timestamp", "url", "ip", "oretries"], { completeProbability: true });
    const noiseBytes = new Uint8Array(megabytes * 1024 * 1024);
    let seed = 0x12345678;
    for (let i = 0; i < noiseBytes.length; i++) {
      seed ^= seed << 13;
      seed ^= seed >>> 17;
      seed ^= seed << 5;
      noiseBytes[i] = seed & 255;
    }
    const noise = Buffer.from(noiseBytes).toString("base64");
    const noisyUrls = Array.from({ length: Math.floor(noise.length / 480) }, (_, i) =>
      `/noise/${noise.slice(i * 480, (i + 1) * 480)}`);
    const urls = ["/.env", "/wp-admin", "/.git/config", "/.env", "/wp-admin", "/.git/config",
      ...Array(6).fill("/retry"), ...noisyUrls];
    const windowMs = end - 12 * hour;
    const windowBytes = parquetWriteBuffer({ codec: "SNAPPY", columnData: [
      { name: "timestamp", type: "TIMESTAMP", data: urls.map((_, i) => new Date(windowMs + Math.min(i, 6) * 300_000)) },
      { name: "url", type: "STRING", data: urls },
      { name: "ip", type: "STRING", data: urls.map((_, i) => i < 6 ? "192.0.2.1" : "192.0.2.2") },
      { name: "oretries", type: "INT32", data: urls.map((_, i) => i >= 6 && i < 12 ? 2 : 0) },
      { name: "_fla_source_fields_v1", type: "STRING", data: urls.map(() => marker) },
    ] });
    const baselineBytes = parquetWriteBuffer({ codec: "SNAPPY", columnData: [
      { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: 3 }, (_, i) => new Date(end - 48 * hour + i * 300_000)) },
      { name: "url", type: "STRING", data: Array(3).fill("/.env") },
      { name: "ip", type: "STRING", data: Array(3).fill("192.0.2.1") },
      { name: "oretries", type: "INT32", data: Array(3).fill(0) },
      { name: "_fla_source_fields_v1", type: "STRING", data: Array(3).fill(marker) },
    ] });
    const windowStart = new Date(end - 24 * hour).toISOString();
    const endIso = new Date(end).toISOString();
    const baselineStart = new Date(end - 192 * hour).toISOString();
    await analyticalFiles([
      { ...file, key: "processed/request/insight-window.parquet",
        start: new Date(windowMs).toISOString(), end: new Date(windowMs + hour).toISOString(),
        rows: urls.length, bytes: windowBytes },
      { ...file, key: "processed/request/insight-baseline.parquet",
        start: new Date(end - 48 * hour).toISOString(), end: new Date(end - 47 * hour).toISOString(),
        rows: 3, bytes: baselineBytes },
    ], serviceId);
    const limit = 16 * 1024 * 1024;
    const measured: number[] = [];
    for (const [start, detectors] of [
      [windowStart, ["low_and_slow", "origin_retries"]],
      [baselineStart, ["low_and_slow"]],
    ] as const) {
      const read = await ensureCloudRange(start, endIso, signal, ["request"], {
        serviceId,
        projection: { columns: insightScanColumns([], detectors), maxBytes: limit, onMeasured: (bytes) => measured.push(bytes) },
      });
      read.release?.();
    }
    expect(measured).toHaveLength(2);
    expect(measured[0]).toBeLessThanOrEqual(limit);
    expect(measured[1]).toBeLessThanOrEqual(limit);
    if (overBudget) expect(measured[0] + measured[1]).toBeGreaterThan(limit);
    else expect(measured[0] + measured[1]).toBeLessThanOrEqual(limit);
    await getDuckDBEngine().reset();
    derived.clear();
    source.fetchRange.mockClear();
    source.writeDerivedFile.mockClear();

    const rollup = mergeRollups([]);
    rollup.present = new Set([
      "ins_ip/ip_ls", "ins_source/ip", "ins_source/url", "ins_source/timestamp", UNSAMPLED_INSIGHT_COVERAGE,
    ]);
    rollup.uncutGroups = new Set(["ins_ip/ip_ls"]);
    rollup.groups = new Map([["ins_ip", new Map([["ip_ls", new Map([
      ["192.0.2.1", { ...emptyAgg(), requests: 3 }],
    ])]])]]);
    vi.mocked(insightsBaselineFromRollup).mockResolvedValueOnce({
      rollup, dataFromMs: end - 192 * hour, dataThroughMs: end - 24 * hour,
    });
    const response = await handleCloudAnalyticalRequest(new Request("http://localhost/api/insights", {
      method: "POST",
      headers: { "content-type": "application/json", "x-service-id": serviceId, "x-fla-insights-followup": "1" },
      body: JSON.stringify({ window_size_hrs: 24, baseline_hours: 168, filters: {},
        end_time: endIso, detectors: ["low_and_slow", "origin_retries"] }),
    }));
    expect(response?.status).toBe(200);
    const result = await response!.json();
    if (overBudget) {
      expect(result.unevaluated_detectors).toEqual([{
        id: "low_and_slow", reason: "scan_budget", unit: "bytes",
        needed: expect.any(Number), limit,
      }]);
      expect(result.unevaluated_detectors[0].needed).toBe(measured[0] + measured[1]);
    } else {
      expect(result.unevaluated_detectors ?? []).toEqual([]);
      expect(result.insights.find((card: { id: string }) => card.id === "low_and_slow")).toMatchObject({
        severity: "warning", items: [{ label: "192.0.2.xxx", current_val: 3 }],
      });
      const baselineProjections = [...new Set(
        source.readDerivedFile.mock.calls
          .filter(([key, identity]) => key === "processed/request/insight-baseline.parquet"
            && (JSON.parse(identity as string) as unknown[]).includes("projection"))
          .map(([, identity]) => identity as string),
      )].map((identity) => JSON.parse(identity) as unknown[]);
      expect(baselineProjections).toHaveLength(1);
      expect(baselineProjections[0]).not.toContain("oretries");
      expect(source.writeDerivedFile.mock.calls.filter(
        ([key, identity]) => key === "processed/request/insight-baseline.parquet"
          && (JSON.parse(identity as string) as unknown[]).includes("projection"),
      )).toEqual([]);
    }
    expect(result.insights.find((card: { id: string }) => card.id === "origin_retries")).toMatchObject({
      severity: "warning", items: [{ label: "/retry", current_val: 2 }],
    });
  });

  it("stops listing an Insights follow-up's baseline once it cannot fit the file limit", async () => {
    const serviceId = "fixture-service";
    const hour = 3_600_000;
    const end = Date.parse("2026-11-06T00:00:00Z");
    const start = end - 192 * hour;
    await analyticalFiles([]);
    const chains = 8;
    const pagesPerChain = 4;
    const filesPerPage = 60;
    const listed = { calls: 0, files: 0, afterLimit: 0 };
    source.fetchJson.mockImplementation(async (path: string) => {
      const url = new URL(path, "http://localhost");
      expect(url.pathname).toBe("/api/files");
      if (Date.parse(url.searchParams.get("from")!) > start) {
        return { files: [], complete: true, next_cursor: null, catalog_generation: 7 };
      }
      listed.calls++;
      if (listed.files > 256) listed.afterLimit++;
      const cursor = url.searchParams.get("cursor");
      await new Promise((resolve) => setTimeout(resolve, 1));
      if (!cursor) {
        return { files: [], complete: false, next_cursor: null, catalog_generation: 7,
          forks: Array.from({ length: chains }, (_, chain) => `${chain}-0`) };
      }
      const [chain, page] = cursor.split("-").map(Number);
      listed.files += filesPerPage;
      const last = page + 1 === pagesPerChain;
      return {
        files: Array.from({ length: filesPerPage }, (_, i) => {
          const at = start + (chain * 24 + page * 6) * hour + i * 60_000;
          return { key: `processed/request/${chain}-${page}-${i}.parquet`, rows: 1, size: 100,
            start: new Date(at).toISOString(), end: new Date(at + 60_000).toISOString() };
        }),
        complete: last, next_cursor: last ? null : `${chain}-${page + 1}`, catalog_generation: 7,
      };
    });
    const response = await handleCloudAnalyticalRequest(new Request("http://localhost/api/insights", {
      method: "POST",
      headers: { "content-type": "application/json", "x-service-id": serviceId, "x-fla-insights-followup": "1" },
      body: JSON.stringify({ window_size_hrs: 24, baseline_hours: 168, filters: {}, earliest_log_at: null,
        end_time: new Date(end).toISOString(), detectors: ["region_latency", "request_size_anomaly"] }),
    }));
    expect(response?.status).toBe(200);
    const result = await response!.json();
    expect(result.baseline_hours).toBe(168);
    expect(result.unevaluated_detectors.map((d: { id: string }) => d.id).sort())
      .toEqual(["region_latency", "request_size_anomaly"]);
    for (const detector of result.unevaluated_detectors) {
      expect(detector).toMatchObject({ reason: "scan_budget", unit: "files", limit: 256 });
      expect(detector.needed).toBeGreaterThan(256);
    }
    for (const card of result.insights) expect(card.summary).toContain("Not evaluated: this range needs more than 256 files");
    expect(listed.files).toBeGreaterThan(256);
    expect(listed.afterLimit).toBe(0);
    expect(listed.calls).toBeLessThan(1 + chains * pagesPerChain);
    expect(source.fetchRange).not.toHaveBeenCalled();
    expect(source.fetchFile).not.toHaveBeenCalled();
  });

  it("answers Insights availability from the log field settings, reading no files", async () => {
    const entries = Array.from({ length: 3 }, (_, i) => {
      const bytes = wideFile(i);
      return { ...file, key: `processed/request/a${i}.parquet`, start: "2026-11-05T12:00:00Z",
        end: "2026-11-05T13:00:00Z", size: bytes.byteLength, bytes };
    });
    await analyticalFiles(entries);
    const required = [...new Set(INSIGHT_DEFINITIONS.flatMap((d) => d.required_fields))];
    settings.ids = new Set(required.filter((name) => name !== "referer"));
    const response = await handleCloudAnalyticalRequest(new Request("http://localhost/api/insight-availability", {
      headers: { "x-service-id": "fixture-service" },
    }));
    expect(response?.status).toBe(200);
    const expected = handleInsightAvailability("fixture-service", settings.ids);
    expect(await response!.json()).toEqual(JSON.parse(JSON.stringify(expected)));
    expect(expected.insights.some((d) => d.missing_fields?.includes("referer"))).toBe(true);
    expect(settings.asked).toEqual(["fixture-service"]);
    expect(source.fetchFile).not.toHaveBeenCalled();
    expect(source.fetchRange).not.toHaveBeenCalled();
  });

  it("keeps a Performance half-open window invariant under valid Parquet regrouping", async () => {
    const end = "2026-11-01T01:00:00Z", later = "2026-11-01T02:00:00Z";
    const rows = [Date.parse(from) + 1000, Date.parse(end)].map((timestamp) => ({
      timestamp, status: 200, cache: "HIT", resp_bytes: 10, ttl: 30,
    }));
    const split = [
      { ...file, end, bytes: parquetFixture([rows[0]]) },
      { ...file, key: "next.parquet", start: end, end: later, bytes: parquetFixture([rows[1]]) },
    ];
    const request = { start_time: from, end_time: end, sections: ["ttl_dist"] };
    const count = (body: { ttl_dist: { count: number }[] }) => body.ttl_dist.reduce((sum, bucket) => sum + bucket.count, 0);
    await analyticalFiles(split);
    expect(count(await analyticalPost("/api/performance/aggregates", request))).toBe(1);
    clearManifestCache();
    await analyticalFiles([{ ...file, key: "joined.parquet", end: later, bytes: parquetFixture(rows) }]);
    expect(count(await analyticalPost("/api/performance/aggregates", request))).toBe(1);
    const raw = sqlBuilder.buildQueryRequest({
      sql: `SELECT count(*) AS count FROM logs WHERE timestamp >= '${from}' AND timestamp <= '${end}'`,
      max_rows: 10, explain: false,
    }, "fixture-service", from, end);
    expect((await analyticalPost("/api/query", raw)).data).toEqual([{ count: 2 }]);
    clearManifestCache();
    await analyticalFiles(split);
    expect((await analyticalPost("/api/query", raw)).data).toEqual([{ count: 2 }]);
  });

  it("conservatively discovers sub-second windows despite native manifest second precision", async () => {
    const start = "2026-11-01T00:00:00.500Z", end = "2026-11-01T00:00:01.500Z";
    await analyticalFiles([{ ...file, start: "2026-11-01T00:00:01Z", end: "2026-11-01T00:00:02Z",
      bytes: parquetFixture([1100, 1600].map((offset) => ({
        timestamp: Date.parse(from) + offset, status: 200, cache: "HIT", resp_bytes: 10, ttl: 30,
      }))) }]);
    const data = await analyticalPost("/api/performance/aggregates", {
      start_time: start, end_time: end, sections: ["ttl_dist"],
    });
    expect(data.ttl_dist.reduce((sum: number, bucket: { count: number }) => sum + bucket.count, 0)).toBe(1);
  });

  it("isolates RUM filters from retired request custom columns without losing request filters", async () => {
    const requestBytes = parquetFixture([
      { timestamp: Date.parse(from) + 1000, status: 200, cache: "HIT", resp_bytes: 10, ttl: 30, tenant: "selected" },
      { timestamp: Date.parse(from) + 1000, status: 200, cache: "HIT", resp_bytes: 10, ttl: 30, tenant: "other" },
    ]);
    const rumKey = "processed/rum/client_vitals/transition.parquet";
    const rumBytes = parquetWriteBuffer({ columnData: [
      { name: "timestamp", type: "TIMESTAMP", data: [new Date(from)] },
      { name: "metric_name", type: "STRING", data: ["LCP"] },
      { name: "metric_value", type: "DOUBLE", data: [1000] },
      { name: "browser", type: "STRING", data: ["Chrome"] },
    ] });
    source.fetchFile.mockImplementation(async (key: string) => ({
      bytes: key === rumKey ? rumBytes : requestBytes, cached: true,
    }));
    const options = { serviceId: "fixture-service", customFields: [{ id: "tenant", type: "string" as const }] };
    const requestParams = {
      start_time: from, end_time: to, service_id: "fixture-service", sections: ["ttl_dist" as const],
      filters: { tenant: { mode: "include" as const, values: ["selected"] } },
    };
    const assertRequestFilter = async () => {
      const result = await executePerformanceAggregates(requestParams);
      expect(result.ttl_dist?.reduce((sum, bucket) => sum + bucket.count, 0)).toBe(1);
    };
    await ensureCloudRange(from, to, signal, ["request"], options);
    await assertRequestFilter();
    vi.mocked(fetchManifest).mockResolvedValueOnce({ complete: true, files: [{ ...file, key: rumKey }] });
    await ensureCloudRange(from, to, signal, ["rum"]);
    expect(await getDuckDBEngine().executeSql("SELECT count(*) AS count FROM requests")).toEqual([{ count: 0 }]);
    const params = { start_time: from, end_time: to, filters: requestParams.filters };
    await expect(cloudRumAnalytics(params)).rejects.toThrow("Unsupported RUM filter");
    await expect(cloudRumLiveEvents(params)).rejects.toThrow("Unsupported RUM filter");
    expect((await cloudRumAnalytics({ filters: { browser_name: { mode: "include", values: ["Chrome"] } } })).beacon_count).toBe(1);
    expect(await cloudRumLiveEvents({ filters: { browser_name: { mode: "include", values: ["Chrome"] } } })).toHaveLength(1);
    await ensureCloudRange(from, to, signal, ["request"], options);
    await assertRequestFilter();
  });

  it("rejects a weak revision before consulting derived files", async () => {
    vi.mocked(fetchManifest).mockResolvedValueOnce({ complete: true, files: [{ ...file, etag: 'W/"v1"' }] });
    await expect(ensureCloudRange(from, to, signal, ["request"], {
      projection: { columns: ["timestamp", "status"] },
    })).rejects.toThrow("strong ETag");
    expect(source.readDerivedFile).not.toHaveBeenCalled();
    expect(source.fetchFile).not.toHaveBeenCalled();
  });

  it("reuses unchanged resident files while discovering and ingesting fresh tails", async () => {
    const files = [0, 1].map((index) => ({ ...file, key: `resident-${index}.parquet`, etag: `"${index}"` }));
    const buffers = files.map((_, index) => parquetFixture([
      { timestamp: Date.parse(from) + index + 1000, status: 200, cache: "HIT", resp_bytes: 10 },
    ]));
    vi.mocked(fetchManifest)
      .mockResolvedValueOnce({ complete: true, files: [files[0]] })
      .mockResolvedValueOnce({ complete: true, files: [files[0]] })
      .mockResolvedValueOnce({ complete: true, files });
    source.fetchFile.mockImplementation(async (key: string) => ({
      bytes: buffers[files.findIndex((entry) => entry.key === key)], cached: true,
    }));
    const engine = getDuckDBEngine();
    for (let index = 0; index < 3; index++) {
      await ensureCloudRange(from, to, signal, ["request"], { serviceId: "fixture-service" });
    }
    expect(await engine.executeSql("SELECT count(*) AS count FROM requests")).toEqual([{ count: 2 }]);
    expect(source.fetchFile).toHaveBeenCalledTimes(2);
    expect(fetchManifest).toHaveBeenCalledTimes(3);
  });

  it("advances the native loader cache when the observed resync uses the same origin scope", async () => {
    const actual = await vi.importActual<typeof import("./dashboard/manifest")>(
      "./dashboard/manifest",
    );
    vi.mocked(fetchManifest).mockImplementation(actual.fetchManifest);
    const bytes = parquetFixture([
      { timestamp: Date.parse(from) + 1000, status: 200, cache: "HIT", resp_bytes: 10 },
    ]);
    source.fetchFile.mockResolvedValue({ bytes, cached: true });
    source.fetchJson.mockResolvedValue({
      files: [file],
      next_cursor: null,
      complete: true,
      catalog_generation: 8,
    });
    await ensureCloudRange(from, to, signal, ["request"], {
      serviceId: "fixture-service",
    });

    const observer = Object.assign(vi.fn(), {
      manifestCacheScope: () =>
        dashboardManifestCacheScope("http://localhost/", "fixture-service"),
    });
    const loader = vi.mocked(fetchManifest).mock.calls[0][0];
    expect(observer.manifestCacheScope()).toBe(loader.manifestCacheScope?.());
    observeManifestCommit(observer, { type: "resync", generation: 8 });
    await ensureCloudRange(from, to, signal, ["request"], {
      serviceId: "fixture-service",
    });

    expect(source.fetchJson).toHaveBeenCalledTimes(2);
  });

  it("skips data fetches for files lacking all requireAnyColumns", async () => {
    Object.assign(wholeReadLimits, DEFAULT_WHOLE_READ_LIMITS);
    const withCmcd = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: 500,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: 1000 }, (_, i) => new Date(Date.parse(from) + i * 1000)) },
        { name: "status", type: "INT32", data: Array.from({ length: 1000 }, () => 200) },
        { name: "url", type: "STRING", data: Array.from({ length: 1000 }, (_, i) => `/wide/${"x".repeat(300)}/${i}`) },
        { name: "cmcd_sid", type: "STRING", data: Array.from({ length: 1000 }, (_, i) => `s${i % 3}`) },
      ],
    });
    const withoutCmcd = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: 500,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: 1000 }, (_, i) => new Date(Date.parse(from) + i * 1000)) },
        { name: "status", type: "INT32", data: Array.from({ length: 1000 }, () => 200) },
        { name: "url", type: "STRING", data: Array.from({ length: 1000 }, (_, i) => `/p/${"y".repeat(300)}/${i}`) },
      ],
    });
    expect(withoutCmcd.byteLength).toBeGreaterThan(wholeReadLimits.anyUpToBytes);
    const files = [
      { ...file, key: "processed/request/has-cmcd.parquet", size: withCmcd.byteLength, etag: '"c1"' },
      { ...file, key: "processed/request/no-cmcd.parquet", size: withoutCmcd.byteLength, etag: '"c2"' },
    ];
    const buffers = new Map([
      [files[0].key, withCmcd],
      [files[1].key, withoutCmcd],
    ]);
    vi.mocked(fetchManifest).mockResolvedValue({ complete: true, files });
    const rangeKeys: string[] = [];
    source.fetchRange.mockImplementation(async (entry: { key: string }, start: number, end: number) => {
      rangeKeys.push(entry.key);
      return buffers.get(entry.key)!.slice(start, end);
    });
    const wholeKeys: string[] = [];
    source.fetchFile.mockImplementation(async (key: string) => {
      wholeKeys.push(key);
      return { bytes: buffers.get(key)!.slice(0), cached: false };
    });
    await ensureCloudRange(from, to, signal, ["request"], {
      serviceId: "fixture-service",
      projection: {
        columns: ["timestamp", "status", "cmcd_sid"],
        requireAnyColumns: ["cmcd_sid", "cmcd_br", "cmcd_bl", "cmcd_ot"],
      },
    });
    // no-cmcd.parquet (> anyUpToBytes) only gets a single footer probe, never a whole-file fetch or data ranges.
    expect(wholeKeys).not.toContain(files[1].key);
    expect(rangeKeys.filter((k) => k === files[1].key)).toHaveLength(1);
    const rows = await getDuckDBEngine().executeSql("SELECT count(*) AS count FROM requests");
    expect(rows).toEqual([{ count: 1000 }]);
  });

  it("prunes all-null row groups and files for requireAnyColumns via footer statistics without fetching data ranges", async () => {
    Object.assign(wholeReadLimits, DEFAULT_WHOLE_READ_LIMITS);
    const allNullScored = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: 500,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: 1000 }, (_, i) => new Date(Date.parse(from) + i * 1000)) },
        { name: "status", type: "INT32", data: Array.from({ length: 1000 }, () => 200) },
        { name: "url", type: "STRING", data: Array.from({ length: 1000 }, (_, i) => `/wide/${"x".repeat(300)}/${i}`) },
        { name: "edge_score", type: "INT32", data: Array.from({ length: 1000 }, () => null) },
      ],
    });
    const partialScored = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: 500,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: 1000 }, (_, i) => new Date(Date.parse(from) + i * 1000)) },
        { name: "status", type: "INT32", data: Array.from({ length: 1000 }, () => 200) },
        { name: "url", type: "STRING", data: Array.from({ length: 1000 }, (_, i) => `/wide/${"y".repeat(300)}/${i}`) },
        { name: "edge_score", type: "INT32", data: Array.from({ length: 1000 }, (_, i) => (i >= 500 ? 75 : null)) },
      ],
    });
    expect(allNullScored.byteLength).toBeGreaterThan(wholeReadLimits.anyUpToBytes);
    const files = [
      { ...file, key: "processed/request/all-null-score.parquet", size: allNullScored.byteLength, etag: '"s1"' },
      { ...file, key: "processed/request/partial-score.parquet", size: partialScored.byteLength, etag: '"s2"' },
    ];
    const buffers = new Map([
      [files[0].key, allNullScored],
      [files[1].key, partialScored],
    ]);
    vi.mocked(fetchManifest).mockResolvedValue({ complete: true, files });
    const rangeKeys: string[] = [];
    source.fetchRange.mockImplementation(async (entry: { key: string }, start: number, end: number) => {
      rangeKeys.push(entry.key);
      return buffers.get(entry.key)!.slice(start, end);
    });
    const wholeKeys: string[] = [];
    source.fetchFile.mockImplementation(async (key: string) => {
      wholeKeys.push(key);
      return { bytes: buffers.get(key)!.slice(0), cached: false };
    });

    await ensureCloudRange(from, to, signal, ["request"], {
      serviceId: "fixture-service",
      projection: {
        columns: ["timestamp", "status", "edge_score"],
        requireAnyColumns: ["edge_score"],
      },
    });
    // all-null-score.parquet (> anyUpToBytes) has edge_score in schema but 100% null across all RGs -> 1 footer probe, 0 data ranges, 0 whole fetches.
    expect(wholeKeys).not.toContain(files[0].key);
    expect(rangeKeys.filter((k) => k === files[0].key)).toHaveLength(1);
    const rows = await getDuckDBEngine().executeSql("SELECT count(*) AS count FROM requests");
    expect(rows).toEqual([{ count: 500 }]);
  });

  it("reads files <= anyUpToBytes whole-first with requireAnyColumns while still pruning absent and larger files", async () => {
    Object.assign(wholeReadLimits, DEFAULT_WHOLE_READ_LIMITS);
    const tinyScored = parquetWriteBuffer({
      codec: "SNAPPY",
      rowGroupSize: 100,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: 100 }, (_, i) => new Date(Date.parse(from) + i * 1000)) },
        { name: "edge_score", type: "INT32", data: Array.from({ length: 100 }, () => 80) },
      ],
    });
    const tinyUnscored = parquetWriteBuffer({
      codec: "SNAPPY",
      rowGroupSize: 100,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: 100 }, (_, i) => new Date(Date.parse(from) + i * 1000)) },
        { name: "status", type: "INT32", data: Array.from({ length: 100 }, () => 200) },
      ],
    });
    const largeUnscored = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: 500,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: 1000 }, (_, i) => new Date(Date.parse(from) + i * 1000)) },
        { name: "url", type: "STRING", data: Array.from({ length: 1000 }, (_, i) => `/wide/${"z".repeat(300)}/${i}`) },
      ],
    });
    expect(tinyScored.byteLength).toBeLessThanOrEqual(wholeReadLimits.anyUpToBytes);
    expect(tinyUnscored.byteLength).toBeLessThanOrEqual(wholeReadLimits.anyUpToBytes);
    expect(largeUnscored.byteLength).toBeGreaterThan(wholeReadLimits.anyUpToBytes);
    const files = [
      { ...file, key: "processed/request/window=tiny-scored.parquet", size: tinyScored.byteLength, etag: '"ts1"' },
      { ...file, key: "processed/request/window=tiny-unscored.parquet", size: tinyUnscored.byteLength, etag: '"tu1"' },
      { ...file, key: "processed/request/compact=large-unscored.parquet", size: largeUnscored.byteLength, etag: '"lu1"' },
    ];
    const buffers = new Map([
      [files[0].key, tinyScored],
      [files[1].key, tinyUnscored],
      [files[2].key, largeUnscored],
    ]);
    vi.mocked(fetchManifest).mockResolvedValue({ complete: true, files });
    const rangeKeys: string[] = [];
    source.fetchRange.mockImplementation(async (entry: { key: string }, start: number, end: number) => {
      rangeKeys.push(entry.key);
      return buffers.get(entry.key)!.slice(start, end);
    });
    const wholeKeys: string[] = [];
    source.fetchFile.mockImplementation(async (key: string) => {
      wholeKeys.push(key);
      return { bytes: buffers.get(key)!.slice(0), cached: false };
    });
    const read = await ensureCloudRange(from, to, signal, ["request"], {
      serviceId: "fixture-service",
      projection: {
        columns: ["timestamp", "edge_score"],
        requireAnyColumns: ["edge_score"],
      },
    });
    expect(wholeKeys).toContain(files[0].key);
    expect(wholeKeys).toContain(files[1].key);
    expect(wholeKeys).not.toContain(files[2].key);
    expect(rangeKeys.filter((k) => k === files[0].key)).toHaveLength(0);
    expect(rangeKeys.filter((k) => k === files[1].key)).toHaveLength(0);
    expect(rangeKeys.filter((k) => k === files[2].key)).toHaveLength(1);
    expect(await read.executeSql("SELECT count(*)::INT AS count FROM requests")).toEqual([{ count: 100 }]);
    read.release?.();
  });

  it("falls back to whole GET on sub-4 MiB requireAnyColumns compacts with 8+ ranges at 45-59% while skipping absent compacts", async () => {
    Object.assign(wholeReadLimits, DEFAULT_WHOLE_READ_LIMITS);
    const rgRows = 500;
    const rowGroups = 10;
    const totalRows = rgRows * rowGroups;
    let seed = 31;
    const randStr = (len: number) => Array.from({ length: len }, () => {
      seed = (seed * 1103515245 + 12345) % 2147483648;
      return String.fromCharCode(33 + (seed % 90));
    }).join("");
    const scoredCompact = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: rgRows,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: totalRows }, (_, i) => new Date(Date.parse(from) + i * 100)) },
        { name: "edge_sid", type: "STRING", data: Array.from({ length: totalRows }, () => randStr(260)) },
        { name: "url", type: "STRING", data: Array.from({ length: totalRows }, () => `/${randStr(270)}`) },
        { name: "edge_score", type: "INT32", data: Array.from({ length: totalRows }, (_, i) => 50 + (i % 50)) },
      ],
    });
    const absentCompact = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: rgRows,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: totalRows }, (_, i) => new Date(Date.parse(from) + i * 100)) },
        { name: "url", type: "STRING", data: Array.from({ length: totalRows }, () => `/${randStr(270)}`) },
        { name: "status", type: "INT32", data: Array.from({ length: totalRows }, () => 200) },
      ],
    });
    const plan = planParquetProjection(
      await readWholeParquetFooter(scoredCompact),
      new Set(["timestamp", "edge_sid", "edge_score"]),
    );
    const plannedRangeBytes = plan.ranges.reduce((sum, r) => sum + (r.end - r.start), 0);
    const ratio = plannedRangeBytes / scoredCompact.byteLength;
    expect(scoredCompact.byteLength).toBeGreaterThan(wholeReadLimits.anyUpToBytes);
    expect(scoredCompact.byteLength).toBeLessThan(4 * 1024 * 1024);
    expect(absentCompact.byteLength).toBeGreaterThan(wholeReadLimits.anyUpToBytes);
    expect(absentCompact.byteLength).toBeLessThan(4 * 1024 * 1024);
    expect(plan.ranges.length).toBeGreaterThanOrEqual(8);
    expect(ratio).toBeGreaterThanOrEqual(0.45);
    expect(ratio).toBeLessThan(0.60);
    const files = [
      { ...file, key: "processed/request/compact=scored-mid.parquet", size: scoredCompact.byteLength, etag: '"sc1"' },
      { ...file, key: "processed/request/compact=absent-mid.parquet", size: absentCompact.byteLength, etag: '"ac1"' },
    ];
    const buffers = new Map([
      [files[0].key, scoredCompact],
      [files[1].key, absentCompact],
    ]);
    vi.mocked(fetchManifest).mockResolvedValue({ complete: true, files });
    const dataRangeKeys: string[] = [];
    const footerRangeKeys: string[] = [];
    source.fetchRange.mockImplementation(async (entry: { key: string }, start: number, end: number) => {
      const buf = buffers.get(entry.key)!;
      if (end === buf.byteLength) footerRangeKeys.push(entry.key);
      else dataRangeKeys.push(entry.key);
      return buf.slice(start, end);
    });
    const wholeKeys: string[] = [];
    source.fetchFile.mockImplementation(async (key: string) => {
      wholeKeys.push(key);
      return { bytes: buffers.get(key)!.slice(0), cached: false };
    });
    const read = await ensureCloudRange(from, to, signal, ["request"], {
      serviceId: "fixture-service",
      projection: {
        columns: ["timestamp", "edge_sid", "edge_score"],
        requireAnyColumns: ["edge_score"],
      },
    });
    expect(footerRangeKeys.filter((k) => k === files[0].key)).toHaveLength(1);
    expect(wholeKeys).not.toContain(files[0].key);
    expect(dataRangeKeys.filter((k) => k === files[0].key)).toHaveLength(1);
    expect(footerRangeKeys.filter((k) => k === files[1].key)).toHaveLength(1);
    expect(wholeKeys).not.toContain(files[1].key);
    expect(dataRangeKeys.filter((k) => k === files[1].key)).toHaveLength(0);
    expect(await read.executeSql("SELECT count(*)::INT AS count FROM requests")).toEqual([{ count: totalRows }]);
    read.release?.();
  });

  it("falls back post-footer to 1 whole GET on <=6 MiB closed-hour compacts with edge_score and >15 sparse ranges while skipping absent compacts", async () => {
    Object.assign(wholeReadLimits, DEFAULT_WHOLE_READ_LIMITS);
    const rgRows = 400;
    const rowGroups = 19;
    const totalRows = rgRows * rowGroups;
    let seed = 41;
    const randStr = (len: number) => Array.from({ length: len }, () => {
      seed = (seed * 1103515245 + 12345) % 2147483648;
      return String.fromCharCode(33 + (seed % 90));
    }).join("");
    const scoredCompact = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: rgRows,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: totalRows }, (_, i) => new Date(Date.parse(from) + i * 100)) },
        { name: "edge_score", type: "INT32", data: Array.from({ length: totalRows }, (_, i) => 50 + (i % 50)) },
        { name: "ua", type: "STRING", data: Array.from({ length: totalRows }, () => randStr(360)) },
        { name: "url", type: "STRING", data: Array.from({ length: totalRows }, () => `/${randStr(360)}`) },
      ],
    });
    const absentCompact = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: rgRows,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: totalRows }, (_, i) => new Date(Date.parse(from) + i * 100)) },
        { name: "ua", type: "STRING", data: Array.from({ length: totalRows }, () => randStr(360)) },
        { name: "url", type: "STRING", data: Array.from({ length: totalRows }, () => `/${randStr(360)}`) },
      ],
    });
    const plan = planParquetProjection(
      await readWholeParquetFooter(scoredCompact),
      new Set(["timestamp", "edge_score"]),
    );
    const plannedRangeBytes = plan.ranges.reduce((sum, r) => sum + (r.end - r.start), 0);
    expect(scoredCompact.byteLength).toBeGreaterThan(wholeReadLimits.anyUpToBytes);
    expect(scoredCompact.byteLength).toBeLessThanOrEqual(wholeReadLimits.closedHourUpToBytes);
    expect(absentCompact.byteLength).toBeGreaterThan(wholeReadLimits.anyUpToBytes);
    expect(absentCompact.byteLength).toBeLessThanOrEqual(wholeReadLimits.closedHourUpToBytes);
    expect(plan.ranges.length).toBeGreaterThan(15);
    expect(plannedRangeBytes / scoredCompact.byteLength).toBeLessThan(0.30);

    const files = [
      { ...file, key: "processed/request/year=2026/month=11/day=01/hour=00/compact=scored-sparse.parquet", size: scoredCompact.byteLength, etag: '"ss1"' },
      { ...file, key: "processed/request/year=2026/month=11/day=01/hour=00/compact=absent-sparse.parquet", size: absentCompact.byteLength, etag: '"as1"' },
    ];
    const buffers = new Map([
      [files[0].key, scoredCompact],
      [files[1].key, absentCompact],
    ]);
    vi.mocked(fetchManifest).mockResolvedValue({ complete: true, files });
    const wholeCache = new Map<string, ArrayBuffer>();
    const footerRangeKeys: string[] = [];
    const dataRangeKeys: string[] = [];
    const wholeNetworkCalls: { key: string; identity?: string; expectedEtag?: string }[] = [];
    source.fetchRange.mockImplementation(async (entry: { key: string }, start: number, end: number) => {
      const buf = buffers.get(entry.key)!;
      if (end === buf.byteLength) footerRangeKeys.push(entry.key);
      else dataRangeKeys.push(entry.key);
      return buf.slice(start, end);
    });
    source.fetchFile.mockImplementation(async (key: string, _sig?: AbortSignal, mode?: { identity?: string; expectedEtag?: string }) => {
      const id = mode?.identity ?? "";
      const hit = wholeCache.get(id);
      if (hit) return { bytes: hit.slice(0), cached: true };
      wholeNetworkCalls.push({ key, identity: mode?.identity, expectedEtag: mode?.expectedEtag });
      const buf = buffers.get(key)!;
      wholeCache.set(id, buf.slice(0));
      return { bytes: buf.slice(0), cached: false };
    });
    const mutableSource = source as unknown as { hasFile?: (key: string, mode?: { identity?: string; expectedEtag?: string }) => Promise<boolean> };
    const prevHasFile = mutableSource.hasFile;
    mutableSource.hasFile = async (_key: string, mode?: { identity?: string }) => wholeCache.has(mode?.identity ?? "");
    try {
      const pass1 = await ensureCloudRange(from, to, signal, ["request"], {
        serviceId: "fixture-service",
        projection: {
          columns: ["timestamp", "edge_score"],
          requireAnyColumns: ["edge_score"],
        },
      });
      expect(await pass1.executeSql("SELECT count(*)::INT AS count FROM requests")).toEqual([{ count: totalRows }]);
      pass1.release?.();

      expect(footerRangeKeys.filter((k) => k === files[0].key)).toHaveLength(1);
      expect(dataRangeKeys.filter((k) => k === files[0].key)).toHaveLength(1);
      expect(wholeNetworkCalls).toHaveLength(0);
      expect(footerRangeKeys.filter((k) => k === files[1].key)).toHaveLength(1);
      expect(dataRangeKeys.filter((k) => k === files[1].key)).toHaveLength(0);

      // Pass 2 reuses the persisted derived whole file with zero additional footer, range, or network whole GET calls.
      const pass2 = await ensureCloudRange(from, to, signal, ["request"], {
        serviceId: "fixture-service",
        projection: {
          columns: ["timestamp", "edge_score", "ua"],
          requireAnyColumns: ["edge_score"],
        },
      });
      expect(await pass2.executeSql("SELECT count(*)::INT AS count FROM requests")).toEqual([{ count: totalRows }]);
      pass2.release?.();
      expect(wholeNetworkCalls).toHaveLength(0);
      expect(footerRangeKeys.filter((k) => k === files[0].key)).toHaveLength(1);
      expect(dataRangeKeys).toHaveLength(1);
    } finally {
      if (prevHasFile === undefined) delete mutableSource.hasFile;
      else mutableSource.hasFile = prevHasFile;
    }
  });

  it("reuses cached Pass 1 ranges on >15 uncovered sparse ranges when savedBytes >= uncovered bytes", async () => {
    Object.assign(wholeReadLimits, DEFAULT_WHOLE_READ_LIMITS);
    const rgRows = 190;
    const rowGroups = 19;
    const totalRows = rgRows * rowGroups;
    let seed = 53;
    const randStr = (len: number) => Array.from({ length: len }, () => {
      seed = (seed * 1103515245 + 12345) % 2147483648;
      return String.fromCharCode(33 + (seed % 90));
    }).join("");
    const bytes = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: rgRows,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: totalRows }, (_, i) => new Date(Date.parse(from) + i * 100)) },
        { name: "prid", type: "STRING", data: Array.from({ length: totalRows }, (_, i) => `p-${i}`) },
        { name: "ua", type: "STRING", data: Array.from({ length: totalRows }, () => randStr(220)) },
        { name: "filler", type: "STRING", data: Array.from({ length: totalRows }, () => randStr(1390)) },
        { name: "edge_score", type: "INT32", data: Array.from({ length: totalRows }, (_, i) => 50 + (i % 50)) },
      ],
    });
    expect(bytes.byteLength).toBeGreaterThan(wholeReadLimits.anyUpToBytes);
    expect(bytes.byteLength).toBeLessThanOrEqual(wholeReadLimits.closedHourUpToBytes);
    const entry = {
      ...file,
      key: "processed/request/year=2026/month=11/day=01/hour=00/compact=cached-sparse.parquet",
      size: bytes.byteLength,
      etag: '"cs1"',
    };
    vi.mocked(fetchManifest).mockResolvedValue({ complete: true, files: [entry] });
    const pass1Ranges = planParquetProjection(await readWholeParquetFooter(bytes), new Set(["timestamp", "prid", "ua"])).ranges;
    const pass1Bytes = pass1Ranges.reduce((sum, r) => sum + (r.end - r.start), 0);
    expect(pass1Ranges.length).toBeGreaterThan(15);
    expect(pass1Bytes / bytes.byteLength).toBeLessThan(0.30);

    let dataRangeBytes = 0;
    let dataRangeCalls = 0;
    source.fetchRange.mockImplementation(async (_entry: ManifestFile, start: number, end: number) => {
      if (end < bytes.byteLength) {
        dataRangeCalls += 1;
        dataRangeBytes += end - start;
      }
      return bytes.slice(start, end);
    });
    source.fetchFile.mockImplementation(async () => ({ bytes: bytes.slice(0), cached: false }));

    wholeReadLimits.closedHourUpToBytes = 0;
    const pass1 = await ensureCloudRange(from, to, signal, ["request"], {
      serviceId: "fixture-service",
      projection: { columns: ["timestamp", "prid", "ua"] },
    });
    expect(await pass1.executeSql("SELECT count(*)::INT AS count FROM requests")).toEqual([{ count: totalRows }]);
    pass1.release?.();
    expect(source.fetchFile).not.toHaveBeenCalled();
    expect(dataRangeCalls).toBeGreaterThan(15);

    Object.assign(wholeReadLimits, DEFAULT_WHOLE_READ_LIMITS);
    dataRangeBytes = 0;
    dataRangeCalls = 0;
    const pass2 = await ensureCloudRange(from, to, signal, ["request"], {
      serviceId: "fixture-service",
      projection: {
        columns: ["timestamp", "ua", "edge_score"],
        requireAnyColumns: ["edge_score"],
      },
    });
    expect(await pass2.executeSql("SELECT count(*)::INT AS count FROM requests")).toEqual([{ count: totalRows }]);
    pass2.release?.();

    expect(source.fetchFile).not.toHaveBeenCalled();
    expect(dataRangeBytes).toBeGreaterThan(0);
    expect(dataRangeBytes).toBeLessThan(pass1Bytes / 4);
  });

  it("removes replaced, retired and other-service rows before using a new manifest", async () => {
    const original = parquetFixture([
      { timestamp: Date.parse(from) + 1000, status: 200, cache: "HIT", resp_bytes: 10 },
    ]);
    const replacement = parquetFixture([
      { timestamp: Date.parse(from) + 1000, status: 503, cache: "MISS", resp_bytes: 20 },
    ]);
    source.fetchFile.mockResolvedValueOnce({ bytes: original, cached: true })
      .mockResolvedValue({ bytes: replacement, cached: true });
    vi.mocked(fetchManifest).mockResolvedValueOnce({
      complete: true, files: [{ ...file, etag: '"original"' }],
    }).mockResolvedValue({ complete: true, files: [{ ...file, etag: '"replacement"' }] });
    const engine = getDuckDBEngine();
    await ensureCloudRange(from, to, signal, ["request"], { serviceId: "first" });
    await ensureCloudRange(from, to, signal, ["request"], { serviceId: "first" });
    expect(await engine.executeSql("SELECT service_id, status FROM requests")).toEqual([{ service_id: "first", status: 503 }]);
    await ensureCloudRange(from, to, signal, ["request"], { serviceId: "second" });
    expect(source.fetchFile).toHaveBeenCalledTimes(3);
    expect(await engine.executeSql("SELECT service_id FROM requests")).toEqual([{ service_id: "second" }]);
    vi.mocked(fetchManifest).mockResolvedValueOnce({ complete: true, files: [] });
    await ensureCloudRange(from, to, signal, ["request"], { serviceId: "second" });
    expect(await engine.executeSql("SELECT count(*) AS count FROM requests")).toEqual([{ count: 0 }]);
  });

  it("retries an interrupted tail without duplicating already resident rows", async () => {
    const tail = { ...file, key: "tail.parquet" };
    const bytes = parquetFixture([
      { timestamp: Date.parse(from) + 1000, status: 200, cache: "HIT", resp_bytes: 10 },
    ]);
    source.fetchFile.mockResolvedValue({ bytes, cached: true });
    await ensureCloudRange(from, to, signal);
    vi.mocked(fetchManifest).mockResolvedValue({ complete: true, files: [file, tail] });
    source.fetchFile.mockRejectedValueOnce(new DOMException("Aborted", "AbortError"));
    await expect(ensureCloudRange(from, to, signal)).rejects.toThrow("Aborted");
    await ensureCloudRange(from, to, signal);
    expect(await getDuckDBEngine().executeSql("SELECT count(*) AS count FROM requests")).toEqual([{ count: 2 }]);
    expect(source.fetchFile).toHaveBeenCalledTimes(3);
  });

  it("honors registered string, numeric and boolean custom filters in raw domain queries", async () => {
    const bytes = parquetWriteBuffer({ columnData: [
      { name: "timestamp", type: "TIMESTAMP", data: [new Date(from), new Date(from)] },
      { name: "ttl", type: "DOUBLE", data: [30, 30] },
      { name: "tenant", type: "STRING", data: ["selected", "excluded"] },
      { name: "plan", type: "DOUBLE", data: [2, 3] },
      { name: "flag", type: "BOOLEAN", data: [true, false] },
    ] });
    source.fetchFile.mockResolvedValue({ bytes, cached: true });
    await ensureCloudRange(from, to, signal, ["request"], { serviceId: "fixture-service" });
    await ensureCloudRange(from, to, signal, ["request"], {
      serviceId: "fixture-service", customFields: [
        { id: "tenant", type: "string" }, { id: "plan", type: "number" }, { id: "flag", type: "boolean" },
      ],
    });
    for (const [field, value] of [["tenant", "selected"], ["plan", "2.0"], ["flag", "true"]]) {
      const result = await executePerformanceAggregates({
        start_time: from, end_time: to, service_id: "fixture-service", sections: ["ttl_dist"],
        filters: { [field]: { mode: "include", values: [value] } },
      });
      expect(result.ttl_dist?.reduce((total, bucket) => total + bucket.count, 0), field).toBe(1);
    }
    expect(source.fetchFile).toHaveBeenCalledTimes(1);
  });

  it("installs optional native custom columns before ingesting the first scoring file", async () => {
    const bytes = parquetWriteBuffer({ columnData: [
      { name: "timestamp", type: "TIMESTAMP", data: [new Date(from)] },
      { name: "edge_score_l1", type: "DOUBLE", data: [72] },
      { name: "edge_cookie_compliance", type: "STRING", data: ["pass"] },
    ] });
    source.fetchFile.mockResolvedValue({ bytes, cached: false });
    await ensureCloudRange(from, to, signal, ["request"], { serviceId: "fixture-service",
      customFields: [{ id: "edge_score_l1", type: "number" }, { id: "edge_cookie_compliance", type: "string" }] });
    expect(await getDuckDBEngine().executeSql("SELECT edge_score_l1, edge_cookie_compliance FROM requests"))
      .toEqual([{ edge_score_l1: 72, edge_cookie_compliance: "pass" }]);
    const fetchJson = vi.mocked(fetchManifest).mock.calls.at(-1)![0];
    await fetchJson("/api/files?dataset=request", signal);
    expect(source.fetchJson).toHaveBeenCalledWith("/api/files?dataset=request&service_id=fixture-service", signal);
  });

  it("maps native RUM parquet fields, identities and units into the frontend contract", async () => {
    const vitalsKey = "processed/rum/client_vitals/fixture.parquet";
    const errorsKey = "processed/rum/client_errors/fixture.parquet";
    const at = new Date(Date.parse(from) + 1000);
    const vitalBytes = parquetWriteBuffer({ columnData: [
      { name: "timestamp", type: "TIMESTAMP", data: [at, at, at] },
      { name: "metric_name", type: "STRING", data: ["LCP", "CLS", "page_load"] },
      { name: "metric_value", type: "DOUBLE", data: [2000, 0.05, 3500] },
      ...["pathname", "browser", "os", "device", "cid", "req_id"].map((name, index) => ({
        name, type: "STRING" as const,
        data: Array(3).fill(["/home", "Chrome", "Test OS", "desktop", "client-a", "beacon-a"][index]),
      })),
    ] });
    const errorBytes = parquetWriteBuffer({ columnData: [
      { name: "timestamp", type: "TIMESTAMP", data: [at] },
      { name: "error_message", type: "STRING", data: ["Failure"] },
      { name: "error_file", type: "STRING", data: ["app.js"] },
      { name: "error_line", type: "INT32", data: [12] },
      { name: "error_col", type: "INT32", data: [4] },
      { name: "pathname", type: "STRING", data: ["/home"] },
      { name: "req_id", type: "STRING", data: ["beacon-b"] },
    ] });
    vi.mocked(fetchManifest).mockResolvedValueOnce({ complete: true, files: [
      { ...file, key: vitalsKey }, { ...file, key: errorsKey },
    ] });
    source.fetchFile.mockImplementation(async (key: string) => ({
      bytes: key === vitalsKey ? vitalBytes : errorBytes, cached: false,
    }));
    await ensureCloudRange(from, to, signal, ["rum"]);
    const result = await cloudRumAnalytics({ start_time: from, end_time: to, signal });
    expect(result).toMatchObject({
      beacon_count: 2, pageview_count: 1, error_count: 1,
      environments: { browsers: { Chrome: 1 } },
      vitals: { lcp: { p75: 2 }, cls: { p75: 0.05 } },
      worst_pages: [{ path: "/home", avg_load_time: 3.5, lcp_p75: 2 }],
      errors: [{ message: "Failure", file: "app.js", line: 12, col: 4, count: 1 }],
    });
    expect(await cloudRumUsage({ start_time: from, end_time: to, signal }, 0.005)).toMatchObject({
      total_beacons: 2, total_estimated_class_a: 2, total_estimated_cost_usd: 0.00001,
      data: [{ date: "2026-11-01", beacon_count: 2 }],
    });
    vi.mocked(fetchManifest).mockResolvedValue({
      complete: true, files: [{ ...file, key: vitalsKey }, { ...file, key: errorsKey }],
    });
    source.fetchFile.mockClear();
    await ensureCloudRange(from, to, signal, ["rum"]);
    expect(source.fetchFile).not.toHaveBeenCalled();
    vi.mocked(fetchManifest).mockResolvedValue({
      complete: true, files: [{ ...file, key: vitalsKey }],
    });
    await ensureCloudRange(from, to, signal, ["rum"]);
    expect(await cloudRumUsage({ start_time: from, end_time: to, signal }, 0.005))
      .toMatchObject({ total_beacons: 1 });
    vi.mocked(fetchManifest).mockResolvedValue({ complete: true, files: [] });
    await ensureCloudRange(from, to, signal, ["request"]);
    expect(await getDuckDBEngine().executeSql("SELECT count(*) AS count FROM client_vitals")).toEqual([{ count: 0 }]);
  });

  it("loads real Parquet into DuckDB without visiting dashboard and clears the previous range", async () => {
    const bytes = parquetFixture([
      { timestamp: Date.parse(from) + 1000, status: 503, cache: "MISS", resp_bytes: 4096 },
    ]);
    source.fetchFile.mockResolvedValue({ bytes, cached: false });
    const snapshots: Array<ReturnType<typeof cloudLoadingStore.getSnapshot>> = [];
    const unsubscribe = cloudLoadingStore.subscribe(() => snapshots.push(cloudLoadingStore.getSnapshot()));
    await ensureCloudRange(from, to, signal);
    expect(await getDuckDBEngine().executeSql("SELECT status, resp_bytes FROM requests"))
      .toEqual([{ status: 503, resp_bytes: 4096 }]);
    expect(snapshots.some((snapshot) => snapshot?.stage === "listing")).toBe(true);
    expect(snapshots.some((snapshot) => snapshot?.progress?.done === 1 &&
      snapshot.progress.downloadedBytes === bytes.byteLength)).toBe(true);
    expect(cloudLoadingStore.getSnapshot()).toBeNull();
    vi.mocked(fetchManifest).mockResolvedValueOnce({ files: [], complete: true });
    await ensureCloudRange(from, to, signal);
    expect(await getDuckDBEngine().executeSql("SELECT count(*) AS count FROM requests")).toEqual([{ count: 0 }]);
    unsubscribe();
  });

  it("records cached file bytes and clears progress when a scan fails", async () => {
    const bytes = parquetFixture([
      { timestamp: Date.parse(from) + 1000, status: 200, cache: "HIT", resp_bytes: 10 },
    ]);
    source.fetchFile.mockResolvedValue({ bytes, cached: true });
    let cachedBytes = 0;
    const unsubscribe = cloudLoadingStore.subscribe(() => {
      cachedBytes = Math.max(cachedBytes, cloudLoadingStore.getSnapshot()?.progress?.cachedBytes ?? 0);
    });

    await ensureCloudRange(from, to, signal);
    expect(cachedBytes).toBe(bytes.byteLength);
    vi.mocked(fetchManifest).mockResolvedValueOnce({
      files: [{ ...file, key: "unavailable.parquet" }], complete: true,
    });
    source.fetchFile.mockRejectedValueOnce(new Error("file unavailable"));
    await expect(ensureCloudRange(from, to, signal)).rejects.toThrow("file unavailable");
    expect(cloudLoadingStore.getSnapshot()).toBeNull();
    unsubscribe();
  });

  it("keeps cached file buffers owned by the source across worker transfers and repeated scans", async () => {
    const bytes = parquetFixture([{ timestamp: Date.parse(from), status: 200, cache: "HIT", resp_bytes: 1 }]);
    const original = new Uint8Array(bytes).slice();
    source.fetchFile.mockResolvedValue({ bytes, cached: true });
    await ensureCloudRange(from, to, signal);
    await ensureCloudRange(from, to, signal);
    expect(new Uint8Array(bytes)).toEqual(original);
    expect(await getDuckDBEngine().executeSql("SELECT count(*) AS count FROM logs")).toEqual([{ count: 1 }]);
    expect(source.fetchFile).toHaveBeenCalledTimes(1);
  });

  it("loads a RUM range of many small window files that would exceed the request file cap", async () => {
    const at = new Date(Date.parse(from) + 1000);
    const vitalBytes = parquetWriteBuffer({ columnData: [
      { name: "timestamp", type: "TIMESTAMP", data: [at] },
      { name: "metric_name", type: "STRING", data: ["LCP"] },
      { name: "metric_value", type: "DOUBLE", data: [2000] },
      ...["pathname", "browser", "os", "device", "cid", "req_id"].map((name, index) => ({
        name, type: "STRING" as const, data: [["/home", "Chrome", "Test OS", "desktop", "client-a", "beacon"][index]],
      })),
    ] });
    const files = Array.from({ length: 600 }, (_, i) => ({
      ...file, key: `processed/rum/client_vitals/w${i}.parquet`, size: vitalBytes.byteLength,
    }));
    vi.mocked(fetchManifest).mockResolvedValueOnce({ complete: true, files });
    source.fetchFile.mockImplementation(async () => ({ bytes: vitalBytes.slice(0), cached: false }));
    await ensureCloudRange(from, to, signal, ["rum"]);
    expect(await getDuckDBEngine().executeSql("SELECT count(*) AS count FROM client_vitals")).toEqual([{ count: 600 }]);
    vi.mocked(fetchManifest).mockResolvedValueOnce({
      complete: true, files: Array.from({ length: 2049 }, (_, i) => ({ ...files[0], key: `processed/rum/client_vitals/x${i}.parquet` })),
    });
    await expect(ensureCloudRange(from, to, signal, ["rum"])).rejects.toBeInstanceOf(CloudBudgetError);
  });

  it.each([
    { complete: false, files: [file] },
    { complete: true, files: [{ ...file, size: 65 * 1024 * 1024 }] },
    { complete: true, files: Array.from({ length: 257 }, () => file) },
  ])("rejects incomplete or oversized ranges before any download: %j", async (manifest) => {
    source.fetchFile.mockClear();
    vi.mocked(fetchManifest).mockResolvedValueOnce(manifest);
    await expect(ensureCloudRange(from, to, signal)).rejects.toThrow(/incomplete|budget/);
    expect(source.fetchFile).not.toHaveBeenCalled();
    expect(cloudLoadingStore.getSnapshot()).toBeNull();
  });

  it("shares >=65% projected whole-file fetches across column subsets via wholeKey while isolating scope, serviceId, etag, and size", async () => {
    const denseParquet = (tag: string, rows = 800) => parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: 400,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: rows }, (_, i) => new Date(Date.parse(from) + i)) },
        { name: "url", type: "STRING", data: Array.from({ length: rows }, (_, i) => `/${tag}/item-${i}-${"x".repeat(80)}`) },
        { name: "ua", type: "STRING", data: Array.from({ length: rows }, (_, i) => `Agent-${tag}-${i}-${"y".repeat(80)}`) },
        { name: "status", type: "INT32", data: Array.from({ length: rows }, () => 200) },
      ],
    });
    const bytesV1 = denseParquet("svc-a-v1");
    const bytesSvcB = denseParquet("svc-b-v1");
    const bytesV2 = denseParquet("svc-a-v2", 820);
    expect(bytesV1.byteLength).toBeGreaterThan(64 * 1024);

    const wholeCache = new Map<string, ArrayBuffer>();
    let networkWholeFetches = 0;
    let stitchedHeadFetches = 0;
    let activeBytes = bytesV1;
    source.fetchRange.mockImplementation(async (entry: ManifestFile, start: number, end: number) => {
      if (entry.key === "processed/request/truncated.parquet" && start === 0) {
        throw new Error("Range read failed (200): the exact 206 Content-Range is required");
      }
      if (start === 0) stitchedHeadFetches++;
      return activeBytes.slice(start, end);
    });
    source.fetchFile.mockImplementation(async (_key: string, _sig?: AbortSignal, mode?: { identity?: string }) => {
      const id = mode?.identity ?? "";
      const hit = wholeCache.get(id);
      if (hit) return { bytes: hit.slice(0), cached: true };
      networkWholeFetches++;
      wholeCache.set(id, activeBytes.slice(0));
      return { bytes: activeBytes.slice(0), cached: false };
    });

    const entryV1 = { ...file, key: "processed/request/shared.parquet", etag: "\"etag-v1\"", size: bytesV1.byteLength };
    vi.mocked(fetchManifest).mockResolvedValue({ files: [entryV1], complete: true });

    const expectedDerivedWholeKeyA = derivedWholeIdentity("fixture-session:svc-a", entryV1, "request");
    const read1 = await ensureCloudRange(from, to, signal, ["request"], {
      serviceId: "svc-a",
      projection: { columns: ["timestamp", "url", "ua"] },
    });
    expect(source.withOptions).toHaveBeenCalledWith({ serviceId: "svc-a" });
    expect(derived.has(JSON.stringify([entryV1.key, expectedDerivedWholeKeyA]))).toBe(true);
    expect(networkWholeFetches).toBe(0);
    expect(stitchedHeadFetches).toBe(1);
    read1.release?.();

    const read2 = await ensureCloudRange(from, to, signal, ["request"], {
      serviceId: "svc-a",
      projection: { columns: ["timestamp", "url", "ua", "status"] },
    });
    expect(networkWholeFetches).toBe(0);
    expect(stitchedHeadFetches).toBe(1);
    expect((await read2.executeSql("SELECT min(url) AS u FROM requests"))[0]).toMatchObject({
      u: expect.stringContaining("/svc-a-v1/"),
    });
    read2.release?.();

    // 2. Switching serviceId (svc-a -> svc-b) must NOT reuse svc-a's derived whole-file cache!
    activeBytes = bytesSvcB;
    const entrySvcB = { ...file, key: entryV1.key, etag: "\"etag-v1\"", size: bytesSvcB.byteLength };
    vi.mocked(fetchManifest).mockResolvedValue({ files: [entrySvcB], complete: true });
    const readB = await ensureCloudRange(from, to, signal, ["request"], {
      serviceId: "svc-b",
      projection: { columns: ["timestamp", "url", "ua"] },
    });
    expect(source.withOptions).toHaveBeenCalledWith({ serviceId: "svc-b" });
    expect(networkWholeFetches).toBe(0);
    expect(stitchedHeadFetches).toBe(2);
    expect((await readB.executeSql("SELECT min(url) AS u FROM requests"))[0]).toMatchObject({
      u: expect.stringContaining("/svc-b-v1/"),
    });
    readB.release?.();

    // 3. Rotating dashboardCacheScope (logout / user switch) must NOT reuse previous identity's derived whole-file cache!
    scopeState.value = "bob-analyst-no-pii-session";
    activeBytes = bytesV1;
    vi.mocked(fetchManifest).mockResolvedValue({ files: [entryV1], complete: true });
    const readBob = await ensureCloudRange(from, to, signal, ["request"], {
      serviceId: "svc-a",
      projection: { columns: ["timestamp", "url", "ua"] },
    });
    expect(networkWholeFetches).toBe(0);
    expect(stitchedHeadFetches).toBe(3);
    readBob.release?.();

    // 4. Rotating ETag / size must NOT reuse stale ETag derived whole-file bytes, and byteLength !== file.size rejects!
    activeBytes = bytesV2;
    const entryV2 = { ...file, key: entryV1.key, etag: "\"etag-v2\"", size: bytesV2.byteLength };
    vi.mocked(fetchManifest).mockResolvedValue({ files: [entryV2], complete: true });
    const readV2 = await ensureCloudRange(from, to, signal, ["request"], {
      serviceId: "svc-a",
      projection: { columns: ["timestamp", "url", "ua"] },
    });
    expect(networkWholeFetches).toBe(0);
    expect(stitchedHeadFetches).toBe(4);
    expect((await readV2.executeSql("SELECT count(*) AS n FROM requests"))[0]).toEqual({ n: 820 });
    readV2.release?.();

    const truncatedEntry = { ...entryV2, key: "processed/request/truncated.parquet" };
    const expectedTruncatedWholeKey = wholeFileIdentity(
      "bob-analyst-no-pii-session:svc-a",
      truncatedEntry,
      "request",
    );
    source.fetchFile.mockResolvedValueOnce({ bytes: new ArrayBuffer(12), cached: false });
    vi.mocked(fetchManifest).mockResolvedValueOnce({
      files: [truncatedEntry],
      complete: true,
    });
    await expect(
      ensureCloudRange(from, to, signal, ["request"], {
        serviceId: "svc-a",
        projection: { columns: ["timestamp", "url", "ua"] },
      }),
    ).rejects.toThrow(/Whole-file read .* returned 12 bytes, not/);
    expect(source.fetchFile).toHaveBeenLastCalledWith(truncatedEntry.key, expect.any(AbortSignal), {
      identity: expectedTruncatedWholeKey, expectedEtag: truncatedEntry.etag,
    });
  });

  it("skips writeDerivedFile across footer, whole-file, and range paths when signal aborts in flight", async () => {
    const oneGroupBytes = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: 400,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: 400 }, (_, i) => new Date(Date.parse(from) + i)) },
        { name: "status", type: "INT32", data: Array.from({ length: 400 }, () => 200) },
        { name: "ua", type: "STRING", data: Array.from({ length: 400 }, (_, i) => `/ua-${i}-${"u".repeat(700)}`) },
      ],
    });
    expect(oneGroupBytes.byteLength).toBeGreaterThan(256 * 1024);

    // 1. Footer read (line 191): aborting during footer fetchRange must skip writeDerivedFile(footerKey)
    const footerEntry = { ...file, key: "processed/request/abort-footer.parquet", size: oneGroupBytes.byteLength };
    vi.mocked(fetchManifest).mockResolvedValueOnce({ files: [footerEntry], complete: true });
    const footerAbort = new AbortController();
    source.writeDerivedFile.mockClear();
    source.fetchRange.mockImplementationOnce(async (_entry: ManifestFile, start: number, end: number) => {
      footerAbort.abort(new DOMException("Logged out during footer", "AbortError"));
      return oneGroupBytes.slice(start, end);
    });
    await expect(
      ensureCloudRange(from, to, footerAbort.signal, ["request"], {
        serviceId: "svc-a",
        projection: { columns: ["timestamp", "status"] },
      }),
    ).rejects.toThrow();
    expect(source.writeDerivedFile).not.toHaveBeenCalled();

    const wholeEntry = { ...file, key: "processed/request/abort-whole.parquet", size: oneGroupBytes.byteLength };
    const savedLimits = { ...wholeReadLimits };
    Object.assign(wholeReadLimits, { anyUpToBytes: 0, closedHourUpToBytes: 0 });
    vi.mocked(fetchManifest).mockResolvedValueOnce({ files: [wholeEntry], complete: true });
    const wholeAbort = new AbortController();
    source.fetchRange.mockImplementation(async (_entry: ManifestFile, start: number, end: number) => {
      if (start === 0) {
        wholeAbort.abort(new DOMException("Logged out during stitched head", "AbortError"));
      }
      return oneGroupBytes.slice(start, end);
    });
    const prevFetchFile = source.fetchFile.getMockImplementation();
    const wholeFetchFileCallsBefore = source.fetchFile.mock.calls.length;
    source.fetchFile.mockImplementation(async () => {
      throw new Error("fetchFile should not run after abort during stitched head");
    });
    try {
      await expect(
        ensureCloudRange(from, to, wholeAbort.signal, ["request"], {
          serviceId: "svc-a",
          projection: { columns: ["timestamp", "status", "ua"] },
        }),
      ).rejects.toThrow();
      expect(source.fetchFile.mock.calls.length).toBe(wholeFetchFileCallsBefore);
    } finally {
      if (prevFetchFile) source.fetchFile.mockImplementation(prevFetchFile);
      Object.assign(wholeReadLimits, savedLimits);
    }
    expect(
      source.writeDerivedFile.mock.calls.filter(
        ([, id]) => String(id).includes("\"projection\"") || String(id).includes("\"parquet-whole-v1\""),
      ),
    ).toEqual([]);
    source.writeDerivedFile.mockClear();

    const rangeEntry = { ...file, key: "processed/request/abort-range.parquet", size: oneGroupBytes.byteLength };
    vi.mocked(fetchManifest).mockResolvedValueOnce({ files: [rangeEntry], complete: true });
    const rangeAbort = new AbortController();
    let rangeCallIdx = 0;
    source.fetchRange.mockImplementation(async (_entry: ManifestFile, start: number, end: number) => {
      rangeCallIdx += 1;
      // Call 1 is footer tail; Call 2 is the single coalesced ["timestamp", "status"] range!
      if (rangeCallIdx === 2) {
        rangeAbort.abort(new DOMException("Logged out during range", "AbortError"));
      }
      return oneGroupBytes.slice(start, end);
    });
    await expect(
      ensureCloudRange(from, to, rangeAbort.signal, ["request"], {
        serviceId: "svc-a",
        projection: { columns: ["timestamp", "status"] },
      }),
    ).rejects.toThrow();
    const projCalls = source.writeDerivedFile.mock.calls.filter(
      ([, identity]) => String(identity).includes("\"projection\""),
    );
    expect(projCalls).toEqual([]);
  });

  it("prunes out-of-window and non-matching row groups during projected scans without poisoning wider windows", async () => {
    const startMs = Date.parse(from);
    const rgRows = 500;
    const pad = "x".repeat(320);
    const timestamps = Array.from({ length: rgRows * 4 }, (_, i) => {
      const rg = Math.floor(i / rgRows);
      return new Date(startMs + rg * 600_000 + (i % rgRows) * 1000);
    });
    const pops = Array.from({ length: rgRows * 4 }, (_, i) => ["AMS", "IAD", "FRA", "SJC"][Math.floor(i / rgRows)]);
    const bytes = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: rgRows,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: timestamps },
        { name: "pop", type: "STRING", data: pops },
        { name: "wide", type: "STRING", data: Array.from({ length: rgRows * 4 }, (_, i) => `${i}-${pad}`) },
      ],
    });
    // Open-hour file above 256 KiB so it uses footer-planned range reads.
    expect(bytes.byteLength).toBeGreaterThan(512 * 1024);
    const openEnd = new Date(Date.now() + 60_000).toISOString();
    const entry = { ...file, key: "processed/request/pruned-rgs.parquet", end: openEnd, size: bytes.byteLength };
    vi.mocked(fetchManifest).mockResolvedValue({ files: [entry], complete: true });

    let dataRangeCalls = 0;
    let dataRangeBytes = 0;
    source.fetchRange.mockImplementation(async (_entry: ManifestFile, start: number, end: number) => {
      const chunk = bytes.slice(start, end);
      if (end < bytes.byteLength) {
        dataRangeCalls += 1;
        dataRangeBytes += chunk.byteLength;
      }
      return chunk;
    });

    const filteredRead = await ensureCloudRange(from, to, signal, ["request"], {
      projection: {
        columns: ["timestamp", "pop"],
        filters: [{ field: "pop", mode: "include", values: ["IAD"] }],
      },
    });
    expect(await filteredRead.executeSql("SELECT pop, count(*)::INT AS n FROM requests GROUP BY pop"))
      .toEqual([{ pop: "IAD", n: rgRows }]);
    expect(dataRangeCalls).toBe(1);
    const filteredBytes = dataRangeBytes;
    filteredRead.release?.();

    dataRangeCalls = 0;
    const emptyRead = await ensureCloudRange(from, to, signal, ["request"], {
      projection: {
        columns: ["timestamp", "pop"],
        filters: [{ field: "pop", mode: "include", values: ["NRT"] }],
      },
    });
    expect(dataRangeCalls).toBe(0);
    expect(await emptyRead.executeSql("SELECT count(*)::INT AS n FROM requests")).toEqual([{ n: 0 }]);
    emptyRead.release?.();

    // 3. Unfiltered wider read on the same file must NOT reuse the pruned RG-1-only cache entry.
    dataRangeCalls = 0;
    dataRangeBytes = 0;
    const fullRead = await ensureCloudRange(from, to, signal, ["request"], {
      projection: { columns: ["timestamp", "pop"] },
    });
    expect(await fullRead.executeSql("SELECT count(*)::INT AS n FROM requests")).toEqual([{ n: rgRows * 4 }]);
    expect(dataRangeBytes).toBeGreaterThan(filteredBytes * 2);
    fullRead.release?.();
  });

  it("falls back to a single whole-file fetch when a multi-row-group projection needs 8+ ranges covering >=60% of the file", async () => {
    // 12 row groups where wanted columns (`timestamp`, `url`, `status`) + gaps cover ~65-75% of the file
    // while each unneeded `ua` chunk exceeds baseGap + SOFT_MERGE_MAX_GAP, leaving >= 8 ranges.
    const rgRows = 500;
    const rowGroups = 12;
    const totalRows = rgRows * rowGroups;
    let seed = 7;
    const randStr = (len: number) => Array.from({ length: len }, () => {
      seed = (seed * 1103515245 + 12345) % 2147483648;
      return String.fromCharCode(33 + (seed % 90));
    }).join("");
    const bytes = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: rgRows,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: totalRows }, (_, i) => new Date(Date.parse(from) + i * 100)) },
        { name: "url", type: "STRING", data: Array.from({ length: totalRows }, () => `/${randStr(380)}`) },
        { name: "ua", type: "STRING", data: Array.from({ length: totalRows }, () => randStr(220)) },
        { name: "status", type: "INT32", data: Array.from({ length: totalRows }, () => 200) },
      ],
    });
    const entry = { ...file, key: "processed/request/assets-compact.parquet", size: bytes.byteLength };
    const plan = planParquetProjection(await readWholeParquetFooter(bytes), new Set(["timestamp", "url", "status"]));
    const plannedRangeBytes = plan.ranges.reduce((sum, r) => sum + (r.end - r.start), 0);
    expect(plan.ranges.length).toBeGreaterThanOrEqual(8);
    expect(plannedRangeBytes / bytes.byteLength).toBeGreaterThanOrEqual(0.6);
    expect(plannedRangeBytes / bytes.byteLength).toBeLessThan(0.85);
    vi.mocked(fetchManifest).mockResolvedValue({ files: [entry], complete: true });

    let dataRangeCalls = 0;
    source.fetchRange.mockImplementation(async (_f: ManifestFile, start: number, end: number) => {
      if (end < bytes.byteLength) dataRangeCalls++;
      return bytes.slice(start, end);
    });
    source.fetchFile.mockImplementation(async () => ({ bytes: bytes.slice(0), cached: false }));

    const read = await ensureCloudRange(from, to, signal, ["request"], {
      projection: { columns: ["timestamp", "url", "status"] },
    });
    expect(source.fetchFile).not.toHaveBeenCalled();
    expect(dataRangeCalls).toBe(1);
    expect(await read.executeSql("SELECT count(*)::INT AS n FROM requests")).toEqual([{ n: totalRows }]);
    read.release?.();
  });

  it("shares a single whole-file fetch across two-pass projections on high-fan-out multi-row-group compacts", async () => {
    const rgRows = 500;
    const rowGroups = 20;
    const totalRows = rgRows * rowGroups;
    let seed = 19;
    const randStr = (len: number) => Array.from({ length: len }, () => {
      seed = (seed * 1103515245 + 12345) % 2147483648;
      return String.fromCharCode(33 + (seed % 90));
    }).join("");
    const bytes = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: rgRows,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: totalRows }, (_, i) => new Date(Date.parse(from) + i * 100)) },
        { name: "ip", type: "STRING", data: Array.from({ length: totalRows }, (_, i) => `198.51.100.${i % 250}`) },
        { name: "meta", type: "STRING", data: Array.from({ length: totalRows }, () => randStr(220)) },
        { name: "ua", type: "STRING", data: Array.from({ length: totalRows }, () => randStr(220)) },
        { name: "url", type: "STRING", data: Array.from({ length: totalRows }, () => `/${randStr(220)}`) },
        { name: "status", type: "INT32", data: Array.from({ length: totalRows }, () => 200) },
      ],
    });
    const openEnd = new Date(Date.now() + 60_000).toISOString();
    const entry = {
      ...file,
      key: "processed/request/year=2026/month=11/day=25/hour=07/catalog1/sessions-compact.parquet",
      end: openEnd,
      size: bytes.byteLength,
      etag: "\"etag-sess\"",
    };
    const pass1Plan = planParquetProjection(await readWholeParquetFooter(bytes), new Set(["timestamp", "ip", "meta", "status"]));
    const pass1Bytes = pass1Plan.ranges.reduce((sum, r) => sum + (r.end - r.start), 0);
    expect(pass1Plan.ranges.length).toBeGreaterThanOrEqual(20);
    expect(pass1Bytes / bytes.byteLength).toBeGreaterThanOrEqual(0.3);
    expect(pass1Bytes / bytes.byteLength).toBeLessThan(0.45);
    vi.mocked(fetchManifest).mockResolvedValue({ files: [entry], complete: true });

    const wholeCache = new Map<string, ArrayBuffer>();
    let networkWholeFetches = 0;
    let dataRangeCalls = 0;
    source.fetchRange.mockImplementation(async (_f: ManifestFile, start: number, end: number) => {
      if (end < bytes.byteLength) dataRangeCalls++;
      return bytes.slice(start, end);
    });
    source.fetchFile.mockImplementation(async (_key: string, _sig?: AbortSignal, mode?: { identity?: string }) => {
      const id = mode?.identity ?? "";
      const hit = wholeCache.get(id);
      if (hit) return { bytes: hit.slice(0), cached: true };
      networkWholeFetches++;
      wholeCache.set(id, bytes.slice(0));
      return { bytes: bytes.slice(0), cached: false };
    });

    const pass1 = await ensureCloudRange(from, to, signal, ["request"], {
      projection: { columns: ["timestamp", "ip", "meta", "status"] },
    });
    expect(await pass1.executeSql("SELECT count(*)::INT AS n FROM requests")).toEqual([{ n: totalRows }]);
    pass1.release?.();

    const pass2 = await ensureCloudRange(from, to, signal, ["request"], {
      projection: { columns: ["timestamp", "ip", "ua", "url"] },
    });
    expect(await pass2.executeSql("SELECT count(*)::INT AS n FROM requests")).toEqual([{ n: totalRows }]);
    pass2.release?.();

    expect(networkWholeFetches).toBe(0);
    expect(dataRangeCalls).toBe(1);
  });

  it("keeps a narrow ~5% multi-row-group projection ranged on a 6-8 MiB compact instead of downloading it whole", async () => {
    const rgRows = 500;
    const rowGroups = 20;
    const totalRows = rgRows * rowGroups;
    let seed = 23;
    const randStr = (len: number) => Array.from({ length: len }, () => {
      seed = (seed * 1103515245 + 12345) % 2147483648;
      return String.fromCharCode(33 + (seed % 90));
    }).join("");
    const bytes = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: rgRows,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: totalRows }, (_, i) => new Date(Date.parse(from) + i * 100)) },
        { name: "ip", type: "STRING", data: Array.from({ length: totalRows }, (_, i) => `198.51.100.${i % 250}`) },
        { name: "ua", type: "STRING", data: Array.from({ length: totalRows }, () => randStr(330)) },
        { name: "url", type: "STRING", data: Array.from({ length: totalRows }, () => `/${randStr(330)}`) },
        { name: "status", type: "INT32", data: Array.from({ length: totalRows }, () => 200) },
      ],
    });
    expect(bytes.byteLength).toBeGreaterThan(6 * 1024 * 1024);
    expect(bytes.byteLength).toBeLessThan(8 * 1024 * 1024);
    const entry: ManifestFile = {
      ...file,
      key: "processed/request/year=2026/month=12/day=24/hour=04/compact=c20-narrow.parquet",
      end: new Date(Date.now() + 60_000).toISOString(),
      size: bytes.byteLength,
      etag: "\"etag-narrow-c20\"",
    };
    const plan = planParquetProjection(await readWholeParquetFooter(bytes), new Set(["timestamp", "ip", "status"]));
    const plannedBytes = plan.ranges.reduce((sum, r) => sum + (r.end - r.start), 0);
    expect(plan.ranges.length).toBeGreaterThanOrEqual(20);
    expect(plannedBytes / bytes.byteLength).toBeLessThan(0.1);
    vi.mocked(fetchManifest).mockResolvedValue({ files: [entry], complete: true });

    let dataRangeCalls = 0;
    let dataRangeBytes = 0;
    source.fetchRange.mockImplementation(async (_f: ManifestFile, start: number, end: number) => {
      if (end < bytes.byteLength) {
        dataRangeCalls++;
        dataRangeBytes += end - start;
      }
      return bytes.slice(start, end);
    });
    source.fetchFile.mockImplementation(async () => ({ bytes: bytes.slice(0), cached: false }));

    const read = await ensureCloudRange(from, to, signal, ["request"], {
      projection: { columns: ["timestamp", "ip", "status"] },
    });
    expect(await read.executeSql("SELECT count(*)::INT AS n FROM requests")).toEqual([{ n: totalRows }]);
    read.release?.();

    expect(source.fetchFile).not.toHaveBeenCalled();
    expect(dataRangeCalls).toBeLessThanOrEqual(plan.ranges.length);
    expect(dataRangeCalls).toBeGreaterThan(0);
    expect(dataRangeBytes).toBeLessThan(bytes.byteLength * 0.2);
  });

  it("reuses Pass 1 cached ranges across a second projection pass without whole-file re-download or wasted bytes", async () => {
    const rgRows = 300;
    const rowGroups = 10;
    const totalRows = rgRows * rowGroups;
    let seed = 17;
    const randStr = (len: number) => Array.from({ length: len }, () => {
      seed = (seed * 1103515245 + 12345) % 2147483648;
      return String.fromCharCode(33 + (seed % 90));
    }).join("");
    const bytes = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: rgRows,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: totalRows }, (_, i) => new Date(Date.parse(from) + i * 100)) },
        { name: "ip", type: "STRING", data: Array.from({ length: totalRows }, (_, i) => `198.51.100.${i % 200}`) },
        { name: "ua", type: "STRING", data: Array.from({ length: totalRows }, () => randStr(200)) },
        { name: "url", type: "STRING", data: Array.from({ length: totalRows }, () => `/${randStr(200)}`) },
        { name: "status", type: "INT32", data: Array.from({ length: totalRows }, () => 200) },
      ],
    });
    const openEnd = new Date(Date.now() + 60_000).toISOString();
    const entry = {
      ...file,
      key: "processed/request/year=2026/month=11/day=25/hour=07/catalog1/sessions-10rg.parquet",
      end: openEnd,
      size: bytes.byteLength,
      etag: "\"etag-10rg\"",
    };
    vi.mocked(fetchManifest).mockResolvedValue({ files: [entry], complete: true });

    const wholeCache = new Map<string, ArrayBuffer>();
    let networkWholeFetches = 0;
    let totalRangeCalls = 0;
    let totalRangeBytes = 0;
    source.fetchRange.mockImplementation(async (_f: ManifestFile, start: number, end: number) => {
      totalRangeCalls++;
      totalRangeBytes += end - start;
      return bytes.slice(start, end);
    });
    source.fetchFile.mockImplementation(async (_key: string, _sig?: AbortSignal, mode?: { identity?: string }) => {
      const id = mode?.identity ?? "";
      const hit = wholeCache.get(id);
      if (hit) return { bytes: hit.slice(0), cached: true };
      networkWholeFetches++;
      wholeCache.set(id, bytes.slice(0));
      return { bytes: bytes.slice(0), cached: false };
    });
    (source as unknown as { hasFile?: (key: string, mode?: { identity?: string }) => Promise<boolean> }).hasFile =
      async (_key: string, mode?: { identity?: string }) => wholeCache.has(mode?.identity ?? "");

    const pass1 = await ensureCloudRange(from, to, signal, ["request"], {
      projection: { columns: ["timestamp", "ip", "status"] },
    });
    expect(await pass1.executeSql("SELECT count(*)::INT AS n FROM requests")).toEqual([{ n: totalRows }]);
    pass1.release?.();
    const rangesAfterPass1 = totalRangeCalls;

    const pass2 = await ensureCloudRange(from, to, signal, ["request"], {
      projection: { columns: ["timestamp", "ip", "ua", "url"] },
    });
    expect(await pass2.executeSql("SELECT count(*)::INT AS n FROM requests")).toEqual([{ n: totalRows }]);
    pass2.release?.();

    expect(networkWholeFetches).toBe(0);
    expect(totalRangeBytes).toBeLessThanOrEqual(bytes.byteLength);
    expect(totalRangeCalls).toBeLessThanOrEqual(rangesAfterPass1 + 4);
  });

  it("fetches compacts up to preferWholeUpToBytes once with zero range calls across /sessions Pass 1 and Pass 2", async () => {
    const rgRows = 200;
    const rowGroups = 10;
    const totalRows = rgRows * rowGroups;
    let seed = 17;
    const randStr = (len: number) => Array.from({ length: len }, () => {
      seed = (seed * 1103515245 + 12345) & 0x7fffffff;
      return String.fromCharCode(33 + (seed % 90));
    }).join("");
    const fileStartMs = Date.parse(from) - 300_000;
    const bytes = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: rgRows,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: totalRows }, (_, i) => new Date(fileStartMs + i * 300)) },
        { name: "ip", type: "STRING", data: Array.from({ length: totalRows }, (_, i) => `198.51.100.${i % 200}`) },
        { name: "ua", type: "STRING", data: Array.from({ length: totalRows }, () => randStr(180)) },
        { name: "url", type: "STRING", data: Array.from({ length: totalRows }, () => `/${randStr(180)}`) },
        { name: "status", type: "INT32", data: Array.from({ length: totalRows }, () => 200) },
      ],
    });
    expect(bytes.byteLength).toBeGreaterThan(256 * 1024);
    const entry = {
      ...file,
      key: "processed/request/year=2026/month=11/day=25/hour=09/catalog1/sessions-c32.parquet",
      start: new Date(fileStartMs).toISOString(),
      end: new Date(Date.now() + 60_000).toISOString(),
      size: bytes.byteLength,
      etag: "\"etag-c32\"",
    };
    vi.mocked(fetchManifest).mockResolvedValue({ files: [entry], complete: true });

    const wholeCache = new Map<string, ArrayBuffer>();
    let networkWholeFetches = 0;
    let totalRangeCalls = 0;
    source.fetchRange.mockImplementation(async (_f: ManifestFile, start: number, end: number) => {
      totalRangeCalls++;
      return bytes.slice(start, end);
    });
    source.fetchFile.mockImplementation(async (_key: string, _sig?: AbortSignal, mode?: { identity?: string }) => {
      const id = mode?.identity ?? "";
      const hit = wholeCache.get(id);
      if (hit) return { bytes: hit.slice(0), cached: true };
      networkWholeFetches++;
      wholeCache.set(id, bytes.slice(0));
      return { bytes: bytes.slice(0), cached: false };
    });
    (source as unknown as { hasFile?: (key: string, mode?: { identity?: string }) => Promise<boolean> }).hasFile =
      async (_key: string, mode?: { identity?: string }) => wholeCache.has(mode?.identity ?? "");

    const pass1 = await ensureCloudRange(from, to, signal, ["request"], {
      projection: { columns: ["timestamp", "ip", "status"], preferWholeUpToBytes: 8 * 1024 * 1024 },
    });
    const [{ n: pass1Rows }] = await pass1.executeSql("SELECT count(*)::INT AS n FROM requests") as [{ n: number }];
    expect(pass1Rows).toBeGreaterThan(0);
    expect(pass1Rows).toBeLessThan(totalRows);
    pass1.release?.();

    const pass2 = await ensureCloudRange(from, to, signal, ["request"], {
      projection: { columns: ["timestamp", "ip", "ua", "url"], preferWholeUpToBytes: 8 * 1024 * 1024 },
    });
    const [{ n: pass2Rows }] = await pass2.executeSql("SELECT count(*)::INT AS n FROM requests") as [{ n: number }];
    expect(pass2Rows).toBe(pass1Rows);
    pass2.release?.();

    expect(networkWholeFetches).toBe(1);
    expect(totalRangeCalls).toBe(0);
  });

  it("reads a >2 MiB compact whole-first on wide projections (>=12 columns, >=50% overlap) without footer probes", async () => {
    Object.assign(wholeReadLimits, DEFAULT_WHOLE_READ_LIMITS);
    const rgRows = 500;
    const rowGroups = 6;
    const totalRows = rgRows * rowGroups;
    let seed = 17;
    const randStr = (len: number) => Array.from({ length: len }, () => {
      seed = (seed * 1103515245 + 12345) % 2147483648;
      return String.fromCharCode(33 + (seed % 90));
    }).join("");
    const startMs = Date.parse("2026-11-25T07:00:00Z");
    const stepMs = 1000;
    const endMs = startMs + totalRows * stepMs;
    const bytes = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: rgRows,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: totalRows }, (_, i) => new Date(startMs + i * stepMs)) },
        { name: "status", type: "INT32", data: Array.from({ length: totalRows }, () => 200) },
        { name: "url", type: "STRING", data: Array.from({ length: totalRows }, () => randStr(400)) },
        { name: "ua", type: "STRING", data: Array.from({ length: totalRows }, () => randStr(400)) },
      ],
    });
    expect(bytes.byteLength).toBeGreaterThan(2 * 1024 * 1024);

    const entry: ManifestFile = {
      key: "processed/request/year=2026/month=11/day=25/hour=07/compact=1795591080-1795592640-c4-n136953-abc.parquet",
      start: new Date(startMs).toISOString(),
      end: new Date(endMs).toISOString(),
      rows: totalRows,
      size: bytes.byteLength,
      etag: "\"etag-wide\"",
    };
    vi.mocked(fetchManifest).mockResolvedValue({ files: [entry], complete: true });

    let rangeCalls = 0;
    let fileCalls = 0;
    source.fetchRange.mockImplementation(async (_f: ManifestFile, start: number, end: number) => {
      rangeCalls++;
      return bytes.slice(start, end);
    });
    source.fetchFile.mockImplementation(async () => {
      fileCalls++;
      return { bytes: bytes.slice(0), cached: false };
    });

    const wideColumns = [
      "timestamp", "status", "cache", "resp_bytes", "edge", "url",
      "ua", "referer", "ip", "host", "country", "asn",
    ];
    const read = await ensureCloudRange(
      new Date(startMs - 60_000).toISOString(),
      new Date(endMs + 60_000).toISOString(),
      signal,
      ["request"],
      { projection: { columns: wideColumns } },
    );
    const [{ n }] = await read.executeSql("SELECT count(*)::INT AS n FROM requests") as [{ n: number }];
    expect(n).toBe(totalRows);
    read.release?.();

    expect(fileCalls).toBe(1);
    expect(rangeCalls).toBe(0);
  });

  it("fails fast without footer probes when over-budget wide-projection compacts exceed byteLimit, and caps >2 MiB whole concurrency to 2", async () => {
    Object.assign(wholeReadLimits, DEFAULT_WHOLE_READ_LIMITS);
    const rgRows = 500;
    const rowGroups = 6;
    const totalRows = rgRows * rowGroups;
    let seed = 23;
    const randStr = (len: number) => Array.from({ length: len }, () => {
      seed = (seed * 1103515245 + 12345) % 2147483648;
      return String.fromCharCode(33 + (seed % 90));
    }).join("");
    const startMs = Date.parse("2026-11-25T07:00:00Z");
    const stepMs = 1000;
    const endMs = startMs + totalRows * stepMs;
    const bytes = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: rgRows,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: totalRows }, (_, i) => new Date(startMs + i * stepMs)) },
        { name: "status", type: "INT32", data: Array.from({ length: totalRows }, () => 200) },
        { name: "url", type: "STRING", data: Array.from({ length: totalRows }, () => randStr(400)) },
        { name: "ua", type: "STRING", data: Array.from({ length: totalRows }, () => randStr(400)) },
      ],
    });
    expect(bytes.byteLength).toBeGreaterThan(2 * 1024 * 1024);
    expect(bytes.byteLength).toBeLessThanOrEqual(DEFAULT_WHOLE_READ_LIMITS.closedHourUpToBytes);

    const entries: ManifestFile[] = Array.from({ length: 6 }, (_, i) => ({
      key: `processed/request/year=2026/month=11/day=25/hour=0${i + 7}/compact=c4-n${i}.parquet`,
      start: new Date(startMs).toISOString(),
      end: new Date(endMs).toISOString(),
      rows: totalRows,
      size: bytes.byteLength,
      etag: `"etag-wide-${i}"`,
    }));
    vi.mocked(fetchManifest).mockResolvedValue({ files: entries, complete: true });

    let rangeCalls = 0;
    let inFlightLarge = 0;
    let peakLarge = 0;
    source.fetchRange.mockImplementation(async (_f: ManifestFile, start: number, end: number) => {
      rangeCalls++;
      return bytes.slice(start, end);
    });
    source.fetchFile.mockImplementation(async () => {
      inFlightLarge++;
      peakLarge = Math.max(peakLarge, inFlightLarge);
      await new Promise((resolve) => setTimeout(resolve, 15));
      inFlightLarge--;
      return { bytes: bytes.slice(0), cached: false };
    });

    const wideColumns = [
      "timestamp", "status", "cache", "resp_bytes", "edge", "url",
      "ua", "referer", "ip", "host", "country", "asn",
      "pop", "method", "proto", "tls",
    ];

    // Over-budget wide-projection (> closedHourUpToBytes) fails fast before issuing any 206 footer probes.
    wholeReadLimits.closedHourUpToBytes = 2 * 1024 * 1024;
    await expect(ensureCloudRange(
      new Date(startMs - 60_000).toISOString(),
      new Date(endMs + 60_000).toISOString(),
      signal,
      ["request"],
      { projection: { columns: wideColumns, maxBytes: bytes.byteLength * 2 } },
    )).rejects.toBeInstanceOf(CloudBudgetError);
    expect(rangeCalls).toBe(0);
    expect(source.fetchFile).not.toHaveBeenCalled();

    Object.assign(wholeReadLimits, DEFAULT_WHOLE_READ_LIMITS);
    const read = await ensureCloudRange(
      new Date(startMs - 60_000).toISOString(),
      new Date(endMs + 60_000).toISOString(),
      signal,
      ["request"],
      { projection: { columns: wideColumns } },
    );
    read.release?.();
    expect(rangeCalls).toBe(0);
    expect(source.fetchFile).toHaveBeenCalledTimes(6);
    expect(peakLarge).toBeLessThanOrEqual(2);
    expect(peakLarge).toBe(2);
  });

  it("reads a low-overlap >2 MiB boundary compact whole-first without footer probes on both wide and narrow projections", async () => {
    Object.assign(wholeReadLimits, DEFAULT_WHOLE_READ_LIMITS);
    const rgRows = 500;
    const rowGroups = 6;
    const totalRows = rgRows * rowGroups;
    let seed = 41;
    const randStr = (len: number) => Array.from({ length: len }, () => {
      seed = (seed * 1103515245 + 12345) % 2147483648;
      return String.fromCharCode(33 + (seed % 90));
    }).join("");
    const startMs = Date.parse("2026-11-25T12:00:00Z");
    const stepMs = 160;
    const endMs = startMs + totalRows * stepMs;
    const bytes = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: rgRows,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: totalRows }, (_, i) => new Date(startMs + i * stepMs)) },
        { name: "status", type: "INT32", data: Array.from({ length: totalRows }, () => 200) },
        { name: "url", type: "STRING", data: Array.from({ length: totalRows }, () => randStr(400)) },
        { name: "ua", type: "STRING", data: Array.from({ length: totalRows }, () => randStr(400)) },
      ],
    });
    expect(bytes.byteLength).toBeGreaterThan(2 * 1024 * 1024);
    expect(bytes.byteLength).toBeLessThanOrEqual(DEFAULT_WHOLE_READ_LIMITS.closedHourUpToBytes);

    const entry: ManifestFile = {
      key: "processed/request/year=2026/month=11/day=25/hour=12/catalog1/compact=1795608000-1795608480-c32-n40747.parquet",
      start: new Date(startMs).toISOString(),
      end: new Date(endMs).toISOString(),
      rows: totalRows,
      size: bytes.byteLength,
      etag: "\"etag-boundary-c32\"",
    };
    vi.mocked(fetchManifest).mockResolvedValue({ files: [entry], complete: true });

    let rangeCalls = 0;
    source.fetchRange.mockImplementation(async (_f: ManifestFile, start: number, end: number) => {
      rangeCalls++;
      return bytes.slice(start, end);
    });
    source.fetchFile.mockImplementation(async () => ({ bytes: bytes.slice(0), cached: false }));

    const lowOverlapFrom = new Date(endMs - Math.floor((endMs - startMs) * 0.25)).toISOString();
    const lowOverlapTo = new Date(endMs + 3_600_000).toISOString();
    const read = await ensureCloudRange(lowOverlapFrom, lowOverlapTo, signal, ["request"], {
      projection: { columns: ["timestamp", "status"] },
    });
    read.release?.();
    expect(rangeCalls).toBe(0);
    expect(source.fetchFile).toHaveBeenCalledTimes(1);
  });

  it("greedily packs newest wholeFirst candidates when candidateBytes exceeds byteLimit without wide-projection violation", async () => {
    Object.assign(wholeReadLimits, DEFAULT_WHOLE_READ_LIMITS);
    const rgRows = 500;
    const rowGroups = 6;
    const totalRows = rgRows * rowGroups;
    let seed = 53;
    const randStr = (len: number) => Array.from({ length: len }, () => {
      seed = (seed * 1103515245 + 12345) % 2147483648;
      return String.fromCharCode(33 + (seed % 90));
    }).join("");
    const baseStartMs = Date.parse("2026-11-25T06:00:00Z");
    const stepMs = 1000;
    const bytes = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: rgRows,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: totalRows }, (_, i) => new Date(baseStartMs + i * stepMs)) },
        { name: "status", type: "INT32", data: Array.from({ length: totalRows }, () => 200) },
        { name: "url", type: "STRING", data: Array.from({ length: totalRows }, () => randStr(400)) },
        { name: "ua", type: "STRING", data: Array.from({ length: totalRows }, () => randStr(400)) },
      ],
    });
    expect(bytes.byteLength).toBeGreaterThan(2 * 1024 * 1024);
    expect(bytes.byteLength).toBeLessThanOrEqual(DEFAULT_WHOLE_READ_LIMITS.closedHourUpToBytes);

    const entries: ManifestFile[] = Array.from({ length: 4 }, (_, i) => {
      const startMs = baseStartMs + i * 3_600_000;
      return {
        key: `processed/request/year=2026/month=11/day=25/hour=0${i + 6}/compact=c4-n${i}.parquet`,
        start: new Date(startMs).toISOString(),
        end: new Date(startMs + 3_000_000).toISOString(),
        rows: totalRows,
        size: bytes.byteLength,
        etag: `"etag-pack-${i}"`,
      };
    });
    vi.mocked(fetchManifest).mockResolvedValue({ files: entries, complete: true });

    const fetchedWholeKeys: string[] = [];
    const rangedKeys = new Set<string>();
    source.fetchFile.mockImplementation(async (key: string) => {
      fetchedWholeKeys.push(key);
      return { bytes: bytes.slice(0), cached: false };
    });
    source.fetchRange.mockImplementation(async (entry: ManifestFile, start: number, end: number) => {
      rangedKeys.add(entry.key);
      return bytes.slice(start, end);
    });

    const byteLimit = Math.floor(bytes.byteLength * 2.5);
    const read = await ensureCloudRange(
      new Date(baseStartMs).toISOString(),
      new Date(baseStartMs + 4 * 3_600_000).toISOString(),
      signal,
      ["request"],
      { projection: { columns: ["timestamp", "status"], maxBytes: byteLimit } },
    );
    const [{ n }] = await read.executeSql("SELECT count(*)::INT AS n FROM requests") as [{ n: number }];
    expect(n).toBe(totalRows * 4);
    read.release?.();

    expect(fetchedWholeKeys.length).toBeGreaterThan(0);
    expect(fetchedWholeKeys.length).toBeLessThan(4);
    // Newest file is packed first and never issues range/footer GETs.
    expect(fetchedWholeKeys).toContain(entries[3].key);
    expect(rangedKeys.has(entries[3].key)).toBe(false);
  });

  it("packs compact= candidates up to 85% of byteLimit with 25% capped reserve", async () => {
    Object.assign(wholeReadLimits, DEFAULT_WHOLE_READ_LIMITS);
    const rgRows = 500;
    const rowGroups = 6;
    const totalRows = rgRows * rowGroups;
    let seed = 67;
    const randStr = (len: number) => Array.from({ length: len }, () => {
      seed = (seed * 1103515245 + 12345) % 2147483648;
      return String.fromCharCode(33 + (seed % 90));
    }).join("");
    const baseStartMs = Date.parse("2026-11-25T01:00:00Z");
    const stepMs = 1000;
    const bytes = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: rgRows,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: totalRows }, (_, i) => new Date(baseStartMs + i * stepMs)) },
        { name: "status", type: "INT32", data: Array.from({ length: totalRows }, () => 200) },
        { name: "url", type: "STRING", data: Array.from({ length: totalRows }, () => randStr(400)) },
        { name: "ua", type: "STRING", data: Array.from({ length: totalRows }, () => randStr(400)) },
      ],
    });
    expect(bytes.byteLength).toBeGreaterThan(2 * 1024 * 1024);
    expect(bytes.byteLength).toBeLessThanOrEqual(DEFAULT_WHOLE_READ_LIMITS.closedHourUpToBytes);

    const entries: ManifestFile[] = Array.from({ length: 4 }, (_, i) => {
      const startMs = baseStartMs + i * 3_600_000;
      return {
        key: `processed/request/year=2026/month=11/day=25/hour=0${i + 1}/compact=c4-n${i}.parquet`,
        start: new Date(startMs).toISOString(),
        end: new Date(startMs + 3_000_000).toISOString(),
        rows: totalRows,
        size: bytes.byteLength,
        etag: `"etag-pack85-${i}"`,
      };
    });
    vi.mocked(fetchManifest).mockResolvedValue({ files: entries, complete: true });

    const fetchedWholeKeys: string[] = [];
    const rangedKeys = new Set<string>();
    source.fetchFile.mockImplementation(async (key: string) => {
      fetchedWholeKeys.push(key);
      return { bytes: bytes.slice(0), cached: false };
    });
    source.fetchRange.mockImplementation(async (entry: ManifestFile, start: number, end: number) => {
      rangedKeys.add(entry.key);
      return bytes.slice(start, end);
    });

    const byteLimit = Math.floor(bytes.byteLength * 3.6);
    const read = await ensureCloudRange(
      new Date(baseStartMs).toISOString(),
      new Date(baseStartMs + 4 * 3_600_000).toISOString(),
      signal,
      ["request"],
      { projection: { columns: ["timestamp", "status"], maxBytes: byteLimit } },
    );
    const [{ n }] = await read.executeSql("SELECT count(*)::INT AS n FROM requests") as [{ n: number }];
    expect(n).toBe(totalRows * 4);
    read.release?.();

    expect(fetchedWholeKeys).toHaveLength(3);
    expect(fetchedWholeKeys).toEqual(expect.arrayContaining([entries[3].key, entries[2].key, entries[1].key]));
    expect(rangedKeys.has(entries[1].key)).toBe(false);
  });

  it("deduplicates concurrent in-flight footer reads and fetchProjected builds with reference-counted abort", async () => {
    const { entries } = projectedFiles(1);
    const fullBytes = entries[0].size;
    let footerReads = 0;
    let dataReads = 0;
    let releaseFirstRange!: () => void;
    let firstRangePaused = false;
    const firstRangeGate = new Promise<void>((resolve) => {
      releaseFirstRange = resolve;
    });

    source.fetchRange.mockImplementation(async (entry: ManifestFile, start: number, end: number, rangeSignal: AbortSignal) => {
      rangeSignal.throwIfAborted();
      if (end === entry.size) {
        footerReads++;
      } else {
        dataReads++;
        if (!firstRangePaused) {
          firstRangePaused = true;
          await new Promise<void>((resolve, reject) => {
            const onAbort = () => reject(rangeSignal.reason);
            rangeSignal.addEventListener("abort", onAbort, { once: true });
            void firstRangeGate.then(() => {
              rangeSignal.removeEventListener("abort", onAbort);
              resolve();
            });
          });
        }
      }
      return entries[0].bytes.slice(start, end);
    });

    const controllerA = new AbortController();
    const controllerB = new AbortController();
    const flightA = ensureCloudRange(from, to, controllerA.signal, ["request"], projection(fullBytes));
    const flightB = ensureCloudRange(from, to, controllerB.signal, ["request"], projection(fullBytes));

    // Wait until the shared data range read is in flight, then abort caller A only.
    await vi.waitFor(() => expect(firstRangePaused).toBe(true));
    controllerA.abort(new Error("caller A left"));
    await expect(flightA).rejects.toThrow(/caller A left/);

    // Caller B's shared flight must remain alive and finish with no duplicate footer or data range GETs.
    releaseFirstRange();
    const readB = await flightB;
    expect(footerReads).toBe(1);
    expect(dataReads).toBeGreaterThan(0);
    // Single flight means exactly one set of non-tail planned ranges (same count as a single load).
    const singlePlan = planParquetProjection(
      await readWholeParquetFooter(entries[0].bytes),
      new Set(["timestamp", "status", "cache"]),
    );
    const tailStart = singlePlan.footer.tail!.start;
    expect(dataReads).toBe(singlePlan.ranges.filter((r) => r.end <= tailStart).length);
    expect(await readB.executeSql("SELECT count(*)::INT AS n FROM requests")).toEqual([{ n: 1600 }]);
    readB.release?.();
  });

  it("throws CloudBudgetError on a warm 24h wide-projection scan when a resident >6 MiB compact puts total bytes over budget, while narrowing to resident hours hits zero fetches", async () => {
    Object.assign(wholeReadLimits, DEFAULT_WHOLE_READ_LIMITS);
    const makeCompact = (seedStart: number, rgRows: number, rowGroups: number, startMs: number, stepMs: number, strLen: number) => {
      let seed = seedStart;
      const randStr = (len: number) => Array.from({ length: len }, () => {
        seed = (seed * 1103515245 + 12345) % 2147483648;
        return String.fromCharCode(33 + (seed % 90));
      }).join("");
      const totalRows = rgRows * rowGroups;
      return parquetWriteBuffer({
        codec: "UNCOMPRESSED",
        rowGroupSize: rgRows,
        columnData: [
          { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: totalRows }, (_, i) => new Date(startMs + i * stepMs)) },
          { name: "status", type: "INT32", data: Array.from({ length: totalRows }, () => 200) },
          { name: "url", type: "STRING", data: Array.from({ length: totalRows }, () => randStr(strLen)) },
          { name: "ua", type: "STRING", data: Array.from({ length: totalRows }, () => randStr(strLen)) },
        ],
      });
    };

    const dayStartMs = Date.parse("2026-11-25T00:00:00Z");
    const dayEndMs = dayStartMs + 24 * 3_600_000;
    const recentStartMs = dayEndMs - 3_600_000;
    const bigBytes = makeCompact(71, 1000, 5, recentStartMs, 500, 680);
    expect(bigBytes.byteLength).toBeGreaterThan(6 * 1024 * 1024);
    const smallBytes = makeCompact(83, 500, 6, dayStartMs, 1000, 400);
    expect(smallBytes.byteLength).toBeGreaterThan(2 * 1024 * 1024);
    expect(smallBytes.byteLength).toBeLessThanOrEqual(DEFAULT_WHOLE_READ_LIMITS.closedHourUpToBytes);

    const bigEntry: ManifestFile = {
      key: "processed/request/year=2026/month=11/day=25/hour=23/compact=c4-big.parquet",
      start: new Date(recentStartMs).toISOString(),
      end: new Date(recentStartMs + 5000 * 500).toISOString(),
      rows: 5000,
      size: bigBytes.byteLength,
      etag: "\"etag-wide-resident-big\"",
    };
    const olderEntries: ManifestFile[] = Array.from({ length: 3 }, (_, i) => {
      const startMs = dayStartMs + i * 3_600_000;
      return {
        key: `processed/request/year=2026/month=11/day=25/hour=0${i + 1}/compact=c4-old-${i}.parquet`,
        start: new Date(startMs).toISOString(),
        end: new Date(startMs + 3_000 * 1000).toISOString(),
        rows: 3000,
        size: smallBytes.byteLength,
        etag: `"etag-wide-old-${i}"`,
      };
    });

    const bytesByKey = new Map<string, ArrayBuffer>([
      [bigEntry.key, bigBytes],
      ...olderEntries.map((entry) => [entry.key, smallBytes] as const),
    ]);
    source.fetchFile.mockImplementation(async (key: string) => ({
      bytes: bytesByKey.get(key)!.slice(0),
      cached: false,
    }));
    source.fetchRange.mockImplementation(async (entry: ManifestFile, start: number, end: number) =>
      bytesByKey.get(entry.key)!.slice(start, end),
    );

    const wideColumns = [
      "timestamp", "status", "cache", "resp_bytes", "edge", "url",
      "ua", "referer", "ip", "host", "country", "asn",
      "pop", "method", "proto", "tls",
    ];
    const recentFrom = new Date(recentStartMs - 60_000).toISOString();
    const recentTo = new Date(dayEndMs).toISOString();

    vi.mocked(fetchManifest).mockResolvedValueOnce({ files: [bigEntry], complete: true });
    const byteLimit = bigBytes.byteLength + smallBytes.byteLength;
    const warmRead = await ensureCloudRange(recentFrom, recentTo, signal, ["request"], {
      projection: { columns: wideColumns, maxBytes: byteLimit },
    });
    expect(await warmRead.executeSql("SELECT count(*)::INT AS n FROM requests")).toEqual([{ n: 5000 }]);
    warmRead.release?.();

    source.fetchFile.mockClear();
    source.fetchRange.mockClear();

    vi.mocked(fetchManifest).mockResolvedValueOnce({ files: [...olderEntries, bigEntry], complete: true });
    await expect(ensureCloudRange(
      new Date(dayStartMs).toISOString(),
      recentTo,
      signal,
      ["request"],
      { projection: { columns: wideColumns, maxBytes: byteLimit } },
    )).rejects.toBeInstanceOf(CloudBudgetError);
    expect(source.fetchFile).not.toHaveBeenCalled();
    // >6 MiB compacts probe footers instead of skipping projection on columnCount >= 16.
    expect(source.fetchRange).toHaveBeenCalledTimes(olderEntries.length);

    source.fetchRange.mockClear();
    vi.mocked(fetchManifest).mockResolvedValueOnce({ files: [bigEntry], complete: true });
    const narrowRead = await ensureCloudRange(recentFrom, recentTo, signal, ["request"], {
      projection: { columns: wideColumns, maxBytes: byteLimit },
    });
    expect(await narrowRead.executeSql("SELECT count(*)::INT AS n FROM requests")).toEqual([{ n: 5000 }]);
    narrowRead.release?.();
    expect(source.fetchFile).not.toHaveBeenCalled();
    expect(source.fetchRange).not.toHaveBeenCalled();
  });

  it("bounds wholeFirst greedy packing against byteLimit minus residentPriorBytes", async () => {
    Object.assign(wholeReadLimits, DEFAULT_WHOLE_READ_LIMITS);
    const makeCompact = (seedStart: number, startMs: number, urlLen: number, uaLen: number) => {
      let seed = seedStart;
      const randStr = (len: number) => Array.from({ length: len }, () => {
        seed = (seed * 1103515245 + 12345) % 2147483648;
        return String.fromCharCode(33 + (seed % 90));
      }).join("");
      const rgRows = 500;
      const totalRows = rgRows * 6;
      return parquetWriteBuffer({
        codec: "UNCOMPRESSED",
        rowGroupSize: rgRows,
        columnData: [
          { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: totalRows }, (_, i) => new Date(startMs + i * 1000)) },
          { name: "url", type: "STRING", data: Array.from({ length: totalRows }, () => randStr(urlLen)) },
          { name: "ua", type: "STRING", data: Array.from({ length: totalRows }, () => randStr(uaLen)) },
        ],
      });
    };

    const baseStartMs = Date.parse("2026-11-25T02:00:00Z");
    const residentBytes = makeCompact(91, baseStartMs + 2 * 3_600_000, 750, 20);
    const unknownBytes = makeCompact(97, baseStartMs, 10, 780);
    expect(residentBytes.byteLength).toBeGreaterThan(2 * 1024 * 1024);
    expect(unknownBytes.byteLength).toBeGreaterThan(2 * 1024 * 1024);
    expect(unknownBytes.byteLength).toBeLessThanOrEqual(DEFAULT_WHOLE_READ_LIMITS.closedHourUpToBytes);

    const residentEntry: ManifestFile = {
      key: "processed/request/year=2026/month=11/day=25/hour=04/compact=c4-res.parquet",
      start: new Date(baseStartMs + 2 * 3_600_000).toISOString(),
      end: new Date(baseStartMs + 2 * 3_600_000 + 3_000_000).toISOString(),
      rows: 3000,
      size: residentBytes.byteLength,
      etag: "\"etag-greedy-res\"",
    };
    const unknownEntries: ManifestFile[] = [0, 1].map((i) => ({
      key: `processed/request/year=2026/month=11/day=25/hour=0${i + 2}/compact=c4-unk-${i}.parquet`,
      start: new Date(baseStartMs + i * 3_600_000).toISOString(),
      end: new Date(baseStartMs + i * 3_600_000 + 3_000_000).toISOString(),
      rows: 3000,
      size: unknownBytes.byteLength,
      etag: `"etag-greedy-unk-${i}"`,
    }));

    const bytesByKey = new Map<string, ArrayBuffer>([
      [residentEntry.key, residentBytes],
      ...unknownEntries.map((entry) => [entry.key, unknownBytes] as const),
    ]);
    const fetchedWholeKeys: string[] = [];
    const rangedKeys = new Set<string>();
    source.fetchFile.mockImplementation(async (key: string) => {
      fetchedWholeKeys.push(key);
      return { bytes: bytesByKey.get(key)!.slice(0), cached: false };
    });
    source.fetchRange.mockImplementation(async (entry: ManifestFile, start: number, end: number) => {
      rangedKeys.add(entry.key);
      return bytesByKey.get(entry.key)!.slice(start, end);
    });

    vi.mocked(fetchManifest).mockResolvedValueOnce({ files: [residentEntry], complete: true });
    const warmRead = await ensureCloudRange(
      residentEntry.start,
      residentEntry.end,
      signal,
      ["request"],
      { projection: { columns: ["timestamp", "url"] } },
    );
    warmRead.release?.();

    const engine = getDuckDBEngine();
    const resKey = JSON.stringify([
      "fixture-session", "", "request", residentEntry.key, residentEntry.etag, residentEntry.size, "",
      "strong-etag-v1", "projection", "timestamp", "url",
    ]);
    const residentPriorBytes = engine.getFileMeta(resKey)!.byteLength;
    expect(residentPriorBytes).toBeGreaterThan(2 * 1024 * 1024);

    fetchedWholeKeys.length = 0;
    rangedKeys.clear();

    const byteLimit = residentPriorBytes + Math.floor(unknownBytes.byteLength * 1.5);
    expect(unknownBytes.byteLength * 2).toBeLessThanOrEqual(byteLimit);
    vi.mocked(fetchManifest).mockResolvedValueOnce({
      files: [...unknownEntries, residentEntry],
      complete: true,
    });
    const read = await ensureCloudRange(
      new Date(baseStartMs).toISOString(),
      new Date(baseStartMs + 3 * 3_600_000).toISOString(),
      signal,
      ["request"],
      { projection: { columns: ["timestamp", "url"], maxBytes: byteLimit } },
    );
    const [{ n }] = await read.executeSql("SELECT count(*)::INT AS n FROM requests") as [{ n: number }];
    expect(n).toBe(9000);
    read.release?.();

    expect(fetchedWholeKeys).toEqual([unknownEntries[1].key]);
    expect(rangedKeys.has(unknownEntries[0].key)).toBe(true);
    expect(rangedKeys.has(unknownEntries[1].key)).toBe(false);
    expect(rangedKeys.has(residentEntry.key)).toBe(false);
  });

  it("keeps filtered Summary valueScanColumns projected in ensureCloudRange while full 7-section reads fetch whole-first", async () => {
    wholeReadLimits.closedHourUpToBytes = 2 * 1024 * 1024;
    let seed = 31;
    const randStr = (len: number) => Array.from({ length: len }, () => {
      seed = (seed * 1103515245 + 12345) % 2147483648;
      return String.fromCharCode(33 + (seed % 90));
    }).join("");
    const rgRows = 500;
    const totalRows = rgRows * 6;
    const baseStartMs = Date.parse("2026-11-25T04:00:00Z");
    const bytes = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: rgRows,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: totalRows }, (_, i) => new Date(baseStartMs + i * 1000)) },
        { name: "status", type: "INT32", data: Array.from({ length: totalRows }, () => 200) },
        { name: "cache", type: "STRING", data: Array.from({ length: totalRows }, () => "HIT") },
        { name: "resp_bytes", type: "INT32", data: Array.from({ length: totalRows }, () => 512) },
        { name: "elapsed", type: "INT32", data: Array.from({ length: totalRows }, () => 1000) },
        { name: "proto", type: "STRING", data: Array.from({ length: totalRows }, () => "HTTP/2") },
        { name: "tls", type: "STRING", data: Array.from({ length: totalRows }, () => "TLSv1.3") },
        { name: "is_ipv6", type: "BOOLEAN", data: Array.from({ length: totalRows }, () => false) },
        { name: "edge", type: "BOOLEAN", data: Array.from({ length: totalRows }, () => true) },
        { name: "url", type: "STRING", data: Array.from({ length: totalRows }, () => randStr(400)) },
        { name: "ua", type: "STRING", data: Array.from({ length: totalRows }, () => randStr(400)) },
      ],
    });
    expect(bytes.byteLength).toBeGreaterThan(2 * 1024 * 1024);
    const entry: ManifestFile = {
      key: "processed/request/year=2026/month=11/day=25/hour=04/compact=c4-val.parquet",
      start: new Date(baseStartMs).toISOString(),
      end: new Date(baseStartMs + totalRows * 1000).toISOString(),
      rows: totalRows,
      size: bytes.byteLength,
      etag: "\"etag-val-summary\"",
    };
    vi.mocked(fetchManifest).mockResolvedValue({ files: [entry], complete: true });
    source.fetchFile.mockImplementation(async () => ({ bytes: bytes.slice(0), cached: false }));
    source.fetchRange.mockImplementation(async (_file: ManifestFile, start: number, end: number) => bytes.slice(start, end));

    const summaryCols = valueScanColumns({
      sections: ["overview", "caching", "network"],
      filters: { status: { mode: "include", values: ["200"] } },
    })!;
    const summaryRead = await ensureCloudRange(entry.start, entry.end, signal, ["request"], {
      projection: { columns: summaryCols },
    });
    expect(source.fetchFile).not.toHaveBeenCalled();
    expect(source.fetchRange).toHaveBeenCalled();
    expect(await summaryRead.executeSql("SELECT count(*)::INT AS n FROM requests")).toEqual([{ n: totalRows }]);
    summaryRead.release?.();

    source.fetchFile.mockClear();
    source.fetchRange.mockClear();
    derived.clear();
    const fullCols = valueScanColumns({})!;
    const fullRead = await ensureCloudRange(entry.start, entry.end, signal, ["request"], {
      projection: { columns: fullCols },
    });
    expect(source.fetchFile).toHaveBeenCalledTimes(1);
    expect(source.fetchRange).not.toHaveBeenCalled();
    fullRead.release?.();
  });

  it("caps wholeFirst packing on multi-compact 24h section projections so wireNeeded stays within MAX_REGISTERED_BYTES and under 45 MiB", async () => {
    Object.assign(wholeReadLimits, DEFAULT_WHOLE_READ_LIMITS);
    let seed = 43;
    const randStr = (len: number) => Array.from({ length: len }, () => {
      seed = (seed * 1103515245 + 12345) % 2147483648;
      return String.fromCharCode(33 + (seed % 90));
    }).join("");
    const rgRows = 500;
    const rowGroups = 6;
    const totalRows = rgRows * rowGroups;
    const baseStartMs = Date.parse("2026-11-25T00:00:00Z");
    const bytes = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: rgRows,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: totalRows }, (_, i) => new Date(baseStartMs + i * 1000)) },
        { name: "status", type: "INT32", data: Array.from({ length: totalRows }, () => 200) },
        { name: "cache", type: "STRING", data: Array.from({ length: totalRows }, () => "HIT") },
        { name: "resp_bytes", type: "INT32", data: Array.from({ length: totalRows }, () => 512) },
        { name: "elapsed", type: "INT32", data: Array.from({ length: totalRows }, () => 1000) },
        { name: "proto", type: "STRING", data: Array.from({ length: totalRows }, () => "HTTP/2") },
        { name: "tls", type: "STRING", data: Array.from({ length: totalRows }, () => "TLSv1.3") },
        { name: "is_ipv6", type: "BOOLEAN", data: Array.from({ length: totalRows }, () => false) },
        { name: "edge", type: "BOOLEAN", data: Array.from({ length: totalRows }, () => true) },
        { name: "url", type: "STRING", data: Array.from({ length: totalRows }, () => randStr(460)) },
        { name: "ua", type: "STRING", data: Array.from({ length: totalRows }, () => randStr(460)) },
      ],
    });
    expect(bytes.byteLength).toBeGreaterThan(2.5 * 1024 * 1024);

    const entries: ManifestFile[] = Array.from({ length: 32 }, (_, i) => {
      const startMs = baseStartMs + Math.floor((i * 24 * 3_600_000) / 32);
      return {
        key: `processed/request/year=2026/month=11/day=25/hour=${String(Math.floor((i * 24) / 32)).padStart(2, "0")}/compact=c4-v${i}.parquet`,
        start: new Date(startMs).toISOString(),
        end: new Date(startMs + 2_000_000).toISOString(),
        rows: totalRows,
        size: bytes.byteLength,
        etag: `"etag-cap-${i}"`,
      };
    });
    vi.mocked(fetchManifest).mockResolvedValue({ files: entries, complete: true });

    let downloadedBytes = 0;
    source.fetchFile.mockImplementation(async () => {
      downloadedBytes += bytes.byteLength;
      return { bytes: bytes.slice(0), cached: false };
    });
    source.fetchRange.mockImplementation(async (_file: ManifestFile, start: number, end: number) => {
      downloadedBytes += end - start;
      return bytes.slice(start, end);
    });

    const summaryCols = valueScanColumns({
      sections: ["overview", "caching", "network"],
      filters: { status: { mode: "include", values: ["200"] } },
    })!;
    const read = await ensureCloudRange(
      new Date(baseStartMs).toISOString(),
      new Date(baseStartMs + 24 * 3_600_000).toISOString(),
      signal,
      ["request"],
      { projection: { columns: summaryCols } },
    );
    const [{ n }] = await read.executeSql("SELECT count(*)::INT AS n FROM requests") as [{ n: number }];
    expect(n).toBe(32 * totalRows);
    read.release?.();
    expect(downloadedBytes).toBeLessThan(45 * 1024 * 1024);
  });

  it("filters rum files via rumTables option and skips DuckDB prewarm when zero matching vitals files/rows exist", async () => {
    const vitalsKey = "processed/rum/client_vitals/vitals-only.parquet";
    const errorsKey = "processed/rum/client_errors/errors-only.parquet";
    const at = new Date(Date.parse(from) + 1000);
    const vitalBytes = parquetWriteBuffer({ columnData: [
      { name: "timestamp", type: "TIMESTAMP", data: [at] },
      { name: "metric_name", type: "STRING", data: ["ttlb"] },
      { name: "metric_value", type: "DOUBLE", data: [120] },
      { name: "resource_url", type: "STRING", data: ["/api/data"] },
      { name: "pathname", type: "STRING", data: ["/home"] },
      { name: "browser", type: "STRING", data: ["Chrome"] },
      { name: "os", type: "STRING", data: ["Linux"] },
      { name: "device", type: "STRING", data: ["desktop"] },
      { name: "cid", type: "STRING", data: ["c1"] },
      { name: "req_id", type: "STRING", data: ["r1"] },
    ] });

    const engine = getDuckDBEngine();
    const prewarmSpy = vi.spyOn(engine, "prewarm");
    const beginSpy = vi.spyOn(engine, "beginRequest");

    try {
      vi.mocked(fetchManifest).mockResolvedValueOnce({
        complete: true,
        files: [
          { ...file, key: errorsKey, size: 100, rows: 3 },
          { ...file, key: "processed/rum/client_vitals/empty.parquet", size: 64, rows: 0 },
        ],
      });
      const emptyRead = await ensureCloudRange(from, to, signal, ["rum"], { rumTables: ["vitals"] });
      expect(source.fetchFile).not.toHaveBeenCalled();
      expect(prewarmSpy).not.toHaveBeenCalled();
      expect(beginSpy).not.toHaveBeenCalled();
      expect(await emptyRead.querySql("SELECT 1")).toEqual([]);
      emptyRead.release?.();

      vi.mocked(fetchManifest).mockResolvedValueOnce({
        complete: true,
        files: [
          { ...file, key: vitalsKey, size: vitalBytes.byteLength, rows: 1 },
          { ...file, key: errorsKey, size: 200, rows: 5 },
        ],
      });
      source.fetchFile.mockImplementation(async (key: string) => {
        if (key === errorsKey) throw new Error("client_errors should have been excluded");
        return { bytes: vitalBytes, cached: false };
      });
      const vitalsRead = await ensureCloudRange(from, to, signal, ["rum"], { rumTables: ["vitals"] });
      expect(source.fetchFile).toHaveBeenCalledTimes(1);
      expect(source.fetchFile).toHaveBeenCalledWith(vitalsKey, expect.anything(), expect.anything());
      expect(await vitalsRead.executeSql("SELECT count(*)::INT AS n FROM client_vitals")).toEqual([{ n: 1 }]);
      expect(await vitalsRead.executeSql("SELECT count(*)::INT AS n FROM client_errors")).toEqual([{ n: 0 }]);
      vitalsRead.release?.();
    } finally {
      prewarmSpy.mockRestore();
      beginSpy.mockRestore();
    }
  });

  it.each(["range", "analytical API", "API caller"])("preserves a joined catalog generation 503 in the 24h $0 path", async (entry) => {
    const serviceId = "fixture-service";
    const listTo = new Date(Date.parse(to) + (entry === "range" ? 0 : 1000)).toISOString();
    await analyticalFiles([], serviceId);
    setCloudModeRuntime(true);
    const events: Array<Record<string, unknown>> = [];
    const target = new EventTarget();
    target.addEventListener("fla:cloud-query", (event) => {
      events.push((event as CustomEvent<Record<string, unknown>>).detail);
    });
    vi.stubGlobal("dispatchEvent", target.dispatchEvent.bind(target));
    vi.stubGlobal("location", { origin: "http://localhost", pathname: "/query", search: "" });
    source.fetchJson.mockReset().mockImplementation(async (url: string) => {
      const params = new URL(url, "http://localhost").searchParams;
      return {
        files: [], next_cursor: null, complete: true, catalog_generation: 7,
        ...(params.has("since_generation") ? {
          base_generation: Number(params.get("since_generation")), changes: [], summary_partitions: [],
        } : {}),
      };
    });
    const entries = new Map<string, Response>();
    let release!: () => void;
    let started!: () => void;
    let joined!: () => void;
    const waiting = new Promise<void>((resolve) => { release = resolve; });
    const persisting = new Promise<void>((resolve) => { started = resolve; });
    const joining = new Promise<void>((resolve) => { joined = resolve; });
    const observer = Object.assign(vi.fn(), {
      manifestCacheScope: () => dashboardManifestCacheScope("http://localhost/", serviceId),
    });
    const cacheKey = JSON.stringify([observer.manifestCacheScope(), "request", "raw", false]);
    let held = false;
    vi.stubGlobal("caches", {
      open: async () => ({
        match: async (url: string) => entries.get(url)?.clone(),
        put: async (url: string, value: Response) => {
          if (!held && url === manifestSnapshotUrl(cacheKey)) {
            held = true;
            started();
            await waiting;
          }
          entries.set(url, value.clone());
        },
        delete: async (url: string) => entries.delete(url),
      }),
      delete: async () => { entries.clear(); return true; },
    });
    await drainCatalogManifestStore();
    const actual = await vi.importActual<typeof import("./dashboard/manifest")>("./dashboard/manifest");
    vi.mocked(fetchManifest).mockImplementation((...args) => {
      const pending = actual.fetchManifest(...args);
      joined();
      return pending;
    });
    observeManifestCommit(observer, { type: "ready", generation: 7 });
    const old = actual.fetchManifest(
      scopedFetchJson(serviceId), new Date(from).toISOString(), listTo,
      undefined, "request", "raw",
    );
    await persisting;
    observeManifestCommit(observer, { type: "commit", generation: 8 });
    const body = {
      sql: "SELECT count(*) AS n FROM logs", dataset: "logs" as const,
      max_rows: 100, explain: false, start_time: from, end_time: to,
    };
    const newer = entry === "range"
      ? ensureCloudRange(from, to, signal, ["request"], { serviceId })
      : entry === "API caller"
        ? client.POST("/api/query", { body, headers: { "x-service-id": serviceId }, parseAs: "text" })
        : handleCloudAnalyticalRequest(new Request("http://localhost/api/query", {
          method: "POST",
          headers: { "content-type": "application/json", "x-service-id": serviceId },
          body: JSON.stringify(body),
        }));
    const results = Promise.allSettled([old, newer]);
    try {
      await joining;
    } finally {
      release();
    }
    const [oldResult, currentResult] = await results;
    expect(oldResult).toMatchObject({ status: "fulfilled", value: { catalogGeneration: 7 } });
    expect(vi.mocked(fetchManifest).mock.calls.map((args) => [args[1], args[2], args[4], args[5]]))
      .toEqual([[new Date(from).toISOString(), listTo, "request", "raw"]]);
    if (entry === "analytical API") {
      expect(currentResult).toMatchObject({ status: "fulfilled", value: { status: 503, ok: false } });
      if (currentResult.status !== "fulfilled" || !(currentResult.value instanceof Response))
        throw new Error("Expected an HTTP response");
      expect(await currentResult.value.json()).toMatchObject({
        detail: { error: "catalog_head_behind", retryable: true, message: expect.stringMatching(/Retry this query/) },
      });
    } else {
      expect(currentResult).toMatchObject({
        status: "rejected",
        reason: entry === "range"
          ? { status: 503, code: "catalog_head_behind" }
          : { status: 503, response: { status: 503 }, message: expect.stringMatching(/Retry this query/) },
      });
    }
    if (entry !== "range") {
      expect(events.filter((event) => event.section === "api./api/query")).toMatchObject([
        { state: "pending" }, { state: "error", status: 503, code: "catalog_head_behind" },
      ]);
    }
    expect(source.fetchJson).toHaveBeenCalledTimes(3);
    expect(source.fetchFile).not.toHaveBeenCalled();
    expect(source.fetchRange).not.toHaveBeenCalled();
  });

  it.each([
    { worker: false, path: "/api/performance/aggregates", fallback: false },
    { worker: true, path: "/api/performance/aggregates", fallback: false, apiCaller: true },
    { worker: true, path: "/api/network-quality", fallback: false },
    { worker: true, path: "/api/insights/rollup", fallback: false },
    { worker: true, path: "/api/insights", fallback: false },
    { worker: false, path: "/api/timeseries", fallback: false },
    { worker: false, path: "/api/dashboard/aggregates", fallback: false },
    { worker: false, path: "/api/timeseries", fallback: true },
    { worker: false, path: "/api/performance/aggregates", fallback: true },
    { worker: true, path: "/api/performance/aggregates", fallback: true },
  ])("keeps catalog floors terminal through real rollups (worker=$worker, $path, fallback=$fallback)", async ({ worker: useWorker, path, fallback, apiCaller }) => {
    const serviceId = "fixture-service";
    const filtered = path === "/api/timeseries" || path === "/api/dashboard/aggregates";
    await analyticalFiles([], serviceId);
    clearRollupQueryCache();
    setCloudModeRuntime(true);
    const events: Array<Record<string, unknown>> = [];
    const target = new EventTarget();
    target.addEventListener("fla:cloud-query", (event) => {
      events.push((event as CustomEvent<Record<string, unknown>>).detail);
    });
    vi.stubGlobal("dispatchEvent", target.dispatchEvent.bind(target));
    vi.stubGlobal("location", { origin: "http://localhost", pathname: "/query", search: "" });
    const directScopedFetchJson = Object.assign(
      (reqPath: string, signal?: AbortSignal) => {
        const url = new URL(reqPath, globalThis.location?.origin ?? "http://localhost");
        url.searchParams.set("service_id", serviceId);
        return source.fetchJson(`${url.pathname}${url.search}`, signal);
      },
      { manifestCacheScope: () => dashboardManifestCacheScope("", serviceId) },
    );
    source.withOptions.mockReturnValue({ ...source, fetchJson: directScopedFetchJson });
    const scoped = cloudFileSource(serviceId);
    let requests = 0;
    let rawRequests = 0;
    source.fetchJson.mockReset().mockImplementation(async (url: string) => {
      requests++;
      const params = new URL(url, "http://localhost").searchParams;
      const isRaw = params.get("view") !== "summary";
      if (isRaw) rawRequests++;
      if (fallback && requests === 1)
        throw new ManifestRequestError(503, "catalog_discovery_unavailable");
      return {
        files: [], summary_files: [], next_cursor: null, complete: true,
        catalog_generation: isRaw && !fallback ? 7 : 8,
        ...(params.has("since_generation") ? {
          base_generation: Number(params.get("since_generation")), changes: [], summary_partitions: [],
        } : {}),
      };
    });
    observeManifestCommit(scoped.fetchJson, { type: "ready", generation: 8 });
    if (path === "/api/insights") {
      const actual = await vi.importActual<typeof import("./insights-rollup")>("./insights-rollup");
      vi.mocked(insightsBaselineFromRollup).mockImplementationOnce(actual.insightsBaselineFromRollup);
    }
    const host = createWorkerRpcHost<{ id: number; path: string; params: Record<string, unknown> }>(async (message, ctx) => {
      const result = await answerFromRollup(message.path, message.params, scoped, ctx.signal);
      ctx.post({ id: message.id, type: "rollupResult", result });
    });
    const transport = {
      onmessage: null as ((event: MessageEvent) => void) | null,
      onerror: null,
      postMessage: (message: unknown) => void host({ data: structuredClone(message) } as MessageEvent),
      terminate: vi.fn(),
    };
    vi.stubGlobal("Worker", filtered ? undefined : class {});
    const replies: Array<Record<string, unknown>> = [];
    vi.stubGlobal("self", {
      postMessage: (message: Record<string, unknown>) => {
        replies.push(structuredClone(message));
        transport.onmessage?.({ data: structuredClone(message) } as MessageEvent);
      },
    });
    const callbacks = new Map<number, (value: unknown) => void>();
    class RpcClient extends BaseWorkerRpcClient<{ id: number; type: string; result?: unknown }> {
      run(route: string, params: Record<string, unknown>): Promise<unknown> {
        const target = this.getWorker((message) => {
          const resolve = callbacks.get(message.id);
          if (this.finishJob(message.id)) resolve?.(message.result);
        })!;
        const id = this.allocateId();
        return new Promise((resolve, reject) => {
          callbacks.set(id, resolve);
          this.registerJob(id, target, undefined, reject, () => { callbacks.delete(id); });
          target.postMessage({ id, path: route, params });
        });
      }
    }
    const rpc = new RpcClient(() => transport as unknown as Worker);
    const route = vi.spyOn(dashboardClient, "answerRollupInWorker").mockImplementation((route, params) =>
      useWorker ? rpc.run(route, params) : null);
    vi.spyOn(dashboardClient, "prewarmRollupWorker").mockImplementation(() => {});
    try {
      const publicPath = path === "/api/insights/rollup" ? "/api/insights" : path;
      if (apiCaller) {
        await expect(client.POST("/api/performance/aggregates", {
          body: { start_time: from, end_time: to, sections: ["waterfall"], filters: {}, sort_by: "p99" },
          headers: { "x-service-id": serviceId }, parseAs: "text",
        })).rejects.toMatchObject({
          status: 503, response: { status: 503 }, message: expect.stringMatching(/Retry this query/),
        });
      } else {
        const response = await handleCloudAnalyticalRequest(new Request(`http://localhost${publicPath}`, {
          method: "POST",
          headers: { "content-type": "application/json", "x-service-id": serviceId },
          body: JSON.stringify({
            start_time: from, end_time: to, clamp_end: to, window_size_hrs: 1,
            ...(path === "/api/performance/aggregates" ? { sections: ["waterfall"] } : {}),
            ...(path === "/api/insights" ? { detectors: [] } : {}),
            ...(filtered ? {
              metric: "requests", interval: "5m", filters: { status: { mode: "include", values: ["200"] } },
              fields: [], include_time_series: true, include_map_data: false,
            } : {}),
          }),
        }));
        expect(response?.status).toBe(fallback ? 200 : 503);
        if (!fallback) {
          expect(await response!.json()).toMatchObject({
            detail: { error: "catalog_head_behind", retryable: true },
          });
        }
      }
      // Main-thread prefetchRollupManifest throws catalog_head_behind before calling the worker.
      const prefetched = !filtered && !fallback && (path === "/api/performance/aggregates" || path === "/api/network-quality");
      expect(route).toHaveBeenCalledTimes(filtered || prefetched ? 0 : 1);
      if (!filtered && !prefetched) expect(route.mock.calls[0][0]).toBe(path);
      if (useWorker && !fallback && !prefetched) {
        expect(replies).toMatchObject([{
          type: "error", manifestError: { status: 503, code: "catalog_head_behind" },
        }]);
      }
      if (!fallback) {
        expect(events.filter((event) => event.section === `api.${publicPath}`)).toMatchObject([
          { state: "pending" }, { state: "error", status: 503, code: "catalog_head_behind" },
        ]);
      }
      const summaryFirst = !filtered;
      expect(requests).toBe(fallback ? 2 : summaryFirst ? 4 : 3);
      expect(rawRequests).toBe(fallback ? (summaryFirst ? 1 : 2) : 3);
      if (path === "/api/insights/rollup" || (!fallback && prefetched)) {
        expect(source.fetchJson.mock.calls.map(([url]) => new URL(url, "http://localhost").searchParams.get("view") ?? "raw"))
          .toEqual(["summary", "raw", "raw", "raw"]);
      }
      expect(source.fetchFile).not.toHaveBeenCalled();
      expect(source.fetchRange).not.toHaveBeenCalled();
    } finally {
      rpc.terminate();
      clearRollupQueryCache();
    }
  });

  it("converts incomplete or >6h 503 raw manifest errors and maxFiles overflows to CloudBudgetError", async () => {
    const eightDaysAgo = new Date(Date.parse(to) - 8 * 86_400_000).toISOString();
    vi.mocked(fetchManifest).mockRejectedValueOnce(new IncompleteManifestError("too many files"));
    await expect(ensureCloudRange(eightDaysAgo, to, signal, ["request"], {
      projection: { columns: ["timestamp", "url"], maxFiles: 64 },
    })).rejects.toThrow(CloudBudgetError);

    vi.mocked(fetchManifest).mockRejectedValueOnce(new ManifestRequestError(503, "catalog_discovery_unavailable"));
    await expect(ensureCloudRange(eightDaysAgo, to, signal, ["request"], {
      projection: { columns: ["timestamp", "url"], maxFiles: 64 },
    })).rejects.toThrow(CloudBudgetError);

    vi.mocked(fetchManifest).mockResolvedValueOnce({ files: [file, file, file], complete: true });
    await expect(ensureCloudRange(from, to, signal, ["request"], {
      projection: { columns: ["timestamp", "url"], maxFiles: 2 },
    })).rejects.toThrow(CloudBudgetError);
  });

  it("aborts queued footer probes once early probed files already exceed projection maxBytes", async () => {
    const sample = wideFile(0, 800);
    const largeSize = 7 * 1024 * 1024;
    const footerTailLen = sample.byteLength;
    const files: ManifestFile[] = Array.from({ length: 48 }, (_, i) => ({
      ...file,
      key: `processed/request/open-large-${i}.parquet`,
      start: new Date(Date.parse(from) + i * 60_000).toISOString(),
      end: new Date(Date.parse(to) + 600_000 + i * 60_000).toISOString(),
      size: largeSize,
      rows: 800,
    }));
    vi.mocked(fetchManifest).mockResolvedValueOnce({ files, complete: true });
    let footerProbes = 0;
    source.fetchRange.mockImplementation(async (_entry: ManifestFile, start: number, end: number) => {
      footerProbes++;
      await new Promise((resolve) => setTimeout(resolve, 2));
      const baseOffset = largeSize - footerTailLen;
      const sliceStart = Math.max(0, start - baseOffset);
      const sliceEnd = Math.min(footerTailLen, end - baseOffset);
      const out = new Uint8Array(end - start);
      const destOffset = Math.max(0, baseOffset - start);
      out.set(new Uint8Array(sample.slice(sliceStart, sliceEnd)), destOffset);
      return out.buffer;
    });

    const err = await ensureCloudRange(from, to, signal, ["request"], {
      projection: { columns: ["timestamp", "ua", "status"], maxBytes: 128 * 1024 },
    }).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(CloudBudgetError);
    expect((err as CloudBudgetError).detail).toMatchObject({ unit: "bytes", limit: 128 * 1024 });
    expect((err as CloudBudgetError).detail!.needed).toBeGreaterThan(128 * 1024);
    expect(footerProbes).toBeLessThanOrEqual(24);
  });

  it("caps narrow ASSETS_SCAN_COLUMNS whole-first packing across multi-hour compact= files and projects older compacts via ranges", async () => {
    Object.assign(wholeReadLimits, DEFAULT_WHOLE_READ_LIMITS);
    const totalRows = 1200;
    const baseStartMs = Date.parse(from);
    const wideText = (tag: string, i: number) => `${tag}-${i}-${"x".repeat(400)}`;
    const compactBuf = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: 400,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: totalRows }, (_, i) => new Date(baseStartMs + i * 1000)) },
        { name: "status", type: "INT32", data: Array.from({ length: totalRows }, () => 200) },
        { name: "url", type: "STRING", data: Array.from({ length: totalRows }, (_, i) => `/app-${i}.js`) },
        { name: "cache_status", type: "STRING", data: Array.from({ length: totalRows }, () => "HIT") },
        { name: "resp_body_size", type: "INT32", data: Array.from({ length: totalRows }, () => 1024) },
        { name: "ua", type: "STRING", data: Array.from({ length: totalRows }, (_, i) => wideText("ua", i)) },
        { name: "referer", type: "STRING", data: Array.from({ length: totalRows }, (_, i) => wideText("ref", i)) },
        { name: "waf_sig", type: "STRING", data: Array.from({ length: totalRows }, (_, i) => wideText("waf", i)) },
        { name: "ja3", type: "STRING", data: Array.from({ length: totalRows }, (_, i) => wideText("ja3", i)) },
      ],
    });
    expect(compactBuf.byteLength).toBeGreaterThan(1.5 * 1024 * 1024);
    expect(compactBuf.byteLength).toBeLessThan(6 * 1024 * 1024);

    const compactFiles: ManifestFile[] = Array.from({ length: 8 }, (_, i) => {
      const startMs = baseStartMs + i * 3_600_000;
      return {
        key: `processed/request/year=2026/month=11/day=25/hour=${String(i).padStart(2, "0")}/compact=narrow-${i}.parquet`,
        start: new Date(startMs).toISOString(),
        end: new Date(startMs + 3_000_000).toISOString(),
        size: compactBuf.byteLength,
        rows: totalRows,
        etag: `"compact-narrow-${i}"`,
      };
    });
    vi.mocked(fetchManifest).mockResolvedValueOnce({ complete: true, files: compactFiles });
    let downloadedBytes = 0;
    let wholeFileCount = 0;
    source.fetchRange.mockImplementation(async (_entry: ManifestFile, start: number, end: number) => {
      downloadedBytes += end - start;
      return compactBuf.slice(start, end);
    });
    source.fetchFile.mockImplementation(async () => {
      wholeFileCount += 1;
      downloadedBytes += compactBuf.byteLength;
      return { bytes: compactBuf.slice(0), cached: false };
    });

    const read = await ensureCloudRange(
      new Date(baseStartMs).toISOString(),
      new Date(baseStartMs + 8 * 3_600_000).toISOString(),
      signal,
      ["request"],
      {
        serviceId: "fixture-service",
        projection: { columns: assetsScanColumns({ status: { mode: "include", values: ["200"] } })! },
      },
    );
    const [{ n }] = await read.executeSql("SELECT count(*)::INT AS n FROM requests") as [{ n: number }];
    expect(n).toBe(totalRows * 8);
    read.release?.();
    expect(wholeFileCount * compactBuf.byteLength).toBeLessThanOrEqual(10 * 1024 * 1024);
    expect(source.fetchRange).toHaveBeenCalled();
    expect(downloadedBytes).toBeLessThan(compactBuf.byteLength * 8 * 0.7);
  });

  it("chunks medium-narrow over-reserve scans before probing footers and keeps closed-hour files whole-first per chunk", async () => {
    Object.assign(wholeReadLimits, DEFAULT_WHOLE_READ_LIMITS);
    let seed = 47;
    const randStr = (len: number) => Array.from({ length: len }, () => {
      seed = (seed * 1103515245 + 12345) % 2147483648;
      return String.fromCharCode(33 + (seed % 90));
    }).join("");
    const rgRows = 500;
    const totalRows = rgRows * 6;
    const baseStartMs = Date.parse("2026-11-25T00:00:00Z");
    const compactBuf = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: rgRows,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: totalRows }, (_, i) => new Date(baseStartMs + i * 1000)) },
        { name: "status", type: "INT32", data: Array.from({ length: totalRows }, () => 200) },
        { name: "cache", type: "STRING", data: Array.from({ length: totalRows }, () => "HIT") },
        { name: "resp_bytes", type: "INT32", data: Array.from({ length: totalRows }, () => 512) },
        { name: "elapsed", type: "INT32", data: Array.from({ length: totalRows }, () => 1000) },
        { name: "proto", type: "STRING", data: Array.from({ length: totalRows }, () => "HTTP/2") },
        { name: "tls", type: "STRING", data: Array.from({ length: totalRows }, () => "TLSv1.3") },
        { name: "is_ipv6", type: "BOOLEAN", data: Array.from({ length: totalRows }, () => false) },
        { name: "edge", type: "BOOLEAN", data: Array.from({ length: totalRows }, () => true) },
        { name: "url", type: "STRING", data: Array.from({ length: totalRows }, () => randStr(460)) },
        { name: "ua", type: "STRING", data: Array.from({ length: totalRows }, () => randStr(460)) },
      ],
    });
    expect(compactBuf.byteLength).toBeGreaterThan(2.5 * 1024 * 1024);
    expect(compactBuf.byteLength).toBeLessThan(6 * 1024 * 1024);

    const fileCount = 70;
    const files: ManifestFile[] = Array.from({ length: fileCount }, (_, i) => {
      const startMs = baseStartMs + Math.floor((i * 24 * 3_600_000) / fileCount);
      return {
        key: `processed/request/year=2026/month=11/day=25/hour=${String(Math.floor((i * 24) / fileCount)).padStart(2, "0")}/compact=chunk-first-${i}.parquet`,
        start: new Date(startMs).toISOString(),
        end: new Date(startMs + 2_000_000).toISOString(),
        size: compactBuf.byteLength,
        rows: totalRows,
        etag: `"etag-chunk-first-${i}"`,
      };
    });
    vi.mocked(fetchManifest).mockResolvedValue({ files, complete: true });
    source.fetchFile.mockImplementation(async () => ({ bytes: compactBuf.slice(0), cached: false }));
    source.fetchRange.mockImplementation(async (_entry: ManifestFile, start: number, end: number) =>
      compactBuf.slice(start, end),
    );

    const summaryCols = valueScanColumns({
      sections: ["overview", "caching", "network"],
      filters: { status: { mode: "include", values: ["200"] } },
    })!;
    const rangeFrom = new Date(baseStartMs).toISOString();
    const rangeTo = new Date(baseStartMs + 24 * 3_600_000).toISOString();
    const err = await ensureCloudRange(rangeFrom, rangeTo, signal, ["request"], {
      projection: { columns: summaryCols },
    }).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(CloudBudgetError);
    const budgetErr = err as CloudBudgetError;
    expect(budgetErr.chunks?.length).toBeGreaterThanOrEqual(2);
    expect(source.fetchRange).not.toHaveBeenCalled();
    expect(source.fetchFile).not.toHaveBeenCalled();

    let rows = 0;
    for (const chunk of budgetErr.chunks!) {
      const read = await ensureCloudRange(rangeFrom, rangeTo, signal, ["request"], {
        fileKeys: chunk.fileKeys,
        projection: { columns: summaryCols },
      });
      const [{ n }] = await read.executeSql("SELECT count(*)::INT AS n FROM requests") as [{ n: number }];
      rows += n;
      read.release?.();
      await getDuckDBEngine().evictUnpinned(signal);
    }
    expect(rows).toBe(fileCount * totalRows);
    expect(source.fetchFile).not.toHaveBeenCalled();
    expect(source.fetchRange).toHaveBeenCalled();
  });

  it("projects chunked medium-narrow sessionsListColumns reads over wide compacts via HTTP 206 when projectedBytes < 0.6 * file.size", async () => {
    Object.assign(wholeReadLimits, DEFAULT_WHOLE_READ_LIMITS);
    let seed = 101;
    const randStr = (len: number) => Array.from({ length: len }, () => {
      seed = (seed * 1103515245 + 12345) % 2147483648;
      return String.fromCharCode(33 + (seed % 90));
    }).join("");
    const rgRows = 250;
    const totalRows = rgRows * 4;
    const baseStartMs = Date.parse("2026-11-25T00:00:00Z");
    const wideCols = Array.from({ length: 14 }, (_, i) => ({
      name: `unused_wide_${i}`,
      type: "STRING" as const,
      data: Array.from({ length: totalRows }, () => randStr(260)),
    }));
    const compactBuf = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: rgRows,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: totalRows }, (_, i) => new Date(baseStartMs + i * 1000)) },
        { name: "ts_ms", type: "INT64", data: Array.from({ length: totalRows }, (_, i) => BigInt(baseStartMs + i * 1000)) },
        { name: "ip", type: "STRING", data: Array.from({ length: totalRows }, (_, i) => `198.51.100.${i % 100}`) },
        { name: "ja4", type: "STRING", data: Array.from({ length: totalRows }, () => "t13d_a") },
        { name: "cmcd_sid", type: "STRING", data: Array.from({ length: totalRows }, () => "") },
        { name: "edge_sid", type: "STRING", data: Array.from({ length: totalRows }, () => "e1") },
        { name: "edge", type: "BOOLEAN", data: Array.from({ length: totalRows }, () => true) },
        { name: "asn", type: "INT32", data: Array.from({ length: totalRows }, () => 64500) },
        { name: "country", type: "STRING", data: Array.from({ length: totalRows }, () => "US") },
        { name: "status", type: "INT32", data: Array.from({ length: totalRows }, () => 200) },
        { name: "resp_bytes", type: "INT32", data: Array.from({ length: totalRows }, () => 512) },
        { name: "_fla_source_fields_v1", type: "STRING", data: Array.from({ length: totalRows }, () => "v1") },
        ...wideCols,
      ],
    });
    expect(compactBuf.byteLength).toBeGreaterThan(2.5 * 1024 * 1024);
    expect(compactBuf.byteLength).toBeLessThan(6 * 1024 * 1024);

    const sessionCols = [
      "timestamp", "ts_ms", "ip", "ja4", "cmcd_sid", "edge_sid",
      "edge", "asn", "country", "status", "resp_bytes", "_fla_source_fields_v1",
    ];
    const files: ManifestFile[] = Array.from({ length: 4 }, (_, i) => {
      const startMs = baseStartMs + i * 3_600_000;
      return {
        key: `processed/request/year=2026/month=11/day=25/hour=0${i}/catalog1/sessions-proj-${i}.parquet`,
        start: new Date(startMs).toISOString(),
        end: new Date(startMs + 2_000_000).toISOString(),
        size: compactBuf.byteLength,
        rows: totalRows,
        etag: `"etag-sessions-proj-${i}"`,
      };
    });
    vi.mocked(fetchManifest).mockResolvedValue({ files, complete: true });
    let downloadedBytes = 0;
    source.fetchFile.mockImplementation(async () => ({ bytes: compactBuf.slice(0), cached: false }));
    source.fetchRange.mockImplementation(async (_entry: ManifestFile, start: number, end: number) => {
      downloadedBytes += end - start;
      return compactBuf.slice(start, end);
    });
    const rangeFrom = new Date(baseStartMs).toISOString();
    const rangeTo = new Date(baseStartMs + 4 * 3_600_000).toISOString();
    const read = await ensureCloudRange(rangeFrom, rangeTo, signal, ["request"], {
      fileKeys: new Set(files.map((f) => f.key)),
      projection: { columns: sessionCols },
    });
    const [{ n }] = await read.executeSql("SELECT count(*)::INT AS n FROM requests") as [{ n: number }];
    read.release?.();

    expect(n).toBe(files.length * totalRows);
    expect(source.fetchFile).not.toHaveBeenCalled();
    expect(downloadedBytes).toBeLessThan(files.length * compactBuf.byteLength * 0.6);
  });

  it("reads closed-hour chunked compacts <= 6 MiB whole-first when preferWholeUpToBytes is set and caches footers for Pass 2", async () => {
    Object.assign(wholeReadLimits, DEFAULT_WHOLE_READ_LIMITS);
    let seed = 109;
    const randStr = (len: number) => Array.from({ length: len }, () => {
      seed = (seed * 1103515245 + 12345) & 0x7fffffff;
      return String.fromCharCode(33 + (seed % 90));
    }).join("");
    const rgRows = 250;
    const totalRows = rgRows * 4;
    const baseStartMs = Date.parse("2026-11-25T00:00:00Z");
    const wideCols = Array.from({ length: 14 }, (_, i) => ({
      name: `unused_wide_${i}`,
      type: "STRING" as const,
      data: Array.from({ length: totalRows }, () => randStr(260)),
    }));
    const compactBuf = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: rgRows,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: totalRows }, (_, i) => new Date(baseStartMs + i * 1000)) },
        { name: "ts_ms", type: "INT64", data: Array.from({ length: totalRows }, (_, i) => BigInt(baseStartMs + i * 1000)) },
        { name: "ip", type: "STRING", data: Array.from({ length: totalRows }, (_, i) => `198.51.100.${i % 100}`) },
        { name: "ja4", type: "STRING", data: Array.from({ length: totalRows }, () => "t13d_a") },
        { name: "cmcd_sid", type: "STRING", data: Array.from({ length: totalRows }, () => "") },
        { name: "edge_sid", type: "STRING", data: Array.from({ length: totalRows }, () => "e1") },
        { name: "edge", type: "BOOLEAN", data: Array.from({ length: totalRows }, () => true) },
        { name: "asn", type: "INT32", data: Array.from({ length: totalRows }, () => 64500) },
        { name: "country", type: "STRING", data: Array.from({ length: totalRows }, () => "US") },
        { name: "status", type: "INT32", data: Array.from({ length: totalRows }, () => 200) },
        { name: "resp_bytes", type: "INT32", data: Array.from({ length: totalRows }, () => 512) },
        { name: "_fla_source_fields_v1", type: "STRING", data: Array.from({ length: totalRows }, () => "v1") },
        ...wideCols,
      ],
    });
    expect(compactBuf.byteLength).toBeGreaterThan(2.5 * 1024 * 1024);
    expect(compactBuf.byteLength).toBeLessThan(6 * 1024 * 1024);
    const footerStart = compactBuf.byteLength - 8 - new DataView(compactBuf).getUint32(compactBuf.byteLength - 8, true);

    const sessionCols = [
      "timestamp", "ts_ms", "ip", "ja4", "cmcd_sid", "edge_sid",
      "edge", "asn", "country", "status", "resp_bytes", "_fla_source_fields_v1",
    ];
    const files: ManifestFile[] = Array.from({ length: 4 }, (_, i) => {
      const startMs = baseStartMs + i * 3_600_000;
      return {
        key: `processed/request/year=2026/month=11/day=25/hour=0${i}/catalog1/sessions-whole-${i}.parquet`,
        start: new Date(startMs).toISOString(),
        end: new Date(startMs + 2_000_000).toISOString(),
        size: compactBuf.byteLength,
        rows: totalRows,
        etag: `"etag-sessions-whole-${i}"`,
      };
    });
    const openHourStartMs = Date.now() - 10 * 60_000;
    const openHourFile: ManifestFile = {
      key: "processed/request/year=2026/month=12/day=29/hour=23/catalog1/sessions-open.parquet",
      start: new Date(openHourStartMs).toISOString(),
      end: new Date(openHourStartMs + 20 * 60_000).toISOString(),
      size: compactBuf.byteLength,
      rows: totalRows,
      etag: '"etag-sessions-open"',
    };
    vi.mocked(fetchManifest).mockResolvedValue({ files, complete: true });
    source.fetchFile.mockImplementation(async () => ({ bytes: compactBuf.slice(0), cached: false }));
    source.fetchRange.mockImplementation(async (_entry: ManifestFile, start: number, end: number) =>
      compactBuf.slice(start, end),
    );
    (source as unknown as { hasFile?: () => Promise<boolean> }).hasFile = async () => false;

    const rangeFrom = new Date(baseStartMs).toISOString();
    const rangeTo = new Date(baseStartMs + 4 * 3_600_000).toISOString();
    const pass1 = await ensureCloudRange(rangeFrom, rangeTo, signal, ["request"], {
      fileKeys: new Set(files.map((f) => f.key)),
      projection: { columns: sessionCols, preferWholeUpToBytes: 6 * 1024 * 1024 },
    });
    const [{ n }] = await pass1.executeSql("SELECT count(*)::INT AS n FROM requests") as [{ n: number }];
    pass1.release?.();

    expect(n).toBe(files.length * totalRows);
    expect(source.fetchFile).toHaveBeenCalledTimes(files.length);
    expect(source.fetchRange).not.toHaveBeenCalled();

    // Pass 2 skips whole-first and must hit footerLru populated by Pass 1's readWholeFooter.
    await getDuckDBEngine().reset();
    source.fetchFile.mockClear();
    source.fetchRange.mockClear();
    Object.assign(wholeReadLimits, { anyUpToBytes: 0, closedHourUpToBytes: 0 });
    const pass2 = await ensureCloudRange(rangeFrom, rangeTo, signal, ["request"], {
      fileKeys: new Set([files[0].key]),
      projection: { columns: ["timestamp", "ip", "unused_wide_0"] },
    });
    pass2.release?.();
    const footerTailReads = source.fetchRange.mock.calls.filter(([, , end]) => (end as number) > footerStart);
    expect(footerTailReads).toEqual([]);

    // Open-hour chunked compact > anyUpToBytes still projects via HTTP 206 rather than blind whole-first.
    await getDuckDBEngine().reset();
    Object.assign(wholeReadLimits, DEFAULT_WHOLE_READ_LIMITS);
    source.fetchFile.mockClear();
    source.fetchRange.mockClear();
    vi.mocked(fetchManifest).mockResolvedValue({ files: [openHourFile], complete: true });
    const openRead = await ensureCloudRange(openHourFile.start, openHourFile.end, signal, ["request"], {
      fileKeys: new Set([openHourFile.key]),
      projection: { columns: sessionCols, preferWholeUpToBytes: 6 * 1024 * 1024 },
    });
    openRead.release?.();
    expect(source.fetchFile).not.toHaveBeenCalled();
    expect(source.fetchRange).toHaveBeenCalled();
  });

  it("caches the Parquet footer during a whole-first Pass 1 read so Pass 2 issues zero footer tail requests", async () => {
    Object.assign(wholeReadLimits, DEFAULT_WHOLE_READ_LIMITS);
    const baseStartMs = Date.parse("2026-11-25T05:00:00Z");
    const totalRows = 600;
    let seed = 73;
    const randStr = (len: number) => Array.from({ length: len }, () => {
      seed = (seed * 1103515245 + 12345) % 2147483648;
      return String.fromCharCode(33 + (seed % 90));
    }).join("");
    const bytes = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: 300,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: totalRows }, (_, i) => new Date(baseStartMs + i * 1000)) },
        { name: "ip", type: "STRING", data: Array.from({ length: totalRows }, (_, i) => `198.51.100.${i % 50}`) },
        { name: "ua", type: "STRING", data: Array.from({ length: totalRows }, () => `Agent/${randStr(700)}`) },
        { name: "url", type: "STRING", data: Array.from({ length: totalRows }, () => `/p/${randStr(700)}`) },
        { name: "status", type: "INT32", data: Array.from({ length: totalRows }, () => 200) },
      ],
    });
    expect(bytes.byteLength).toBeGreaterThan(256 * 1024);
    expect(bytes.byteLength).toBeLessThan(6 * 1024 * 1024);
    const entry: ManifestFile = {
      key: "processed/request/year=2026/month=11/day=25/hour=05/catalog1/footer-reuse.parquet",
      start: new Date(baseStartMs).toISOString(),
      end: new Date(baseStartMs + 3_600_000).toISOString(),
      size: bytes.byteLength,
      rows: totalRows,
      etag: '"etag-footer-reuse"',
    };
    const footerStart = bytes.byteLength - 8 - new DataView(bytes).getUint32(bytes.byteLength - 8, true);
    vi.mocked(fetchManifest).mockResolvedValue({ files: [entry], complete: true });
    source.fetchFile.mockImplementation(async () => ({ bytes: bytes.slice(0), cached: false }));
    source.fetchRange.mockImplementation(async (_entry: ManifestFile, start: number, end: number) =>
      bytes.slice(start, end),
    );
    (source as unknown as { hasFile?: () => Promise<boolean> }).hasFile = async () => false;

    const pass1 = await ensureCloudRange(entry.start, entry.end, signal, ["request"], {
      projection: { columns: ["timestamp", "ip", "status"] },
    });
    pass1.release?.();
    expect(source.fetchFile).toHaveBeenCalledTimes(1);
    expect(source.fetchRange).not.toHaveBeenCalled();

    // Evict DuckDB table and simulate Pass 2 reading a large-enough window (whole-first skipped).
    await getDuckDBEngine().reset();
    source.fetchFile.mockClear();
    source.fetchRange.mockClear();
    Object.assign(wholeReadLimits, { anyUpToBytes: 0, closedHourUpToBytes: 0 });
    const pass2 = await ensureCloudRange(entry.start, entry.end, signal, ["request"], {
      projection: { columns: ["timestamp", "ip", "ua", "url"] },
    });
    const [{ n }] = await pass2.executeSql("SELECT count(*)::INT AS n FROM requests") as [{ n: number }];
    pass2.release?.();
    expect(n).toBe(totalRows);
    const footerTailReads = source.fetchRange.mock.calls.filter(([, , end]) => (end as number) > footerStart);
    expect(footerTailReads).toEqual([]);
  });

  it("skips wholeFirst downloads on >16-file over-budget scans and persists footers without aborting in-flight probes", async () => {
    Object.assign(wholeReadLimits, DEFAULT_WHOLE_READ_LIMITS);
    const totalRows = 1200;
    const baseStartMs = Date.parse(from);
    const wideText = (tag: string, i: number) => `${tag}-${i}-${"x".repeat(450)}`;
    const compactBuf = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: 400,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: totalRows }, (_, i) => new Date(baseStartMs + i * 1000)) },
        { name: "status", type: "INT32", data: Array.from({ length: totalRows }, () => 200) },
        { name: "url", type: "STRING", data: Array.from({ length: totalRows }, (_, i) => wideText("url", i)) },
        { name: "ua", type: "STRING", data: Array.from({ length: totalRows }, (_, i) => wideText("ua", i)) },
        { name: "referer", type: "STRING", data: Array.from({ length: totalRows }, (_, i) => wideText("ref", i)) },
      ],
    });
    expect(compactBuf.byteLength).toBeGreaterThan(1.5 * 1024 * 1024);
    expect(compactBuf.byteLength).toBeLessThanOrEqual(DEFAULT_WHOLE_READ_LIMITS.closedHourUpToBytes);

    const files: ManifestFile[] = Array.from({ length: 20 }, (_, i) => {
      const startMs = baseStartMs + i * 3_600_000;
      return {
        key: `processed/request/year=2026/month=11/day=25/hour=${String(i).padStart(2, "0")}/compact=early-${i}.parquet`,
        start: new Date(startMs).toISOString(),
        end: new Date(startMs + 3_000_000).toISOString(),
        size: compactBuf.byteLength,
        rows: totalRows,
        etag: `"compact-early-${i}"`,
      };
    });
    vi.mocked(fetchManifest).mockResolvedValue({ files, complete: true });

    let abortedSignals = 0;
    let rangeCalls = 0;
    source.fetchRange.mockImplementation(async (_entry: ManifestFile, start: number, end: number, rangeSignal: AbortSignal) => {
      rangeCalls += 1;
      const onAbort = () => { abortedSignals += 1; };
      rangeSignal.addEventListener("abort", onAbort, { once: true });
      await new Promise((resolve) => setTimeout(resolve, 2));
      rangeSignal.removeEventListener("abort", onAbort);
      return compactBuf.slice(start, end);
    });
    source.fetchFile.mockImplementation(async () => ({ bytes: compactBuf.slice(0), cached: false }));

    const byteLimit = 12 * 1024 * 1024;
    const cols = ["timestamp", "url", "ua", "referer"];
    const firstErr = await ensureCloudRange(
      new Date(baseStartMs).toISOString(),
      new Date(baseStartMs + 20 * 3_600_000).toISOString(),
      signal,
      ["request"],
      { serviceId: "fixture-service", projection: { columns: cols, maxBytes: byteLimit } },
    ).catch((e: unknown) => e);
    expect(firstErr).toBeInstanceOf(CloudBudgetError);
    expect(source.fetchFile).not.toHaveBeenCalled();
    expect(abortedSignals).toBe(0);
    expect(rangeCalls).toBe(16);

    rangeCalls = 0;
    const secondErr = await ensureCloudRange(
      new Date(baseStartMs).toISOString(),
      new Date(baseStartMs + 20 * 3_600_000).toISOString(),
      signal,
      ["request"],
      { serviceId: "fixture-service", projection: { columns: cols, maxBytes: byteLimit } },
    ).catch((e: unknown) => e);
    expect(secondErr).toBeInstanceOf(CloudBudgetError);
    expect(rangeCalls).toBe(0);
  });

  it("honors top-level maxBytes on unprojected whole-file scans and packs chunks to that limit", async () => {
    const baseStartMs = Date.parse(from);
    const files: ManifestFile[] = Array.from({ length: 4 }, (_, i) => {
      const startMs = baseStartMs + i * 3_600_000;
      return {
        key: `processed/request/year=2026/month=11/day=25/hour=${String(i).padStart(2, "0")}/compact=whole-${i}.parquet`,
        start: new Date(startMs).toISOString(),
        end: new Date(startMs + 3_000_000).toISOString(),
        size: 6 * 1024 * 1024,
        rows: 1000,
        etag: `"whole-${i}"`,
      };
    });
    vi.mocked(fetchManifest).mockResolvedValue({ files, complete: true });

    const limit = 8 * 1024 * 1024;
    const err = await ensureCloudRange(
      new Date(baseStartMs).toISOString(),
      new Date(baseStartMs + 4 * 3_600_000).toISOString(),
      signal,
      ["request"],
      { serviceId: "fixture-service", maxBytes: limit },
    ).catch((e: unknown) => e);

    expect(err).toBeInstanceOf(CloudBudgetError);
    const budgetErr = err as CloudBudgetError;
    expect(budgetErr.detail).toEqual({
      unit: "bytes",
      needed: 24 * 1024 * 1024,
      limit,
    });
    expect(budgetErr.chunks).toHaveLength(4);
    expect(source.fetchFile).not.toHaveBeenCalled();
  });

  it("reuses Phase 1 byte ranges across unpruned Phase 2 reads without re-fetching pruned row groups or returning incomplete rows", async () => {
    const rgRows = 600;
    const rowGroups = 4;
    const totalRows = rgRows * rowGroups;
    const pad = "x".repeat(450);
    const bytes = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: rgRows,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: totalRows }, (_, i) => new Date(Date.parse(from) + i * 1000)) },
        { name: "edge", type: "BOOLEAN", data: Array.from({ length: totalRows }, (_, i) => i >= rgRows * 2) },
        { name: "prid", type: "STRING", data: Array.from({ length: totalRows }, (_, i) => (i < rgRows * 2 ? `prid-${String(i).padStart(55, "0")}` : null)) },
        { name: "rid", type: "STRING", data: Array.from({ length: totalRows }, (_, i) => `rid-${String(i).padStart(56, "0")}`) },
        { name: "ua", type: "STRING", data: Array.from({ length: totalRows }, (_, i) => `${i}-${pad}`) },
      ],
    });
    expect(bytes.byteLength).toBeGreaterThan(512 * 1024);
    const entry: ManifestFile = {
      ...file,
      key: "processed/request/year=2026/month=12/day=24/hour=05/compact=net-phase.parquet",
      end: new Date(Date.now() + 60_000).toISOString(),
      size: bytes.byteLength,
      rows: totalRows,
      etag: '"compact-net-phase-1"',
    };
    vi.mocked(fetchManifest).mockResolvedValue({ files: [entry], complete: true });

    let fetchedRanges: [number, number][] = [];
    source.fetchRange.mockImplementation(async (_entry: ManifestFile, start: number, end: number) => {
      if (end < bytes.byteLength) fetchedRanges.push([start, end]);
      return bytes.slice(start, end);
    });

    const phase1Read = await ensureCloudRange(from, to, signal, ["request"], {
      serviceId: "fixture-service",
      projection: {
        columns: ["timestamp", "edge", "prid", "rid"],
        requireAnyColumns: ["prid"],
      },
    });
    expect(await phase1Read.executeSql("SELECT count(*)::INT AS n FROM requests")).toEqual([{ n: rgRows * 2 }]);
    const phase1Ranges = fetchedRanges;
    expect(phase1Ranges.length).toBe(2);
    expect(source.fetchFile).not.toHaveBeenCalled();
    phase1Read.release?.();

    // Phase 2 misses Phase 1's `{ rowGroups: [0, 1] }` derived projection but must reuse its byte ranges.
    fetchedRanges = [];
    const phase2Read = await ensureCloudRange(from, to, signal, ["request"], {
      serviceId: "fixture-service",
      projection: { columns: ["timestamp", "edge", "prid", "rid"] },
    });
    expect(await phase2Read.executeSql("SELECT count(*)::INT AS n FROM requests")).toEqual([{ n: totalRows }]);
    const phase2Ranges = fetchedRanges;
    expect(phase2Ranges.length).toBe(2);
    expect(source.fetchFile).not.toHaveBeenCalled();
    for (const [s2, e2] of phase2Ranges) {
      for (const [s1, e1] of phase1Ranges) {
        expect(e2 <= s1 || s2 >= e1).toBe(true);
      }
    }
    phase2Read.release?.();

    // After cache reset (e.g. logout/identity switch), clearing derived projections triggers fresh range reads.
    resetRangeLoaderCache();
    derived.clear();
    await getDuckDBEngine().reset();
    fetchedRanges = [];
    const postResetRead = await ensureCloudRange(from, to, signal, ["request"], {
      serviceId: "fixture-service",
      projection: { columns: ["timestamp", "edge", "prid", "rid"] },
    });
    expect(await postResetRead.executeSql("SELECT count(*)::INT AS n FROM requests")).toEqual([{ n: totalRows }]);
    expect(fetchedRanges.length).toBe(4);
    postResetRead.release?.();
  });

  it("shares whole-file RUM cache identity between /rum clean and filtered reads while isolating projected request keys", async () => {
    const windowMs = 480_000;
    const rangeFromMs = Date.parse(from);
    const midMs = rangeFromMs + windowMs;
    const rangeEndMs = midMs + windowMs;
    const rangeFrom = new Date(rangeFromMs).toISOString();
    const rangeTo = new Date(rangeEndMs).toISOString();
    const at = new Date(rangeFromMs + 1000);
    const vitalsBytes = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [at] },
        { name: "metric_name", type: "STRING", data: ["LCP"] },
        { name: "metric_value", type: "DOUBLE", data: [1800] },
        { name: "pathname", type: "STRING", data: ["/home"] },
        { name: "browser", type: "STRING", data: ["Chrome"] },
        { name: "os", type: "STRING", data: ["Linux"] },
        { name: "device", type: "STRING", data: ["desktop"] },
        { name: "cid", type: "STRING", data: ["c1"] },
        { name: "req_id", type: "STRING", data: ["r1"] },
      ],
    });
    const errorsBytes = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [at] },
        { name: "pathname", type: "STRING", data: ["/home"] },
        { name: "error_message", type: "STRING", data: ["Boom"] },
        { name: "error_file", type: "STRING", data: ["app.js"] },
        { name: "error_line", type: "INT32", data: [10] },
        { name: "error_col", type: "INT32", data: [5] },
        { name: "cid", type: "STRING", data: ["c1"] },
        { name: "req_id", type: "STRING", data: ["r1"] },
      ],
    });
    const summaryBytes = parquetWriteBuffer({
      columnData: [
        { name: "kind", type: "STRING", data: ["metric"] },
        { name: "bucket", type: "INT64", data: [BigInt(midMs)] },
        { name: "key", type: "STRING", data: ["LCP"] },
        { name: "count", type: "INT64", data: [BigInt(1)] },
      ],
      kvMetadata: [{ key: "flp_rum_summary", value: "1" }],
    });
    const reqBytes = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [at] },
        { name: "url", type: "STRING", data: ["/home"] },
        { name: "status", type: "INT32", data: [200] },
      ],
    });
    const vitalsEntry: ManifestFile = {
      key: `processed/rum/client_vitals/year=2026/month=11/day=01/hour=00/window=${rangeFromMs / 1000}-${midMs / 1000}-a-n1.parquet`,
      start: rangeFrom,
      end: new Date(midMs).toISOString(),
      size: vitalsBytes.byteLength,
      rows: 1,
      etag: '"etag-rum-vitals-1"',
    };
    const errorsEntry: ManifestFile = {
      key: `processed/rum/client_errors/year=2026/month=11/day=01/hour=00/window=${rangeFromMs / 1000}-${midMs / 1000}-a-n1.parquet`,
      start: rangeFrom,
      end: new Date(midMs).toISOString(),
      size: errorsBytes.byteLength,
      rows: 1,
      etag: '"etag-rum-errors-1"',
    };
    const summaryEntry: ManifestFile = {
      key: `processed/rum/summary/year=2026/month=11/day=01/hour=00/summary=${midMs / 1000}-${rangeEndMs / 1000}-b-n1.parquet`,
      start: new Date(midMs).toISOString(),
      end: rangeTo,
      size: summaryBytes.byteLength,
      rows: 1,
      etag: '"etag-rum-summary-1"',
    };
    const requestEntry: ManifestFile = {
      key: "processed/request/year=2026/month=11/day=01/hour=00/proj-iso.parquet",
      start: rangeFrom,
      end: new Date(midMs).toISOString(),
      size: reqBytes.byteLength,
      rows: 1,
      etag: '"etag-req-iso-1"',
    };
    const buffers = new Map<string, ArrayBuffer>([
      [vitalsEntry.key, vitalsBytes],
      [errorsEntry.key, errorsBytes],
      [summaryEntry.key, summaryBytes],
      [requestEntry.key, reqBytes],
    ]);
    const wholeCache = new Map<string, ArrayBuffer>();
    const rawModes: Array<{ key: string; identity?: string; expectedEtag?: string }> = [];
    let rawNetworkFetches = 0;
    const cacheKeyOf = (key: string, mode?: { identity?: string; expectedEtag?: string }) =>
      JSON.stringify([key, mode?.identity ?? null, mode?.expectedEtag ?? null]);
    const mutableSource = source as unknown as {
      hasFile?: (key: string, mode?: { identity?: string; expectedEtag?: string }) => Promise<boolean>;
    };

    Object.assign(wholeReadLimits, DEFAULT_WHOLE_READ_LIMITS);
    try {
      vi.mocked(fetchManifest).mockImplementation(async (_fn, _from, _to, _sig, dataset, view) => {
        if (dataset === "rum") {
          return {
            files: view === "summary" ? [summaryEntry] : [vitalsEntry, errorsEntry],
            complete: true,
          };
        }
        return { files: [requestEntry], complete: true };
      });
      source.fetchRange.mockImplementation(async (entry: ManifestFile, start: number, end: number) =>
        buffers.get(entry.key)!.slice(start, end));
      mutableSource.hasFile = async (key: string, mode?: { identity?: string; expectedEtag?: string }) =>
        wholeCache.has(cacheKeyOf(key, mode));
      source.fetchFile.mockImplementation(async (
        key: string,
        _sig?: AbortSignal,
        mode?: { identity?: string; expectedEtag?: string },
      ) => {
        const isRawRum = key === vitalsEntry.key || key === errorsEntry.key;
        const cacheKey = cacheKeyOf(key, mode);
        if (isRawRum) rawModes.push({ key, identity: mode?.identity, expectedEtag: mode?.expectedEtag });
        const hit = wholeCache.get(cacheKey);
        if (hit) return { bytes: hit.slice(0), cached: true };
        if (isRawRum) rawNetworkFetches++;
        const buf = buffers.get(key)!;
        wholeCache.set(cacheKey, buf.slice(0));
        return { bytes: buf.slice(0), cached: false };
      });

      const unscopedSource = cloudFileSource(undefined);
      expect(unscopedSource.cacheScope).toBe("fixture-session:");
      expect(await queryRumWireFromRollup(unscopedSource, { start_time: rangeFrom, end_time: rangeTo })).not.toBeNull();
      expect(rawNetworkFetches).toBe(2);

      const filteredUnscoped = await ensureCloudRange(rangeFrom, rangeTo, signal, ["rum"]);
      expect(await filteredUnscoped.executeSql("SELECT count(*)::INT AS n FROM client_vitals")).toEqual([{ n: 1 }]);
      expect(await filteredUnscoped.executeSql("SELECT count(*)::INT AS n FROM client_errors")).toEqual([{ n: 1 }]);
      filteredUnscoped.release?.();
      expect(rawNetworkFetches).toBe(2);

      for (const entry of [vitalsEntry, errorsEntry]) {
        const expected = {
          key: entry.key,
          identity: wholeFileIdentity("fixture-session", entry, "rum"),
          expectedEtag: entry.etag,
        };
        expect(rawModes.filter((call) => call.key === entry.key)).toEqual([expected, expected]);
      }

      const scopedSource = cloudFileSource("svc-1");
      expect(await queryRumWireFromRollup(scopedSource, { start_time: rangeFrom, end_time: rangeTo })).not.toBeNull();
      expect(rawNetworkFetches).toBe(4);

      const filteredScoped = await ensureCloudRange(rangeFrom, rangeTo, signal, ["rum"], { serviceId: "svc-1" });
      expect(await filteredScoped.executeSql("SELECT count(*)::INT AS n FROM client_vitals")).toEqual([{ n: 1 }]);
      expect(await filteredScoped.executeSql("SELECT count(*)::INT AS n FROM client_errors")).toEqual([{ n: 1 }]);
      filteredScoped.release?.();
      expect(rawNetworkFetches).toBe(4);

      const projRead = await ensureCloudRange(rangeFrom, rangeTo, signal, ["request"], {
        projection: { columns: ["timestamp", "url"] },
      });
      expect(await projRead.executeSql("SELECT count(*)::INT AS n FROM requests")).toEqual([{ n: 1 }]);
      projRead.release?.();

      const engine = getDuckDBEngine();
      const projScopedKey = JSON.stringify([
        "fixture-session", "", "request", requestEntry.key, requestEntry.etag, requestEntry.size, "",
        "strong-etag-v1", "projection", "timestamp", "url",
      ]);
      const reqWholeKey = wholeFileIdentity("fixture-session", requestEntry, "request");
      expect(engine.getFileMeta(projScopedKey)).toBeDefined();
      expect(engine.getFileMeta(reqWholeKey)).toBeUndefined();
      expect(derived.has(JSON.stringify([requestEntry.key, projScopedKey]))).toBe(false);
      expect(derived.has(JSON.stringify([requestEntry.key, reqWholeKey]))).toBe(false);
    } finally {
      delete mutableSource.hasFile;
    }
  });

  describe("skippedFileMemo", () => {
    beforeEach(() => {
      resetRangeLoaderCache();
    });
    afterEach(() => {
      resetRangeLoaderCache();
    });

    it("memoizes reqAny and emptyFile skips before wholeFirst packing across wider windows and columns", async () => {
      Object.assign(wholeReadLimits, DEFAULT_WHOLE_READ_LIMITS);
      const skipBuf = parquetWriteBuffer({
        codec: "UNCOMPRESSED",
        rowGroupSize: 400,
        columnData: [
          { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: 400 }, (_, i) => new Date(Date.parse(from) + i * 1000)) },
          { name: "status", type: "INT32", data: Array.from({ length: 400 }, () => 200) },
          { name: "url", type: "STRING", data: Array.from({ length: 400 }, (_, i) => `/skip/${String(i).padStart(4, "0")}/${"s".repeat(420)}`) },
        ],
      });
      const keepBuf = parquetWriteBuffer({
        codec: "UNCOMPRESSED",
        rowGroupSize: 200,
        columnData: [
          { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: 200 }, (_, i) => new Date(Date.parse(from) + i * 1000)) },
          { name: "edge_score", type: "INT32", data: Array.from({ length: 200 }, () => 85) },
          { name: "url", type: "STRING", data: Array.from({ length: 200 }, (_, i) => `/keep/${String(i).padStart(4, "0")}/${"k".repeat(420)}`) },
        ],
      });
      const allNullBuf = parquetWriteBuffer({
        codec: "UNCOMPRESSED",
        rowGroupSize: 200,
        columnData: [
          { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: 200 }, (_, i) => new Date(Date.parse(from) + i * 1000)) },
          { name: "edge_score", type: "INT32", data: Array.from({ length: 200 }, () => null) },
        ],
      });
      const emptyBuf = parquetWriteBuffer({
        codec: "UNCOMPRESSED",
        columnData: [
          { name: "timestamp", type: "TIMESTAMP", data: [] },
          { name: "status", type: "INT32", data: [] },
        ],
      });
      expect(skipBuf.byteLength).toBeLessThanOrEqual(DEFAULT_WHOLE_READ_LIMITS.anyUpToBytes);
      expect(keepBuf.byteLength).toBeLessThanOrEqual(DEFAULT_WHOLE_READ_LIMITS.anyUpToBytes);
      expect(skipBuf.byteLength).toBeGreaterThan(keepBuf.byteLength);

      const skipFile: ManifestFile = {
        ...file,
        key: "processed/request/memo-skip-absent.parquet",
        start: from,
        end: new Date(Date.parse(from) + 7_200_000).toISOString(),
        size: skipBuf.byteLength,
        rows: 400,
        etag: '"memo-skip-1"',
      };
      const keepFile: ManifestFile = {
        ...file,
        key: "processed/request/memo-keep-scored.parquet",
        start: from,
        end: new Date(Date.parse(from) + 3_600_000).toISOString(),
        size: keepBuf.byteLength,
        rows: 200,
        etag: '"memo-keep-1"',
      };
      const allNullFile: ManifestFile = {
        ...file,
        key: "processed/request/memo-skip-null.parquet",
        size: allNullBuf.byteLength,
        rows: 200,
        etag: '"memo-null-1"',
      };
      const emptyFile: ManifestFile = {
        ...file,
        key: "processed/request/memo-skip-empty.parquet",
        size: emptyBuf.byteLength,
        rows: 0,
        etag: '"memo-empty-1"',
      };
      const buffers = new Map<string, ArrayBuffer>([
        [skipFile.key, skipBuf],
        [keepFile.key, keepBuf],
        [allNullFile.key, allNullBuf],
        [emptyFile.key, emptyBuf],
      ]);
      const hasFileCalls: string[] = [];
      const mutableSource = source as unknown as {
        hasFile?: (key: string, mode?: { identity?: string; expectedEtag?: string }) => Promise<boolean>;
      };
      mutableSource.hasFile = async (key: string) => {
        hasFileCalls.push(key);
        return false;
      };
      try {
        source.fetchRange.mockImplementation(async (entry: ManifestFile, start: number, end: number) =>
          buffers.get(entry.key)!.slice(start, end));
        source.fetchFile.mockImplementation(async (key: string) => ({
          bytes: buffers.get(key)!.slice(0), cached: false,
        }));
        const maxBytes = Math.ceil((skipBuf.byteLength + 0.3 * keepBuf.byteLength) / 0.85);
        vi.mocked(fetchManifest).mockResolvedValue({ files: [skipFile, keepFile], complete: true });

        const first = await ensureCloudRange(from, to, signal, ["request"], {
          serviceId: "fixture-service",
          projection: {
            columns: ["timestamp", "edge_score"],
            requireAnyColumns: ["edge_score"],
            maxBytes,
          },
        });
        expect(await first.executeSql("SELECT count(*)::INT AS n FROM requests")).toEqual([{ n: 200 }]);
        first.release?.();
        expect(source.fetchFile.mock.calls.map(([key]) => key)).toContain(skipFile.key);
        expect(source.fetchFile.mock.calls.map(([key]) => key)).not.toContain(keepFile.key);
        expect(source.fetchRange.mock.calls.map(([entry]) => (entry as ManifestFile).key)).toContain(keepFile.key);

        await getDuckDBEngine().reset();
        source.fetchFile.mockClear();
        source.fetchRange.mockClear();
        source.readDerivedFile.mockClear();
        hasFileCalls.length = 0;

        const widerFrom = new Date(Date.parse(from) - 86_400_000).toISOString();
        const widerTo = new Date(Date.parse(to) + 86_400_000).toISOString();
        const second = await ensureCloudRange(widerFrom, widerTo, signal, ["request"], {
          serviceId: "fixture-service",
          projection: {
            columns: ["timestamp", "edge_score", "status"],
            requireAnyColumns: ["edge_score"],
            maxBytes,
            wider: { from: new Date(Date.parse(from) - 2 * 86_400_000).toISOString(), columns: ["url"] },
          },
        });
        expect(await second.executeSql("SELECT count(*)::INT AS n FROM requests")).toEqual([{ n: 200 }]);
        second.release?.();
        expect(source.fetchFile.mock.calls.map(([key]) => key)).not.toContain(skipFile.key);
        expect(source.fetchRange.mock.calls.map(([entry]) => (entry as ManifestFile).key)).not.toContain(skipFile.key);
        expect(source.readDerivedFile.mock.calls.map(([key]) => key)).not.toContain(skipFile.key);
        expect(hasFileCalls).not.toContain(skipFile.key);
        expect(source.fetchFile.mock.calls.map(([key]) => key)).toContain(keepFile.key);
        expect(source.fetchRange.mock.calls.map(([entry]) => (entry as ManifestFile).key)).not.toContain(keepFile.key);

        vi.mocked(fetchManifest).mockResolvedValue({ files: [allNullFile, emptyFile], complete: true });
        await getDuckDBEngine().reset();
        (await ensureCloudRange(from, to, signal, ["request"], {
          serviceId: "fixture-service",
          projection: { columns: ["timestamp", "edge_score"], requireAnyColumns: ["edge_score"] },
        })).release?.();

        await getDuckDBEngine().reset();
        source.fetchFile.mockClear();
        source.fetchRange.mockClear();
        source.readDerivedFile.mockClear();
        hasFileCalls.length = 0;

        (await ensureCloudRange(widerFrom, widerTo, signal, ["request"], {
          serviceId: "fixture-service",
          projection: { columns: ["timestamp", "status"], requireAnyColumns: ["edge_score"] },
        })).release?.();
        expect(source.fetchFile).not.toHaveBeenCalled();
        expect(source.fetchRange).not.toHaveBeenCalled();
        expect(source.readDerivedFile).not.toHaveBeenCalled();
        expect(hasFileCalls).toEqual([]);
      } finally {
        delete mutableSource.hasFile;
      }
    });

    it("scopes rgEmpty memos to per-file time bounds and canonical filters without poisoning wider windows or other filters", async () => {
      const baseMs = Date.parse(from);
      const multiBuf = parquetWriteBuffer({
        codec: "UNCOMPRESSED",
        rowGroupSize: 2,
        columnData: [
          {
            name: "timestamp",
            type: "TIMESTAMP",
            data: [
              new Date(baseMs),
              new Date(baseMs + 1000),
              new Date(baseMs + 3_600_000),
              new Date(baseMs + 3_601_000),
            ],
          },
          { name: "status", type: "INT32", data: [200, 200, 503, 503] },
        ],
      });
      const entry: ManifestFile = {
        ...file,
        key: "processed/request/memo-rg-empty.parquet",
        start: from,
        end: new Date(baseMs + 7_200_000).toISOString(),
        size: multiBuf.byteLength,
        rows: 4,
        etag: '"memo-rg-1"',
      };
      vi.mocked(fetchManifest).mockResolvedValue({ files: [entry], complete: true });
      source.fetchRange.mockImplementation(async (_e: ManifestFile, start: number, end: number) =>
        multiBuf.slice(start, end));

      const narrowFrom = new Date(baseMs + 1_800_000).toISOString();
      const narrowTo = new Date(baseMs + 2_400_000).toISOString();
      const fullTo = new Date(baseMs + 7_200_000).toISOString();

      (await ensureCloudRange(narrowFrom, narrowTo, signal, ["request"], {
        serviceId: "fixture-service",
        projection: { columns: ["timestamp", "status"] },
      })).release?.();

      source.fetchFile.mockClear();
      source.fetchRange.mockClear();
      source.readDerivedFile.mockClear();
      (await ensureCloudRange(narrowFrom, narrowTo, signal, ["request"], {
        serviceId: "fixture-service",
        projection: { columns: ["timestamp", "status"] },
      })).release?.();
      expect(source.fetchFile).not.toHaveBeenCalled();
      expect(source.fetchRange).not.toHaveBeenCalled();
      expect(source.readDerivedFile).not.toHaveBeenCalled();

      const viaWider = await ensureCloudRange(narrowFrom, narrowTo, signal, ["request"], {
        serviceId: "fixture-service",
        projection: { columns: ["timestamp", "status"], wider: { from, columns: ["status"] } },
      });
      expect(await viaWider.executeSql("SELECT count(*)::INT AS n FROM requests")).toEqual([{ n: 2 }]);
      viaWider.release?.();

      await getDuckDBEngine().reset();
      const fullRead = await ensureCloudRange(from, fullTo, signal, ["request"], {
        serviceId: "fixture-service",
        projection: { columns: ["timestamp", "status"] },
      });
      expect(await fullRead.executeSql("SELECT count(*)::INT AS n FROM requests")).toEqual([{ n: 4 }]);
      fullRead.release?.();

      await getDuckDBEngine().reset();
      (await ensureCloudRange(from, fullTo, signal, ["request"], {
        serviceId: "fixture-service",
        projection: {
          columns: ["timestamp", "status"],
          filters: [{ field: "status", mode: "include", values: ["404"] }],
        },
      })).release?.();

      source.fetchFile.mockClear();
      source.fetchRange.mockClear();
      source.readDerivedFile.mockClear();
      (await ensureCloudRange(from, fullTo, signal, ["request"], {
        serviceId: "fixture-service",
        projection: {
          columns: ["timestamp", "status"],
          filters: [{ field: "status", mode: "include", values: ["404"] }],
        },
      })).release?.();
      expect(source.fetchFile).not.toHaveBeenCalled();
      expect(source.fetchRange).not.toHaveBeenCalled();
      expect(source.readDerivedFile).not.toHaveBeenCalled();

      const otherFilter = await ensureCloudRange(from, fullTo, signal, ["request"], {
        serviceId: "fixture-service",
        projection: {
          columns: ["timestamp", "status"],
          filters: [{ field: "status", mode: "include", values: ["200"] }],
        },
      });
      expect(await otherFilter.executeSql("SELECT count(*)::INT AS n FROM requests WHERE status = 200")).toEqual([{ n: 2 }]);
      otherFilter.release?.();
    });

    it("does not cross-poison different requireAnyColumns sets", async () => {
      const buf = parquetWriteBuffer({
        codec: "UNCOMPRESSED",
        rowGroupSize: 10,
        columnData: [
          { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: 10 }, (_, i) => new Date(Date.parse(from) + i * 1000)) },
          { name: "prid", type: "STRING", data: Array.from({ length: 10 }, () => null) },
          { name: "rid", type: "STRING", data: Array.from({ length: 10 }, (_, i) => `rid-${i}`) },
        ],
      });
      const entry: ManifestFile = {
        ...file,
        key: "processed/request/memo-reqany-distinct.parquet",
        size: buf.byteLength,
        rows: 10,
        etag: '"memo-reqany-1"',
      };
      vi.mocked(fetchManifest).mockResolvedValue({ files: [entry], complete: true });
      source.fetchRange.mockImplementation(async (_e: ManifestFile, start: number, end: number) =>
        buf.slice(start, end));

      (await ensureCloudRange(from, to, signal, ["request"], {
        serviceId: "fixture-service",
        projection: { columns: ["timestamp", "prid", "rid"], requireAnyColumns: ["prid"] },
      })).release?.();

      source.fetchFile.mockClear();
      source.fetchRange.mockClear();
      source.readDerivedFile.mockClear();
      (await ensureCloudRange(from, to, signal, ["request"], {
        serviceId: "fixture-service",
        projection: { columns: ["timestamp", "prid", "rid"], requireAnyColumns: ["prid"] },
      })).release?.();
      expect(source.fetchFile).not.toHaveBeenCalled();
      expect(source.fetchRange).not.toHaveBeenCalled();
      expect(source.readDerivedFile).not.toHaveBeenCalled();

      const ridRead = await ensureCloudRange(from, to, signal, ["request"], {
        serviceId: "fixture-service",
        projection: { columns: ["timestamp", "prid", "rid"], requireAnyColumns: ["rid"] },
      });
      expect(await ridRead.executeSql("SELECT count(*)::INT AS n FROM requests")).toEqual([{ n: 10 }]);
      ridRead.release?.();
    });

    it("skips memoization without etag, clears on resetRangeLoaderCache, and evicts oldest entries past 2048", async () => {
      const tinyBuf = parquetWriteBuffer({
        codec: "UNCOMPRESSED",
        columnData: [
          { name: "timestamp", type: "TIMESTAMP", data: [new Date(Date.parse(from) + 1000)] },
          { name: "status", type: "INT32", data: [200] },
        ],
      });
      source.fetchRange.mockImplementation(async (_e: ManifestFile, start: number, end: number) =>
        tinyBuf.slice(start, end));

      const noEtagFile: ManifestFile = {
        ...file,
        key: "processed/request/memo-no-etag.parquet",
        size: tinyBuf.byteLength,
        rows: 1,
      };
      vi.mocked(fetchManifest).mockResolvedValue({ files: [noEtagFile], complete: true });
      (await ensureCloudRange(from, to, signal, ["request"], {
        serviceId: "fixture-service",
        projection: { columns: ["timestamp", "status"], requireAnyColumns: ["edge_score"] },
      })).release?.();
      derived.clear();
      source.fetchRange.mockClear();
      source.readDerivedFile.mockClear();
      (await ensureCloudRange(from, to, signal, ["request"], {
        serviceId: "fixture-service",
        projection: { columns: ["timestamp", "status"], requireAnyColumns: ["edge_score"] },
      })).release?.();
      expect(source.readDerivedFile).toHaveBeenCalled();
      expect(source.fetchRange).toHaveBeenCalledTimes(1);

      const resetFile: ManifestFile = { ...noEtagFile, key: "processed/request/memo-reset.parquet", etag: '"memo-reset-1"' };
      vi.mocked(fetchManifest).mockResolvedValue({ files: [resetFile], complete: true });
      (await ensureCloudRange(from, to, signal, ["request"], {
        serviceId: "fixture-service",
        projection: { columns: ["timestamp", "status"], requireAnyColumns: ["edge_score"] },
      })).release?.();
      source.fetchRange.mockClear();
      source.readDerivedFile.mockClear();
      (await ensureCloudRange(from, to, signal, ["request"], {
        serviceId: "fixture-service",
        projection: { columns: ["timestamp", "status"], requireAnyColumns: ["edge_score"] },
      })).release?.();
      expect(source.readDerivedFile).not.toHaveBeenCalled();
      expect(source.fetchRange).not.toHaveBeenCalled();

      resetRangeLoaderCache();
      derived.clear();
      source.fetchRange.mockClear();
      source.readDerivedFile.mockClear();
      (await ensureCloudRange(from, to, signal, ["request"], {
        serviceId: "fixture-service",
        projection: { columns: ["timestamp", "status"], requireAnyColumns: ["edge_score"] },
      })).release?.();
      expect(source.readDerivedFile).toHaveBeenCalled();
      expect(source.fetchRange).toHaveBeenCalledTimes(1);

      resetRangeLoaderCache();
      derived.clear();
      const makeLruFile = (i: number): ManifestFile => ({
        ...file,
        key: `processed/request/memo-lru-${i}.parquet`,
        size: tinyBuf.byteLength,
        rows: 1,
        etag: `"memo-lru-${i}"`,
      });
      const probeBatch = async (entries: ManifestFile[]) => {
        vi.mocked(fetchManifest).mockResolvedValue({ files: entries, complete: true });
        (await ensureCloudRange(from, to, signal, ["request"], {
          serviceId: "fixture-service",
          projection: { columns: ["timestamp", "status"], requireAnyColumns: ["edge_score"], maxFiles: 1024 },
        })).release?.();
      };
      await probeBatch([makeLruFile(0)]);
      await probeBatch(Array.from({ length: 1024 }, (_, i) => makeLruFile(i + 1)));
      await probeBatch(Array.from({ length: 1023 }, (_, i) => makeLruFile(i + 1025)));

      derived.clear();
      source.fetchRange.mockClear();
      source.readDerivedFile.mockClear();
      await probeBatch([makeLruFile(0)]);
      expect(source.readDerivedFile).not.toHaveBeenCalled();
      expect(source.fetchRange).not.toHaveBeenCalled();

      await probeBatch([makeLruFile(2048)]);
      derived.clear();
      source.fetchRange.mockClear();
      source.readDerivedFile.mockClear();

      await probeBatch([makeLruFile(0)]);
      expect(source.readDerivedFile).not.toHaveBeenCalled();
      expect(source.fetchRange).not.toHaveBeenCalled();

      await probeBatch([makeLruFile(2048)]);
      expect(source.readDerivedFile).not.toHaveBeenCalled();
      expect(source.fetchRange).not.toHaveBeenCalled();

      await probeBatch([makeLruFile(1)]);
      expect(source.readDerivedFile).toHaveBeenCalled();
      expect(source.fetchRange).toHaveBeenCalledTimes(1);
    });
  });

  it("admits small <= anyUpToBytes files to wholeFirst ahead of MAX_NARROW_WHOLE_FIRST_BYTES, earlyAbortOnBudget, and compact reserves within availableBudget", async () => {
    Object.assign(wholeReadLimits, DEFAULT_WHOLE_READ_LIMITS);
    const baseMs = Date.parse("2026-11-25T00:00:00Z");
    const makeCompact = (seedStart: number) => {
      let seed = seedStart;
      const randStr = (len: number) => Array.from({ length: len }, () => {
        seed = (seed * 1103515245 + 12345) % 2147483648;
        return String.fromCharCode(33 + (seed % 90));
      }).join("");
      const rgRows = 500;
      const totalRows = rgRows * 6;
      return parquetWriteBuffer({
        codec: "UNCOMPRESSED",
        rowGroupSize: rgRows,
        columnData: [
          { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: totalRows }, (_, i) => new Date(baseMs + i * 1000)) },
          { name: "status", type: "INT32", data: Array.from({ length: totalRows }, () => 200) },
          { name: "url", type: "STRING", data: Array.from({ length: totalRows }, () => randStr(460)) },
          { name: "ua", type: "STRING", data: Array.from({ length: totalRows }, () => randStr(460)) },
        ],
      });
    };
    const tinyBuf = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: 100,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: 100 }, (_, i) => new Date(baseMs + i * 1000)) },
        { name: "status", type: "INT32", data: Array.from({ length: 100 }, () => 200) },
        { name: "url", type: "STRING", data: Array.from({ length: 100 }, (_, i) => `/small/${i}/${"s".repeat(120)}`) },
      ],
    });
    const compactBuf = makeCompact(101);
    expect(tinyBuf.byteLength).toBeLessThanOrEqual(DEFAULT_WHOLE_READ_LIMITS.anyUpToBytes);
    expect(compactBuf.byteLength).toBeGreaterThan(2.5 * 1024 * 1024);

    // 1. Narrow projection with 5 compacts (> 10 MiB MAX_NARROW_WHOLE_FIRST_BYTES) + 2 tiny open-hour window files.
    const compacts: ManifestFile[] = Array.from({ length: 5 }, (_, i) => ({
      key: `processed/request/year=2026/month=11/day=25/hour=${String(i).padStart(2, "0")}/compact=mix-${i}.parquet`,
      start: new Date(baseMs + i * 3_600_000).toISOString(),
      end: new Date(baseMs + i * 3_600_000 + 3_000_000).toISOString(),
      size: compactBuf.byteLength,
      rows: 3000,
      etag: `"etag-mix-c-${i}"`,
    }));
    const openEnd = new Date(Date.now() + 600_000).toISOString();
    const tinies: ManifestFile[] = Array.from({ length: 2 }, (_, i) => ({
      key: `processed/request/year=2026/month=11/day=25/hour=23/window=tiny-${i}.parquet`,
      start: new Date(baseMs + 23 * 3_600_000 + i * 60_000).toISOString(),
      end: new Date(Date.parse(openEnd) - (1 - i) * 60_000).toISOString(),
      size: tinyBuf.byteLength,
      rows: 100,
      etag: `"etag-mix-t-${i}"`,
    }));
    const buffers = new Map<string, ArrayBuffer>([
      ...compacts.map((f) => [f.key, compactBuf] as const),
      ...tinies.map((f) => [f.key, tinyBuf] as const),
    ]);
    vi.mocked(fetchManifest).mockResolvedValue({ files: [...compacts, ...tinies], complete: true });
    const wholeKeys: string[] = [];
    const rangedKeys = new Set<string>();
    source.fetchFile.mockImplementation(async (key: string) => {
      wholeKeys.push(key);
      return { bytes: buffers.get(key)!.slice(0), cached: false };
    });
    source.fetchRange.mockImplementation(async (entry: ManifestFile, start: number, end: number) => {
      rangedKeys.add(entry.key);
      return buffers.get(entry.key)!.slice(start, end);
    });

    const narrowRead = await ensureCloudRange(
      new Date(baseMs).toISOString(),
      openEnd,
      signal,
      ["request"],
      { projection: { columns: ["timestamp", "status"] } },
    );
    expect(await narrowRead.executeSql("SELECT count(*)::INT AS n FROM requests")).toEqual([{ n: 5 * 3000 + 2 * 100 }]);
    narrowRead.release?.();
    for (const tiny of tinies) {
      expect(wholeKeys).toContain(tiny.key);
      expect(rangedKeys.has(tiny.key)).toBe(false);
    }
    expect(rangedKeys.has(compacts[0].key)).toBe(true);

    // 2. earlyAbortOnBudget (> 16 unknown files with projection.maxBytes) still admits tiny files bounded by availableBudget.
    await getDuckDBEngine().reset();
    derived.clear();
    wholeKeys.length = 0;
    rangedKeys.clear();
    const manyCompacts: ManifestFile[] = Array.from({ length: 16 }, (_, i) => ({
      key: `processed/request/year=2026/month=11/day=24/hour=${String(i).padStart(2, "0")}/compact=ea-${i}.parquet`,
      start: new Date(baseMs - 86_400_000 + i * 3_600_000).toISOString(),
      end: new Date(baseMs - 86_400_000 + i * 3_600_000 + 3_000_000).toISOString(),
      size: compactBuf.byteLength,
      rows: 3000,
      etag: `"etag-ea-c-${i}"`,
    }));
    const manyBuffers = new Map<string, ArrayBuffer>([
      ...manyCompacts.map((f) => [f.key, compactBuf] as const),
      ...tinies.map((f) => [f.key, tinyBuf] as const),
    ]);
    vi.mocked(fetchManifest).mockResolvedValue({ files: [...manyCompacts, ...tinies], complete: true });
    source.fetchFile.mockImplementation(async (key: string) => {
      wholeKeys.push(key);
      return { bytes: manyBuffers.get(key)!.slice(0), cached: false };
    });
    source.fetchRange.mockImplementation(async (entry: ManifestFile, start: number, end: number) => {
      rangedKeys.add(entry.key);
      return manyBuffers.get(entry.key)!.slice(start, end);
    });
    const budget = Math.floor(tinyBuf.byteLength * 1.5);
    await expect(
      ensureCloudRange(
        new Date(baseMs - 86_400_000).toISOString(),
        openEnd,
        signal,
        ["request"],
        { projection: { columns: ["timestamp", "url", "ua"], maxBytes: budget } },
      ),
    ).rejects.toBeInstanceOf(CloudBudgetError);
    // Only the newest tiny file fits within availableBudget; the second tiny and all compacts stay out of wholeFirst.
    expect(wholeKeys).toEqual([tinies[1].key]);
    expect(rangedKeys.has(tinies[1].key)).toBe(false);
    expect(manyCompacts.every((c) => !wholeKeys.includes(c.key))).toBe(true);
  });

  it("tail-stitches [0, tail.start) on whole fallback in range-loader, persists derived whole, and falls back safely on error or tail.start <= 0", async () => {
    Object.assign(wholeReadLimits, { anyUpToBytes: 0, closedHourUpToBytes: 0 });
    const rows = 800;
    const makeParquet = (tag: string) => parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: 400,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: rows }, (_, i) => new Date(Date.parse(from) + i)) },
        { name: "url", type: "STRING", data: Array.from({ length: rows }, (_, i) => `/${tag}/${i}/${"x".repeat(80)}`) },
        { name: "ua", type: "STRING", data: Array.from({ length: rows }, (_, i) => `Agent-${tag}-${i}-${"y".repeat(80)}`) },
        { name: "status", type: "INT32", data: Array.from({ length: rows }, () => 200) },
      ],
    });
    const bytes = makeParquet("stitch");
    const tailStart = (await readWholeParquetFooter(bytes)).tail!.start;
    expect(tailStart).toBeGreaterThan(0);

    const entry: ManifestFile = {
      ...file,
      key: "processed/request/year=2026/month=11/day=01/compact=rl-stitch.parquet",
      size: bytes.byteLength,
      rows,
      etag: '"rl-stitch-1"',
    };
    const rangeCalls: Array<{ start: number; end: number }> = [];
    source.fetchRange.mockImplementation(async (_f: ManifestFile, start: number, end: number) => {
      rangeCalls.push({ start, end });
      return bytes.slice(start, end);
    });
    source.fetchFile.mockImplementation(async () => ({ bytes: bytes.slice(0), cached: false }));
    vi.mocked(fetchManifest).mockResolvedValue({ files: [entry], complete: true });

    const pass1 = await ensureCloudRange(from, to, signal, ["request"], {
      serviceId: "fixture-service",
      projection: { columns: ["timestamp", "url", "ua"] },
    });
    expect(await pass1.executeSql("SELECT count(*)::INT AS n FROM requests")).toEqual([{ n: rows }]);
    pass1.release?.();
    expect(source.fetchFile).not.toHaveBeenCalled();
    expect(rangeCalls).toEqual([
      { start: tailStart, end: bytes.byteLength },
      { start: 0, end: tailStart },
    ]);
    const derivedKey = derivedWholeIdentity("fixture-session:fixture-service", entry, "request");
    const storedWhole = derived.get(JSON.stringify([entry.key, derivedKey]));
    expect(storedWhole?.meta).toBe("whole");
    expect(new Uint8Array(storedWhole!.bytes)).toEqual(new Uint8Array(bytes));

    // Reload hits derived whole with zero range or whole fetches.
    await getDuckDBEngine().reset();
    resetRangeLoaderCache();
    rangeCalls.length = 0;
    source.fetchFile.mockClear();
    const pass2 = await ensureCloudRange(from, to, signal, ["request"], {
      serviceId: "fixture-service",
      projection: { columns: ["timestamp", "status"] },
    });
    expect(await pass2.executeSql("SELECT count(*)::INT AS n FROM requests")).toEqual([{ n: rows }]);
    pass2.release?.();
    expect(rangeCalls).toEqual([]);
    expect(source.fetchFile).not.toHaveBeenCalled();

    // Non-206 failure on [0, tail.start) falls back to fetchFile with wholeKey + expectedEtag.
    await getDuckDBEngine().reset();
    resetRangeLoaderCache();
    derived.clear();
    source.fetchFile.mockClear();
    source.fetchRange.mockImplementation(async (_f: ManifestFile, start: number, end: number) => {
      if (start === 0) throw new Error("Range read failed (200): the exact 206 Content-Range is required");
      return bytes.slice(start, end);
    });
    const fallbackRead = await ensureCloudRange(from, to, signal, ["request"], {
      serviceId: "fixture-service",
      projection: { columns: ["timestamp", "url", "ua"] },
    });
    expect(await fallbackRead.executeSql("SELECT count(*)::INT AS n FROM requests")).toEqual([{ n: rows }]);
    fallbackRead.release?.();
    expect(source.fetchFile).toHaveBeenCalledTimes(1);
    expect(source.fetchFile).toHaveBeenCalledWith(entry.key, expect.any(AbortSignal), {
      identity: wholeFileIdentity("fixture-session:fixture-service", entry, "request"),
      expectedEtag: entry.etag,
    });
    expect(derived.has(JSON.stringify([entry.key, derivedKey]))).toBe(false);

    // Cached tail with tail.start <= 0 falls back to fetchFile instead of stitching.
    await getDuckDBEngine().reset();
    resetRangeLoaderCache();
    derived.clear();
    rangeCalls.length = 0;
    source.fetchFile.mockClear();
    source.fetchRange.mockImplementation(async (_f: ManifestFile, start: number, end: number) => {
      rangeCalls.push({ start, end });
      return bytes.slice(start, end);
    });
    derived.set(
      JSON.stringify([entry.key, parquetFooterIdentity("fixture-session:fixture-service", entry)]),
      { bytes: bytes.slice(0), meta: "0" },
    );
    const zeroTailRead = await ensureCloudRange(from, to, signal, ["request"], {
      serviceId: "fixture-service",
      projection: { columns: ["timestamp", "url", "ua"] },
    });
    expect(await zeroTailRead.executeSql("SELECT count(*)::INT AS n FROM requests")).toEqual([{ n: rows }]);
    zeroTailRead.release?.();
    expect(rangeCalls).toEqual([]);
    expect(source.fetchFile).toHaveBeenCalledTimes(1);
    expect(source.fetchFile).toHaveBeenCalledWith(entry.key, expect.any(AbortSignal), {
      identity: wholeFileIdentity("fixture-session:fixture-service", entry, "request"),
      expectedEtag: entry.etag,
    });
    expect(derived.has(JSON.stringify([entry.key, derivedKey]))).toBe(false);
  });

  it("does not persist a redundant projection entry when ensureCloudRange reads whole or derivedWhole", async () => {
    const rows = 800;
    const makeParquet = (tag: string) => parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: 400,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: rows }, (_, i) => new Date(Date.parse(from) + i * 1000)) },
        { name: "status", type: "INT32", data: Array.from({ length: rows }, () => 200) },
        { name: "url", type: "STRING", data: Array.from({ length: rows }, (_, i) => `/${tag}/${i}/${"u".repeat(500)}`) },
        { name: "ua", type: "STRING", data: Array.from({ length: rows }, (_, i) => `ua-${tag}-${i}-${"a".repeat(500)}`) },
      ],
    });
    const bytes = makeParquet("nodup");
    const entry: ManifestFile = {
      ...file,
      key: "processed/request/year=2026/month=11/day=01/compact=rl-nodup.parquet",
      size: bytes.byteLength,
      rows,
      etag: '"rl-nodup-1"',
    };
    const projectionWrites = () =>
      source.writeDerivedFile.mock.calls.filter(
        ([key, id]) => key === entry.key && String(id).includes("\"projection\""),
      );
    source.fetchRange.mockImplementation(async (_f: ManifestFile, start: number, end: number) => bytes.slice(start, end));
    source.fetchFile.mockImplementation(async () => ({ bytes: bytes.slice(0), cached: false }));
    vi.mocked(fetchManifest).mockResolvedValue({ files: [entry], complete: true });

    // 1. Tail-stitch path writes derivedWhole but no projection copy.
    source.writeDerivedFile.mockClear();
    const pass1 = await ensureCloudRange(from, to, signal, ["request"], {
      serviceId: "fixture-service",
      projection: { columns: ["timestamp", "url", "ua"] },
    });
    pass1.release?.();
    const derivedKey = derivedWholeIdentity("fixture-session:fixture-service", entry, "request");
    expect(derived.has(JSON.stringify([entry.key, derivedKey]))).toBe(true);
    expect(projectionWrites()).toEqual([]);

    // 2. Reload from cached derivedWhole writes no projection copy.
    await getDuckDBEngine().reset();
    resetRangeLoaderCache();
    source.writeDerivedFile.mockClear();
    const pass2 = await ensureCloudRange(from, to, signal, ["request"], {
      serviceId: "fixture-service",
      projection: { columns: ["timestamp", "status"] },
    });
    pass2.release?.();
    expect(projectionWrites()).toEqual([]);

    // 3. Whole-first read via fetchFile writes no projection copy.
    await getDuckDBEngine().reset();
    resetRangeLoaderCache();
    derived.clear();
    source.writeDerivedFile.mockClear();
    Object.assign(wholeReadLimits, { anyUpToBytes: bytes.byteLength + 1, closedHourUpToBytes: bytes.byteLength + 1 });
    try {
      const pass3 = await ensureCloudRange(from, to, signal, ["request"], {
        serviceId: "fixture-service",
        projection: { columns: ["timestamp", "status"] },
      });
      pass3.release?.();
      expect(source.fetchFile).toHaveBeenCalledTimes(1);
      expect(projectionWrites()).toEqual([]);
    } finally {
      Object.assign(wholeReadLimits, DEFAULT_WHOLE_READ_LIMITS);
    }
  });

  it("caps initial footer probe batch to 4 and extrapolates early abort on 15-file scans over 4x maxBytes", async () => {
    const sampleRows = 1200;
    const sample = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: 400,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: sampleRows }, (_, i) => new Date(Date.parse(from) + i * 1000)) },
        { name: "url", type: "STRING", data: Array.from({ length: sampleRows }, (_, i) => `/p/${i}-${"u".repeat(800)}`) },
        { name: "ua", type: "STRING", data: Array.from({ length: sampleRows }, (_, i) => `ua-${i}-${"a".repeat(800)}`) },
        { name: "filler", type: "STRING", data: Array.from({ length: sampleRows }, (_, i) => `f-${i}-${"x".repeat(2000)}`) },
        { name: "status", type: "INT32", data: Array.from({ length: sampleRows }, () => 200) },
      ],
    });
    const fakeSize = 8 * 1024 * 1024;
    const sampleFooter = await readWholeParquetFooter(sample);
    const samplePlan = planParquetProjection(sampleFooter, new Set(["timestamp", "url", "ua", "status"]));
    const maxBytes = samplePlan.projectedBytes * 8;
    expect(15 * fakeSize).toBeGreaterThan(4 * maxBytes);
    expect(4 * samplePlan.projectedBytes).toBeLessThanOrEqual(maxBytes);

    const files: ManifestFile[] = Array.from({ length: 15 }, (_, i) => ({
      ...file,
      key: `processed/request/open-15-${i}.parquet`,
      start: new Date(Date.parse(from) + i * 60_000).toISOString(),
      end: new Date(Date.parse(to) + 600_000 + i * 60_000).toISOString(),
      size: fakeSize,
      rows: sampleRows,
      etag: `"open-15-${i}"`,
    }));
    vi.mocked(fetchManifest).mockResolvedValueOnce({ files, complete: true });

    let footerProbes = 0;
    source.fetchRange.mockImplementation(async (_entry: ManifestFile, start: number, end: number) => {
      footerProbes++;
      const baseOffset = fakeSize - sample.byteLength;
      const sliceStart = Math.max(0, start - baseOffset);
      const sliceEnd = Math.min(sample.byteLength, end - baseOffset);
      const out = new Uint8Array(end - start);
      const destOffset = Math.max(0, baseOffset - start);
      out.set(new Uint8Array(sample.slice(sliceStart, sliceEnd)), destOffset);
      return out.buffer;
    });

    const err = await ensureCloudRange(from, to, signal, ["request"], {
      serviceId: "fixture-service",
      projection: { columns: ["timestamp", "url", "ua", "status"], maxBytes },
    }).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(CloudBudgetError);
    expect((err as CloudBudgetError).detail!.needed).toBeGreaterThan(maxBytes);
    expect(footerProbes).toBe(4);
  });

  it("does not extrapolate early abort when rowGroupFilters are active on > 4x over-budget scans", async () => {
    const sampleRows = 1200;
    const makeSample = (pop: string) => parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: 400,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: sampleRows }, (_, i) => new Date(Date.parse(from) + i * 1000)) },
        { name: "pop", type: "STRING", data: Array.from({ length: sampleRows }, () => pop) },
        { name: "url", type: "STRING", data: Array.from({ length: sampleRows }, (_, i) => `/p/${i}-${"u".repeat(800)}`) },
        { name: "ua", type: "STRING", data: Array.from({ length: sampleRows }, (_, i) => `ua-${i}-${"a".repeat(800)}`) },
        { name: "filler", type: "STRING", data: Array.from({ length: sampleRows }, (_, i) => `f-${i}-${"x".repeat(2000)}`) },
        { name: "status", type: "INT32", data: Array.from({ length: sampleRows }, () => 200) },
      ],
    });
    const matchBuf = makeSample("IAD");
    const missBuf = makeSample("AMS");
    const matchPlan = planParquetProjection(await readWholeParquetFooter(matchBuf), new Set(["timestamp", "pop", "url", "ua", "status"]));
    const fakeSize = 8 * 1024 * 1024;
    const maxBytes = matchPlan.projectedBytes * 6;
    expect(12 * fakeSize).toBeGreaterThan(4 * maxBytes);

    const files: ManifestFile[] = Array.from({ length: 12 }, (_, i) => ({
      ...file,
      key: `processed/request/filtered-12-${i}.parquet`,
      start: new Date(Date.parse(from) + i * 60_000).toISOString(),
      end: new Date(Date.parse(to) + 600_000 + i * 60_000).toISOString(),
      size: fakeSize,
      rows: sampleRows,
      etag: `"filtered-12-${i}"`,
    }));
    vi.mocked(fetchManifest).mockResolvedValueOnce({ files, complete: true });

    const bufFor = (entry: ManifestFile) => {
      const idx = Number(entry.key.match(/filtered-12-(\d+)\.parquet$/)![1]);
      return idx >= 8 ? matchBuf : missBuf;
    };
    source.fetchRange.mockImplementation(async (entry: ManifestFile, start: number, end: number) => {
      const buf = bufFor(entry);
      if (end < fakeSize) return buf.slice(start, end);
      const baseOffset = fakeSize - buf.byteLength;
      const sliceStart = Math.max(0, start - baseOffset);
      const sliceEnd = Math.min(buf.byteLength, end - baseOffset);
      const out = new Uint8Array(end - start);
      if (sliceEnd > sliceStart) {
        const destOffset = Math.max(0, baseOffset - start);
        out.set(new Uint8Array(buf.slice(sliceStart, sliceEnd)), destOffset);
      }
      return out.buffer;
    });
    source.fetchFile.mockImplementation(async () => {
      throw new Error("should not fetch whole file");
    });

    const read = await ensureCloudRange(from, to, signal, ["request"], {
      serviceId: "fixture-service",
      projection: {
        columns: ["timestamp", "pop", "url", "ua", "status"],
        maxBytes,
        filters: [{ field: "pop", mode: "include", values: ["IAD"] }],
      },
    });
    expect(await read.executeSql("SELECT count(*)::INT AS n FROM requests")).toEqual([{ n: sampleRows * 4 }]);
    read.release?.();
  });

  it("projects 6 control-room columns via range reads on a ~5.5 MiB compact= file when preferRanges is true and ranges stay <= MAX_PASS1_FALLBACK_RANGES", async () => {
    Object.assign(wholeReadLimits, DEFAULT_WHOLE_READ_LIMITS);
    const rgRows = 220;
    const rowGroups = 14;
    const totalRows = rgRows * rowGroups;
    const startMs = Date.parse("2026-11-25T08:00:00Z");
    const endMs = startMs + totalRows * 1000;
    let seed = 101;
    const randStr = (len: number) => Array.from({ length: len }, () => {
      seed = (seed * 1103515245 + 12345) % 2147483648;
      return String.fromCharCode(33 + (seed % 90));
    }).join("");
    const bytes = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: rgRows,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: totalRows }, (_, i) => new Date(startMs + i * 1000)) },
        { name: "ts_ms", type: "INT64", data: Array.from({ length: totalRows }, (_, i) => BigInt(startMs + i * 1000)) },
        { name: "status", type: "INT32", data: Array.from({ length: totalRows }, (_, i) => (i % 10 === 0 ? 503 : 200)) },
        { name: "url", type: "STRING", data: Array.from({ length: totalRows }, (_, i) => `/api/${i % 7}`) },
        { name: "pop", type: "STRING", data: Array.from({ length: totalRows }, () => "SJC") },
        { name: "ip", type: "STRING", data: Array.from({ length: totalRows }, () => "198.51.100.7") },
        { name: "wide_payload", type: "STRING", data: Array.from({ length: totalRows }, () => randStr(1750)) },
      ],
    });
    expect(bytes.byteLength).toBeGreaterThan(5 * 1024 * 1024);
    expect(bytes.byteLength).toBeLessThanOrEqual(DEFAULT_WHOLE_READ_LIMITS.closedHourUpToBytes);
    const cols = ["timestamp", "ts_ms", "status", "url", "pop", "ip"];
    const footer = await readWholeParquetFooter(bytes);
    const plan = planParquetProjection(footer, new Set(cols));
    expect(plan.ranges.length).toBeGreaterThan(1);
    expect(plan.ranges.length).toBeLessThanOrEqual(MAX_PASS1_FALLBACK_RANGES);
    const plannedBytes = plan.ranges.reduce((sum, r) => sum + (r.end - r.start), 0);
    expect(plannedBytes).toBeLessThan(bytes.byteLength * 0.25);

    const entry: ManifestFile = {
      key: "processed/request/year=2026/month=11/day=25/hour=08/compact=control-room-5m.parquet",
      start: new Date(startMs).toISOString(),
      end: new Date(endMs).toISOString(),
      size: bytes.byteLength,
      rows: totalRows,
      etag: '"etag-cr-5m"',
    };
    vi.mocked(fetchManifest).mockResolvedValue({ files: [entry], complete: true });

    let rangeBytes = 0;
    let footerTailCalls = 0;
    source.fetchRange.mockImplementation(async (_entry: ManifestFile, start: number, end: number) => {
      if (end === bytes.byteLength) footerTailCalls++;
      rangeBytes += end - start;
      return bytes.slice(start, end);
    });
    source.fetchFile.mockImplementation(async () => ({ bytes: bytes.slice(0), cached: false }));

    const read = await ensureCloudRange(
      new Date(startMs).toISOString(),
      new Date(endMs).toISOString(),
      signal,
      ["request"],
      {
        serviceId: "fixture-service",
        projection: {
          columns: cols,
          maxBytes: 8 * 1024 * 1024,
          maxFiles: 256,
          preferRanges: true,
        },
      },
    );
    expect(source.fetchFile).not.toHaveBeenCalled();
    expect(footerTailCalls).toBe(1);
    expect(rangeBytes).toBeGreaterThan(0);
    expect(rangeBytes).toBeLessThan(bytes.byteLength * 0.35);
    expect(rangeBytes).toBeLessThan(8 * 1024 * 1024);
    expect(await read.executeSql("SELECT count(*)::INT AS n, count(*) FILTER (WHERE status = 503)::INT AS errs FROM requests"))
      .toEqual([{ n: totalRows, errs: totalRows / 10 }]);
    read.release?.();

    // Verify footer caching: clearing DuckDB and running a narrower projection reuses the cached footer tail.
    await getDuckDBEngine().reset();
    footerTailCalls = 0;
    const secondRead = await ensureCloudRange(
      new Date(startMs).toISOString(),
      new Date(endMs).toISOString(),
      signal,
      ["request"],
      {
        serviceId: "fixture-service",
        projection: {
          columns: ["timestamp", "status"],
          maxBytes: 8 * 1024 * 1024,
          maxFiles: 256,
          preferRanges: true,
        },
      },
    );
    expect(source.fetchFile).not.toHaveBeenCalled();
    expect(footerTailCalls).toBe(0);
    expect(await secondRead.executeSql("SELECT count(*)::INT AS n FROM requests")).toEqual([{ n: totalRows }]);
    secondRead.release?.();

    // Without preferRanges, the same 5.5 MiB compact= file still downloads whole-first.
    await getDuckDBEngine().reset();
    vi.mocked(fetchManifest).mockResolvedValue({
      files: [{ ...entry, key: "processed/request/year=2026/month=11/day=25/hour=08/compact=control-room-5m-default.parquet", etag: '"etag-cr-5m-default"' }],
      complete: true,
    });
    source.fetchRange.mockClear();
    source.fetchFile.mockClear();
    const defaultRead = await ensureCloudRange(
      new Date(startMs).toISOString(),
      new Date(endMs).toISOString(),
      signal,
      ["request"],
      {
        serviceId: "fixture-service",
        projection: {
          columns: cols,
          maxBytes: 8 * 1024 * 1024,
          maxFiles: 256,
        },
      },
    );
    expect(source.fetchFile).toHaveBeenCalledTimes(1);
    expect(source.fetchRange).not.toHaveBeenCalled();
    defaultRead.release?.();
  });

  it("falls back to whole-file tail-stitch under preferRanges when a <= 6 MiB compact= file has > MAX_PASS1_FALLBACK_RANGES post-coalesce sparse ranges", async () => {
    Object.assign(wholeReadLimits, DEFAULT_WHOLE_READ_LIMITS);
    const cols = ["timestamp", "ts_ms", "status", "url", "pop", "ip"];
    const startMs = Date.parse("2026-11-25T08:00:00Z");
    const makeRand = () => {
      let seed = 101;
      return (len: number) => Array.from({ length: len }, () => {
        seed = (seed * 1103515245 + 12345) % 2147483648;
        return String.fromCharCode(33 + (seed % 90));
      }).join("");
    };

    const cases = [
      { name: "18rg-5m", rgRows: 170, rowGroups: 18, urlLen: 0, payloadLen: 1750, maxSize: DEFAULT_WHOLE_READ_LIMITS.closedHourUpToBytes },
      { name: "24rg-3m-pass1-fallback", rgRows: 60, rowGroups: 24, urlLen: 550, payloadLen: 1750, maxSize: 4 * 1024 * 1024 },
    ];

    for (const tc of cases) {
      await getDuckDBEngine().reset();
      resetRangeLoaderCache();
      const randStr = makeRand();
      const totalRows = tc.rgRows * tc.rowGroups;
      const endMs = startMs + totalRows * 1000;
      const bytes = parquetWriteBuffer({
        codec: "UNCOMPRESSED",
        rowGroupSize: tc.rgRows,
        columnData: [
          { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: totalRows }, (_, i) => new Date(startMs + i * 1000)) },
          { name: "ts_ms", type: "INT64", data: Array.from({ length: totalRows }, (_, i) => BigInt(startMs + i * 1000)) },
          { name: "status", type: "INT32", data: Array.from({ length: totalRows }, (_, i) => (i % 10 === 0 ? 503 : 200)) },
          { name: "url", type: "STRING", data: Array.from({ length: totalRows }, (_, i) => (tc.urlLen > 0 ? randStr(tc.urlLen) : `/api/${i % 7}`)) },
          { name: "pop", type: "STRING", data: Array.from({ length: totalRows }, () => "SJC") },
          { name: "ip", type: "STRING", data: Array.from({ length: totalRows }, () => "198.51.100.7") },
          { name: "wide_payload", type: "STRING", data: Array.from({ length: totalRows }, () => randStr(tc.payloadLen)) },
        ],
      });
      expect(bytes.byteLength).toBeLessThanOrEqual(tc.maxSize);
      const footer = await readWholeParquetFooter(bytes);
      const plan = planParquetProjection(footer, new Set(cols));
      const plannedBytes = plan.ranges.reduce((sum, r) => sum + (r.end - r.start), 0);
      expect(plan.ranges.length).toBeGreaterThan(MAX_PASS1_FALLBACK_RANGES);
      expect(shouldFallbackToWhole(plan, bytes.byteLength, plannedBytes)).toBe(false);

      const entry: ManifestFile = {
        key: `processed/request/year=2026/month=11/day=25/hour=08/compact=${tc.name}.parquet`,
        start: new Date(startMs).toISOString(),
        end: new Date(endMs).toISOString(),
        size: bytes.byteLength,
        rows: totalRows,
        etag: `"etag-${tc.name}"`,
      };
      vi.mocked(fetchManifest).mockResolvedValue({ files: [entry], complete: true });

      const calls: { start: number; end: number }[] = [];
      source.fetchRange.mockClear();
      source.fetchFile.mockClear();
      source.fetchRange.mockImplementation(async (_entry: ManifestFile, start: number, end: number) => {
        calls.push({ start, end });
        return bytes.slice(start, end);
      });
      source.fetchFile.mockImplementation(async () => ({ bytes: bytes.slice(0), cached: false }));

      const read = await ensureCloudRange(
        new Date(startMs).toISOString(),
        new Date(endMs).toISOString(),
        signal,
        ["request"],
        {
          serviceId: "fixture-service",
          projection: {
            columns: cols,
            maxBytes: 8 * 1024 * 1024,
            maxFiles: 256,
            preferRanges: true,
          },
        },
      );
      expect(source.fetchFile).not.toHaveBeenCalled();
      expect(calls).toHaveLength(2);
      expect(calls[0].end).toBe(bytes.byteLength);
      expect(calls[1]).toEqual({ start: 0, end: calls[0].start });
      expect(await read.executeSql("SELECT count(*)::INT AS n, count(*) FILTER (WHERE status = 503)::INT AS errs FROM requests"))
        .toEqual([{ n: totalRows, errs: totalRows / 10 }]);
      read.release?.();
    }
  });

  it("falls back post-footer to whole-file tail-stitch on <= 6 MiB closed compacts with rid/prid and 16-23 sparse ranges", async () => {
    Object.assign(wholeReadLimits, DEFAULT_WHOLE_READ_LIMITS);
    const rgRows = 400;
    const rowGroups = 19;
    const totalRows = rgRows * rowGroups;
    let seed = 89;
    const randStr = (len: number) => Array.from({ length: len }, () => {
      seed = (seed * 1103515245 + 12345) % 2147483648;
      return String.fromCharCode(33 + (seed % 90));
    }).join("");
    const bytes = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: rgRows,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: totalRows }, (_, i) => new Date(Date.parse(from) + i * 100)) },
        { name: "rid", type: "STRING", data: Array.from({ length: totalRows }, (_, i) => `r-${i % 13}`) },
        { name: "prid", type: "STRING", data: Array.from({ length: totalRows }, (_, i) => `p-${i % 11}`) },
        { name: "ua", type: "STRING", data: Array.from({ length: totalRows }, () => randStr(360)) },
        { name: "url", type: "STRING", data: Array.from({ length: totalRows }, () => `/${randStr(360)}`) },
      ],
    });
    expect(bytes.byteLength).toBeGreaterThan(wholeReadLimits.anyUpToBytes);
    expect(bytes.byteLength).toBeLessThanOrEqual(wholeReadLimits.closedHourUpToBytes);
    const cols = ["timestamp", "rid", "prid"];
    const plan = planParquetProjection(await readWholeParquetFooter(bytes), new Set(cols));
    const plannedBytes = plan.ranges.reduce((sum, r) => sum + (r.end - r.start), 0);
    expect(plan.ranges.length).toBeGreaterThan(MAX_PASS1_FALLBACK_RANGES);
    expect(plan.ranges.length).toBeLessThan(24);
    expect(shouldFallbackToWhole(plan, bytes.byteLength, plannedBytes)).toBe(false);

    const entry: ManifestFile = {
      ...file,
      key: "processed/request/year=2026/month=11/day=01/hour=00/compact=rid-prid-sparse.parquet",
      size: bytes.byteLength,
      rows: totalRows,
      etag: '"etag-rid-prid-sparse"',
    };
    vi.mocked(fetchManifest).mockResolvedValue({ files: [entry], complete: true });

    const calls: { start: number; end: number }[] = [];
    source.fetchRange.mockClear();
    source.fetchFile.mockClear();
    source.fetchRange.mockImplementation(async (_entry: ManifestFile, start: number, end: number) => {
      calls.push({ start, end });
      return bytes.slice(start, end);
    });
    source.fetchFile.mockImplementation(async () => ({ bytes: bytes.slice(0), cached: false }));

    const read = await ensureCloudRange(from, to, signal, ["request"], {
      serviceId: "fixture-service",
      projection: { columns: cols },
    });
    expect(source.fetchFile).not.toHaveBeenCalled();
    expect(calls).toHaveLength(2);
    expect(calls[0].end).toBe(bytes.byteLength);
    expect(calls[1]).toEqual({ start: 0, end: calls[0].start });
    expect(await read.executeSql("SELECT count(*)::INT AS n FROM requests")).toEqual([{ n: totalRows }]);
    read.release?.();
  });

  it("reads small closed compacts whole-first with requireAnyColumns when preferWholeUpToBytes is set while rejecting missing columns", async () => {
    Object.assign(wholeReadLimits, DEFAULT_WHOLE_READ_LIMITS);
    const rgRows = 250;
    const totalRows = rgRows * 4;
    let seed = 73;
    const randStr = (len: number) => Array.from({ length: len }, () => {
      seed = (seed * 1103515245 + 12345) % 2147483648;
      return String.fromCharCode(33 + (seed % 90));
    }).join("");
    const scoredCompact = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: rgRows,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: totalRows }, (_, i) => new Date(Date.parse(from) + i * 100)) },
        { name: "edge_score", type: "INT32", data: Array.from({ length: totalRows }, (_, i) => 50 + (i % 50)) },
        { name: "payload", type: "STRING", data: Array.from({ length: totalRows }, () => randStr(340)) },
      ],
    });
    const missingCompact = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: rgRows,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: totalRows }, (_, i) => new Date(Date.parse(from) + i * 100)) },
        { name: "payload", type: "STRING", data: Array.from({ length: totalRows }, () => randStr(340)) },
      ],
    });
    expect(scoredCompact.byteLength).toBeGreaterThan(wholeReadLimits.anyUpToBytes);
    expect(scoredCompact.byteLength).toBeLessThan(2 * 1024 * 1024);
    expect(missingCompact.byteLength).toBeGreaterThan(wholeReadLimits.anyUpToBytes);
    expect(missingCompact.byteLength).toBeLessThan(2 * 1024 * 1024);

    const files = [
      { ...file, key: "processed/request/year=2026/month=11/day=01/hour=00/compact=scoring-hit.parquet", size: scoredCompact.byteLength, etag: '"sh1"' },
      { ...file, key: "processed/request/year=2026/month=11/day=01/hour=00/compact=scoring-miss.parquet", size: missingCompact.byteLength, etag: '"sm1"' },
    ];
    const buffers = new Map([
      [files[0].key, scoredCompact],
      [files[1].key, missingCompact],
    ]);
    vi.mocked(fetchManifest).mockResolvedValue({ complete: true, files });
    const wholeCalls: string[] = [];
    source.fetchRange.mockClear();
    source.fetchFile.mockImplementation(async (key: string) => {
      wholeCalls.push(key);
      return { bytes: buffers.get(key)!.slice(0), cached: false };
    });

    const read1 = await ensureCloudRange(from, to, signal, ["request"], {
      serviceId: "fixture-service",
      projection: {
        columns: ["timestamp", "edge_score"],
        requireAnyColumns: ["edge_score"],
        preferWholeUpToBytes: 2 * 1024 * 1024,
      },
    });
    expect(source.fetchRange).not.toHaveBeenCalled();
    expect(wholeCalls.sort()).toEqual([files[0].key, files[1].key]);
    expect(await read1.executeSql("SELECT count(*)::INT AS count FROM requests")).toEqual([{ count: totalRows }]);
    read1.release?.();

    // Second pass skips the memoized missing-column compact without re-fetching it.
    wholeCalls.length = 0;
    const read2 = await ensureCloudRange(from, to, signal, ["request"], {
      serviceId: "fixture-service",
      projection: {
        columns: ["timestamp", "edge_score"],
        requireAnyColumns: ["edge_score"],
        preferWholeUpToBytes: 2 * 1024 * 1024,
      },
    });
    expect(source.fetchRange).not.toHaveBeenCalled();
    expect(wholeCalls).not.toContain(files[1].key);
    expect(await read2.executeSql("SELECT count(*)::INT AS count FROM requests")).toEqual([{ count: totalRows }]);
    read2.release?.();
  });
});

describe("packFileChunks", () => {
  const parentFrom = "2026-12-26T00:00:00.000Z";
  const parentTo = "2026-12-27T00:00:00.000Z";
  const mkFile = (key: string, start: string, end: string, size = 100): ManifestFile => ({
    key,
    start,
    end,
    size,
    rows: 10,
  });

  it("clamps straddling chunk bounds to [fallbackFrom, fallbackTo] while leaving interior chunks untouched", () => {
    const files: ManifestFile[] = [
      mkFile("f-left", "2026-12-25T23:30:00.000Z", "2026-12-26T00:30:00.000Z"),
      mkFile("f-mid", "2026-12-26T02:00:00.000Z", "2026-12-26T03:00:00.000Z"),
      mkFile("f-right", "2026-12-26T23:30:00.000Z", "2026-12-27T00:30:00.000Z"),
    ];
    const chunks = packFileChunks(files, (f) => f.size, 1, 1000, parentFrom, parentTo);
    expect(chunks).toHaveLength(3);
    expect(chunks![0].from).toBe(parentFrom);
    expect(chunks![0].to).toBe("2026-12-26T00:30:00.000Z");
    expect(chunks![1].from).toBe("2026-12-26T02:00:00.000Z");
    expect(chunks![1].to).toBe("2026-12-26T03:00:00.000Z");
    expect(chunks![2].from).toBe("2026-12-26T23:30:00.000Z");
    expect(chunks![2].to).toBe(parentTo);
  });

  it("clamps a chunk straddling both edges and handles degenerate/invalid bounds safely", () => {
    const both = packFileChunks(
      [
        mkFile("f-span", "2026-12-25T22:00:00.000Z", "2026-12-27T02:00:00.000Z"),
        mkFile("f-before", "2026-12-25T20:00:00.000Z", "2026-12-25T21:00:00.000Z"),
        mkFile("f-after", "2026-12-27T01:00:00.000Z", "2026-12-27T02:00:00.000Z"),
        mkFile("f-nan", "not-a-date", "also-bad"),
      ],
      (f) => f.size,
      1,
      1000,
      parentFrom,
      parentTo,
    );
    expect(both).toHaveLength(4);
    for (const chunk of both!) {
      expect(chunk.from).toBe(parentFrom);
      expect(chunk.to).toBe(parentTo);
    }

    const invertedParent = packFileChunks(
      [
        mkFile("f1", "2026-12-26T01:00:00.000Z", "2026-12-26T02:00:00.000Z"),
        mkFile("f2", "not-a-date", "2026-12-26T03:00:00.000Z"),
      ],
      (f) => f.size,
      1,
      1000,
      parentTo,
      parentFrom,
    );
    expect(invertedParent).toHaveLength(2);
    expect(invertedParent![0].from).toBe(parentTo);
    expect(invertedParent![0].to).toBe(parentFrom);
    expect(invertedParent![1].from).toBe("2026-12-26T01:00:00.000Z");
    expect(invertedParent![1].to).toBe("2026-12-26T02:00:00.000Z");
  });
});

describe("cross-reload unified derived projection and persistent byte-range cache", () => {
  const makeWideCompact = (statusValue = 200) => {
    const rowGroupSize = 1000;
    const rowGroups = 2;
    const totalRows = rowGroupSize * rowGroups;
    let seed = 99;
    const noise = (length: number) => Array.from({ length }, () => {
      seed = (seed * 1103515245 + 12345) % 2147483648;
      return String.fromCharCode(33 + (seed % 90));
    }).join("");
    const startMs = Date.parse(from);
    const bytes = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: totalRows }, (_, i) => new Date(startMs + i * 1000)) },
        { name: "status", type: "INT32", data: Array.from({ length: totalRows }, () => statusValue) },
        { name: "ua", type: "STRING", data: Array.from({ length: totalRows }, () => noise(900)) },
        { name: "filler_1", type: "STRING", data: Array.from({ length: totalRows }, () => noise(900)) },
        { name: "filler_2", type: "STRING", data: Array.from({ length: totalRows }, () => noise(900)) },
        { name: "filler_3", type: "STRING", data: Array.from({ length: totalRows }, () => noise(900)) },
        { name: "url", type: "STRING", data: Array.from({ length: totalRows }, () => noise(900)) },
      ],
    });
    return { bytes, totalRows, startMs, endMs: startMs + totalRows * 1000 };
  };

  it.each([undefined, "svc-a"] as const)(
    "reuses dashboard-projection-v2 written by projectedReader in ensureCloudRange (serviceId=%s) with zero footer or data fetches",
    async (serviceId) => {
      const { bytes, totalRows, startMs, endMs } = makeWideCompact();
      const entry: ManifestFile = {
        ...file,
        key: `processed/request/year=2026/month=11/day=01/compact=unified-${serviceId ?? "none"}.parquet`,
        start: new Date(startMs).toISOString(),
        end: new Date(endMs).toISOString(),
        size: bytes.byteLength,
        rows: totalRows,
        etag: `"unified-${serviceId ?? "none"}"`,
      };
      let rangeCalls = 0;
      source.fetchRange.mockImplementation(async (_f: ManifestFile, start: number, end: number) => {
        rangeCalls += 1;
        return bytes.slice(start, end);
      });
      source.fetchFile.mockImplementation(async () => ({ bytes: bytes.slice(0), cached: false }));
      vi.mocked(fetchManifest).mockResolvedValue({ files: [entry], complete: true });

      const cleanSource = cloudFileSource(serviceId);
      const cleanCols = ["timestamp", "status", "ua"];
      await (await projectedReader(cleanSource, cleanCols)(entry)).read();
      expect(rangeCalls).toBeGreaterThan(0);

      const expectedScope = serviceId ? `fixture-session:${serviceId}` : "fixture-session";
      expect(derived.has(JSON.stringify([entry.key, derivedProjectionIdentity(expectedScope, entry, cleanCols)]))).toBe(true);

      // Simulate full page.goto() reload wiping all in-memory caches and DuckDB state.
      resetRangeLoaderCache();
      await getDuckDBEngine().reset();
      rangeCalls = 0;
      source.fetchFile.mockClear();

      const filtered = await ensureCloudRange(from, to, signal, ["request"], {
        ...(serviceId ? { serviceId } : {}),
        projection: {
          columns: ["ua", "timestamp", "status"],
          filters: [{ field: "status", mode: "include", values: ["200"] }],
        },
      });
      expect(await filtered.executeSql("SELECT count(*)::INT AS n FROM requests")).toEqual([{ n: totalRows }]);
      filtered.release?.();
      expect(rangeCalls).toBe(0);
      expect(source.fetchFile).not.toHaveBeenCalled();
    },
  );

  it("shares persistent byte ranges between clean projectedReader and filtered ensureCloudRange across reload for different column sets", async () => {
    const { bytes, totalRows, startMs, endMs } = makeWideCompact();
    const entry: ManifestFile = {
      ...file,
      key: "processed/request/year=2026/month=11/day=01/compact=clean-to-filtered-range.parquet",
      start: new Date(startMs).toISOString(),
      end: new Date(endMs).toISOString(),
      size: bytes.byteLength,
      rows: totalRows,
      etag: '"c2f-range-1"',
    };
    const firstDataRanges: Array<{ start: number; end: number }> = [];
    source.fetchRange.mockImplementation(async (_f: ManifestFile, start: number, end: number) => {
      if (end < bytes.byteLength) firstDataRanges.push({ start, end });
      return bytes.slice(start, end);
    });
    source.fetchFile.mockImplementation(async () => ({ bytes: bytes.slice(0), cached: false }));
    vi.mocked(fetchManifest).mockResolvedValue({ files: [entry], complete: true });

    await (await projectedReader(cloudFileSource("svc-r"), ["timestamp", "status", "ua"])(entry)).read();
    const persistedRanges = firstDataRanges.filter((r) => r.end - r.start >= MIN_PERSISTENT_RANGE_BYTES);
    expect(persistedRanges.length).toBeGreaterThan(0);
    for (const r of persistedRanges) {
      expect(derived.has(JSON.stringify([entry.key, persistentRangeIdentity("fixture-session:svc-r", entry, r.start, r.end)]))).toBe(true);
    }

    // Full reload wipes rangeLru, footerLru, and DuckDB.
    resetRangeLoaderCache();
    await getDuckDBEngine().reset();
    const secondDataRanges: Array<{ start: number; end: number }> = [];
    source.fetchRange.mockImplementation(async (_f: ManifestFile, start: number, end: number) => {
      if (end < bytes.byteLength) secondDataRanges.push({ start, end });
      return bytes.slice(start, end);
    });

    const filtered = await ensureCloudRange(from, to, signal, ["request"], {
      serviceId: "svc-r",
      projection: {
        columns: ["timestamp", "status", "ua", "url"],
        filters: [{ field: "status", mode: "include", values: ["200"] }],
      },
    });
    expect(await filtered.executeSql("SELECT count(*)::INT AS n, count(url)::INT AS u FROM requests"))
      .toEqual([{ n: totalRows, u: totalRows }]);
    filtered.release?.();

    const firstSet = new Set(persistedRanges.map((r) => `${r.start}-${r.end}`));
    expect(secondDataRanges.filter((r) => firstSet.has(`${r.start}-${r.end}`))).toEqual([]);
    expect(secondDataRanges.length).toBeGreaterThan(0);
  });

  it("isolates range-loader persistent ranges by etag/scope and skips persisting ranges on tail-stitch derivedWhole", async () => {
    const { bytes, totalRows, startMs, endMs } = makeWideCompact(200);
    const { bytes: bytesV2 } = makeWideCompact(503);
    const entry: ManifestFile = {
      ...file,
      key: "processed/request/year=2026/month=11/day=01/compact=rl-range-iso.parquet",
      start: new Date(startMs).toISOString(),
      end: new Date(endMs).toISOString(),
      size: bytes.byteLength,
      rows: totalRows,
      etag: '"rl-iso-1"',
    };
    const hasRangeFor = (key: string) =>
      [...derived.keys()].some((k) => k.startsWith(JSON.stringify([key]).slice(0, -1)) && k.includes("parquet-range-v1"));
    source.fetchRange.mockImplementation(async (_f: ManifestFile, start: number, end: number) => bytes.slice(start, end));
    source.fetchFile.mockImplementation(async () => ({ bytes: bytes.slice(0), cached: false }));
    vi.mocked(fetchManifest).mockResolvedValue({ files: [entry], complete: true });

    const r1 = await ensureCloudRange(from, to, signal, ["request"], {
      serviceId: "svc-a",
      projection: { columns: ["timestamp", "status", "ua"] },
    });
    r1.release?.();
    expect(hasRangeFor(entry.key)).toBe(true);

    // Changing etag must miss cached ranges and serve status=503.
    resetRangeLoaderCache();
    await getDuckDBEngine().reset();
    const entryV2 = { ...entry, size: bytesV2.byteLength, etag: '"rl-iso-2"' };
    source.fetchRange.mockImplementation(async (_f: ManifestFile, start: number, end: number) => bytesV2.slice(start, end));
    vi.mocked(fetchManifest).mockResolvedValue({ files: [entryV2], complete: true });
    const r2 = await ensureCloudRange(from, to, signal, ["request"], {
      serviceId: "svc-a",
      projection: { columns: ["timestamp", "status", "ua", "url"] },
    });
    expect(await r2.executeSql("SELECT DISTINCT status FROM requests")).toEqual([{ status: 503 }]);
    r2.release?.();

    // Changing serviceId must NOT reuse svc-a ranges.
    resetRangeLoaderCache();
    await getDuckDBEngine().reset();
    const svcBRanges: Array<{ start: number; end: number }> = [];
    source.fetchRange.mockImplementation(async (_f: ManifestFile, start: number, end: number) => {
      if (end < bytesV2.byteLength) svcBRanges.push({ start, end });
      return bytesV2.slice(start, end);
    });
    const rB = await ensureCloudRange(from, to, signal, ["request"], {
      serviceId: "svc-b",
      projection: { columns: ["timestamp", "status", "ua", "url"] },
    });
    expect(await rB.executeSql("SELECT DISTINCT status FROM requests")).toEqual([{ status: 503 }]);
    rB.release?.();
    expect(svcBRanges.length).toBeGreaterThan(0);

    // Tail-stitch (derivedWhole) must NOT double-store parquet-range-v1 entries.
    resetRangeLoaderCache();
    await getDuckDBEngine().reset();
    derived.clear();
    const stitchEntry: ManifestFile = {
      ...entry,
      key: "processed/request/year=2026/month=11/day=01/compact=rl-stitch-no-range.parquet",
      etag: '"rl-stitch-1"',
    };
    source.fetchRange.mockImplementation(async (_f: ManifestFile, start: number, end: number) => bytes.slice(start, end));
    vi.mocked(fetchManifest).mockResolvedValue({ files: [stitchEntry], complete: true });
    const stitched = await ensureCloudRange(from, to, signal, ["request"], {
      serviceId: "svc-a",
      projection: { columns: ["timestamp", "status", "ua", "filler_1", "filler_2", "filler_3", "url"] },
    });
    stitched.release?.();
    expect(derived.has(JSON.stringify([stitchEntry.key, derivedWholeIdentity("fixture-session:svc-a", stitchEntry, "request")]))).toBe(true);
    expect(hasRangeFor(stitchEntry.key)).toBe(false);
  });

  it("skips whole-first fetches for low-overlap partial hour compacts and partial day compacts", async () => {
    Object.assign(wholeReadLimits, DEFAULT_WHOLE_READ_LIMITS);
    const startMs = Date.parse("2026-11-25T04:00:00Z");
    const endMs = startMs + 3_600_000;
    const bytes = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: 500,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: 2000 }, (_, i) => new Date(startMs + i * 1800)) },
        { name: "status", type: "INT32", data: Array.from({ length: 2000 }, () => 200) },
        { name: "url", type: "STRING", data: Array.from({ length: 2000 }, (_, i) => `/p/${i}/${"u".repeat(180)}`) },
      ],
    });
    expect(bytes.byteLength).toBeGreaterThan(wholeReadLimits.anyUpToBytes);
    expect(bytes.byteLength).toBeLessThan(wholeReadLimits.closedHourUpToBytes);
    const entry: ManifestFile = {
      key: "processed/request/year=2026/month=11/day=25/hour=04/compact=rl-partial-hour.parquet",
      start: new Date(startMs).toISOString(),
      end: new Date(endMs).toISOString(),
      size: bytes.byteLength,
      rows: 2000,
      etag: '"etag-rl-partial-hour"',
    };
    vi.mocked(fetchManifest).mockResolvedValue({ files: [entry], complete: true });
    source.fetchFile.mockImplementation(async () => ({ bytes: bytes.slice(0), cached: false }));
    source.fetchRange.mockImplementation(async (_f: ManifestFile, start: number, end: number) => bytes.slice(start, end));

    const read = await ensureCloudRange(
      new Date(endMs - 120_000).toISOString(),
      new Date(endMs).toISOString(),
      signal,
      ["request"],
      { projection: { columns: ["timestamp", "status"] } },
    );
    read.release?.();
    expect(source.fetchFile).not.toHaveBeenCalled();
    expect(source.fetchRange).toHaveBeenCalled();
  });

  it("reuses a covering raw manifest seeded during insights rollup for prepareInsightsScan follow-up and still fetches when uncovered", async () => {
    const actualManifest = await vi.importActual<typeof import("./dashboard/manifest")>("./dashboard/manifest");
    const { captureCatalogCacheState, seedRawManifestRecent } = await import("./dashboard/catalog-manifest");
    const { prepareInsightsScan } = await import("./insights-adapter");
    vi.mocked(fetchManifest).mockImplementation(actualManifest.fetchManifest);
    const serviceId = "insights-reuse-svc";
    const endIso = "2026-11-06T00:00:00.000Z";
    const start28hIso = "2026-11-04T20:00:00.000Z";
    const start40hIso = "2026-11-04T08:00:00.000Z";
    const startMs = Date.parse(start28hIso);
    const rawBytes = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(startMs + 60_000)] },
        { name: "status", type: "INT32", data: [200] },
        { name: "url", type: "STRING", data: ["/ok"] },
        { name: "ip", type: "STRING", data: ["1.1.1.1"] },
        { name: "oretries", type: "INT32", data: [0] },
      ],
    });
    const entry: ManifestFile = {
      key: "processed/request/year=2026/month=11/day=04/compact=reuse.parquet",
      start: start28hIso,
      end: endIso,
      size: rawBytes.byteLength,
      rows: 1,
      etag: '"etag-reuse-1"',
    };
    const fetchCalls: string[] = [];
    source.fetchJson.mockReset().mockImplementation(async (url: string) => {
      fetchCalls.push(url);
      return { files: [entry], next_cursor: null, complete: true, catalog_generation: 50 };
    });
    source.fetchFile.mockImplementation(async () => ({ bytes: rawBytes.slice(0), cached: false }));
    source.fetchRange.mockImplementation(async (_f: ManifestFile, s: number, e: number) => rawBytes.slice(s, e));
    const scopedFetch = scopedFetchJson(serviceId);
    const manifestState = captureCatalogCacheState(scopedFetch);
    // Simulate the worker delivering the covering raw manifest fetched by fetchUncoveredRawFiles.
    seedRawManifestRecent(
      scopedFetch,
      start28hIso,
      endIso,
      { files: [entry], complete: true, catalogGeneration: 50 },
      manifestState,
    );
    const deps = {
      assertAdapterEpoch: () => {},
      decodeUriStrict: (raw: string) => decodeURIComponent(raw),
      isAdapterAbortError: () => false,
      isInvalidUriEncodingError: () => false,
      loadServiceRollupFlags: async () => ({}),
      rollupAnswer: async () => null,
      withLoading: async <T,>(_stage: unknown, work: () => Promise<T>) => work(),
      prepareCloudScan: async (req: Request) => {
        const body = await req.clone().json() as { start_time?: string; end_time: string; window_size_hrs: number; baseline_hours: number };
        const fromIso = body.start_time ?? new Date(Date.parse(body.end_time) - (body.window_size_hrs + body.baseline_hours) * 3_600_000).toISOString();
        await ensureCloudRange(fromIso, body.end_time, req.signal, ["request"], {
          serviceId,
          projection: { columns: ["timestamp", "status", "url"], maxFiles: 256, stopListingAtMaxFiles: true },
        });
        return req;
      },
    };

    const coveredReq = new Request("http://localhost/api/insights", {
      method: "POST",
      headers: { "content-type": "application/json", "x-service-id": serviceId, "x-fla-insights-followup": "1" },
      body: JSON.stringify({
        window_size_hrs: 4,
        baseline_hours: 24,
        end_time: endIso,
        filters: {},
        detectors: ["origin_retries"],
      }),
    });
    await prepareInsightsScan(coveredReq, 0, deps, undefined, null);
    expect(fetchCalls).toHaveLength(0);

    // Extending beyond the seeded 28h window triggers a fresh raw listing.
    const widerReq = new Request("http://localhost/api/insights", {
      method: "POST",
      headers: { "content-type": "application/json", "x-service-id": serviceId, "x-fla-insights-followup": "1" },
      body: JSON.stringify({
        start_time: start40hIso,
        window_size_hrs: 4,
        baseline_hours: 36,
        end_time: endIso,
        filters: {},
        detectors: ["origin_retries"],
      }),
    });
    await prepareInsightsScan(widerReq, 0, deps, undefined, null);
    expect(fetchCalls).toHaveLength(1);
    const params = new URL(fetchCalls[0], "http://localhost").searchParams;
    expect(params.get("from")).toBe(start40hIso);
    expect(params.get("to")).toBe(endIso);
  });

  it("shares in-flight coalescing and memory range LRU across projectedReader and ensureCloudRange with isolated AbortSignals", async () => {
    const { bytes, totalRows, startMs, endMs } = makeWideCompact(200);
    const { bytes: bytesV2 } = makeWideCompact(503);
    const entry: ManifestFile = {
      ...file,
      key: "processed/request/year=2026/month=11/day=01/compact=cross-module-range.parquet",
      start: new Date(startMs).toISOString(),
      end: new Date(endMs).toISOString(),
      size: bytes.byteLength,
      rows: totalRows,
      etag: '"cm-range-v1"',
    };
    // Keep derived empty so only the unified in-memory range LRU and in-flight map can deduplicate reads.
    source.readDerivedFile.mockResolvedValue(null);
    source.writeDerivedFile.mockResolvedValue(undefined);
    source.fetchFile.mockImplementation(async () => ({ bytes: bytes.slice(0), cached: false }));
    vi.mocked(fetchManifest).mockResolvedValue({ files: [entry], complete: true });

    const dataRangeCalls: Array<{ start: number; end: number }> = [];
    let releaseData!: () => void;
    let dataGate = new Promise<void>((resolve) => {
      releaseData = resolve;
    });
    source.fetchRange.mockImplementation(async (_f: ManifestFile, start: number, end: number, reqSignal?: AbortSignal) => {
      if (end < bytes.byteLength) {
        dataRangeCalls.push({ start, end });
        await new Promise<void>((resolve, reject) => {
          const onAbort = () => reject(reqSignal?.reason ?? new Error("aborted"));
          if (reqSignal?.aborted) {
            onAbort();
            return;
          }
          reqSignal?.addEventListener("abort", onAbort, { once: true });
          void dataGate.then(() => {
            reqSignal?.removeEventListener("abort", onAbort);
            resolve();
          });
        });
      }
      return bytes.slice(start, end);
    });

    // 1. Creator (projectedReader) starts non-footer range fetches; ensureCloudRange joins them (exact/subset),
    //    and aborting the creator (projectedReader) does NOT abort ensureCloudRange.
    const projCtrl = new AbortController();
    const rangeCtrl = new AbortController();
    const projRead = await projectedReader(cloudFileSource("svc-cm"), ["timestamp", "status", "ua"], projCtrl.signal)(entry);
    const pProj = projRead.read();
    await vi.waitFor(() => expect(dataRangeCalls.length).toBeGreaterThan(0));
    const inflightCount = dataRangeCalls.length;
    const pRange = ensureCloudRange(from, to, rangeCtrl.signal, ["request"], {
      serviceId: "svc-cm",
      projection: { columns: ["timestamp", "status", "ua"] },
    });
    await new Promise((resolve) => setTimeout(resolve, 15));
    expect(dataRangeCalls).toHaveLength(inflightCount);

    projCtrl.abort(new Error("proj-aborted"));
    await expect(pProj).rejects.toThrow("proj-aborted");
    releaseData();
    const loaded = await pRange;
    expect(await loaded.executeSql("SELECT count(*)::INT AS n FROM requests")).toEqual([{ n: totalRows }]);
    loaded.release?.();
    expect(dataRangeCalls).toHaveLength(inflightCount);

    // 2. Subsequent read through projectedReader hits the memory LRU populated by ensureCloudRange (0 new data fetches).
    const afterRangeHits = await (await projectedReader(cloudFileSource("svc-cm"), ["timestamp", "status", "ua"])(entry)).read();
    expect(afterRangeHits.cached).toBe(true);
    expect(afterRangeHits.downloaded).toBe(0);
    expect(dataRangeCalls).toHaveLength(inflightCount);

    // 3. Concurrent ensureCloudRange calls with different column sets (distinct inflightProjections keys)
    //    sharing non-footer byte ranges coalesce in-flight with zero duplicate range requests.
    resetRangeLoaderCache();
    await getDuckDBEngine().reset();
    dataRangeCalls.length = 0;
    dataGate = new Promise<void>((resolve) => {
      releaseData = resolve;
    });
    const rlA = ensureCloudRange(from, to, signal, ["request"], {
      serviceId: "svc-cm",
      projection: { columns: ["timestamp", "status", "ua"] },
    });
    const rlB = ensureCloudRange(from, to, signal, ["request"], {
      serviceId: "svc-cm",
      projection: { columns: ["timestamp", "status", "ua", "url"] },
    });
    await vi.waitFor(() => expect(dataRangeCalls.length).toBeGreaterThan(0));
    await new Promise((resolve) => setTimeout(resolve, 15));
    const uniqueRangeKeys = new Set(dataRangeCalls.map((r) => `${r.start}-${r.end}`));
    expect(dataRangeCalls.length).toBe(uniqueRangeKeys.size);
    releaseData();
    const [resA, resB] = await Promise.all([rlA, rlB]);
    expect(await resA.executeSql("SELECT count(*)::INT AS n FROM requests")).toEqual([{ n: totalRows }]);
    expect(await resB.executeSql("SELECT count(*)::INT AS n, count(url)::INT AS u FROM requests"))
      .toEqual([{ n: totalRows, u: totalRows }]);
    resA.release?.();
    resB.release?.();
    expect(dataRangeCalls.length).toBe(uniqueRangeKeys.size);

    // 4. Changing ETag invalidates the shared memory LRU and serves fresh status=503 bytes.
    const entryV2 = { ...entry, size: bytesV2.byteLength, etag: '"cm-range-v2"' };
    source.fetchRange.mockImplementation(async (_f: ManifestFile, start: number, end: number) => {
      if (end < bytesV2.byteLength) dataRangeCalls.push({ start, end });
      return bytesV2.slice(start, end);
    });
    vi.mocked(fetchManifest).mockResolvedValue({ files: [entryV2], complete: true });
    const v2Read = await ensureCloudRange(from, to, signal, ["request"], {
      serviceId: "svc-cm",
      projection: { columns: ["timestamp", "status", "ua"] },
    });
    expect(await v2Read.executeSql("SELECT DISTINCT status FROM requests")).toEqual([{ status: 503 }]);
    v2Read.release?.();
    expect(dataRangeCalls.length).toBeGreaterThan(uniqueRangeKeys.size);
  });

  it("promotes 6-12 MiB compacts with severe disjoint range fan-out to tail-stitched whole reads while keeping >12 MiB and narrow plans ranged", async () => {
    Object.assign(wholeReadLimits, DEFAULT_WHOLE_READ_LIMITS);
    const startMs = Date.parse("2026-11-25T08:00:00Z");
    const makeNoise = (seedInit: number) => {
      let seed = seedInit;
      return (len: number) => Array.from({ length: len }, () => {
        seed = (seed * 1103515245 + 12345) % 2147483648;
        return String.fromCharCode(33 + (seed % 90));
      }).join("");
    };
    const buildCompact = (seedInit: number, rowGroups: number, rgRows: number, neededWidth: number, gapWidth: number) => {
      const randStr = makeNoise(seedInit);
      const totalRows = rowGroups * rgRows;
      const bytes = parquetWriteBuffer({
        codec: "UNCOMPRESSED",
        rowGroupSize: rgRows,
        columnData: [
          { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: totalRows }, (_, i) => new Date(startMs + i * 1000)) },
          { name: "status", type: "INT32", data: Array.from({ length: totalRows }, (_, i) => (i % 10 === 0 ? 503 : 200)) },
          { name: "needed_pad", type: "STRING", data: Array.from({ length: totalRows }, () => randStr(neededWidth)) },
          { name: "wide_gap", type: "STRING", data: Array.from({ length: totalRows }, () => randStr(gapWidth)) },
        ],
      });
      return { bytes, totalRows, endMs: startMs + totalRows * 1000 };
    };
    const cols = ["timestamp", "status", "needed_pad"];

    // 1. ~6.4 MiB with 15 disjoint ranges (~24% coverage) -> tail-stitched whole read (1 footer tail + 1 head).
    const c15 = buildCompact(11, 15, 250, 410, 1300);
    expect(c15.bytes.byteLength).toBeGreaterThan(6 * 1024 * 1024);
    expect(c15.bytes.byteLength).toBeLessThan(8 * 1024 * 1024);
    const f15 = await readWholeParquetFooter(c15.bytes);
    const p15 = planParquetProjection(f15, new Set(cols));
    const b15 = p15.ranges.reduce((sum, r) => sum + (r.end - r.start), 0);
    expect(p15.ranges.length).toBe(15);
    expect(b15 / c15.bytes.byteLength).toBeGreaterThanOrEqual(0.20);
    expect(b15 / c15.bytes.byteLength).toBeLessThan(0.30);
    expect(shouldFallbackToWhole(p15, c15.bytes.byteLength, b15)).toBe(false);

    // 2. ~6.8 MiB with 12 disjoint ranges (~26% coverage) -> tail-stitched whole read.
    const c12 = buildCompact(29, 12, 300, 500, 1400);
    expect(c12.bytes.byteLength).toBeGreaterThan(6 * 1024 * 1024);
    expect(c12.bytes.byteLength).toBeLessThan(8 * 1024 * 1024);
    const f12 = await readWholeParquetFooter(c12.bytes);
    const p12 = planParquetProjection(f12, new Set(cols));
    const b12 = p12.ranges.reduce((sum, r) => sum + (r.end - r.start), 0);
    expect(p12.ranges.length).toBe(12);
    expect(b12 / c12.bytes.byteLength).toBeGreaterThanOrEqual(0.25);
    expect(b12 / c12.bytes.byteLength).toBeLessThan(0.30);
    expect(shouldFallbackToWhole(p12, c12.bytes.byteLength, b12)).toBe(false);

    // 3. ~6.8 MiB with 4 disjoint ranges (~15% coverage) -> stays range-projected.
    const c4 = buildCompact(43, 4, 500, 500, 2900);
    expect(c4.bytes.byteLength).toBeGreaterThan(6 * 1024 * 1024);
    expect(c4.bytes.byteLength).toBeLessThan(8 * 1024 * 1024);
    const f4 = await readWholeParquetFooter(c4.bytes);
    const p4 = planParquetProjection(f4, new Set(cols));
    const b4 = p4.ranges.reduce((sum, r) => sum + (r.end - r.start), 0);
    expect(p4.ranges.length).toBe(4);
    expect(b4 / c4.bytes.byteLength).toBeLessThan(0.25);
    expect(shouldFallbackToWhole(p4, c4.bytes.byteLength, b4)).toBe(false);

    // 4. >12 MiB with 15 disjoint ranges (~24% coverage) -> stays range-projected.
    const cBig = buildCompact(59, 15, 500, 410, 1300);
    expect(cBig.bytes.byteLength).toBeGreaterThan(12 * 1024 * 1024);
    const fBig = await readWholeParquetFooter(cBig.bytes);
    const pBig = planParquetProjection(fBig, new Set(cols));
    const bBig = pBig.ranges.reduce((sum, r) => sum + (r.end - r.start), 0);
    expect(pBig.ranges.length).toBe(15);
    expect(bBig / cBig.bytes.byteLength).toBeGreaterThanOrEqual(0.20);
    expect(bBig / cBig.bytes.byteLength).toBeLessThan(0.30);
    expect(shouldFallbackToWhole(pBig, cBig.bytes.byteLength, bBig)).toBe(false);

    const runCase = async (
      name: string,
      fixture: { bytes: ArrayBuffer; totalRows: number; endMs: number },
      maxBytes?: number,
    ) => {
      await getDuckDBEngine().reset();
      resetRangeLoaderCache();
      const entry: ManifestFile = {
        key: `processed/request/year=2026/month=11/day=25/hour=08/compact=${name}.parquet`,
        start: new Date(startMs).toISOString(),
        end: new Date(fixture.endMs).toISOString(),
        size: fixture.bytes.byteLength,
        rows: fixture.totalRows,
        etag: `"etag-${name}"`,
      };
      vi.mocked(fetchManifest).mockResolvedValue({ files: [entry], complete: true });
      const calls: { start: number; end: number }[] = [];
      source.fetchRange.mockReset().mockImplementation(async (_e: ManifestFile, start: number, end: number) => {
        calls.push({ start, end });
        return fixture.bytes.slice(start, end);
      });
      source.fetchFile.mockReset().mockImplementation(async () => ({ bytes: fixture.bytes.slice(0), cached: false }));
      const read = await ensureCloudRange(
        new Date(startMs).toISOString(),
        new Date(fixture.endMs).toISOString(),
        signal,
        ["request"],
        {
          serviceId: "fixture-service",
          projection: { columns: cols, ...(maxBytes !== undefined ? { maxBytes } : {}) },
        },
      );
      expect(await read.executeSql("SELECT count(*)::INT AS n, count(*) FILTER (WHERE status = 503)::INT AS errs FROM requests"))
        .toEqual([{ n: fixture.totalRows, errs: fixture.totalRows / 10 }]);
      read.release?.();
      return { calls, wholeCalls: source.fetchFile.mock.calls.length };
    };

    const res15 = await runCase("sev-15", c15);
    expect(res15.wholeCalls).toBe(0);
    expect(res15.calls).toHaveLength(2);
    expect(res15.calls[0].end).toBe(c15.bytes.byteLength);
    expect(res15.calls[1]).toEqual({ start: 0, end: f15.tail!.start });

    const res12 = await runCase("sev-12", c12);
    expect(res12.wholeCalls).toBe(0);
    expect(res12.calls).toHaveLength(2);
    expect(res12.calls[0].end).toBe(c12.bytes.byteLength);
    expect(res12.calls[1]).toEqual({ start: 0, end: f12.tail!.start });

    // Tight byteLimit (< file.size, > projected range bytes) keeps c15 range-projected instead of blowing budget.
    const res15Tight = await runCase("sev-15-tight", c15, 4 * 1024 * 1024);
    expect(res15Tight.wholeCalls).toBe(0);
    expect(res15Tight.calls.length).toBe(1 + p15.ranges.filter((r) => r.start < f15.tail!.start).length);

    const res4 = await runCase("narrow-4", c4);
    expect(res4.wholeCalls).toBe(0);
    expect(res4.calls.length).toBe(1 + p4.ranges.filter((r) => r.start < f4.tail!.start).length);

    const resBig = await runCase("over-12m", cBig);
    expect(resBig.wholeCalls).toBe(0);
    expect(resBig.calls.length).toBe(1 + pBig.ranges.filter((r) => r.start < fBig.tail!.start).length);

    // Multiple 6-12 MiB compacts whose combined whole sizes exceed byteLimit demote severe fallback instead of failing.
    await getDuckDBEngine().reset();
    resetRangeLoaderCache();
    const pairEntries: ManifestFile[] = [0, 1].map((i) => ({
      key: `processed/request/year=2026/month=11/day=25/hour=08/compact=sev-pair-${i}.parquet`,
      start: new Date(startMs).toISOString(),
      end: new Date(c15.endMs).toISOString(),
      size: c15.bytes.byteLength,
      rows: c15.totalRows,
      etag: `"etag-sev-pair-${i}"`,
    }));
    vi.mocked(fetchManifest).mockResolvedValue({ files: pairEntries, complete: true });
    source.fetchRange.mockReset().mockImplementation(async (_e: ManifestFile, start: number, end: number) =>
      c15.bytes.slice(start, end),
    );
    source.fetchFile.mockReset().mockImplementation(async () => ({ bytes: c15.bytes.slice(0), cached: false }));
    const pairLimit = c15.bytes.byteLength + 2 * 1024 * 1024;
    expect(pairLimit).toBeLessThan(c15.bytes.byteLength * 2);
    const pairRead = await ensureCloudRange(
      new Date(startMs).toISOString(),
      new Date(c15.endMs).toISOString(),
      signal,
      ["request"],
      {
        serviceId: "fixture-service",
        projection: { columns: cols, maxBytes: pairLimit },
      },
    );
    expect(await pairRead.executeSql("SELECT count(*)::INT AS n FROM requests")).toEqual([{ n: c15.totalRows * 2 }]);
    pairRead.release?.();
    expect(source.fetchFile).not.toHaveBeenCalled();

    // Wide >=25-col ~8 MiB non-clipped compact fetches whole-first in one HTTP 200 without footer probes.
    await getDuckDBEngine().reset();
    resetRangeLoaderCache();
    const wide8 = buildCompact(71, 15, 310, 410, 1300);
    expect(wide8.bytes.byteLength).toBeGreaterThan(7 * 1024 * 1024);
    expect(wide8.bytes.byteLength).toBeLessThan(12 * 1024 * 1024);
    const wideEntry: ManifestFile = {
      key: "processed/request/year=2026/month=11/day=25/hour=08/compact=wide-8m.parquet",
      start: new Date(startMs).toISOString(),
      end: new Date(wide8.endMs).toISOString(),
      size: wide8.bytes.byteLength,
      rows: wide8.totalRows,
      etag: '"etag-wide-8m"',
    };
    vi.mocked(fetchManifest).mockResolvedValue({ files: [wideEntry], complete: true });
    source.fetchRange.mockReset().mockImplementation(async (_e: ManifestFile, start: number, end: number) =>
      wide8.bytes.slice(start, end),
    );
    source.fetchFile.mockReset().mockImplementation(async () => ({ bytes: wide8.bytes.slice(0), cached: false }));
    const wide25Cols = [...cols, ...Array.from({ length: 22 }, (_, i) => `extra_col_${i}`)];
    const wideRead = await ensureCloudRange(
      new Date(startMs).toISOString(),
      new Date(wide8.endMs).toISOString(),
      signal,
      ["request"],
      { serviceId: "fixture-service", projection: { columns: wide25Cols } },
    );
    expect(await wideRead.executeSql("SELECT count(*)::INT AS n FROM requests")).toEqual([{ n: wide8.totalRows }]);
    wideRead.release?.();
    expect(source.fetchFile).toHaveBeenCalledTimes(1);
    expect(source.fetchRange).not.toHaveBeenCalled();

    // With preferRanges: true, the same >=25-col ~8 MiB compact probes footers and reads ranges instead of blind HTTP 200.
    await getDuckDBEngine().reset();
    resetRangeLoaderCache();
    source.fetchRange.mockReset().mockImplementation(async (_e: ManifestFile, start: number, end: number) =>
      wide8.bytes.slice(start, end),
    );
    source.fetchFile.mockReset().mockImplementation(async () => ({ bytes: wide8.bytes.slice(0), cached: false }));
    const rangedRead = await ensureCloudRange(
      new Date(startMs).toISOString(),
      new Date(wide8.endMs).toISOString(),
      signal,
      ["request"],
      { serviceId: "fixture-service", projection: { columns: wide25Cols, preferRanges: true } },
    );
    expect(await rangedRead.executeSql("SELECT count(*)::INT AS n FROM requests")).toEqual([{ n: wide8.totalRows }]);
    rangedRead.release?.();
    expect(source.fetchFile).not.toHaveBeenCalled();
    expect(source.fetchRange).toHaveBeenCalled();
  });
});
