// @vitest-environment node
import { parquetMetadata } from "hyparquet";
import { parquetWriteBuffer } from "hyparquet-writer";
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { assetsFromRollup } from "../assets-rollup";
import { afterEach, describe, expect, it, vi } from "vitest";
import { DASHBOARD_SUMMARY_SPEC } from "./engine";
import { browserSource, type DerivedFile } from "./sources";
import { Histogram } from "./histogram";
import { Hll } from "./hll";
import { clearManifestCache, IncompleteManifestError, observeManifestCommit, type ManifestFile } from "./manifest";
import { readColumns } from "./parquet";
import { fnv1a32 } from "../parquet-key";
import {
  CACHE_V2_COLUMN,
  DEFAULT_RESIDUAL_MAX_BYTES,
  cacheOutcomesKnown,
  decodeRollup,
  clearRollupQueryCache,
  deserializeDecodedRollup,
  emptyAgg,
  fetchSummaryFirstManifest,
  flushIdleWrites,
  mergeRollups,
  overlayPartKeys,
  planRollup,
  planRollupParts,
  queryRollup,
  rebucketSeries,
  rollupGroup,
  rollupToDecodedSummary,
  readDashboardSummaryViaRollup,
  serializeDecodedRollup,
  type Rollup,
  type RollupAgg,
  type RollupResidual,
  type RollupTelemetry,
} from "./rollup-query";
import { prefersWholeForWideProjection, projectedReader } from "./projected-read";
import { defineSummarySpec, readSummaryProjection, summaryProjectionLimits } from "./summary-projection";
import {
  FIXTURE_START,
  SUMMARY_FIXTURE_BUFFERS as BUFFERS,
  fixtureFiles,
  fixturePage,
} from "./summary-fixtures";
import { fixtureSource, projectingSource, rangedReadsOnly } from "./test-fixtures";
import { editSummaryRows, withAssetRecipe } from "./summary-layout-fixture";
import { INSIGHTS_RESIDUAL } from "../insights-residual";
import { ASSETS_RESIDUAL, ASSETS_STATUS_RESIDUAL } from "../assets-residual";
import {
  createNetworkFilteredResidual,
  NETWORK_RESIDUAL,
  POP_HEALTH_RESIDUAL,
  SHIELDING_PREFLIGHT_RESIDUAL,
} from "../network-residual";
import { createOriginFilteredResidual, ORIGIN_RESIDUAL } from "../origin-residual";
import { createPerformanceFilteredResidual, PERFORMANCE_RESIDUAL } from "../performance-residual";
import { VALUE_SUMMARY_TAB_RESIDUAL } from "../value-residual";
import { INSIGHTS_BASELINE_SUMMARY_SPEC } from "../insights-rollup";
import { MissingCloudFileError } from "./file-errors";

const HOUR = 3_600_000;
const T0 = FIXTURE_START * 1000;
const RAW = fixtureFiles("raw");
const WINDOWS = fixtureFiles("window");
const HOURS = fixtureFiles("hour", (e) => e.sources === 4);
const DAY = fixtureFiles("day");
const at = (file: ManifestFile) => Date.parse(file.start);

async function decodeAll(files: ManifestFile[], stepMs = 300_000) {
  const decoded = await Promise.all(
    files.map((file) => decodeRollup(BUFFERS[file.key], stepMs)),
  );
  return mergeRollups(decoded.map((d) => d!));
}

const dimCounts = (rollup: Rollup, dim: string) =>
  Object.fromEntries(
    [...(rollup.dims.get(dim) ?? new Map())].map(([value, agg]) => [
      value,
      [agg.requests, agg.status5xx, agg.respBytes, agg.rttSum, agg.rttCount],
    ]),
  );

const overall = (rollup: Rollup) =>
  [...(rollup.series.get("overall")?.get("")?.values() ?? [])].reduce(
    (sum, agg) => sum + agg.requests,
    0,
  );

const dimTotal = (rollup: Rollup, dim: string) =>
  [...(rollup.dims.get(dim)?.values() ?? [])].reduce((sum, agg) => sum + agg.requests, 0);

describe("published summary revisions", () => {
  const native = (method: "GET" | "PUT"): ArrayBuffer => {
    const bytes = readFileSync(new URL(`./__fixtures__/summary-revisions/${method}.parquet`, import.meta.url));
    return bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength);
  };
  const revision = (bytes: ArrayBuffer) =>
    `"${createHash("md5").update(new Uint8Array(bytes)).digest("hex")}"`;
  const fileFor = (bytes: ArrayBuffer): ManifestFile => ({
    key: `processed/summary/request/year=2027/month=01/day=15/hour=08/summary=${FIXTURE_START}-${FIXTURE_START + 300}-p0s0-n3.parquet`,
    start: new Date(T0).toISOString(), end: new Date(T0 + 300_000).toISOString(),
    rows: 3, size: bytes.byteLength, kind: "window", sources: 1, etag: revision(bytes),
  });
  afterEach(() => {
    vi.unstubAllGlobals();
    clearRollupQueryCache();
    clearManifestCache();
  });

  it("binds native whole, decoded and persisted reads to an equal-size published revision", async () => {
    const get = native("GET");
    const put = native("PUT");
    expect(get.byteLength).toBe(put.byteLength);
    expect(revision(get)).not.toBe(revision(put));
    let bytes = get;
    let etag: string | undefined = revision(get);
    const fetcher = vi.fn(async (_url: RequestInfo | URL, _init?: RequestInit) =>
      new Response(bytes, { headers: etag ? { etag } : {} }));
    vi.stubGlobal("fetch", fetcher);
    const stored = new Map<string, DerivedFile>();
    const source = browserSource("", undefined, { cacheScope: "native-revisions" });
    source.writeDerivedFile = async (_key, identity, data, meta) => {
      stored.set(identity, { meta, byteLength: data.byteLength, bytes: async () => data });
    };
    source.readDerivedFile = async (_key, identity) => stored.get(identity) ?? null;
    const file = fileFor(get);
    const read = () => readDashboardSummaryViaRollup(source, file, DASHBOARD_SUMMARY_SPEC, T0, T0 + 300_000);
    expect((await read()).decoded?.rollup.counts.method).toEqual([["GET", 3]]);
    clearRollupQueryCache();
    expect((await read()).decoded?.rollup.counts.method).toEqual([["GET", 3]]);
    expect(fetcher).toHaveBeenCalledTimes(1);
    bytes = put;
    etag = revision(put);
    file.etag = etag;
    expect((await read()).decoded?.rollup.counts.method).toEqual([["PUT", 3]]);
    expect((await read()).downloadedBytes).toBe(0);
    expect(fetcher).toHaveBeenCalledTimes(2);
    bytes = get;
    etag = undefined;
    delete file.etag;
    expect((await read()).decoded?.rollup.counts.method).toEqual([["GET", 3]]);
    expect((await read()).downloadedBytes).toBe(0);
    expect(fetcher).toHaveBeenCalledTimes(3);
    expect(new Headers(fetcher.mock.calls[0][1]?.headers).get("if-match")).toBe(revision(get));
    expect(new Headers(fetcher.mock.calls[2][1]?.headers).get("if-match")).toBeNull();
  });

  it("does not reuse a merged population across published revisions", async () => {
    const get = native("GET");
    const put = native("PUT");
    let bytes = get;
    let etag = revision(get);
    vi.stubGlobal("fetch", vi.fn(async () => new Response(bytes, { headers: { etag } })));
    const source = browserSource("", undefined, { cacheScope: "native-merged-revisions" });
    const file = fileFor(get);
    const raw = {
      ...file, kind: undefined,
      key: file.key.replace("/summary/request/", "/request/").replace("/summary=", "/window="),
    };
    const manifest = {
      raw: { files: [raw], complete: true },
      summaries: { files: [file], complete: true },
    };
    const read = () => queryRollup(source, { fromMs: T0, toMs: T0 + 300_000, manifest });
    expect((await read())?.rollup.fields.get("method")?.get("GET")).toBe(3);
    bytes = put;
    etag = revision(put);
    file.etag = etag;
    expect((await read())?.rollup.fields.get("method")?.get("PUT")).toBe(3);
  });

  it("keeps overlapping readers bound to their own manifest revision", async () => {
    const get = native("GET");
    const put = native("PUT");
    let release!: () => void;
    let started!: () => void;
    const waiting = new Promise<void>((resolve) => { release = resolve; });
    const reading = new Promise<void>((resolve) => { started = resolve; });
    const fetcher = vi.fn(async (_url: RequestInfo | URL, init?: RequestInit) => {
      const expected = new Headers(init?.headers).get("if-match");
      if (expected === revision(get)) {
        started();
        await waiting;
      }
      return new Response(expected === revision(get) ? get : put, { headers: { etag: expected! } });
    });
    vi.stubGlobal("fetch", fetcher);
    const source = browserSource("", undefined, { cacheScope: "native-overlapping-revisions" });
    const file = fileFor(get);
    const raw = {
      ...file, kind: undefined,
      key: file.key.replace("/summary/request/", "/request/").replace("/summary=", "/window="),
    };
    const manifest = {
      raw: { files: [raw], complete: true },
      summaries: { files: [file], complete: true },
    };
    const first = queryRollup(source, { fromMs: T0, toMs: T0 + 300_000, manifest });
    await reading;
    file.etag = revision(put);
    const second = queryRollup(source, { fromMs: T0, toMs: T0 + 300_000, manifest });
    release();
    const [before, after] = await Promise.all([first, second]);
    expect(before?.rollup.fields.get("method")?.get("GET")).toBe(3);
    expect(after?.rollup.fields.get("method")?.get("PUT")).toBe(3);
    expect(fetcher).toHaveBeenCalledTimes(2);
  });

  it("rejects a weak summary revision before range or derived-cache reads", async () => {
    const bytes = native("GET");
    const file = { ...fileFor(bytes), etag: `W/${revision(bytes)}` };
    const fetcher = vi.fn(async (_url: RequestInfo | URL, init?: RequestInit) => {
      const range = /^bytes=(\d+)-(\d+)$/.exec(new Headers(init?.headers).get("range") ?? "")!;
      const start = Number(range[1]);
      const end = Number(range[2]) + 1;
      return new Response(bytes.slice(start, end), {
        status: 206,
        headers: { etag: file.etag, "content-range": `bytes ${start}-${end - 1}/${bytes.byteLength}` },
      });
    });
    vi.stubGlobal("fetch", fetcher);
    const source = browserSource("", undefined, { cacheScope: "native-weak-projection" });
    const derived = vi.spyOn(source, "readDerivedFile");
    const previous = summaryProjectionLimits.wholeBelowBytes;
    summaryProjectionLimits.wholeBelowBytes = 0;
    try {
      await expect(readSummaryProjection(source, file, DASHBOARD_SUMMARY_SPEC))
        .rejects.toThrow("strong ETag");
      expect(fetcher).not.toHaveBeenCalled();
      expect(derived).not.toHaveBeenCalled();
    } finally {
      summaryProjectionLimits.wholeBelowBytes = previous;
    }
  });

  it.each([undefined, '"replaced"'])("rejects a residual whole read with response revision %s and permits one valid retry", async (responseEtag) => {
    const bytes = BUFFERS[RAW[0].key];
    const file = { ...RAW[0], etag: revision(bytes) };
    let etag = responseEtag;
    const fetcher = vi.fn(async (_url: RequestInfo | URL, _init?: RequestInit) =>
      new Response(bytes, { headers: etag ? { etag } : {} }));
    vi.stubGlobal("fetch", fetcher);
    const source = { ...browserSource("", undefined, { cacheScope: `native-residual-${responseEtag}` }), fetchRange: undefined };
    const read = () => queryRollup(source, {
      fromMs: Date.parse(file.start), toMs: Date.parse(file.end),
      residual: INSIGHTS_RESIDUAL,
      manifest: { raw: { files: [file], complete: true }, summaries: { files: [], complete: true } },
    });
    await expect(read()).rejects.toThrow("Immutable file identity changed");
    expect(fetcher).toHaveBeenCalledTimes(1);
    etag = file.etag;
    const result = await read();
    expect(dimTotal(result!.rollup, "proto")).toBe(file.rows);
    expect(fetcher).toHaveBeenCalledTimes(2);
    expect(new Headers(fetcher.mock.calls[0][1]?.headers).get("if-match")).toBe(file.etag);
  });

  it("does not promote a legacy unvalidated raw projection into a revision-bound read", async () => {
    const bytes = BUFFERS[RAW[0].key];
    const file = { ...RAW[0], etag: revision(bytes) };
    const source = browserSource("", undefined, { cacheScope: "native-projection-upgrade" });
    const legacy = JSON.stringify([
      "dashboard", source.cacheScope, file.key, file.etag, file.size, file.schema_version ?? "",
      "projection", "proto", "timestamp",
    ]);
    const oldBytes = BUFFERS[RAW[1].key];
    source.readDerivedFile = async (_key, identity) => identity === legacy
      ? { byteLength: oldBytes.byteLength, meta: '["proto","timestamp"]', bytes: async () => oldBytes }
      : null;
    vi.stubGlobal("fetch", vi.fn(async () => new Response(bytes, { headers: { etag: file.etag } })));
    const result = await (await projectedReader(source, ["timestamp", "proto"])(file)).read();
    expect(result.cached).toBe(false);
    expect((await readColumns(result.bytes, ["timestamp"])).columns.get("timestamp"))
      .toEqual((await readColumns(bytes, ["timestamp"])).columns.get("timestamp"));
  });

  it.each([false, true])("discovers a new Assets population across a commit (old read cancelled: %s)", async (cancelOld) => {
    const original = WINDOWS[0];
    const replacement = WINDOWS[1];
    const beforeBytes = await editSummaryRows(BUFFERS[original.key], withAssetRecipe);
    const afterBytes = await editSummaryRows(BUFFERS[replacement.key], withAssetRecipe);
    const oldRequests = (await decodeRollup(beforeBytes, 300_000))!.overview!.requests;
    const newRequests = oldRequests + (await decodeRollup(afterBytes, 300_000))!.overview!.requests;
    expect(newRequests).not.toBe(oldRequests);
    let generation = 1;
    let release!: () => void;
    let started!: () => void;
    const waiting = new Promise<void>((resolve) => { release = resolve; });
    const reading = new Promise<void>((resolve) => { started = resolve; });
    const listing = vi.fn();
    const downloads = vi.fn();
    vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = new URL(String(input), "http://local");
      if (url.pathname === "/api/files") {
        listing();
        const files = generation === 1 ? [RAW[0]] : [RAW[0], RAW[1]];
        const summaries = [
          { ...original, size: beforeBytes.byteLength, etag: revision(beforeBytes) },
          ...(generation === 1 ? [] : [{ ...replacement, size: afterBytes.byteLength, etag: revision(afterBytes) }]),
        ];
        const delta = url.searchParams.has("since_generation");
        return Response.json({
          files: delta ? [] : files, summary_files: summaries,
          next_cursor: null, complete: true, catalog_generation: generation,
          ...(delta ? {
            base_generation: 1, changes: [{ generation, files: [RAW[1]], replaces: [] }],
            summary_partitions: [{
              from: `${original.start.slice(0, 10)}T00:00:00.000Z`,
              to: new Date(Date.parse(`${original.start.slice(0, 10)}T00:00:00.000Z`) + 86_400_000).toISOString(),
            }],
          } : {}),
        });
      }
      downloads();
      const expected = new Headers(init?.headers).get("if-match");
      if (expected === revision(beforeBytes)) {
        started();
        await waiting;
      }
      return new Response(expected === revision(beforeBytes) ? beforeBytes : afterBytes, {
        headers: { etag: expected! },
      });
    }));
    const source = browserSource("", undefined, { cacheScope: "native-assets-commit" });
    const body = { start_time: original.start, end_time: replacement.end, sections: ["summary"] };
    const read = (signal?: AbortSignal) => assetsFromRollup("/api/assets/aggregates", body, source, signal, null);
    const controller = new AbortController();
    const before = read(controller.signal).then(
      (value) => ({ ok: true as const, value }),
      (error: unknown) => ({ ok: false as const, error }),
    );
    await reading;
    generation = 2;
    observeManifestCommit(source.fetchJson, { type: "commit", generation });
    const after = read();
    const duplicate = read();
    if (cancelOld) controller.abort();
    release();
    const [old, current, shared] = await Promise.all([before, after, duplicate]);
    if (cancelOld) expect(old).toMatchObject({ ok: false, error: { name: "AbortError" } });
    else expect(old.ok && old.value?.summary?.total_requests).toBe(oldRequests);
    expect(current?.summary?.total_requests).toBe(newRequests);
    expect(shared?.summary?.total_requests).toBe(newRequests);
    expect(listing).toHaveBeenCalledTimes(2);
    expect(downloads).toHaveBeenCalledTimes(2);
  });
});

describe("decodeRollup and mergeRollups", () => {
  it("adds up to the timed raw rows and agrees across windows, hour and day bundles", async () => {
    const raw = await Promise.all(
      RAW.map((file) => readColumns(BUFFERS[file.key], ["pop", "timestamp"])),
    );
    const byPop = new Map<string, number>();
    let rows = 0;
    for (const { rows: n, columns } of raw) {
      const pops = columns.get("pop")!;
      const ts = columns.get("timestamp")!;
      for (let i = 0; i < n; i++) {
        if (ts[i] == null) continue;
        const pop = pops[i] as string | null;
        if (pop) byPop.set(pop, (byPop.get(pop) ?? 0) + 1);
        rows++;
      }
    }

    const windows = await decodeAll(WINDOWS);
    const hours = await decodeAll(HOURS);
    const day = await decodeAll(DAY, HOUR);

    expect(overall(windows)).toBe(rows);
    expect(
      Object.fromEntries(
        [...windows.dims.get("pop")!].map(([pop, agg]) => [pop, agg.requests]),
      ),
    ).toEqual(Object.fromEntries(byPop));
    for (const dim of ["pop", "country", "proto"]) {
      expect(dimCounts(hours, dim), dim).toEqual(dimCounts(windows, dim));
      expect(dimCounts(day, dim), dim).toEqual(dimCounts(windows, dim));
    }
    expect(overall(hours)).toBe(rows);
    expect(overall(day)).toBe(rows);
    expect(windows.seriesStepMs).toBe(300_000);
    expect(day.seriesStepMs).toBe(HOUR);
    const rtt = (r: Rollup) =>
      r.series.get("overall")!.get("")!.values().reduce(
        (h, agg) => (agg.hists.rtt ? (h.merge(agg.hists.rtt), h) : h),
        new Histogram(),
      );
    expect(rtt(day).count()).toBe(rtt(windows).count());
    expect(rtt(day).quantile(0.5)).toBe(rtt(windows).quantile(0.5));
  });

  it("keeps the all_fields value counts of the timed raw rows, merged across windows and bundles", async () => {
    const raw = await Promise.all(
      RAW.map((file) => readColumns(BUFFERS[file.key], ["cache", "asn", "timestamp"])),
    );
    const expected = { cache: new Map<string, number>(), asn: new Map<string, number>() };
    for (const { rows: n, columns } of raw) {
      const ts = columns.get("timestamp")!;
      for (let i = 0; i < n; i++) {
        if (ts[i] == null) continue;
        for (const field of ["cache", "asn"] as const) {
          const value = columns.get(field)![i];
          if (value == null) continue;
          const counts = expected[field];
          counts.set(String(value), (counts.get(String(value)) ?? 0) + 1);
        }
      }
    }
    const counts = (rollup: Rollup, field: string) => Object.fromEntries(rollup.fields.get(field) ?? []);
    for (const rollup of [await decodeAll(WINDOWS), await decodeAll(HOURS), await decodeAll(DAY, HOUR)]) {
      expect(counts(rollup, "cache")).toEqual(Object.fromEntries(expected.cache));
      expect(counts(rollup, "asn")).toEqual(Object.fromEntries(expected.asn));
      expect([...rollup.truncated].filter((key) => key.startsWith("all_fields/"))).toEqual([]);
    }
  });

  it("returns null for a file that is not summary v3", async () => {
    expect(await decodeRollup(BUFFERS[RAW[0].key], 300_000)).toBeNull();
  });

  it("merges into fresh aggregates, leaving its inputs untouched", async () => {
    const a = (await decodeRollup(BUFFERS[WINDOWS[0].key], 300_000))!;
    const before = a.dims.get("pop")!.values().next().value!.requests;
    const rttHist = () =>
      [...a.series.get("overall")!.get("")!.values()].find((agg) => agg.hists.rtt)!
        .hists.rtt!;
    const histBefore = rttHist().count();
    mergeRollups([a, a]);
    expect(a.dims.get("pop")!.values().next().value!.requests).toBe(before);
    expect(rttHist().count()).toBe(histBefore);
  });
});

describe("rebucketSeries", () => {
  it("sums steps into coarser buckets and refuses buckets finer than or misaligned with the step", async () => {
    const windows = await decodeAll(WINDOWS);
    const hourly = rebucketSeries(windows, "asn", HOUR)!;
    for (const [asn, buckets] of windows.series.get("asn")!) {
      const byHour = new Map<number, number>();
      for (const [t, agg] of buckets) {
        const h = Math.floor(t / HOUR) * HOUR;
        byHour.set(h, (byHour.get(h) ?? 0) + agg.requests);
      }
      expect(
        Object.fromEntries([...hourly.get(asn)!].map(([t, agg]) => [t, agg.requests])),
        asn,
      ).toEqual(Object.fromEntries(byHour));
    }
    const rttCount = (series: Map<string, Map<number, RollupAgg>>) =>
      [...series.values()].flatMap((b) => [...b.values()]).reduce((n, agg) => n + (agg.hists.rtt?.count() ?? 0), 0);
    expect(rttCount(hourly)).toBe(rttCount(windows.series.get("asn")!));
    expect(rebucketSeries(windows, "asn", 60_000)).toBeNull();
    expect(rebucketSeries(windows, "asn", 450_000)).toBeNull();
    expect(rebucketSeries(await decodeAll(DAY, HOUR), "asn", 900_000)).toBeNull();
    expect(rebucketSeries(windows, "missing", HOUR)).toEqual(new Map());
  });
});

describe("planRollup", () => {
  const all = [...WINDOWS, ...HOURS, ...DAY];

  it("answers a fully covered range from the coarsest summaries", () => {
    const plan = planRollup(RAW, all, T0, T0 + 2 * HOUR)!;
    expect(plan.files.map((use) => use.file.key)).toEqual(DAY.map((f) => f.key));
    expect(plan.dataFromMs).toBe(T0);
    expect(plan.dataThroughMs).toBe(T0 + 2 * HOUR);
  });

  it("omits an open tail of windows without summaries and reports data through", () => {
    const summaries = [
      ...HOURS.filter((f) => at(f) === T0),
      ...WINDOWS.filter((f) => at(f) < T0 + HOUR + 45 * 60_000),
    ];
    const plan = planRollup(RAW, summaries, T0, T0 + 2 * HOUR)!;
    expect(plan.dataThroughMs).toBe(T0 + HOUR + 45 * 60_000);
    expect(plan.files).toHaveLength(4);
  });

  it("trims a head window that starts before the range", () => {
    const plan = planRollup(RAW, all, T0 + 5 * 60_000, T0 + 2 * HOUR)!;
    expect(plan.dataFromMs).toBe(T0 + 15 * 60_000);
    expect(plan.dataThroughMs).toBe(T0 + 2 * HOUR);
    expect(
      plan.files.flatMap((use) => use.covers).map((f) => f.key).toSorted(),
    ).toEqual(RAW.slice(1).map((f) => f.key).toSorted());
  });

  it("falls back to raw for a gap before the newest summary", () => {
    const summaries = WINDOWS.filter(
      (f) => at(f) !== T0 + HOUR + 15 * 60_000,
    );
    expect(planRollup(RAW, summaries, T0, T0 + 2 * HOUR)).toBeNull();
  });

  describe("with a residual budget", () => {
    const keys = (files: readonly ManifestFile[] | undefined) => (files ?? []).map((f) => f.key);
    const cutAt = (file: ManifestFile) => RAW.find((r) => r.start === file.start)!;

    it("plans a window crossing the range start as residual, data from the range start", () => {
      const fromMs = T0 + 5 * 60_000;
      const plan = planRollup(RAW, all, fromMs, T0 + 2 * HOUR, { residualBytes: Infinity })!;
      expect(keys(plan.residual)).toEqual([RAW[0].key]);
      expect(plan.dataFromMs).toBe(fromMs);
      expect(plan.dataThroughMs).toBe(T0 + 2 * HOUR);
      expect(plan.files.flatMap((use) => use.covers).map((f) => f.key)).not.toContain(RAW[0].key);
    });

    it("plans a gap and a long open tail as residual instead of null", () => {
      const gap = WINDOWS.find((f) => at(f) === T0 + 15 * 60_000)!;
      const summaries = WINDOWS.filter((f) => f !== gap && at(f) < T0 + HOUR);
      expect(planRollup(RAW, summaries, T0, T0 + 2 * HOUR)).toBeNull();
      const plan = planRollup(RAW, summaries, T0, T0 + 2 * HOUR, { residualBytes: Infinity })!;
      expect(keys(plan.residual).toSorted()).toEqual(
        [cutAt(gap), ...RAW.filter((f) => at(f) >= T0 + HOUR)].map((f) => f.key).toSorted(),
      );
      expect(plan.dataThroughMs).toBe(T0 + 2 * HOUR);
    });

    it("clips a residual window crossing the range end", () => {
      const toMs = T0 + 2 * HOUR - 5 * 60_000;
      const plan = planRollup(RAW, all, T0, toMs, { residualBytes: Infinity })!;
      expect(keys(plan.residual)).toEqual([RAW.at(-1)!.key]);
      expect(plan.dataThroughMs).toBe(toMs);
    });

    it("is null when the residual's listed bytes pass the budget", () => {
      const fromMs = T0 + 5 * 60_000;
      expect(planRollup(RAW, all, fromMs, T0 + 2 * HOUR, { residualBytes: RAW[0].size })).not.toBeNull();
      expect(planRollup(RAW, all, fromMs, T0 + 2 * HOUR, { residualBytes: RAW[0].size - 1 })).toBeNull();
    });

    it("admits an accumulated Insights residual above the old 160 MiB cap", () => {
      const accumulated = RAW.map((file, i) =>
        i === 0 ? { ...file, size: 200 * 1024 * 1024 } : file,
      );
      const plan = planRollup(
        accumulated,
        all,
        T0 + 5 * 60_000,
        T0 + 2 * HOUR,
        { residualBytes: INSIGHTS_RESIDUAL.maxBytes },
      );
      expect(plan?.residual).toHaveLength(1);
      expect(plan?.residual?.[0].key).toBe(accumulated[0].key);
    });
  });

  it("falls back to raw when the omitted tail is longer than one raw window", () => {
    const summaries = WINDOWS.filter((f) => at(f) < T0 + HOUR + 30 * 60_000);
    expect(planRollup(RAW, summaries, T0, T0 + 2 * HOUR)).toBeNull();
  });

  it("falls back to raw when nothing is covered", () => {
    expect(planRollup(RAW, [], T0, T0 + 2 * HOUR)).toBeNull();
  });

  // `compact={a}-{b}-c{n}-n{rows}-{tags}` names its sources by the sorted
  // FNV-1a hashes of their file names (`telemetry/compact.rs` `compact_key`).
  const fileName = (f: ManifestFile) => f.key.slice(f.key.lastIndexOf("/") + 1);
  const compactOf = (sources: ManifestFile[]): ManifestFile => {
    const dir = sources[0].key.replace(/(hour=\d{2}\/).*$/, "$1");
    const tags = [...new Set(sources.map((f) => fnv1a32(fileName(f))))]
      .sort((x, y) => x - y)
      .map((t) => t.toString(16).padStart(8, "0"))
      .join("");
    const a = Math.min(...sources.map((f) => Date.parse(f.start) / 1000));
    const b = Math.max(...sources.map((f) => Date.parse(f.end) / 1000));
    const rows = sources.reduce((sum, f) => sum + (f.rows ?? 0), 0);
    return {
      key: `${dir}catalog1/${"0".repeat(64)}/compact=${a}-${b}-c${sources.length}-n${rows}-${tags}.parquet`,
      start: new Date(a * 1000).toISOString(),
      end: new Date(b * 1000).toISOString(),
      rows,
      size: 1,
    };
  };
  const hour1Raw = RAW.filter((f) => at(f) >= T0 + HOUR);
  const openHour = [...HOURS.filter((f) => at(f) === T0), ...WINDOWS];

  it("answers a compacted open hour from the summaries of the windows the compact names", () => {
    const compact = compactOf(hour1Raw.slice(0, 3));
    const raw = [...RAW.filter((f) => at(f) < T0 + HOUR), compact, hour1Raw[3]];
    const plan = planRollup(raw, openHour, T0, T0 + 2 * HOUR)!;
    expect(plan).not.toBeNull();
    expect(plan.dataThroughMs).toBe(T0 + 2 * HOUR);
    const answering = plan.files
      .filter((use) => use.covers.includes(compact))
      .map((use) => use.file.key);
    expect(answering.toSorted()).toEqual(
      WINDOWS.filter(
        (f) => at(f) >= T0 + HOUR && at(f) < T0 + HOUR + 45 * 60_000,
      )
        .map((f) => f.key)
        .toSorted(),
    );
  });

  it("answers compacts merged from compacts only when the hour's window summaries add up", () => {
    const merged = compactOf([
      compactOf(hour1Raw.slice(0, 2)),
      compactOf(hour1Raw.slice(2, 4)),
    ]);
    const raw = [...RAW.filter((f) => at(f) < T0 + HOUR), merged];
    const plan = planRollup(raw, openHour, T0, T0 + 2 * HOUR)!;
    expect(plan).not.toBeNull();
    expect(plan.dataThroughMs).toBe(T0 + 2 * HOUR);
    expect(
      plan.files.filter((use) => use.covers.includes(merged)),
    ).toHaveLength(4);

    const missing = openHour.filter(
      (f) => at(f) !== T0 + HOUR + 15 * 60_000 || !WINDOWS.includes(f),
    );
    expect(planRollup(raw, missing, T0, T0 + 2 * HOUR)).toBeNull();
  });

  it("reads a compact raw when a window it names has no summary", () => {
    const compact = compactOf(hour1Raw.slice(0, 3));
    const raw = [...RAW.filter((f) => at(f) < T0 + HOUR), compact, hour1Raw[3]];
    const missing = openHour.filter(
      (f) => at(f) !== T0 + HOUR + 15 * 60_000 || !WINDOWS.includes(f),
    );
    expect(planRollup(raw, missing, T0, T0 + 2 * HOUR)).toBeNull();
  });

  it("answers a compacted open hour from its open_bundle plus trailing window summaries", () => {
    const compact = compactOf(hour1Raw);
    const raw = [...RAW.filter((f) => at(f) < T0 + HOUR), compact];
    const openRows = hour1Raw
      .slice(0, 3)
      .reduce((sum, f) => sum + (f.rows ?? 0), 0);
    const openEndMs = Date.parse(hour1Raw[2].end);
    const openBundle: ManifestFile = {
      key: `processed/summary_bundle/request/sha256=${"a".repeat(64)}/year=2027/month=01/day=15/open_bundle=09-${openEndMs}-c3-n${openRows}-h0123456789abcdef.parquet`,
      start: hour1Raw[0].start,
      end: hour1Raw[2].end,
      rows: openRows,
      size: 1,
    };
    const trailingSummary = WINDOWS.find(
      (f) => at(f) === Date.parse(hour1Raw[3].start),
    )!;
    const summaries = [
      ...HOURS.filter((f) => at(f) === T0),
      openBundle,
      trailingSummary,
    ];

    const plan = planRollup(raw, summaries, T0, T0 + 2 * HOUR)!;
    expect(plan).not.toBeNull();
    expect(plan.dataThroughMs).toBe(T0 + 2 * HOUR);
    const answering = plan.files
      .filter((use) => use.covers.includes(compact))
      .map((use) => use.file.key);
    expect(answering.toSorted()).toEqual(
      [openBundle.key, trailingSummary.key].toSorted(),
    );

    expect(
      planRollup(
        raw,
        [...HOURS.filter((f) => at(f) === T0), openBundle],
        T0,
        T0 + 2 * HOUR,
      ),
    ).toBeNull();

    expect(
      planRollup(raw, summaries, T0 + HOUR + 5 * 60_000, T0 + 2 * HOUR),
    ).toBeNull();
  });

  it("uses a compacted open hour's open_bundle when the live tail window crosses the range end", () => {
    const compact = compactOf(hour1Raw.slice(0, 2));
    const raw = [...RAW.filter((f) => at(f) < T0 + HOUR), compact, hour1Raw[2], hour1Raw[3]];
    const openRows = hour1Raw.slice(0, 3).reduce((sum, f) => sum + (f.rows ?? 0), 0);
    const openEndMs = Date.parse(hour1Raw[2].end);
    const openBundle: ManifestFile = {
      key: `processed/summary_bundle/request/sha256=${"a".repeat(64)}/year=2027/month=01/day=15/open_bundle=09-${openEndMs}-c3-n${openRows}-h0123456789abcdef.parquet`,
      start: hour1Raw[0].start,
      end: hour1Raw[2].end,
      rows: openRows,
      size: 1,
    };
    const tailSummary = WINDOWS.find((f) => at(f) === at(hour1Raw[3]))!;
    const summaries = [...HOURS.filter((f) => at(f) === T0), openBundle, tailSummary];
    const toMs = at(hour1Raw[3]) + 5 * 60_000;

    const plan = planRollup(raw, summaries, T0, toMs)!;
    expect(plan).not.toBeNull();
    expect(plan.dataThroughMs).toBe(openEndMs);
    const open = plan.files.find((use) => use.file.key === openBundle.key)!;
    expect(open.covers.toSorted((a, b) => a.key.localeCompare(b.key))).toEqual(
      [compact, hour1Raw[2]].toSorted((a, b) => a.key.localeCompare(b.key)),
    );

    const late = Date.parse(hour1Raw[3].end);
    const longBundle = {
      ...openBundle,
      key: openBundle.key.replace(`open_bundle=09-${openEndMs}-`, `open_bundle=09-${late}-`),
      end: hour1Raw[3].end,
    };
    expect(planRollup(raw, [...HOURS.filter((f) => at(f) === T0), longBundle], T0, toMs)).toBeNull();
    expect(planRollup(raw, summaries, T0 + HOUR + 5 * 60_000, toMs)).toBeNull();
  });

  it("plans a mid-hour boundary hour with straddling, tier-1, and tier-2 compacts instead of returning null", () => {
    const fromMs = Date.parse("2026-11-25T17:12:26Z");
    const toMs = Date.parse("2026-11-25T18:00:00Z");
    const hourDir = "processed/request/year=2026/month=11/day=25/hour=17/";
    const sumDir = "processed/summary/request/year=2026/month=11/day=25/hour=17/";
    const mkTime = (mm: number) => `2026-11-25T17:${String(mm).padStart(2, "0")}:00Z`;
    const mkEpoch = (mm: number) => Date.parse(mkTime(mm)) / 1000;

    const straddling: ManifestFile = {
      key: `${hourDir}compact=${mkEpoch(8)}-${mkEpoch(14)}-c21-n1000-deadbeef.parquet`,
      start: mkTime(8),
      end: mkTime(14),
      rows: 1000,
      size: 10_000,
      sources: 21,
    };
    const tier1WinNames = [
      `${mkEpoch(14)}-${mkEpoch(16)}-w1-n100`,
      `${mkEpoch(16)}-${mkEpoch(18)}-w2-n150`,
    ];
    const tier1Tags = tier1WinNames
      .map((n) => fnv1a32(`window=${n}.parquet`).toString(16).padStart(8, "0"))
      .join("");
    const tier1: ManifestFile = {
      key: `${hourDir}compact=${mkEpoch(14)}-${mkEpoch(18)}-c2-n250-${tier1Tags}.parquet`,
      start: mkTime(14),
      end: mkTime(18),
      rows: 250,
      size: 4_000,
      sources: 2,
    };
    const tier2: ManifestFile = {
      key: `${hourDir}compact=${mkEpoch(18)}-${mkEpoch(42)}-c2-n30244-1c067e82b4005d63.parquet`,
      start: mkTime(18),
      end: mkTime(42),
      rows: 30244,
      size: 50_000,
      sources: 2,
    };
    const tier1Summaries: ManifestFile[] = [
      {
        key: `${sumDir}summary=${tier1WinNames[0]}.parquet`,
        start: mkTime(14),
        end: mkTime(16),
        rows: 100,
        size: 1_000,
        kind: "window",
      },
      {
        key: `${sumDir}summary=${tier1WinNames[1]}.parquet`,
        start: mkTime(16),
        end: mkTime(18),
        rows: 150,
        size: 1_000,
        kind: "window",
      },
    ];
    const tier2Summaries: ManifestFile[] = Array.from({ length: 12 }, (_, i) => {
      const startMin = 18 + i * 2;
      const endMin = startMin + 2;
      const rows = i === 11 ? 30244 - 11 * 2500 : 2500;
      return {
        key: `${sumDir}summary=${mkEpoch(startMin)}-${mkEpoch(endMin)}-t${i}-n${rows}.parquet`,
        start: mkTime(startMin),
        end: mkTime(endMin),
        rows,
        size: 1_000,
        kind: "window",
      };
    });

    const plan = planRollup(
      [straddling, tier1, tier2],
      [...tier1Summaries, ...tier2Summaries],
      fromMs,
      toMs,
    );
    expect(plan).not.toBeNull();
    expect(plan!.dataFromMs).toBe(Date.parse("2026-11-25T17:14:00Z"));
    expect(plan!.dataThroughMs).toBe(Date.parse("2026-11-25T17:42:00Z"));
    expect(plan!.files.map((use) => use.file.key).sort()).toEqual(
      [...tier1Summaries, ...tier2Summaries].map((s) => s.key).sort(),
    );
  });

  it("ignores open_bundle files marked kind hour in planBundleCoverage", async () => {
    const { planBundleCoverage } = await import("./rollup-query");
    const openMarkedHour: ManifestFile = {
      key: `processed/summary_bundle/request/sha256=${"b".repeat(64)}/year=2027/month=01/day=15/open_bundle=09-${T0 + HOUR}-c4-n10-h0123.parquet`,
      start: new Date(T0).toISOString(),
      end: new Date(T0 + HOUR).toISOString(),
      rows: 10,
      size: 1024,
      kind: "hour",
    };
    const cov = planBundleCoverage([openMarkedHour], T0, T0 + HOUR);
    expect(cov.bundles).toEqual([]);
    expect(cov.uncovered).toEqual([{ startMs: T0, endMs: T0 + HOUR }]);
  });

  it("uses aligned 15-minute sub_bundle files for mid-hour edges and skips them when covered by hour_bundle", async () => {
    const { planBundleCoverage } = await import("./rollup-query");
    const Q = 900_000;
    const sub = (q: number): ManifestFile => ({
      key: `processed/summary_bundle/request/sha256=${"c".repeat(64)}/year=2027/month=01/day=15/sub_bundle=09-${String(q * 15).padStart(2, "0")}-c3-n10-h0123456789abcdef.parquet`,
      start: new Date(T0 + q * Q).toISOString(),
      end: new Date(T0 + (q + 1) * Q).toISOString(),
      rows: 10,
      size: 512,
      kind: "hour",
      sources: 3,
    });
    const hour: ManifestFile = {
      key: `processed/summary_bundle/request/sha256=${"d".repeat(64)}/year=2027/month=01/day=15/hour_bundle=09-c12-n40-h0123456789abcdef.parquet`,
      start: new Date(T0).toISOString(),
      end: new Date(T0 + HOUR).toISOString(),
      rows: 40,
      size: 1024,
      kind: "hour",
      sources: 12,
    };
    const subs = [sub(0), sub(1), sub(2), sub(3)];
    // Mid-hour [T0+2m, T0+60m): keeps Q1, Q2, Q3 and leaves only [T0+2m, T0+15m) uncovered.
    const partial = planBundleCoverage(subs, T0 + 2 * 60_000, T0 + HOUR);
    expect(partial.bundles.map((f) => f.key)).toEqual([subs[1].key, subs[2].key, subs[3].key]);
    expect(partial.uncovered).toEqual([{ startMs: T0 + 2 * 60_000, endMs: T0 + Q }]);
    // Full hour [T0, T0+60m): hour_bundle wins over sub_bundle files.
    const full = planBundleCoverage([...subs, hour], T0, T0 + HOUR);
    expect(full.bundles.map((f) => f.key)).toEqual([hour.key]);
    expect(full.uncovered).toEqual([]);
  });

  it("trims multi-compact leading partial hour when a sealed hour_bundle covers that hour", () => {
    const h0Start = T0;
    const h0Mid = T0 + 35 * 60_000;
    const h1Start = T0 + HOUR;
    const h2Start = T0 + 2 * HOUR;
    const fromMs = T0 + 31 * 60_000;

    const c1: ManifestFile = {
      key: `processed/request/year=2027/month=01/day=15/hour=08/compact=${h0Start / 1000}-${h0Mid / 1000}-c2-n50-deadbeefcafe0001.parquet`,
      start: new Date(h0Start).toISOString(),
      end: new Date(h0Mid).toISOString(),
      rows: 50,
      size: 1000,
    };
    const c2: ManifestFile = {
      key: `processed/request/year=2027/month=01/day=15/hour=08/compact=${h0Mid / 1000}-${h1Start / 1000}-c2-n50-deadbeefcafe0002.parquet`,
      start: new Date(h0Mid).toISOString(),
      end: new Date(h1Start).toISOString(),
      rows: 50,
      size: 1000,
    };
    const hour1Bundle = HOURS.find((f) => at(f) === h1Start)!;
    const hour0Bundle = HOURS.find((f) => at(f) === h0Start)!;
    const h1Raw = RAW.filter((f) => at(f) >= h1Start);

    const plan = planRollup([c1, c2, ...h1Raw], [hour0Bundle, hour1Bundle], fromMs, h2Start)!;
    expect(plan).not.toBeNull();
    expect(plan.dataFromMs).toBe(h1Start);
    expect(plan.dataThroughMs).toBe(h2Start);
    expect(plan.files.map((u) => u.file.key)).toEqual([hour1Bundle.key]);

    expect(planRollup([c1, c2, ...h1Raw], [hour1Bundle], fromMs, h2Start)).toBeNull();
  });

  it("permits up to 5 minutes of omitted 60s tail windows on >= 1h ranges", () => {
    const h0Bundle = HOURS.find((f) => at(f) === T0)!;
    const h1Start = T0 + HOUR;
    const mkWin = (minOffset: number): { raw: ManifestFile; sum: ManifestFile } => {
      const s = h1Start + minOffset * 60_000;
      const e = s + 60_000;
      const tag = `${s / 1000}-${e / 1000}-w${minOffset}-n10`;
      return {
        raw: {
          key: `processed/request/year=2027/month=01/day=15/hour=09/window=${tag}.parquet`,
          start: new Date(s).toISOString(),
          end: new Date(e).toISOString(),
          rows: 10,
          size: 500,
        },
        sum: {
          key: `processed/summary/request/year=2027/month=01/day=15/hour=09/summary=${tag}.parquet`,
          start: new Date(s).toISOString(),
          end: new Date(e).toISOString(),
          rows: 10,
          size: 200,
        },
      };
    };
    const w0 = mkWin(0);
    const w1 = mkWin(1);
    const w2 = mkWin(2);
    const w3 = mkWin(3);
    const w4 = mkWin(4);
    const w5 = mkWin(5);
    const w6 = mkWin(6);

    const plan3m = planRollup(
      [...RAW.filter((f) => at(f) < h1Start), w0.raw, w1.raw, w2.raw, w3.raw],
      [h0Bundle, w0.sum],
      T0,
      h1Start + 4 * 60_000,
    )!;
    expect(plan3m).not.toBeNull();
    expect(plan3m.dataThroughMs).toBe(h1Start + 60_000);

    expect(
      planRollup(
        [...RAW.filter((f) => at(f) < h1Start), w0.raw, w1.raw, w2.raw, w3.raw, w4.raw, w5.raw, w6.raw],
        [h0Bundle, w0.sum],
        T0,
        h1Start + 7 * 60_000,
      ),
    ).toBeNull();
  });
});

describe("queryRollup", () => {
  const source = (
    summaries: ManifestFile[],
    buffers: Record<string, ArrayBuffer> = BUFFERS,
  ) =>
    fixtureSource(
      [fixturePage(RAW)],
      buffers,
      { json: [], files: [] },
      [fixturePage(summaries)],
    );

  it("reads, decodes and merges the planned summaries once for concurrent callers", async () => {
    const s = source([...WINDOWS, ...HOURS]);
    const range = { fromMs: T0, toMs: T0 + 2 * HOUR };
    const [a, b] = await Promise.all([
      queryRollup(s, range),
      queryRollup(s, range),
    ]);
    expect(a).toBe(b);
    expect(a!.dataFromMs).toBe(T0);
    expect(a!.dataThroughMs).toBe(T0 + 2 * HOUR);
    expect(overall(a!.rollup)).toBe(overall(await decodeAll(WINDOWS)));
    expect(s.log.files.toSorted()).toEqual(HOURS.map((f) => f.key).toSorted());
  });

  it("does not read raw data solely to establish uncut evidence", async () => {
    rangedReadsOnly();
    const s = projectingSource(source([...WINDOWS, ...HOURS]), BUFFERS);
    const result = await queryRollup(s, {
      fromMs: T0, toMs: T0 + 2 * HOUR,
      residual: INSIGHTS_RESIDUAL,
      spec: INSIGHTS_BASELINE_SUMMARY_SPEC,
    });
    expect(result).not.toBeNull();
    expect(s.ranges).toEqual([]);
    expect(s.log.files.toSorted()).toEqual(HOURS.map((f) => f.key).toSorted());
    expect([...result!.missingRanges?.keys() ?? []].filter((key) => key.startsWith("all_fields/"))).toEqual([]);
  });

  it("lists raw files and their summaries in one request", async () => {
    const s = source([...WINDOWS, ...HOURS]);
    const result = await queryRollup(s, { fromMs: T0, toMs: T0 + 2 * HOUR });
    expect(result!.dataThroughMs).toBe(T0 + 2 * HOUR);
    expect(s.log.summary).toBeUndefined();
    expect(s.log.json).toHaveLength(1);
    expect(new URL(s.log.json[0], "http://x").searchParams.get("summaries")).toBe("1");
  });

  it("lists summaries separately when the raw listing omits them", async () => {
    const s = source([...WINDOWS, ...HOURS]);
    const fetchJson = s.fetchJson;
    s.fetchJson = async (url, signal) => {
      const { summary_files: _omitted, ...page } = (await fetchJson(url, signal)) as Record<string, unknown>;
      return page;
    };
    const result = await queryRollup(s, { fromMs: T0, toMs: T0 + 2 * HOUR });
    expect(overall(result!.rollup)).toBe(overall(await decodeAll(WINDOWS)));
    expect(s.log.summary).toHaveLength(1);
  });

  it("rolls up the raw rows no summary answers, exactly through the range end", async () => {
    rangedReadsOnly();
    const fromMs = T0 + 5 * 60_000;
    const toMs = T0 + 2 * HOUR - 7 * 60_000;
    const gap = WINDOWS.find((f) => at(f) === T0 + HOUR)!;
    const exactProofs = new Set(["!stale_browser:exact_v1", "!c_type_mix:exact_v1", "!probe_url:errors_v1"]);
    const preProof = { ...BUFFERS };
    for (const file of WINDOWS) {
      preProof[file.key] = await editSummaryRows(BUFFERS[file.key], (rows) =>
        rows.filter((row) => !(row.bundle === "dim_totals" && row.value === "ins_source" && exactProofs.has(String(row.field)))));
    }
    const s = projectingSource(source(WINDOWS.filter((f) => f !== gap), preProof), preProof);
    expect(await queryRollup(s, { fromMs, toMs })).toBeNull();
    const result = (await queryRollup(s, { fromMs, toMs, residual: INSIGHTS_RESIDUAL }))!;
    let rows = 0;
    for (const file of RAW) {
      const { rows: n, columns } = await readColumns(BUFFERS[file.key], ["timestamp"]);
      const ts = columns.get("timestamp")!;
      for (let i = 0; i < n; i++) {
        const t = ts[i] instanceof Date ? (ts[i] as Date).getTime() : Number(ts[i]);
        if (ts[i] != null && t >= fromMs && t < toMs) rows++;
      }
    }
    expect(dimTotal(result.rollup, "proto")).toBe(rows);
    expect([result.dataFromMs, result.dataThroughMs]).toEqual([fromMs, toMs]);
    expect(s.ranges.toSorted()).toEqual(
      [RAW[0], RAW.find((f) => at(f) === T0 + HOUR)!, RAW.at(-1)!].map((f) => f.key).toSorted(),
    );
    expect([...result.rollup.dims.keys()].toSorted()).toEqual(["city", "proto"]);
    expect(result.rollup.present!.has("ins_url/url")).toBe(true);
    const connectionMixProof = "ins_source/!c_type_mix:exact_v1";
    expect((await decodeRollup(BUFFERS[WINDOWS[1].key], 300_000))!.present!.has(connectionMixProof)).toBe(true);
    const legacy = (await decodeRollup(preProof[WINDOWS[1].key], 300_000))!;
    expect(legacy.present!.has(connectionMixProof)).toBe(false);
    const raw = INSIGHTS_RESIDUAL.accumulate(fromMs, T0 + 15 * 60_000);
    await raw.add(BUFFERS[RAW[0].key]);
    expect(raw.finish().present!.has(connectionMixProof)).toBe(true);
    expect(raw.finish().present!.has("ins_source/!source_coverage:complete_v1")).toBe(true);
    expect(raw.finish().present!.has("ins_url/pcr")).toBe(true);
    expect(result.rollup.present!.has(connectionMixProof)).toBe(false);
    expect(result.missingRanges!.get(connectionMixProof)).toEqual({
      startMs: T0 + 15 * 60_000,
      endMs: T0 + 105 * 60_000,
    });
    expect(
      new Set([...result.missingRanges!.keys()].filter(
        (k) =>
          !k.startsWith("all_fields_ip/") &&
          !k.startsWith("ins_ip/") &&
          !k.startsWith("ins_lat/") &&
          !k.startsWith("ins_asn/") &&
          k !== "ins_url/pcr",
      )),
    ).toEqual(new Set([...[...exactProofs].map((field) => `ins_source/${field}`), "ins_source/!source_coverage:complete_v1"]));
  });

  it("plans around a listed summary whose object is gone, exactly", async () => {
    rangedReadsOnly();
    const gone = HOURS.find((f) => at(f) === T0)!;
    const s = projectingSource(source([...WINDOWS, ...HOURS]), BUFFERS);
    const fetchFile = s.fetchFile;
    let goneReads = 0;
    s.fetchFile = async (key, signal) => {
      if (key === gone.key && ++goneReads) throw new MissingCloudFileError(key);
      return fetchFile(key, signal);
    };
    const result = await queryRollup(s, { fromMs: T0, toMs: T0 + 2 * HOUR, residual: INSIGHTS_RESIDUAL });
    expect(dimTotal(result!.rollup, "proto")).toBe(overall(await decodeAll(WINDOWS)));
    expect([result!.dataFromMs, result!.dataThroughMs]).toEqual([T0, T0 + 2 * HOUR]);
    expect(goneReads).toBe(1);
    expect(s.ranges).toEqual([]);
  });

  it("returns null, never zero, when a planned summary is not v3", async () => {
    const stale = WINDOWS[0];
    const s = source(WINDOWS, { ...BUFFERS, [stale.key]: BUFFERS[RAW[0].key] });
    expect(await queryRollup(s, { fromMs: T0, toMs: T0 + 2 * HOUR })).toBeNull();
  });

  it("aborts in-flight queryRollup and readSummaryProjection across clearRollupQueryCache without writing derived CacheStorage or retaining decoded Rollups in RAM", async () => {
    const rollupMod = await import("./rollup-query");
    const { defineSummarySpec, summaryProjectionLimits } = await import("./summary-projection");

    const spec = defineSummarySpec({ groups: ["dims"], columns: ["requests", "status5xx", "resp_bytes"] });
    const prevLimit = summaryProjectionLimits.wholeBelowBytes;
    summaryProjectionLimits.wholeBelowBytes = 128;

    try {
      let releaseDerivedRead: () => void = () => {};
      let notifyDerivedPaused: () => void = () => {};
      let pauseFirstDerivedRead = true;
      let derivedWrites = 0;
      let rangeReads = 0;
      let wholeFetches = 0;

      const paused = new Promise<void>((r) => {
        notifyDerivedPaused = r;
      });
      const base = source(HOURS);
      const trackedSource = {
        ...base,
        cacheScope: "alice-scope:svc-alice",
        fetchFile: async (key: string, sig?: AbortSignal) => {
          wholeFetches++;
          sig?.throwIfAborted();
          return base.fetchFile(key, sig);
        },
        fetchRange: async (file: ManifestFile, start: number, end: number, sig?: AbortSignal) => {
          rangeReads++;
          sig?.throwIfAborted();
          return BUFFERS[file.key].slice(start, end);
        },
        readDerivedFile: async () => {
          if (pauseFirstDerivedRead) {
            pauseFirstDerivedRead = false;
            notifyDerivedPaused?.();
            await new Promise<void>((r) => {
              releaseDerivedRead = r;
            });
          }
          return null;
        },
        writeDerivedFile: async () => {
          derivedWrites++;
        },
      };

      const caller = new AbortController();
      const pending = queryRollup(trackedSource, {
        fromMs: T0,
        toMs: T0 + 2 * HOUR,
        spec,
        signal: caller.signal,
      }).then(
        () => "RESOLVED",
        () => "REJECTED",
      );

      await paused;
      caller.abort(new DOMException("Unmounted on logout", "AbortError"));
      const clearFn = (rollupMod as { clearRollupQueryCache?: () => void }).clearRollupQueryCache;
      clearFn?.();
      releaseDerivedRead?.();

      expect(await pending).toBe("REJECTED");
      await new Promise((r) => setTimeout(r, 10));

      expect(rangeReads).toBe(0);
      expect(derivedWrites).toBe(0);
      expect(wholeFetches).toBe(0);
      expect(typeof (rollupMod as Record<string, unknown>).clearRollupQueryCache).toBe("function");

      // Subsequent post-clear replay must NOT hit stale decoded RAM from before logout:
      const replay = await queryRollup(trackedSource, {
        fromMs: T0,
        toMs: T0 + 2 * HOUR,
        spec,
      });
      expect(replay).not.toBeNull();
      expect(rangeReads + wholeFetches).toBeGreaterThan(0);

      // Un-signaled queryRollup must ALSO abort and evict decoded state when clearRollupQueryCache() runs:
      clearFn?.();
      rangeReads = 0;
      wholeFetches = 0;
      derivedWrites = 0;
      pauseFirstDerivedRead = true;
      const pausedUnsignaled = new Promise<void>((r) => {
        notifyDerivedPaused = r;
      });
      const unsignaledPending = queryRollup(trackedSource, {
        fromMs: T0,
        toMs: T0 + 2 * HOUR,
        spec,
      }).then(
        () => "RESOLVED",
        () => "REJECTED",
      );
      await pausedUnsignaled;
      clearFn?.();
      releaseDerivedRead?.();
      expect(await unsignaledPending).toBe("REJECTED");
      expect(rangeReads).toBe(0);
      expect(derivedWrites).toBe(0);
    } finally {
      summaryProjectionLimits.wholeBelowBytes = prevLimit;
    }
  });

  it("reuses the merged RollupResult across sequential calls and handles >64 files without thrashing", async () => {
    const { clearRollupQueryCache } = await import("./rollup-query");
    const { defineSummarySpec } = await import("./summary-projection");
    const spec = defineSummarySpec({ groups: ["dims", "series5", "dim_totals"], columns: ["requests"] });
    const count = 70;
    const baseSum = WINDOWS[0];
    const baseRaw = RAW.find((r) => r.start === baseSum.start && r.end === baseSum.end) ?? RAW[0];
    const rawMany: ManifestFile[] = [];
    const sumMany: ManifestFile[] = [];
    const buffersMany: Record<string, ArrayBuffer> = {};
    for (let i = 0; i < count; i++) {
      const start = new Date(T0 + i * 30_000).toISOString();
      const end = new Date(T0 + (i + 1) * 30_000).toISOString();
      const sumKey = baseSum.key.replace(/(-n\d+\.parquet)$/, `-s${i}$1`);
      const rawKey = sumKey
        .replace("processed/summary/request/", "processed/request/")
        .replace("/summary=", "/window=");
      rawMany.push({ ...baseRaw, key: rawKey, start, end, rows: baseSum.rows });
      sumMany.push({ ...baseSum, key: sumKey, start, end, rows: baseSum.rows });
      buffersMany[sumKey] = BUFFERS[baseSum.key];
    }
    let fetchCount = 0;
    const manySource = {
      cacheScope: "merged-cache-test",
      fetchJson: async () => ({
        files: rawMany,
        summary_files: sumMany,
        next_cursor: null,
        complete: true,
        catalog_generation: 1,
      }),
      fetchFile: async (key: string) => {
        fetchCount++;
        return { bytes: buffersMany[key], cached: true };
      },
    };

    const first = await queryRollup(manySource, { fromMs: T0, toMs: T0 + count * 30_000, spec });
    expect(first !== null).toBe(true);
    expect(fetchCount).toBe(count);

    const second = await queryRollup(manySource, { fromMs: T0, toMs: T0 + count * 30_000, spec });
    expect(second === first).toBe(true);
    expect(fetchCount).toBe(count);

    clearRollupQueryCache();
    const third = await queryRollup(manySource, { fromMs: T0, toMs: T0 + count * 30_000, spec });
    expect(third !== null && third !== first).toBe(true);
    expect(fetchCount).toBe(count * 2);
  });

  it("answers summary-first prefetched manifests from complete hour bundles without raw files", async () => {
    let fetchJsonCalls = 0;
    const s = {
      cacheScope: "summary-first-bundles-only",
      fetchJson: async () => {
        fetchJsonCalls++;
        throw new Error("should not call fetchJson when manifest is prefetched");
      },
      fetchFile: async (key: string) => ({ bytes: BUFFERS[key], cached: false }),
    };
    const result = await queryRollup(s, {
      fromMs: T0,
      toMs: T0 + 2 * HOUR,
      manifest: {
        summaries: { files: HOURS, complete: true },
        raw: { files: [], complete: true },
        summaryFirst: true,
      },
    });
    expect(result).not.toBeNull();
    expect(fetchJsonCalls).toBe(0);
    expect(overall(result!.rollup)).toBe(overall(await decodeAll(HOURS)));
    expect([result!.dataFromMs, result!.dataThroughMs]).toEqual([T0, T0 + 2 * HOUR]);
  });

  it("persists decoded rollups via writeDerivedFile and serves post-clear loads from readDerivedFile without refetching Parquet", async () => {
    const {
      clearRollupQueryCache,
      deserializeDecodedRollup,
      flushIdleWrites,
      serializeDecodedRollup,
    } = await import("./rollup-query");
    const { defineSummarySpec } = await import("./summary-projection");
    const spec = defineSummarySpec({
      groups: ["dims", "all_fields", "field_totals", "dim_totals", "urls", "ins_url", "ins_lat"],
      columns: ["count", "requests", "errors", "elapsed_count", "elapsed_hist"],
    });

    const derived = new Map<string, { bytes: ArrayBuffer; meta: string }>();
    let fetchFileCalls = 0;
    let writeCalls = 0;
    const base = source(HOURS);
    const persistentSource = {
      ...base,
      cacheScope: "decoded-rollup-persist-test",
      fetchFile: async (key: string, sig?: AbortSignal) => {
        fetchFileCalls++;
        return base.fetchFile(key, sig);
      },
      readDerivedFile: async (key: string, identity: string) => {
        const hit = derived.get(`${key}\0${identity}`);
        if (!hit) return null;
        return {
          bytes: async () => hit.bytes.slice(0),
          meta: hit.meta,
          byteLength: hit.bytes.byteLength,
        };
      },
      writeDerivedFile: async (key: string, identity: string, bytes: ArrayBuffer, meta: string) => {
        writeCalls++;
        derived.set(`${key}\0${identity}`, { bytes: bytes.slice(0), meta });
      },
    };

    const first = await queryRollup(persistentSource, {
      fromMs: T0,
      toMs: T0 + 2 * HOUR,
      spec,
    });
    expect(first).not.toBeNull();
    expect(fetchFileCalls).toBe(HOURS.length);
    expect(writeCalls).toBe(0);
    await flushIdleWrites();
    expect(writeCalls).toBe(HOURS.length);

    const roundTripped = deserializeDecodedRollup(serializeDecodedRollup(first!.rollup), spec);
    expect(roundTripped).not.toBeNull();
    expect(roundTripped!.seriesStepMs).toBe(first!.rollup.seriesStepMs);
    first!.rollup.minSampleProb = 0.25;
    expect(
      deserializeDecodedRollup(serializeDecodedRollup(first!.rollup), spec)?.minSampleProb,
    ).toBe(0.25);

    // Simulate fresh worker navigation: wipe in-memory decoded/merged caches, keep derived CacheStorage.
    clearRollupQueryCache();
    fetchFileCalls = 0;

    const second = await queryRollup(persistentSource, {
      fromMs: T0,
      toMs: T0 + 2 * HOUR,
      spec,
    });
    expect(second).not.toBeNull();
    expect(fetchFileCalls).toBe(0);
    expect(second!.rollup.dims.get("city")).toEqual(first!.rollup.dims.get("city"));
    expect(second!.rollup.fields).toEqual(first!.rollup.fields);
  });

  it("saves decoded rollups only once no query is running, and drops unsaved ones with the cache", async () => {
    const { clearRollupQueryCache } = await import("./rollup-query");
    const saved: string[] = [];
    let release!: () => void;
    const paused = new Promise<void>((resolve) => (release = resolve));
    const at = (scope: string, wait?: Promise<void>) => {
      const base = source(HOURS);
      return {
        ...base,
        cacheScope: scope,
        fetchFile: async (key: string, sig?: AbortSignal) => (await wait, base.fetchFile(key, sig)),
        readDerivedFile: async () => null,
        writeDerivedFile: async (key: string) => void saved.push(`${scope} ${key}`),
      };
    };
    const range = { fromMs: T0, toMs: T0 + 2 * HOUR };
    // An earlier test's save may still be waiting on the real clock.
    clearRollupQueryCache();
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
    try {
      await queryRollup(at("idle-first"), range);
      const second = queryRollup(at("idle-second", paused), range);
      await vi.advanceTimersByTimeAsync(5_000);
      expect(saved).toEqual([]);

      release();
      await second;
      await vi.advanceTimersByTimeAsync(5_000);
      expect(saved).toEqual(["idle-first", "idle-second"].flatMap((scope) => HOURS.map((f) => `${scope} ${f.key}`)));

      await queryRollup(at("idle-cleared"), range);
      clearRollupQueryCache();
      await vi.advanceTimersByTimeAsync(5_000);
      expect(saved).toHaveLength(2 * HOURS.length);
    } finally {
      vi.useRealTimers();
    }
  });

  it("returns null instead of fabricating zero traffic if a summary-first bundle is missing (404)", async () => {
    const rejected: string[] = [];
    const s = {
      cacheScope: "summary-first-missing-bundle",
      fetchJson: async () => {
        throw new Error("should not call fetchJson");
      },
      fetchFile: async (key: string) => {
        if (key === HOURS[0].key) throw new MissingCloudFileError(key);
        return { bytes: BUFFERS[key], cached: false };
      },
    };
    const result = await queryRollup(s, {
      fromMs: T0,
      toMs: T0 + 2 * HOUR,
      manifest: {
        summaries: { files: HOURS, complete: true },
        raw: { files: [], complete: true },
        summaryFirst: true,
      },
      onSummaryRejected: (keys) => rejected.push(...keys),
    });
    expect(result).toBeNull();
    expect(rejected).toEqual([HOURS[0].key]);
  });

  it("reports non-v3 summary-first bundles via onSummaryRejected", async () => {
    const rejected: string[] = [];
    const stale = BUFFERS[RAW[0].key];
    const s = {
      cacheScope: "summary-first-bad-bundle",
      fetchJson: async () => {
        throw new Error("should not call fetchJson");
      },
      fetchFile: async (key: string) => ({
        bytes: key === HOURS[1].key ? stale : BUFFERS[key],
        cached: false,
      }),
    };
    const result = await queryRollup(s, {
      fromMs: T0,
      toMs: T0 + 2 * HOUR,
      manifest: {
        summaries: { files: HOURS, complete: true },
        raw: { files: [], complete: true },
        summaryFirst: true,
      },
      onSummaryRejected: (keys) => rejected.push(...keys),
    });
    expect(result).toBeNull();
    expect(rejected).toEqual([HOURS[1].key]);
  });

  it("collects all simultaneous MissingCloudFileError keys in one pass and replans once", async () => {
    rangedReadsOnly();
    const firstHourWindows = WINDOWS.filter((f) => at(f) >= T0 && at(f) < T0 + HOUR);
    const missingKeys = new Set(firstHourWindows.map((f) => f.key));
    const s = projectingSource(source(WINDOWS), BUFFERS);
    const fetchFile = s.fetchFile;
    const readsByKey = new Map<string, number>();
    s.fetchFile = async (key, signal) => {
      readsByKey.set(key, (readsByKey.get(key) ?? 0) + 1);
      if (missingKeys.has(key)) throw new MissingCloudFileError(key);
      return fetchFile(key, signal);
    };
    const result = await queryRollup(s, {
      fromMs: T0,
      toMs: T0 + 2 * HOUR,
      residual: INSIGHTS_RESIDUAL,
    });
    expect(dimTotal(result!.rollup, "proto")).toBe(overall(await decodeAll(WINDOWS)));
    for (const key of missingKeys) {
      expect(readsByKey.get(key)).toBe(1);
    }
  });

  it("preserves source coverage through projected reads and intersects it across summaries", async () => {
    const summary = (sourceMarker: boolean) => parquetWriteBuffer({
      kvMetadata: [{ key: "flp_summary", value: "3" }],
      columnData: [
        { name: "bundle", type: "STRING", data: ["dim_totals", "dim_totals"] },
        { name: "field", type: "STRING", data: ["ip_ca", sourceMarker ? "conn_requests" : "ip_ca"] },
        { name: "value", type: "STRING", data: ["ins_ip", sourceMarker ? "ins_source" : "ins_ip"] },
      ],
    });
    const spec = INSIGHTS_BASELINE_SUMMARY_SPEC;
    const covered = (await decodeRollup(summary(true), 300_000, spec))!;
    const legacy = (await decodeRollup(summary(false), 300_000, spec))!;
    expect(covered.present?.has("ins_source/conn_requests")).toBe(true);
    expect(mergeRollups([covered, legacy]).present?.has("ins_source/conn_requests")).toBe(false);
    expect(deserializeDecodedRollup(serializeDecodedRollup(covered), spec)?.present?.has("ins_source/conn_requests")).toBe(true);
  });

  it("decodes, merges, and persists ins_ip/ip_win, all_fields_ip sketches, and field_ip_totals gating", async () => {
    const auth1 = new Hll();
    auth1.add("/login");
    auth1.add("/oauth/token");
    const nf1 = new Hll();
    for (let i = 0; i < 16; i++) nf1.add(`/miss/${i}`);
    const auth2 = new Hll();
    auth2.add("/oauth/token");
    auth2.add("/signin");

    const ja4Hll1 = new Hll();
    ja4Hll1.add("1.1.1.1");
    ja4Hll1.add("2.2.2.2");
    const ja4Hll2 = new Hll();
    ja4Hll2.add("2.2.2.2");
    ja4Hll2.add("3.3.3.3");

    const mkSummary = (opts: { includeFieldIpTotals: boolean; ip: string; auth: Hll; nf: Hll; ja4: Hll }) => {
      const rows = [
        {
          bundle: "dim_totals",
          bucket: null,
          field: "ip_win",
          value: "ins_ip",
          truncated: false,
          count: null,
          requests: 30,
          errors: null,
          auth_attempts: null,
          ip_total_reqs: null,
          auth_path_sketch: null,
          not_found_path_sketch: null,
          ip_sketch: null,
        },
        {
          bundle: "ins_ip",
          bucket: 1_800_000_000_000,
          field: "ip_win",
          value: opts.ip,
          truncated: null,
          count: 10,
          requests: 15,
          errors: 5,
          auth_attempts: 8,
          ip_total_reqs: 30,
          auth_path_sketch: opts.auth.toBytes(),
          not_found_path_sketch: opts.nf.toBytes(),
          ip_sketch: null,
        },
        ...(opts.includeFieldIpTotals
          ? [{
              bundle: "field_ip_totals",
              bucket: 1_800_000_000_000,
              field: "ja4",
              value: null,
              truncated: null,
              count: 2,
              requests: null,
              errors: null,
              auth_attempts: null,
              ip_total_reqs: null,
              auth_path_sketch: null,
              not_found_path_sketch: null,
              ip_sketch: null,
            }]
          : []),
        {
          bundle: "all_fields_ip",
          bucket: 1_800_000_000_000,
          field: "ja4",
          value: "t13d_fp_1",
          truncated: null,
          count: 2,
          requests: null,
          errors: null,
          auth_attempts: null,
          ip_total_reqs: null,
          auth_path_sketch: null,
          not_found_path_sketch: null,
          ip_sketch: opts.ja4.toBytes(),
        },
      ];
      return parquetWriteBuffer({
        kvMetadata: [{ key: "flp_summary", value: "3" }],
        columnData: [
          { name: "bundle", type: "STRING", data: rows.map((r) => r.bundle) },
          { name: "bucket", type: "INT64", data: rows.map((r) => (r.bucket == null ? null : BigInt(r.bucket))) },
          { name: "field", type: "STRING", data: rows.map((r) => r.field) },
          { name: "value", type: "STRING", data: rows.map((r) => r.value) },
          { name: "truncated", type: "BOOLEAN", data: rows.map((r) => r.truncated) },
          { name: "count", type: "INT64", data: rows.map((r) => (r.count == null ? null : BigInt(r.count))) },
          { name: "requests", type: "INT64", data: rows.map((r) => (r.requests == null ? null : BigInt(r.requests))) },
          { name: "errors", type: "INT64", data: rows.map((r) => (r.errors == null ? null : BigInt(r.errors))) },
          { name: "auth_attempts", type: "INT64", data: rows.map((r) => (r.auth_attempts == null ? null : BigInt(r.auth_attempts))) },
          { name: "ip_total_reqs", type: "INT64", data: rows.map((r) => (r.ip_total_reqs == null ? null : BigInt(r.ip_total_reqs))) },
          { name: "auth_path_sketch", type: "BYTE_ARRAY", data: rows.map((r) => r.auth_path_sketch) },
          { name: "not_found_path_sketch", type: "BYTE_ARRAY", data: rows.map((r) => r.not_found_path_sketch) },
          { name: "ip_sketch", type: "BYTE_ARRAY", data: rows.map((r) => r.ip_sketch) },
        ],
      });
    };

    const s1Buf = mkSummary({ includeFieldIpTotals: true, ip: "9.9.9.9", auth: auth1, nf: nf1, ja4: ja4Hll1 });
    const s2Buf = mkSummary({ includeFieldIpTotals: true, ip: "9.9.9.9", auth: auth2, nf: new Hll(), ja4: ja4Hll2 });
    const legacyBuf = mkSummary({ includeFieldIpTotals: false, ip: "9.9.9.9", auth: auth2, nf: new Hll(), ja4: ja4Hll2 });

    const spec = defineSummarySpec({
      groups: ["ins_ip", "dim_totals", "all_fields_ip", "field_ip_totals"],
      columns: ["count", "requests", "errors", "auth_attempts", "ip_total_reqs", "auth_path_sketch", "not_found_path_sketch", "ip_sketch"],
    });
    const r1 = (await decodeRollup(s1Buf, 300_000, spec))!;
    const r2 = (await decodeRollup(s2Buf, 300_000, spec))!;
    const legacy = (await decodeRollup(legacyBuf, 300_000, spec))!;

    expect(r1.present?.has("all_fields_ip/ja4")).toBe(true);
    const merged = mergeRollups([r1, r2]);
    expect(merged.present?.has("all_fields_ip/ja4")).toBe(true);
    const ipAgg = rollupGroup(merged, "ins_ip", "ip_win")!.get("9.9.9.9")!;
    expect(ipAgg.authAttempts).toBe(16);
    expect(ipAgg.ipTotalReqs).toBe(60);
    expect(ipAgg.sketches.authPath?.count()).toBe(3);
    expect(ipAgg.sketches.notFoundPath?.count()).toBe(16);
    expect(merged.fieldIpSketches?.get("ja4")?.get("t13d_fp_1")?.count()).toBe(3);

    const roundTripped = deserializeDecodedRollup(serializeDecodedRollup(merged), spec)!;
    const rtAgg = rollupGroup(roundTripped, "ins_ip", "ip_win")!.get("9.9.9.9")!;
    expect(rtAgg.authAttempts).toBe(16);
    expect(rtAgg.ipTotalReqs).toBe(60);
    expect(rtAgg.sketches.authPath?.count()).toBe(3);
    expect(roundTripped.fieldIpSketches?.get("ja4")?.get("t13d_fp_1")?.count()).toBe(3);

    const mixedMerged = mergeRollups([r1, legacy]);
    expect(mixedMerged.present?.has("all_fields_ip/ja4")).toBe(false);
  });

  it("propagates field_ip_totals truncation into rollup.truncated and preserves it across merges", async () => {
    const mkTotals = (field: string, truncated: boolean | null) =>
      parquetWriteBuffer({
        kvMetadata: [{ key: "flp_summary", value: "3" }],
        columnData: [
          { name: "bundle", type: "STRING", data: ["field_ip_totals"] },
          { name: "bucket", type: "INT64", data: [BigInt(1_800_000_000_000)] },
          { name: "field", type: "STRING", data: [field] },
          { name: "value", type: "STRING", data: [null] },
          { name: "truncated", type: "BOOLEAN", data: [truncated] },
          { name: "count", type: "INT64", data: [BigInt(5)] },
        ],
      });
    const spec = defineSummarySpec({
      groups: ["dim_totals", "all_fields_ip", "field_ip_totals"],
      columns: ["count", "ip_sketch"],
    });
    const cut = (await decodeRollup(mkTotals("ja4", true), 300_000, spec))!;
    const exact = (await decodeRollup(mkTotals("ja4", false), 300_000, spec))!;
    const unknown = (await decodeRollup(mkTotals("ja4", null), 300_000, spec))!;

    expect(cut.present?.has("all_fields_ip/ja4")).toBe(true);
    expect(cut.truncated.has("all_fields_ip/ja4")).toBe(true);
    expect(exact.truncated.has("all_fields_ip/ja4")).toBe(false);
    expect(unknown.truncated.has("all_fields_ip/ja4")).toBe(false);
    expect(mergeRollups([cut, exact]).truncated.has("all_fields_ip/ja4")).toBe(true);
    expect(mergeRollups([exact, unknown]).truncated.has("all_fields_ip/ja4")).toBe(false);
  });

  it("deduplicates concurrent queryRollup calls that resolve to the same mergedKey even with distinct timestamps", async () => {
    const rollupMod = await import("./rollup-query");
    const { clearRollupQueryCache } = rollupMod as { clearRollupQueryCache: () => void };
    clearRollupQueryCache();

    let wholeFetches = 0;
    const base = source(HOURS);
    const trackedSource = {
      ...base,
      cacheScope: "dedup-merged-scope:svc-1",
      fetchFile: async (key: string, sig?: AbortSignal) => {
        wholeFetches += 1;
        await new Promise((r) => setTimeout(r, 10));
        return base.fetchFile(key, sig);
      },
    };

    const callerA = new AbortController();
    const callerB = new AbortController();
    const reqA = queryRollup(trackedSource, {
      fromMs: T0,
      toMs: T0 + 2 * HOUR + 100,
      signal: callerA.signal,
    }).catch(() => null);
    const reqB = queryRollup(trackedSource, {
      fromMs: T0,
      toMs: T0 + 2 * HOUR + 350,
      signal: callerB.signal,
    });

    callerA.abort(new DOMException("Aborted caller A", "AbortError"));
    const [resA, resB] = await Promise.all([reqA, reqB]);
    expect(resA).toBeNull();
    expect(resB).not.toBeNull();
    expect(wholeFetches).toBe(HOURS.length);
  });

  it("lowers effective wholeBelowBytes to 512 KiB only when > 8 unbundled (non-hour/day bundle) summary files are planned", async () => {
    const rollupMod = await import("./rollup-query");
    const { clearRollupQueryCache, writeWhenIdle, flushIdleWrites } = rollupMod as {
      clearRollupQueryCache: () => void;
      writeWhenIdle: (write: () => Promise<void>) => void;
      flushIdleWrites: () => Promise<void>;
    };
    const { LAYOUT_B, withSummaryLayout } = await import("./summary-layout-fixture");
    clearRollupQueryCache();

    const spec = defineSummarySpec({ groups: ["dims"], columns: ["requests", "status5xx", "resp_bytes"] });
    const rest = LAYOUT_B.filter((_, idx) => idx !== 4).flat();
    const mid = Math.ceil(rest.length / 4);
    const compactLayout = [
      ["dims"],
      rest.slice(0, mid),
      rest.slice(mid, mid * 2),
      rest.slice(mid * 2, mid * 3),
      rest.slice(mid * 3),
    ];
    const mediumBuf = await withSummaryLayout(
      Array.from({ length: 4 }, () => WINDOWS.map((f) => BUFFERS[f.key])).flat(),
      compactLayout,
    );
    expect(mediumBuf.byteLength).toBeGreaterThan(256 * 1024);
    expect(mediumBuf.byteLength).toBeLessThan(512 * 1024);

    const largeBuf = await withSummaryLayout(
      Array.from({ length: 14 }, () => WINDOWS.map((f) => BUFFERS[f.key])).flat(),
      compactLayout,
    );
    expect(largeBuf.byteLength).toBeGreaterThan(512 * 1024);
    expect(largeBuf.byteLength).toBeLessThan(1024 * 1024);

    const rows = WINDOWS[0].rows ?? 1;
    const makeSeries = (count: number, buf: ArrayBuffer, prefix: string, bundleKind?: "hour") => {
      const stepMs = bundleKind === "hour" ? HOUR : 900_000;
      const stepSec = stepMs / 1000;
      const rawList: ManifestFile[] = Array.from({ length: count }, (_, i) => {
        const sSec = FIXTURE_START + i * stepSec;
        const eSec = FIXTURE_START + (i + 1) * stepSec;
        const rawHour = bundleKind === "hour" ? String(8 + i).padStart(2, "0") : "08";
        return {
          ...RAW[0],
          key: `processed/request/year=2027/month=01/day=15/hour=${rawHour}/window=${sSec}-${eSec}-${prefix}${i}-n${rows}.parquet`,
          start: new Date(T0 + i * stepMs).toISOString(),
          end: new Date(T0 + (i + 1) * stepMs).toISOString(),
          rows,
        };
      });
      const sumList: ManifestFile[] = Array.from({ length: count }, (_, i) => {
        const sSec = FIXTURE_START + i * stepSec;
        const eSec = FIXTURE_START + (i + 1) * stepSec;
        const key = bundleKind === "hour"
          ? `processed/summary_bundle/request/year=2027/month=01/day=15/hour_bundle=${String(8 + i).padStart(2, "0")}-c1-n${rows}-h${String(i).padStart(16, "0")}.parquet`
          : `processed/summary/request/year=2027/month=01/day=15/hour=08/summary=${sSec}-${eSec}-${prefix}${i}-n${rows}.parquet`;
        return {
          ...WINDOWS[0],
          key,
          ...(bundleKind === "hour" ? { kind: "hour" as const, sources: 1 } : {}),
          start: new Date(T0 + i * stepMs).toISOString(),
          end: new Date(T0 + (i + 1) * stepMs).toISOString(),
          size: buf.byteLength,
          rows,
        };
      });
      const buffers: Record<string, ArrayBuffer> = {
        ...Object.fromEntries(rawList.map((f) => [f.key, BUFFERS[RAW[0].key]])),
        ...Object.fromEntries(sumList.map((f) => [f.key, buf])),
      };
      return { rawList, sumList, buffers };
    };

    const prevLimit = summaryProjectionLimits.wholeBelowBytes;
    expect(prevLimit).toBe(256 * 1024);
    summaryProjectionLimits.wholeBelowBytes = 1024 * 1024;
    try {
      const large9 = makeSeries(9, largeBuf, "p0l");
      const s9 = projectingSource(fixtureSource([], large9.buffers), large9.buffers);
      s9.cacheScope = "many-unbundled-9:svc-1";
      await queryRollup(s9, {
        fromMs: T0,
        toMs: T0 + 9 * 900_000,
        spec,
        manifest: {
          raw: { files: large9.rawList, complete: true },
          summaries: { files: large9.sumList, complete: true },
        },
      });
      expect(s9.ranges.length).toBeGreaterThan(0);
      expect(s9.log.files).toEqual([]);

      // With global limit at 1 MiB, 9 hour_bundle files (> 8) do NOT trigger the unbundled 512 KiB cliff.
      clearRollupQueryCache();
      const hourBundles9 = makeSeries(9, largeBuf, "p0hb", "hour");
      const sh9 = projectingSource(fixtureSource([], hourBundles9.buffers), hourBundles9.buffers);
      sh9.cacheScope = "many-hour-bundles-9:svc-1";
      await queryRollup(sh9, {
        fromMs: T0,
        toMs: T0 + 9 * HOUR,
        spec,
        manifest: {
          raw: { files: [], complete: true },
          summaries: { files: hourBundles9.sumList, complete: true },
          summaryFirst: true,
        },
      });
      expect(sh9.log.files).toHaveLength(9);
      expect(sh9.ranges).toEqual([]);

      // With global limit at 1 MiB, 9 unbundled files between 256 KiB and 512 KiB stay whole (1 GET each).
      clearRollupQueryCache();
      const med9 = makeSeries(9, mediumBuf, "p0m");
      const sm9 = projectingSource(fixtureSource([], med9.buffers), med9.buffers);
      sm9.cacheScope = "many-unbundled-9-med:svc-1";
      await queryRollup(sm9, {
        fromMs: T0,
        toMs: T0 + 9 * 900_000,
        spec,
        manifest: {
          raw: { files: med9.rawList, complete: true },
          summaries: { files: med9.sumList, complete: true },
        },
      });
      expect(sm9.log.files).toHaveLength(9);
      expect(sm9.ranges).toEqual([]);

      clearRollupQueryCache();
      const s8 = projectingSource(fixtureSource([], large9.buffers), large9.buffers);
      s8.cacheScope = "many-unbundled-8:svc-1";
      await queryRollup(s8, {
        fromMs: T0,
        toMs: T0 + 8 * 900_000,
        spec,
        manifest: {
          raw: { files: large9.rawList.slice(0, 8), complete: true },
          summaries: { files: large9.sumList.slice(0, 8), complete: true },
        },
      });
      expect(s8.log.files).toHaveLength(8);
      expect(s8.ranges).toEqual([]);

      // At the 256 KiB default, >8 unbundled 256-512 KiB summaries must NOT be raised to 512 KiB.
      summaryProjectionLimits.wholeBelowBytes = prevLimit;
      clearRollupQueryCache();
      const sm9Default = projectingSource(fixtureSource([], med9.buffers), med9.buffers);
      sm9Default.cacheScope = "many-unbundled-9-med-default:svc-1";
      await queryRollup(sm9Default, {
        fromMs: T0,
        toMs: T0 + 9 * 900_000,
        spec,
        manifest: {
          raw: { files: med9.rawList, complete: true },
          summaries: { files: med9.sumList, complete: true },
        },
      });
      expect(sm9Default.ranges.length).toBeGreaterThan(0);
      expect(sm9Default.log.files).toEqual([]);

      clearRollupQueryCache();
      const sh9Default = projectingSource(fixtureSource([], hourBundles9.buffers), hourBundles9.buffers);
      sh9Default.cacheScope = "many-hour-bundles-9-default:svc-1";
      await queryRollup(sh9Default, {
        fromMs: T0,
        toMs: T0 + 9 * HOUR,
        spec,
        manifest: {
          raw: { files: [], complete: true },
          summaries: { files: hourBundles9.sumList, complete: true },
          summaryFirst: true,
        },
      });
      expect(sh9Default.ranges.length).toBeGreaterThan(0);
      expect(sh9Default.log.files).toEqual([]);
    } finally {
      summaryProjectionLimits.wholeBelowBytes = prevLimit;
    }

    // Overflow beyond the idle write queue flushes instead of silently dropping writes.
    clearRollupQueryCache();
    let executed = 0;
    for (let i = 0; i < 8200; i++) {
      writeWhenIdle(async () => {
        executed += 1;
      });
    }
    await flushIdleWrites();
    await new Promise((resolve) => setTimeout(resolve, 0));
    expect(executed).toBe(8200);
  }, 60_000);

  it("prunes bridging day compacts via row_group_spans and prevents double-counting without whole-file reads", async () => {
    rangedReadsOnly();
    const { clearRollupQueryCache } = await import("./rollup-query");
    clearRollupQueryCache();
    // HOURS[0] = T0..T0+HOUR, HOURS[1] = T0+HOUR..T0+2*HOUR
    // Create an 8-hour span starting at h0 = T0 with:
    // - hour_bundle at h0 (HOURS[0]), h2 (T0 + 2*HOUR) -> leaving gap [h1, h2), and h4 (T0 + 4*HOUR) -> leaving gap [h3, h4)
    const h0 = T0;
    const h1 = T0 + HOUR;
    const h2 = T0 + 2 * HOUR;
    const h3 = T0 + 3 * HOUR;
    const h4 = T0 + 4 * HOUR;
    const h0Bundle = HOURS[0];
    const h2Bundle: ManifestFile = {
      ...HOURS[1],
      key: HOURS[1].key.replace("hour_bundle=09-", "hour_bundle=10-"),
      start: new Date(h2).toISOString(),
      end: new Date(h3).toISOString(),
    };
    const h4Bundle: ManifestFile = {
      ...HOURS[1],
      key: HOURS[1].key.replace("hour_bundle=09-", "hour_bundle=12-"),
      start: new Date(h4).toISOString(),
      end: new Date(h4 + HOUR).toISOString(),
    };

    const h0Rows = dimTotal((await decodeRollup(BUFFERS[h0Bundle.key], 300_000))!, "proto");
    const h2Rows = dimTotal((await decodeRollup(BUFFERS[HOURS[1].key], 300_000))!, "proto");

    // 4 row groups (2 rows each) across h0 (already bundled), h1 (gap 1), h2 (bundled), h3 (gap 2):
    const compactKey = `processed/request/year=2027/month=01/day=15/compact=${Math.floor(h0 / 1000)}-${Math.floor((h4 + HOUR) / 1000)}-c4-n8-deadbeef00001111.parquet`;
    const tsData = [
      new Date(h0 + 10_000), new Date(h0 + 20_000),
      new Date(h1 + 10_000), new Date(h1 + 20_000),
      new Date(h2 + 10_000), new Date(h2 + 20_000),
      new Date(h3 + 10_000), new Date(h3 + 20_000),
    ];
    const compactBuf = parquetWriteBuffer({
      codec: "SNAPPY",
      rowGroupSize: 2,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: tsData },
        { name: "status", type: "INT32", data: Array(8).fill(200) },
        { name: "cache", type: "STRING", data: Array(8).fill("HIT") },
        { name: "url", type: "STRING", data: Array(8).fill("/x") },
        { name: "elapsed", type: "INT32", data: Array(8).fill(10) },
        { name: "ip", type: "STRING", data: Array(8).fill("1.1.1.1") },
        { name: "country", type: "STRING", data: Array(8).fill("US") },
        { name: "city", type: "STRING", data: Array(8).fill("Ashburn") },
        { name: "region", type: "STRING", data: Array(8).fill("VA") },
        { name: "pop", type: "STRING", data: Array(8).fill("IAD") },
        { name: "asn", type: "INT32", data: Array(8).fill(13335) },
        { name: "p_type", type: "STRING", data: Array(8).fill("") },
        { name: "method", type: "STRING", data: Array(8).fill("GET") },
        { name: "referer", type: "STRING", data: Array(8).fill("") },
        { name: "ua", type: "STRING", data: Array(8).fill("curl/8") },
        { name: "transport", type: "STRING", data: Array(8).fill("h2") },
        { name: "proto", type: "STRING", data: Array(8).fill("HTTP/2") },
      ],
    });
    const baseBuffers: Record<string, ArrayBuffer> = {
      [h0Bundle.key]: BUFFERS[h0Bundle.key],
      [h2Bundle.key]: BUFFERS[HOURS[1].key],
      [h4Bundle.key]: BUFFERS[HOURS[1].key],
      [compactKey]: compactBuf,
    };

    // Part A: with row_group_spans wholly inside bundled hours (h0 and h2), zero raw reads occur.
    const prunedCompact: ManifestFile = {
      key: compactKey,
      start: new Date(h0).toISOString(),
      end: new Date(h4 + HOUR).toISOString(),
      size: compactBuf.byteLength,
      rows: 8,
      row_group_spans: [
        [h0 + 10_000, h0 + 20_000],
        [h2 + 10_000, h2 + 20_000],
      ],
    };
    const srcPruned = projectingSource(fixtureSource([], baseBuffers), baseBuffers);
    srcPruned.cacheScope = "day-compact-spans-pruned:svc-1";
    const prunedRes = await queryRollup(srcPruned, {
      fromMs: h0,
      toMs: h4 + HOUR,
      residual: INSIGHTS_RESIDUAL,
      manifest: {
        summaries: { files: [h0Bundle, h2Bundle, h4Bundle], complete: true },
        raw: { files: [prunedCompact], complete: true },
        summaryFirst: true,
      },
    });
    expect(prunedRes).not.toBeNull();
    expect(srcPruned.log.files).toEqual([h0Bundle.key, h2Bundle.key, h4Bundle.key]);
    expect(srcPruned.ranges).toEqual([]);
    expect(dimTotal(prunedRes!.rollup, "proto")).toBe(h0Rows + h2Rows + h2Rows);

    // Part B: without row_group_spans on the bridging day-compact, read only the uncovered RGs
    // (h1 and h3) once without downloading whole, and never double-count h0 or h2 rows.
    clearRollupQueryCache();
    const unprunedCompact: ManifestFile = {
      key: compactKey,
      start: new Date(h0).toISOString(),
      end: new Date(h4 + HOUR).toISOString(),
      size: compactBuf.byteLength,
      rows: 8,
    };
    const srcUnpruned = projectingSource(fixtureSource([], baseBuffers), baseBuffers);
    srcUnpruned.cacheScope = "day-compact-interval-clipped:svc-1";
    const clippedRes = await queryRollup(srcUnpruned, {
      fromMs: h0,
      toMs: h4 + HOUR,
      residual: INSIGHTS_RESIDUAL,
      manifest: {
        summaries: { files: [h0Bundle, h2Bundle, h4Bundle], complete: true },
        raw: { files: [unprunedCompact], complete: true },
        summaryFirst: true,
      },
    });
    expect(clippedRes).not.toBeNull();
    expect(srcUnpruned.log.files).toEqual([h0Bundle.key, h2Bundle.key, h4Bundle.key]);
    expect(srcUnpruned.ranges.length).toBeGreaterThan(0);
    // Exact total: h0 (bundled) + 2 rows (h1) + h2 (bundled) + 2 rows (h3) + h4 (bundled)
    expect(dimTotal(clippedRes!.rollup, "proto")).toBe(h0Rows + h2Rows + h2Rows + 4);

    // Day-level compacts (year=.../month=.../day=.../compact=...) spanning only partial/gap
    // intervals must not bypass footer pruning via prefersWholeForWideProjection even above 6 MiB.
    const sevenMiBDayCompact: ManifestFile = {
      key: compactKey,
      start: new Date(h0).toISOString(),
      end: new Date(h4 + HOUR).toISOString(),
      size: 7 * 1024 * 1024,
      rows: 1000,
    };
    expect(prefersWholeForWideProjection(sevenMiBDayCompact, 25, { fromMs: h0 + HOUR, toMs: h4 })).toBe(false);
    expect(
      prefersWholeForWideProjection(sevenMiBDayCompact, 25, {
        fromMs: h0,
        toMs: h4 + HOUR,
        intervals: [{ startMs: h1, endMs: h2 }, { startMs: h3, endMs: h4 }],
      }),
    ).toBe(false);
  });

  it("decodes, merges, serializes, and intersects crawler_ua/ua presence and bytes", async () => {
    const mkBuf = (includeCrawlerUa: boolean) => {
      const rows = [
        {
          bundle: "dim_totals",
          bucket: T0,
          field: includeCrawlerUa ? "ua" : "proto",
          value: includeCrawlerUa ? "crawler_ua" : "dims",
          requests: includeCrawlerUa ? 3 : 10,
          truncated: false,
          resp_bytes_sum: null as number | null,
        },
        ...(includeCrawlerUa
          ? [
              {
                bundle: "crawler_ua",
                bucket: T0,
                field: "ua",
                value: "GPTBot/1.0",
                requests: 3,
                truncated: null as boolean | null,
                resp_bytes_sum: 9000 as number | null,
              },
            ]
          : []),
      ];
      return parquetWriteBuffer({
        kvMetadata: [{ key: "flp_summary", value: "3" }],
        columnData: [
          { name: "bundle", type: "STRING", data: rows.map((r) => r.bundle) },
          { name: "bucket", type: "INT64", data: rows.map((r) => BigInt(r.bucket)) },
          { name: "field", type: "STRING", data: rows.map((r) => r.field) },
          { name: "value", type: "STRING", data: rows.map((r) => r.value) },
          { name: "requests", type: "INT64", data: rows.map((r) => BigInt(r.requests)) },
          { name: "truncated", type: "BOOLEAN", data: rows.map((r) => r.truncated) },
          { name: "resp_bytes_sum", type: "INT64", data: rows.map((r) => (r.resp_bytes_sum == null ? null : BigInt(r.resp_bytes_sum))) },
        ],
      });
    };
    const spec = defineSummarySpec({
      groups: ["crawler_ua", "dim_totals"],
      columns: ["requests", "resp_bytes_sum"],
    });
    const rNew = (await decodeRollup(mkBuf(true), 300_000, spec))!;
    const rLegacy = (await decodeRollup(mkBuf(false), 300_000, spec))!;
    expect(rNew.present?.has("crawler_ua/ua")).toBe(true);
    expect(rollupGroup(rNew, "crawler_ua", "ua")?.get("GPTBot/1.0")).toMatchObject({
      requests: 3,
      respBytes: 9000,
    });

    const roundtripped = deserializeDecodedRollup(serializeDecodedRollup(rNew), spec)!;
    expect(roundtripped.present?.has("crawler_ua/ua")).toBe(true);
    expect(rollupGroup(roundtripped, "crawler_ua", "ua")?.get("GPTBot/1.0")).toMatchObject({
      requests: 3,
      respBytes: 9000,
    });

    const cleanMerged = mergeRollups([rNew, roundtripped]);
    expect(cleanMerged.present?.has("crawler_ua/ua")).toBe(true);
    expect(rollupGroup(cleanMerged, "crawler_ua", "ua")?.get("GPTBot/1.0")).toMatchObject({
      requests: 6,
      respBytes: 18000,
    });

    const mixedMerged = mergeRollups([rNew, rLegacy]);
    expect(mixedMerged.present?.has("crawler_ua/ua")).toBe(false);
    expect(rollupGroup(mixedMerged, "crawler_ua", "ua")).toBeNull();
  });

  it("decodes, merges, and legacy-gates ins_lat/server_region", async () => {
    const mkHistBytes = (usValues: number[]) => {
      const h = new Histogram();
      for (const us of usValues) h.add(us);
      return h.toBytes();
    };
    const mkBuf = async (withRegion: boolean) => {
      const rows = [
        {
          bundle: "dim_totals",
          bucket: 0,
          field: "pop",
          value: "ins_lat",
          requests: 10,
          truncated: false,
          elapsed_count: null as number | null,
          elapsed_hist: null as Uint8Array | null,
        },
        {
          bundle: "ins_lat",
          bucket: 0,
          field: "pop",
          value: "ORD",
          requests: 10,
          truncated: false,
          elapsed_count: 10,
          elapsed_hist: mkHistBytes(Array(10).fill(50_000)),
        },
      ];
      if (withRegion) {
        rows.push(
          {
            bundle: "dim_totals",
            bucket: 0,
            field: "server_region",
            value: "ins_lat",
            requests: 10,
            truncated: false,
            elapsed_count: null,
            elapsed_hist: null,
          },
          {
            bundle: "ins_lat",
            bucket: 0,
            field: "server_region",
            value: "US-Central",
            requests: 10,
            truncated: false,
            elapsed_count: 10,
            elapsed_hist: mkHistBytes(Array(10).fill(80_000)),
          },
        );
      }
      return parquetWriteBuffer({
        kvMetadata: [{ key: "flp_summary", value: "3" }],
        columnData: [
          { name: "bundle", type: "STRING", data: rows.map((r) => r.bundle) },
          { name: "bucket", type: "INT64", data: rows.map((r) => BigInt(r.bucket)) },
          { name: "field", type: "STRING", data: rows.map((r) => r.field) },
          { name: "value", type: "STRING", data: rows.map((r) => r.value) },
          { name: "requests", type: "INT64", data: rows.map((r) => BigInt(r.requests)) },
          { name: "truncated", type: "BOOLEAN", data: rows.map((r) => r.truncated) },
          {
            name: "elapsed_count",
            type: "INT64",
            data: rows.map((r) => (r.elapsed_count == null ? null : BigInt(r.elapsed_count))),
          },
          { name: "elapsed_hist", type: "BYTE_ARRAY", data: rows.map((r) => r.elapsed_hist) },
        ],
      });
    };
    const spec = defineSummarySpec({
      groups: ["ins_lat", "dim_totals"],
      columns: ["requests", "elapsed_count", "elapsed_hist"],
    });
    const rNew = (await decodeRollup(await mkBuf(true), 300_000, spec))!;
    const rLegacy = (await decodeRollup(await mkBuf(false), 300_000, spec))!;
    expect(rNew.present?.has("ins_lat/server_region")).toBe(true);
    expect(rollupGroup(rNew, "ins_lat", "server_region")?.get("US-Central")).toMatchObject({
      requests: 10,
      elapsedCount: 10,
    });

    const roundtripped = deserializeDecodedRollup(serializeDecodedRollup(rNew), spec)!;
    const cleanMerged = mergeRollups([rNew, roundtripped]);
    expect(cleanMerged.present?.has("ins_lat/server_region")).toBe(true);
    expect(rollupGroup(cleanMerged, "ins_lat", "server_region")?.get("US-Central")).toMatchObject({
      requests: 20,
      elapsedCount: 20,
    });

    const mixedMerged = mergeRollups([rNew, rLegacy]);
    expect(mixedMerged.present?.has("ins_lat/server_region")).toBe(false);
    expect(rollupGroup(mixedMerged, "ins_lat", "server_region")).toBeNull();
    expect(mixedMerged.present?.has("ins_lat/pop")).toBe(true);
  });

  it("checks acceptPart before reading residual raw files and reuses base merged cache when all summaries pass", async () => {
    const H0 = Date.UTC(2026, 11, 20, 14, 0, 0);
    const H1 = H0 + HOUR;
    const H2 = H1 + HOUR;
    const sumBuf = parquetWriteBuffer({
      kvMetadata: [{ key: "flp_summary", value: "3" }],
      columnData: [
        { name: "bundle", type: "STRING", data: ["dims", "dim_totals"] },
        { name: "bucket", type: "INT64", data: [BigInt(H0), null] },
        { name: "field", type: "STRING", data: ["proto", "proto"] },
        { name: "value", type: "STRING", data: ["HTTP/2", "dims"] },
        { name: "truncated", type: "BOOLEAN", data: [false, false] },
        { name: "requests", type: "INT64", data: [BigInt(10), BigInt(10)] },
      ],
    });
    const rawBuf = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: 4 }, (_, i) => new Date(H1 + i * 1000)) },
        { name: "proto", type: "STRING", data: Array(4).fill("HTTP/2") },
        { name: "status", type: "INT32", data: Array(4).fill(200) },
      ],
    });
    const h0File: ManifestFile = {
      key: "processed/summary_bundle/request/year=2026/month=12/day=20/hour_bundle=14-c1-n10-h1.parquet",
      start: new Date(H0).toISOString(),
      end: new Date(H1).toISOString(),
      size: sumBuf.byteLength,
      rows: 10,
      etag: `"h-14"`,
      kind: "hour",
      sources: 1,
    };
    const r1File: ManifestFile = {
      key: "processed/request/year=2026/month=12/day=20/hour=15/part-0.parquet",
      start: new Date(H1).toISOString(),
      end: new Date(H2).toISOString(),
      size: rawBuf.byteLength,
      rows: 4,
      etag: `"r-15"`,
    };
    const manifest = {
      raw: { files: [r1File], complete: true },
      summaries: { files: [h0File], complete: true },
      summaryFirst: true,
    };
    const bufs: Record<string, ArrayBuffer> = { [h0File.key]: sumBuf, [r1File.key]: rawBuf };
    const fetched: string[] = [];
    const src = {
      cacheScope: `accept-part-residual-${Math.random().toString(36).slice(2)}`,
      async fetchJson() {
        throw new Error("should not list manifests");
      },
      async fetchFile(key: string) {
        fetched.push(key);
        return { bytes: bufs[key], cached: false };
      },
    };
    // Rejecting via acceptPart must never read the residual raw file.
    const rejected = await queryRollup(src, {
      fromMs: H0,
      toMs: H2,
      residual: INSIGHTS_RESIDUAL,
      manifest,
      acceptPart: () => false,
      acceptPartId: "reject-all",
    });
    expect(rejected).toBeNull();
    expect(fetched).toEqual([h0File.key]);

    // First unfiltered call reads the residual once; a follow-up acceptPart that accepts all
    // summaries must hit baseMergedKey with zero extra residual reads.
    fetched.length = 0;
    const initial = await queryRollup(src, {
      fromMs: H0,
      toMs: H2,
      residual: INSIGHTS_RESIDUAL,
      manifest,
    });
    expect(initial?.rollup.dims.get("proto")?.get("HTTP/2")?.requests).toBe(14);
    expect(fetched).toEqual([r1File.key]);

    fetched.length = 0;
    const accepted = await queryRollup(src, {
      fromMs: H0,
      toMs: H2,
      residual: INSIGHTS_RESIDUAL,
      manifest,
      acceptPart: () => true,
      acceptPartId: "accept-all",
    });
    expect(accepted?.rollup.dims.get("proto")?.get("HTTP/2")?.requests).toBe(14);
    expect(fetched).toEqual([]);
  });
});

describe("mergeRollups slices and serialize round-trip", () => {
  const mkSliceSummary = (opts: {
    t: number;
    pivots?: Array<{
      pivot: string;
      total: number;
      truncated: boolean;
      values: Array<{
        value: string;
        requests: number;
        ips: string[];
        fields: Record<string, Record<string, number>>;
        fieldTotals: Record<string, { count: number; truncated: boolean }>;
      }>;
    }>;
  }): ArrayBuffer => {
    type SliceRow = {
      bundle: string;
      bucket: Date;
      pivot: string | null;
      pivot_value: string | null;
      field: string | null;
      value: string | null;
      truncated: boolean | null;
      count: bigint | null;
      requests: bigint | null;
      resp_bytes_sum: bigint | null;
      status_4xx: bigint | null;
      status_5xx: bigint | null;
      hits: bigint | null;
      miss_requests: bigint | null;
      cache_total: bigint | null;
      cache_state_v2_requests: bigint | null;
      ip_sketch: Uint8Array | null;
    };
    const rows: SliceRow[] = [];
    if (!opts.pivots?.length) {
      rows.push({
        bundle: "overview",
        bucket: new Date(opts.t),
        pivot: null,
        pivot_value: null,
        field: null,
        value: null,
        truncated: null,
        count: null,
        requests: BigInt(1),
        resp_bytes_sum: null,
        status_4xx: null,
        status_5xx: null,
        hits: null,
        miss_requests: null,
        cache_total: null,
        cache_state_v2_requests: null,
        ip_sketch: null,
      });
    }
    for (const p of opts.pivots ?? []) {
      rows.push({
        bundle: "pivot_totals",
        bucket: new Date(opts.t),
        pivot: p.pivot,
        pivot_value: null,
        field: null,
        value: null,
        truncated: p.truncated,
        count: BigInt(p.total),
        requests: null,
        resp_bytes_sum: null,
        status_4xx: null,
        status_5xx: null,
        hits: null,
        miss_requests: null,
        cache_total: null,
        cache_state_v2_requests: null,
        ip_sketch: null,
      });
      for (const s of p.values) {
        const hll = new Hll();
        for (const ip of s.ips) hll.add(ip);
        rows.push({
          bundle: "slice_overview",
          bucket: new Date(opts.t),
          pivot: p.pivot,
          pivot_value: s.value,
          field: null,
          value: null,
          truncated: null,
          count: null,
          requests: BigInt(s.requests),
          resp_bytes_sum: null,
          status_4xx: null,
          status_5xx: null,
          hits: null,
          miss_requests: null,
          cache_total: null,
          cache_state_v2_requests: null,
          ip_sketch: hll.toBytes(),
        });
        rows.push({
          bundle: "slice_ts",
          bucket: new Date(opts.t),
          pivot: p.pivot,
          pivot_value: s.value,
          field: null,
          value: null,
          truncated: null,
          count: null,
          requests: BigInt(s.requests),
          resp_bytes_sum: BigInt(s.requests * 100),
          status_4xx: BigInt(0),
          status_5xx: BigInt(0),
          hits: BigInt(s.requests),
          miss_requests: BigInt(0),
          cache_total: BigInt(s.requests),
          cache_state_v2_requests: BigInt(s.requests),
          ip_sketch: null,
        });
        for (const [field, ft] of Object.entries(s.fieldTotals)) {
          rows.push({
            bundle: "slice_totals",
            bucket: new Date(opts.t),
            pivot: p.pivot,
            pivot_value: s.value,
            field,
            value: null,
            truncated: ft.truncated,
            count: BigInt(ft.count),
            requests: null,
            resp_bytes_sum: null,
            status_4xx: null,
            status_5xx: null,
            hits: null,
            miss_requests: null,
            cache_total: null,
            cache_state_v2_requests: null,
            ip_sketch: null,
          });
        }
        for (const [field, vals] of Object.entries(s.fields)) {
          for (const [val, cnt] of Object.entries(vals)) {
            rows.push({
              bundle: "slice_fields",
              bucket: new Date(opts.t),
              pivot: p.pivot,
              pivot_value: s.value,
              field,
              value: val,
              truncated: null,
              count: BigInt(cnt),
              requests: null,
              resp_bytes_sum: null,
              status_4xx: null,
              status_5xx: null,
              hits: null,
              miss_requests: null,
              cache_total: null,
              cache_state_v2_requests: null,
              ip_sketch: null,
            });
          }
        }
      }
    }
    return parquetWriteBuffer({
      kvMetadata: [{ key: "flp_summary", value: "3" }],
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
        { name: "resp_bytes_sum", type: "INT64", data: rows.map((r) => r.resp_bytes_sum) },
        { name: "status_4xx", type: "INT64", data: rows.map((r) => r.status_4xx) },
        { name: "status_5xx", type: "INT64", data: rows.map((r) => r.status_5xx) },
        { name: "hits", type: "INT64", data: rows.map((r) => r.hits) },
        { name: "miss_requests", type: "INT64", data: rows.map((r) => r.miss_requests) },
        { name: "cache_total", type: "INT64", data: rows.map((r) => r.cache_total) },
        { name: "cache_state_v2_requests", type: "INT64", data: rows.map((r) => r.cache_state_v2_requests) },
        { name: "ip_sketch", type: "BYTE_ARRAY", data: rows.map((r) => r.ip_sketch) },
      ],
    });
  };

  it("merges slices across multiple bundles without mutating inputs and round-trips through serializeDecodedRollup", async () => {
    const t1 = Date.UTC(2027, 0, 15, 8, 0, 0);
    const t2 = t1 + 60_000;
    const spec = defineSummarySpec({
      groups: ["pivot_totals", "slice_overview", "slice_ts", "slice_totals", "slice_fields"],
      columns: [
        "pivot",
        "pivot_value",
        "count",
        "requests",
        "resp_bytes_sum",
        "status_4xx",
        "status_5xx",
        "hits",
        "miss_requests",
        "cache_total",
        "cache_state_v2_requests",
        "ip_sketch",
      ],
    });
    const r1 = (await decodeRollup(
      mkSliceSummary({
        t: t1,
        pivots: [
          {
            pivot: "status",
            total: 5,
            truncated: false,
            values: [
              {
                value: "200",
                requests: 3,
                ips: ["10.0.0.1", "10.0.0.2"],
                fields: { p_type: { vpn: 2 }, ua: { botA: 1 } },
                fieldTotals: {
                  p_type: { count: 2, truncated: false },
                  ua: { count: 1, truncated: false },
                },
              },
              {
                value: "404",
                requests: 2,
                ips: ["10.0.0.3"],
                fields: { p_type: { tor: 1 } },
                fieldTotals: { p_type: { count: 1, truncated: false } },
              },
            ],
          },
          { pivot: "extra", total: 1, truncated: false, values: [] },
        ],
      }),
      300_000,
      spec,
    ))!;
    const r2 = (await decodeRollup(
      mkSliceSummary({
        t: t1,
        pivots: [
          {
            pivot: "status",
            total: 6,
            truncated: true,
            values: [
              {
                value: "200",
                requests: 4,
                ips: ["10.0.0.2", "10.0.0.4"],
                fields: { p_type: { vpn: 1, tor: 2 } },
                fieldTotals: { p_type: { count: 3, truncated: true } },
              },
              {
                value: "500",
                requests: 2,
                ips: ["10.0.0.5"],
                fields: { p_type: { hosting: 2 } },
                fieldTotals: { p_type: { count: 2, truncated: false } },
              },
            ],
          },
        ],
      }),
      300_000,
      spec,
    ))!;
    const r3 = (await decodeRollup(
      mkSliceSummary({
        t: t2,
        pivots: [
          {
            pivot: "status",
            total: 1,
            truncated: false,
            values: [
              {
                value: "200",
                requests: 1,
                ips: ["10.0.0.6"],
                fields: { p_type: { public: 1 } },
                fieldTotals: { p_type: { count: 1, truncated: false } },
              },
            ],
          },
        ],
      }),
      300_000,
      spec,
    ))!;

    const r1Status200 = r1.slices!.get("status")!.values.get("200")!;
    const r1IpCountBefore = r1Status200.ipSketch!.count();
    const r1VpnBefore = r1Status200.fields.get("p_type")!.get("vpn");
    const r1BucketReqBefore = r1Status200.buckets[0].requests;

    const merged = mergeRollups([r1, r2, r3]);
    expect([...merged.slices!.keys()]).toEqual(["status"]);
    const statusPivot = merged.slices!.get("status")!;
    expect(statusPivot.total).toBe(12);
    expect(statusPivot.truncated).toBe(true);
    expect([...statusPivot.values.keys()].sort()).toEqual(["200", "404", "500"]);

    const s200 = statusPivot.values.get("200")!;
    expect(s200.total).toBe(8);
    expect(s200.buckets).toHaveLength(2);
    expect(s200.buckets[0].t).toBe(t1);
    expect(s200.buckets[0].requests).toBe(7);
    expect(s200.buckets[0].bytes).toBe(700);
    expect(s200.buckets[1].t).toBe(t2);
    expect(s200.buckets[1].requests).toBe(1);
    expect(Object.fromEntries(s200.fields.get("p_type")!)).toEqual({ vpn: 3, tor: 2, public: 1 });
    expect(Object.fromEntries(s200.fields.get("ua")!)).toEqual({ botA: 1 });
    expect(s200.fieldTotals.get("p_type")).toBe(6);
    expect(s200.fieldTotals.get("ua")).toBe(1);
    expect([...s200.truncated]).toEqual(["p_type"]);
    expect(s200.ipSketch!.count()).toBe(4);

    expect(r1Status200.ipSketch!.count()).toBe(r1IpCountBefore);
    expect(r1Status200.fields.get("p_type")!.get("vpn")).toBe(r1VpnBefore);
    expect(r1Status200.buckets[0].requests).toBe(r1BucketReqBefore);

    const roundTripped = deserializeDecodedRollup(serializeDecodedRollup(merged), spec)!;
    const rtPivot = roundTripped.slices!.get("status")!;
    expect(rtPivot.total).toBe(12);
    expect(rtPivot.truncated).toBe(true);
    const rt200 = rtPivot.values.get("200")!;
    expect(rt200.total).toBe(8);
    expect(rt200.buckets).toEqual(s200.buckets);
    expect(Object.fromEntries(rt200.fields.get("p_type")!)).toEqual({ vpn: 3, tor: 2, public: 1 });
    expect(Object.fromEntries(rt200.fieldTotals)).toEqual({ p_type: 6, ua: 1 });
    expect([...rt200.truncated]).toEqual(["p_type"]);
    expect(rt200.ipSketch!.count()).toBe(4);

    const legacy = (await decodeRollup(mkSliceSummary({ t: t1 }), 300_000, spec))!;
    expect(mergeRollups([r1, legacy]).slices).toBeUndefined();
    expect(mergeRollups([r1, r2], new Set(["dims/pop"])).slices).toBeUndefined();
  });

  it("tracks rejectedCounts and rejectedKinds and emits one redacted console.warn per replan pass", async () => {
    const hour0 = HOURS.find((f) => at(f) === T0)!;
    const hour1Raw = RAW.filter((f) => at(f) >= T0 + HOUR && at(f) < T0 + 2 * HOUR);
    const openRows = hour1Raw.slice(0, 3).reduce((sum, f) => sum + (f.rows ?? 0), 0);
    const openEndMs = Date.parse(hour1Raw[2].end);
    const openBundle: ManifestFile = {
      key: `processed/summary_bundle/request/sha256=${"a".repeat(64)}/year=2027/month=01/day=15/open_bundle=09-${openEndMs}-c3-n${openRows}-h0123456789abcdef.parquet`,
      start: hour1Raw[0].start,
      end: hour1Raw[2].end,
      rows: openRows,
      size: BUFFERS[hour0.key].byteLength,
    };
    const trailingSummary = WINDOWS.find((f) => at(f) === Date.parse(hour1Raw[3].start))!;
    const dir = hour1Raw[0].key.replace(/(hour=\d{2}\/).*$/, "$1");
    const tags = [...new Set(hour1Raw.map((f) => fnv1a32(f.key.slice(f.key.lastIndexOf("/") + 1))))]
      .sort((x, y) => x - y)
      .map((t) => t.toString(16).padStart(8, "0"))
      .join("");
    const compactStart = Math.min(...hour1Raw.map((f) => Date.parse(f.start) / 1000));
    const compactEnd = Math.max(...hour1Raw.map((f) => Date.parse(f.end) / 1000));
    const compactRows = hour1Raw.reduce((sum, f) => sum + (f.rows ?? 0), 0);
    const compactRaw: ManifestFile = {
      key: `${dir}catalog1/${"0".repeat(64)}/compact=${compactStart}-${compactEnd}-c${hour1Raw.length}-n${compactRows}-${tags}.parquet`,
      start: new Date(compactStart * 1000).toISOString(),
      end: new Date(compactEnd * 1000).toISOString(),
      rows: compactRows,
      size: 1,
    };
    const raw = [...RAW.filter((f) => at(f) < T0 + HOUR), compactRaw];
    const summaries = [hour0, openBundle, trailingSummary];
    const buffers: Record<string, ArrayBuffer> = {
      ...BUFFERS,
      [openBundle.key]: BUFFERS[hour0.key],
    };
    const telemetry: RollupTelemetry[] = [];
    const baseSource = fixtureSource([fixturePage(raw)], buffers, { json: [], files: [] }, [fixturePage(summaries)]);
    const src = {
      ...baseSource,
      cacheScope: "rej-counts-kinds-replan",
      onRollupTelemetry: (t: RollupTelemetry) => telemetry.push(t),
    };
    const warnSpy = vi.spyOn(console, "warn").mockImplementation(() => {});
    try {
      let pass = 0;
      const seenKeys = new Set<string>();
      await queryRollup(src, {
        fromMs: T0,
        toMs: T0 + 2 * HOUR,
        acceptPartId: "assets-v3:test",
        acceptPart: (part) => {
          const id = `${part.present?.size ?? 0}:${pass}`;
          if (pass < 3) {
            pass += 1;
            seenKeys.add(id);
            return false;
          }
          return true;
        },
        describeRejection: () =>
          pass === 1 ? "asset_recipe" : pass === 2 ? "asset_status_recipe" : "source_coverage",
      });
      expect(seenKeys.size).toBe(3);
      expect(telemetry).toHaveLength(1);
      expect(telemetry[0].replanCount).toBe(1);
      expect(telemetry[0].rejectedCount).toBe(3);
      expect(telemetry[0].rejectedCounts).toEqual({
        asset_recipe: 1,
        asset_status_recipe: 1,
        source_coverage: 1,
      });
      expect(telemetry[0].rejectedKinds).toEqual({
        hour: 1,
        open: 1,
        summary: 1,
      });
      expect(warnSpy).toHaveBeenCalledTimes(1);
      const warnMsg = String(warnSpy.mock.calls[0][0]);
      expect(warnMsg).toContain("acceptPartId=assets-v3:test");
      expect(warnMsg).toContain("count=3");
      expect(warnMsg).toContain("asset_recipe=1");
      expect(warnMsg).toContain("asset_status_recipe=1");
      expect(warnMsg).toContain("source_coverage=1");
      expect(warnMsg).toContain("hour=1");
      expect(warnMsg).toContain("open=1");
      expect(warnMsg).toContain("summary=1");
      expect(warnMsg).not.toContain(hour0.key);
      expect(warnMsg).not.toContain(openBundle.key);
      expect(warnMsg).not.toContain(trailingSummary.key);
      expect(warnMsg).not.toContain("sha256=");
    } finally {
      warnSpy.mockRestore();
    }

    const dayTelemetry: RollupTelemetry[] = [];
    const dayWarn = vi.spyOn(console, "warn").mockImplementation(() => {});
    try {
      const dayBase = fixtureSource([fixturePage(RAW)], { ...BUFFERS }, { json: [], files: [] }, [fixturePage(DAY)]);
      const daySrc = {
        ...dayBase,
        cacheScope: "rej-counts-day-missing",
        fetchFile: async (key: string, signal?: AbortSignal, options?: Parameters<typeof dayBase.fetchFile>[2]) => {
          if (key === DAY[0].key) throw new MissingCloudFileError(key);
          return dayBase.fetchFile(key, signal, options);
        },
        onRollupTelemetry: (t: RollupTelemetry) => dayTelemetry.push(t),
      };
      await queryRollup(daySrc, {
        fromMs: at(DAY[0]),
        toMs: Date.parse(DAY[0].end),
      });
      expect(dayTelemetry).toHaveLength(1);
      expect(dayTelemetry[0].rejectedCounts).toEqual({ missing_parts: 1 });
      expect(dayTelemetry[0].rejectedKinds).toEqual({ day: 1 });
      expect(dayWarn).toHaveBeenCalledTimes(1);
      const dayMsg = String(dayWarn.mock.calls[0][0]);
      expect(dayMsg).toContain("acceptPartId=none");
      expect(dayMsg).toContain("missing_parts=1");
      expect(dayMsg).toContain("day=1");
      expect(dayMsg).not.toContain(DAY[0].key);
    } finally {
      dayWarn.mockRestore();
    }
  });
});

describe("summary-first manifest prefetch, residual budget unification, and raw recovery", () => {
  afterEach(() => {
    clearManifestCache();
    clearRollupQueryCache();
  });

  it("unifies the 5 section residuals on DEFAULT_RESIDUAL_MAX_BYTES (256 MiB)", () => {
    expect(DEFAULT_RESIDUAL_MAX_BYTES).toBe(256 * 1024 * 1024);
    expect(PERFORMANCE_RESIDUAL.maxBytes).toBe(DEFAULT_RESIDUAL_MAX_BYTES);
    expect(ORIGIN_RESIDUAL.maxBytes).toBe(DEFAULT_RESIDUAL_MAX_BYTES);
    expect(createOriginFilteredResidual("200").maxBytes).toBe(DEFAULT_RESIDUAL_MAX_BYTES);
    expect(VALUE_SUMMARY_TAB_RESIDUAL.maxBytes).toBe(DEFAULT_RESIDUAL_MAX_BYTES);
    expect(NETWORK_RESIDUAL.maxBytes).toBe(DEFAULT_RESIDUAL_MAX_BYTES);
    expect(POP_HEALTH_RESIDUAL.maxBytes).toBe(DEFAULT_RESIDUAL_MAX_BYTES);
    expect(SHIELDING_PREFLIGHT_RESIDUAL.maxBytes).toBe(DEFAULT_RESIDUAL_MAX_BYTES);
    expect(createNetworkFilteredResidual("200").maxBytes).toBe(DEFAULT_RESIDUAL_MAX_BYTES);
    expect(createNetworkFilteredResidual("200").preferRanges).toBe(true);
    expect(ASSETS_RESIDUAL.maxBytes).toBe(DEFAULT_RESIDUAL_MAX_BYTES);
    expect(ASSETS_STATUS_RESIDUAL.maxBytes).toBe(DEFAULT_RESIDUAL_MAX_BYTES);
  });

  it("fetchSummaryFirstManifest skips raw walks when bundles cover range and splits >24h uncovered spans by day", async () => {
    const startMs = Date.UTC(2026, 11, 20, 0, 0, 0);
    const endMs = startMs + 7 * 24 * HOUR;
    const day = (offset: number): ManifestFile => ({
      key: `processed/summary_bundle/request/day_bundle=${20 + offset}.parquet`,
      start: new Date(startMs + offset * 24 * HOUR).toISOString(),
      end: new Date(startMs + (offset + 1) * 24 * HOUR).toISOString(),
      size: 1024,
      rows: 10,
      kind: "day",
    });

    const fullyCoveredUrls: string[] = [];
    const coveredManifest = await fetchSummaryFirstManifest(
      async (url) => {
        fullyCoveredUrls.push(url);
        return { files: [0, 1, 2, 3, 4, 5, 6].map(day), next_cursor: null, complete: true };
      },
      startMs,
      endMs,
      undefined,
      { allowRawRecovery: true },
    );
    expect(coveredManifest).toMatchObject({
      summaryFirst: true,
      allowRawRecovery: true,
      raw: { files: [], complete: true },
    });
    expect(coveredManifest!.summaries.files).toHaveLength(7);
    expect(fullyCoveredUrls).toHaveLength(1);
    expect(fullyCoveredUrls[0]).toContain("view=summary");

    clearManifestCache();
    const rawUrls: string[] = [];
    const sharedFile: ManifestFile = {
      key: "processed/compact/request/shared.parquet",
      start: new Date(startMs + 23 * HOUR).toISOString(),
      end: new Date(startMs + 25 * HOUR).toISOString(),
      size: 2048,
      rows: 20,
    };
    const partialManifest = await fetchSummaryFirstManifest(
      async (url) => {
        const parsed = new URL(`http://localhost${url}`);
        if (parsed.searchParams.get("view") === "summary") {
          return { files: [3, 4, 5, 6].map(day), next_cursor: null, complete: true };
        }
        rawUrls.push(url);
        return { files: [sharedFile], next_cursor: null, complete: true };
      },
      startMs,
      endMs,
      undefined,
      { allowRawRecovery: true },
    );
    expect(partialManifest).not.toBeNull();
    expect(partialManifest!.summaryFirst).toBe(true);
    expect(partialManifest!.allowRawRecovery).toBe(true);
    expect(partialManifest!.raw.files).toEqual([sharedFile]);
    expect(rawUrls).toHaveLength(3);
    const spans = rawUrls.map((url) => {
      const parsed = new URL(`http://localhost${url}`);
      return [parsed.searchParams.get("from"), parsed.searchParams.get("to")];
    }).sort();
    expect(spans).toEqual([
      ["2026-12-20T00:00:00.000Z", "2026-12-21T00:00:00.000Z"],
      ["2026-12-21T00:00:00.000Z", "2026-12-22T00:00:00.000Z"],
      ["2026-12-22T00:00:00.000Z", "2026-12-23T00:00:00.000Z"],
    ]);

    clearManifestCache();
    expect(
      await fetchSummaryFirstManifest(
        async (url) => {
          if (url.includes("view=summary")) {
            return { files: [3, 4, 5, 6].map(day), next_cursor: null, complete: true };
          }
          throw new IncompleteManifestError("budget");
        },
        startMs,
        endMs,
      ),
    ).toBeNull();
    clearManifestCache();
    expect(
      await fetchSummaryFirstManifest(
        async () => ({ files: [], next_cursor: null, complete: false }),
        startMs,
        endMs,
      ),
    ).toBeNull();
  });

  it("keeps summary+residual plan instead of cliff-falling back to raw when summaries cover part of the range", async () => {
    const smallCapResidual = {
      ...INSIGHTS_RESIDUAL,
      id: "tiny-cap-residual-test",
      maxBytes: 1024,
    };
    const h0 = HOURS[0];
    const hour0Raw: ManifestFile[] = RAW.filter((file) => at(file) < T0 + HOUR).map((file) => ({
      ...file,
      size: 50 * 1024 * 1024,
    }));
    const hour1Raw: ManifestFile[] = RAW.filter((file) => at(file) >= T0 + HOUR).map((file) => ({
      ...file,
      size: 20 * 1024 * 1024,
    }));
    const src = {
      cacheScope: "residual-cliff-partial-summary",
      fetchJson: async () => {
        throw new Error("should not call fetchJson");
      },
      fetchFile: async (key: string) => ({
        bytes: BUFFERS[key],
        cached: false,
      }),
    };
    const partialRes = await queryRollup(src, {
      fromMs: T0,
      toMs: T0 + 2 * HOUR,
      residual: smallCapResidual,
      manifest: {
        raw: { files: [...hour0Raw, ...hour1Raw], complete: true },
        summaries: { files: [h0], complete: true },
      },
    });
    expect(partialRes).not.toBeNull();
    expect(dimTotal(partialRes!.rollup, "proto")).toBe(overall(await decodeAll([h0, HOURS[1]])));

    clearRollupQueryCache();
    const sfRes = await queryRollup(
      { ...src, cacheScope: "residual-cliff-summary-first" },
      {
        fromMs: T0,
        toMs: T0 + 2 * HOUR,
        residual: smallCapResidual,
        manifest: {
          raw: { files: hour1Raw, complete: true },
          summaries: { files: [h0], complete: true },
          summaryFirst: true,
        },
      },
    );
    expect(sfRes).not.toBeNull();
    expect(dimTotal(sfRes!.rollup, "proto")).toBe(overall(await decodeAll([h0, HOURS[1]])));

    clearRollupQueryCache();
    const noSummaryRes = await queryRollup(
      { ...src, cacheScope: "residual-cliff-no-summary" },
      {
        fromMs: T0,
        toMs: T0 + 2 * HOUR,
        residual: smallCapResidual,
        manifest: {
          raw: { files: [...hour0Raw, ...hour1Raw], complete: true },
          summaries: { files: [], complete: true },
        },
      },
    );
    expect(noSummaryRes).toBeNull();

    clearRollupQueryCache();
    const unknownSizeRes = await queryRollup(
      { ...src, cacheScope: "residual-cliff-unknown-size" },
      {
        fromMs: T0,
        toMs: T0 + 2 * HOUR,
        residual: smallCapResidual,
        manifest: {
          raw: { files: [{ ...hour1Raw[0], size: -1 }, ...hour1Raw.slice(1)], complete: true },
          summaries: { files: [h0], complete: true },
          summaryFirst: true,
        },
      },
    );
    expect(unknownSizeRes).toBeNull();
  });

  it("recovers summary-first rejections via healthy bundles or targeted raw fetches only when allowRawRecovery is set", async () => {
    const h0 = HOURS[0];
    const h1 = HOURS[1];
    const rawH0Files: ManifestFile[] = RAW.filter((file) => at(file) < T0 + HOUR);
    const dayStartMs = Date.UTC(2026, 11, 20, 0, 0, 0);
    const dayEndMs = dayStartMs + 24 * HOUR;
    const dayBad: ManifestFile = {
      key: "processed/summary_bundle/request/day_bundle=bad.parquet",
      start: new Date(dayStartMs).toISOString(),
      end: new Date(dayEndMs).toISOString(),
      size: 1024,
      rows: 10,
      kind: "day",
    };
    const dayHours: ManifestFile[] = Array.from({ length: 24 }, (_, idx) => ({
      key: `processed/summary_bundle/request/hour_bundle=20261220-${idx}.parquet`,
      start: new Date(dayStartMs + idx * HOUR).toISOString(),
      end: new Date(dayStartMs + (idx + 1) * HOUR).toISOString(),
      size: BUFFERS[h0.key].byteLength,
      rows: h0.rows,
      kind: "hour",
    }));

    const noRawCalls: string[] = [];
    const recoveredDay = await queryRollup(
      {
        cacheScope: "sf-recover-to-hours",
        fetchJson: async (url) => {
          noRawCalls.push(url);
          throw new Error("must not fetch raw when healthy hours cover rejected day");
        },
        fetchFile: async (key) => {
          if (key === dayBad.key) throw new MissingCloudFileError(key);
          return { bytes: BUFFERS[h0.key], cached: false };
        },
      },
      {
        fromMs: dayStartMs,
        toMs: dayEndMs,
        residual: INSIGHTS_RESIDUAL,
        manifest: {
          raw: { files: [], complete: true },
          summaries: { files: [dayBad, ...dayHours], complete: true },
          summaryFirst: true,
          allowRawRecovery: true,
        },
      },
    );
    expect(recoveredDay).not.toBeNull();
    expect(noRawCalls).toEqual([]);
    expect(dimTotal(recoveredDay!.rollup, "proto")).toBe(overall(await decodeAll([h0])) * 24);

    clearRollupQueryCache();
    clearManifestCache();
    const fetchedUrls: string[] = [];
    let rejectedOnce = false;
    const recoveredRaw = await queryRollup(
      {
        cacheScope: "sf-recover-to-raw-interval",
        fetchJson: async (url) => {
          fetchedUrls.push(url);
          return { files: rawH0Files, next_cursor: null, complete: true };
        },
        fetchFile: async (key) => ({
          bytes: BUFFERS[key],
          cached: false,
        }),
      },
      {
        fromMs: at(h0),
        toMs: Date.parse(h1.end),
        residual: INSIGHTS_RESIDUAL,
        acceptPart: () => {
          if (!rejectedOnce) {
            rejectedOnce = true;
            return false;
          }
          return true;
        },
        acceptPartId: "sf-reject-h0-once",
        manifest: {
          raw: { files: [], complete: true },
          summaries: { files: [h0, h1], complete: true },
          summaryFirst: true,
          allowRawRecovery: true,
        },
      },
    );
    expect(recoveredRaw).not.toBeNull();
    expect(fetchedUrls).toHaveLength(1);
    const recoveredSpan = new URL(`http://localhost${fetchedUrls[0]}`);
    expect([recoveredSpan.searchParams.get("from"), recoveredSpan.searchParams.get("to")]).toEqual([
      new Date(at(h0)).toISOString(),
      new Date(Date.parse(h0.end)).toISOString(),
    ]);
    expect(dimTotal(recoveredRaw!.rollup, "proto")).toBe(overall(await decodeAll([h0, h1])));

    clearRollupQueryCache();
    clearManifestCache();
    const blockedUrls: string[] = [];
    const blocked = await queryRollup(
      {
        cacheScope: "sf-recover-blocked-all",
        fetchJson: async (url) => {
          blockedUrls.push(url);
          return { files: rawH0Files, next_cursor: null, complete: true };
        },
        fetchFile: async (key) => ({ bytes: BUFFERS[key], cached: false }),
      },
      {
        fromMs: at(h0),
        toMs: Date.parse(h1.end),
        residual: INSIGHTS_RESIDUAL,
        acceptPart: () => false,
        acceptPartId: "sf-reject-all",
        rejectWithoutReplan: "all",
        manifest: {
          raw: { files: [], complete: true },
          summaries: { files: [h0, h1], complete: true },
          summaryFirst: true,
          allowRawRecovery: true,
        },
      },
    );
    expect(blocked).toBeNull();
    expect(blockedUrls).toEqual([]);

    clearRollupQueryCache();
    clearManifestCache();
    const extRejected: string[] = [];
    const extUrls: string[] = [];
    const external = await queryRollup(
      {
        cacheScope: "sf-recover-external-callback",
        fetchJson: async (url) => {
          extUrls.push(url);
          return { files: rawH0Files, next_cursor: null, complete: true };
        },
        fetchFile: async (key) => {
          if (key === h0.key) throw new MissingCloudFileError(key);
          return { bytes: BUFFERS[key], cached: false };
        },
      },
      {
        fromMs: at(h0),
        toMs: Date.parse(h1.end),
        residual: INSIGHTS_RESIDUAL,
        manifest: {
          raw: { files: [], complete: true },
          summaries: { files: [h0, h1], complete: true },
          summaryFirst: true,
          allowRawRecovery: true,
        },
        onSummaryRejected: (keys) => extRejected.push(...keys),
      },
    );
    expect(external).toBeNull();
    expect(extRejected).toEqual([h0.key]);
    expect(extUrls).toEqual([]);
  });

  it("reverts high-fanout window summaries (>10 per compact) back to the raw compact in planRollupParts", () => {
    const baseSec = Math.floor(T0 / 1000);
    const rawDir = "processed/request/year=2026/month=12/day=20/hour=00/";
    const sumDir = "processed/summary/request/year=2026/month=12/day=20/hour=00/";
    const makeFanout = (count: number) => {
      const names = Array.from({ length: count }, (_, i) =>
        `${baseSec + i * 60}-${baseSec + (i + 1) * 60}-w${i}-n1`,
      );
      const tags = names
        .map((n) => fnv1a32(`window=${n}.parquet`))
        .sort((a, b) => a - b)
        .map((t) => t.toString(16).padStart(8, "0"))
        .join("");
      const compact: ManifestFile = {
        key: `${rawDir}compact=${baseSec}-${baseSec + count * 60}-c${count}-n${count}-${tags}.parquet`,
        start: new Date(baseSec * 1000).toISOString(),
        end: new Date((baseSec + count * 60) * 1000).toISOString(),
        rows: count,
        size: 1024,
        sources: count,
      };
      const summaries: ManifestFile[] = names.map((n, i) => ({
        key: `${sumDir}summary=${n}.parquet`,
        start: new Date((baseSec + i * 60) * 1000).toISOString(),
        end: new Date((baseSec + (i + 1) * 60) * 1000).toISOString(),
        rows: 1,
        size: 1024,
        kind: "window",
      }));
      return { compact, summaries };
    };

    const ten = makeFanout(10);
    const kept = planRollupParts([ten.compact], ten.summaries, T0, T0 + HOUR, { capWindowFanout: true });
    expect(kept.raw).toEqual([]);
    expect(kept.summaries).toHaveLength(10);

    const eleven = makeFanout(11);
    const reverted = planRollupParts([eleven.compact], eleven.summaries, T0, T0 + HOUR, { capWindowFanout: true });
    expect(reverted.summaries).toEqual([]);
    expect(reverted.raw.map((f) => f.key)).toEqual([eleven.compact.key]);

    const uncapped = planRollupParts([eleven.compact], eleven.summaries, T0, T0 + HOUR);
    expect(uncapped.raw).toEqual([]);
    expect(uncapped.summaries).toHaveLength(11);

    const residualPlan = planRollup([eleven.compact], eleven.summaries, T0, T0 + HOUR, {
      residualBytes: DEFAULT_RESIDUAL_MAX_BYTES,
    });
    expect(residualPlan?.files).toEqual([]);
    expect(residualPlan?.residual?.map((f) => f.key)).toEqual([eleven.compact.key]);
  });

  it("refuses summary-first residual fallback past DEFAULT_RESIDUAL_MAX_BYTES", async () => {
    const h0 = HOURS[0];
    const oversizedRaw: ManifestFile[] = RAW.filter((file) => at(file) >= T0 + HOUR).map((file, i) => ({
      ...file,
      size: i === 0 ? DEFAULT_RESIDUAL_MAX_BYTES + 1024 : 1024,
    }));
    const fetchFile = vi.fn(async (key: string) => ({ bytes: BUFFERS[key], cached: false }));
    clearRollupQueryCache();
    const res = await queryRollup(
      {
        cacheScope: "sf-oversized-residual-capped",
        fetchJson: async () => {
          throw new Error("should not call fetchJson");
        },
        fetchFile,
      },
      {
        fromMs: T0,
        toMs: T0 + 2 * HOUR,
        residual: INSIGHTS_RESIDUAL,
        manifest: {
          raw: { files: oversizedRaw, complete: true },
          summaries: { files: [h0], complete: true },
          summaryFirst: true,
        },
      },
    );
    expect(res).toBeNull();
    expect(fetchFile).not.toHaveBeenCalled();
  });
});

describe("filtered_perf rollup serialization and merge", () => {
  it("round-trips filteredPerf, filteredPerfWaterfall, and filteredPerfSeries across serialize/deserialize/merge", async () => {
    const acc0 = createPerformanceFilteredResidual("200").accumulate(T0, T0 + 300_000);
    const acc1 = createPerformanceFilteredResidual("200").accumulate(T0 + 300_000, T0 + 600_000);
    for (const file of RAW) {
      await acc0.add(BUFFERS[file.key]);
      await acc1.add(BUFFERS[file.key]);
    }
    const r0 = acc0.finish();
    const r1 = acc1.finish();
    const rt0 = deserializeDecodedRollup(serializeDecodedRollup(r0))!;
    const rt1 = deserializeDecodedRollup(serializeDecodedRollup(r1))!;
    const wfKey = JSON.stringify(["200", ""]);
    expect(rt0.filteredPerfWaterfall?.get(wfKey)).toEqual(r0.filteredPerfWaterfall?.get(wfKey));
    expect(rt0.filteredPerfSeries?.get(wfKey)).toEqual(r0.filteredPerfSeries?.get(wfKey));
    const merged = mergeRollups([rt0, rt1]);
    expect(merged.filteredPerfWaterfall?.get(wfKey)?.count).toBe(
      (r0.filteredPerfWaterfall?.get(wfKey)?.count ?? 0) + (r1.filteredPerfWaterfall?.get(wfKey)?.count ?? 0),
    );
    expect(merged.filteredPerfSeries?.get(wfKey)?.size).toBe(
      (r0.filteredPerfSeries?.get(wfKey)?.size ?? 0) + (r1.filteredPerfSeries?.get(wfKey)?.size ?? 0),
    );
    const ttl0 = [...(r0.filteredPerf?.get("status:ttl_bucket")?.values() ?? [])].reduce((s, a) => s + a.requests, 0);
    const ttl1 = [...(r1.filteredPerf?.get("status:ttl_bucket")?.values() ?? [])].reduce((s, a) => s + a.requests, 0);
    const ttlMerged = [...(merged.filteredPerf?.get("status:ttl_bucket")?.values() ?? [])].reduce((s, a) => s + a.requests, 0);
    expect(ttlMerged).toBe(ttl0 + ttl1);
  });
});

describe("round 9 dual-read, minSampleProb forwarding, weightsExact, and epsilon", () => {
  const writeSummary = (
    kvMetadata: { key: string; value: string }[],
    opts: { unsampled?: boolean; v2Requests?: number; requests?: number; includeSlice?: boolean } = {},
  ) => {
    const reqs = opts.requests ?? 10;
    const v2 = opts.v2Requests ?? reqs;
    const rows: Array<{
      bundle: string; bucket: Date; field: string; value: string;
      pivot: string | null; pivot_value: string | null; truncated: boolean | null;
      requests: number | null; v2: number | null; count: number | null;
    }> = [
      { bundle: "time_series", bucket: new Date(T0), field: "", value: "", pivot: null, pivot_value: null, truncated: null, requests: reqs, v2, count: null },
      { bundle: "all_fields", bucket: new Date(T0), field: "status", value: "200", pivot: null, pivot_value: null, truncated: null, requests: null, v2: null, count: reqs },
      { bundle: "field_totals", bucket: new Date(T0), field: "status", value: "", pivot: null, pivot_value: null, truncated: false, requests: null, v2: null, count: reqs },
    ];
    if (opts.unsampled) {
      rows.push({ bundle: "dim_totals", bucket: new Date(T0), field: "!sampling:unsampled_v2", value: "ins_source", pivot: null, pivot_value: null, truncated: false, requests: 0, v2: null, count: null });
    }
    if (opts.includeSlice) {
      rows.push(
        { bundle: "pivot_totals", bucket: new Date(T0), field: "", value: "", pivot: "status", pivot_value: null, truncated: false, requests: null, v2: null, count: reqs },
        { bundle: "slice_ts", bucket: new Date(T0), field: "", value: "", pivot: "status", pivot_value: "200", truncated: null, requests: reqs, v2, count: null },
        { bundle: "slice_fields", bucket: new Date(T0), field: "method", value: "GET", pivot: "status", pivot_value: "200", truncated: null, requests: null, v2: null, count: reqs },
        { bundle: "slice_totals", bucket: new Date(T0), field: "method", value: "", pivot: "status", pivot_value: "200", truncated: false, requests: null, v2: null, count: reqs },
      );
    }
    return parquetWriteBuffer({
      kvMetadata,
      columnData: [
        { name: "bundle", type: "STRING", data: rows.map((r) => r.bundle) },
        { name: "bucket", type: "TIMESTAMP", data: rows.map((r) => r.bucket) },
        { name: "field", type: "STRING", data: rows.map((r) => r.field) },
        { name: "value", type: "STRING", data: rows.map((r) => r.value) },
        { name: "pivot", type: "STRING", data: rows.map((r) => r.pivot) },
        { name: "pivot_value", type: "STRING", data: rows.map((r) => r.pivot_value) },
        { name: "truncated", type: "BOOLEAN", data: rows.map((r) => r.truncated) },
        { name: "requests", type: "DOUBLE", data: rows.map((r) => r.requests) },
        { name: CACHE_V2_COLUMN, type: "DOUBLE", data: rows.map((r) => r.v2) },
        { name: "count", type: "DOUBLE", data: rows.map((r) => r.count) },
      ],
    });
  };

  it("dual-reads flp_summary v3/v4, rejects others, parses minSampleProb, and tracks weightsExact", async () => {
    expect(await decodeRollup(writeSummary([{ key: "flp_summary", value: "2" }]), 300_000)).toBeNull();
    expect(await decodeRollup(writeSummary([{ key: "flp_summary", value: "5" }]), 300_000)).toBeNull();

    const v4Exact = (await decodeRollup(
      writeSummary([
        { key: "flp_summary", value: "4" },
        { key: "flp_summary_min_sample_prob", value: "0.25" },
        { key: "flp_summary_weights_exact", value: "1" },
      ], { includeSlice: true }),
      300_000,
    ))!;
    expect(v4Exact.minSampleProb).toBe(0.25);
    expect(v4Exact.weightsExact).toBe(true);
    expect(v4Exact.present?.has("ins_source/!sampling:unsampled_v2")).toBe(false);

    const v4NoExact = (await decodeRollup(
      writeSummary([
        { key: "flp_summary", value: "4" },
        { key: "flp_summary_min_sample_prob", value: "0.5" },
      ]),
      300_000,
    ))!;
    expect(v4NoExact.minSampleProb).toBe(0.5);
    expect(v4NoExact.weightsExact).toBe(false);

    const v4BadProb = (await decodeRollup(
      writeSummary([
        { key: "flp_summary", value: "4" },
        { key: "flp_summary_min_sample_prob", value: "1" },
        { key: "flp_summary_weights_exact", value: "1" },
      ]),
      300_000,
    ))!;
    expect(v4BadProb.minSampleProb).toBeUndefined();
    expect(v4BadProb.weightsExact).toBe(true);

    const v3Unsampled = (await decodeRollup(
      writeSummary([{ key: "flp_summary", value: "3" }], { unsampled: true }),
      300_000,
    ))!;
    expect(v3Unsampled.minSampleProb).toBeUndefined();
    expect(v3Unsampled.weightsExact).toBe(true);

    // v3 must not trust flp_summary_weights_exact without !sampling:unsampled_v2.
    const v3LegacySampled = (await decodeRollup(
      writeSummary([
        { key: "flp_summary", value: "3" },
        { key: "flp_summary_min_sample_prob", value: "0.1" },
        { key: "flp_summary_weights_exact", value: "1" },
      ]),
      300_000,
    ))!;
    expect(v3LegacySampled.minSampleProb).toBe(0.1);
    expect(v3LegacySampled.weightsExact).toBe(false);

    // mergeRollups takes Math.min(minSampleProb) and ANDs weightsExact.
    const mergedExact = mergeRollups([v4Exact, v3Unsampled]);
    expect(mergedExact.minSampleProb).toBe(0.25);
    expect(mergedExact.weightsExact).toBe(true);

    const mergedMixed = mergeRollups([v4Exact, v3LegacySampled]);
    expect(mergedMixed.minSampleProb).toBe(0.1);
    expect(mergedMixed.weightsExact).toBe(false);

    const rawUnsampled: Rollup = {
      dims: new Map(),
      series: new Map(),
      seriesStepMs: 300_000,
      fields: new Map(),
      truncated: new Set(),
      present: new Set(["ins_source/!sampling:unsampled_v2"]),
    };
    expect(mergeRollups([v4Exact, rawUnsampled]).weightsExact).toBe(true);

    // serialize/deserialize preserves weightsExact.
    expect(deserializeDecodedRollup(serializeDecodedRollup(v4Exact))?.weightsExact).toBe(true);
    expect(deserializeDecodedRollup(serializeDecodedRollup(v3LegacySampled))?.weightsExact).toBe(false);

    // rollupToDecodedSummary forwards minSampleProb on both rollup and slices.
    const summary = rollupToDecodedSummary(v4Exact, T0, T0 + HOUR, [], { slices: true })!;
    expect(summary.rollup.minSampleProb).toBe(0.25);
    expect(summary.slices?.get("status")?.values.get("200")?.rollup.minSampleProb).toBe(0.25);
  });

  it("uses epsilon tolerance for cacheOutcomesKnown and time_series cacheUnknown", async () => {
    expect(cacheOutcomesKnown({ requests: 10, cacheV2Requests: 10 - 5e-10 })).toBe(true);
    expect(cacheOutcomesKnown({ requests: 10, cacheV2Requests: 9.99 })).toBe(false);

    const withinEps = (await decodeRollup(
      writeSummary([{ key: "flp_summary", value: "4" }], { requests: 10, v2Requests: 10 - 5e-10 }),
      300_000,
    ))!;
    expect(withinEps.timeSeries?.[0].cacheUnknown).toBeUndefined();

    const outsideEps = (await decodeRollup(
      writeSummary([{ key: "flp_summary", value: "4" }], { requests: 10, v2Requests: 9 }),
      300_000,
    ))!;
    expect(outsideEps.timeSeries?.[0].cacheUnknown).toBe(10);
  });

  it("reports serialized derived-cache byteLength instead of whole file.size on warm reads", async () => {
    const buf = writeSummary([{ key: "flp_summary", value: "4" }], { requests: 12, v2Requests: 12 });
    const inflatedSize = 4 * 1024 * 1024;
    const key = "processed/summary/request/year=2026/month=12/day=21/hour=10/summary=1797847200-1797847500-u1-n12.parquet";
    const file: ManifestFile = {
      key,
      start: new Date(T0).toISOString(),
      end: new Date(T0 + 300_000).toISOString(),
      size: inflatedSize,
      rows: 12,
      etag: '"warm-bytes-v1"',
    };
    const stored = new Map<string, DerivedFile>();
    const pendingWrites: Promise<unknown>[] = [];
    const source = {
      cacheScope: `warm-bytes-${Math.random().toString(36).slice(2)}`,
      async fetchJson() {
        return { files: [], next_cursor: null, complete: true };
      },
      async fetchFile() {
        return { bytes: buf, cached: false };
      },
      async readDerivedFile(_k: string, id: string) {
        return stored.get(id) ?? null;
      },
      async writeDerivedFile(_k: string, id: string, bytes: ArrayBuffer, meta: string) {
        const p = Promise.resolve().then(() => {
          stored.set(id, { meta, byteLength: bytes.byteLength, bytes: async () => bytes.slice(0) });
        });
        pendingWrites.push(p);
        await p;
      },
    };
    const cold = await readDashboardSummaryViaRollup(source, file, DASHBOARD_SUMMARY_SPEC, T0, T0 + 300_000);
    expect(cold.decoded).not.toBeNull();
    await flushIdleWrites();
    await Promise.all(pendingWrites);
    expect(stored.size).toBe(1);
    const storedBytes = [...stored.values()][0]!.byteLength;
    expect(storedBytes).toBeGreaterThan(0);
    expect(storedBytes).toBeLessThan(inflatedSize);

    clearRollupQueryCache();
    const warm = await readDashboardSummaryViaRollup(source, file, DASHBOARD_SUMMARY_SPEC, T0, T0 + 300_000);
    expect(warm.cached).toBe(true);
    expect(warm.downloadedBytes).toBe(0);
    expect(warm.byteLength).toBe(storedBytes);
    expect(warm.byteLength).toBeLessThan(inflatedSize);
  });

  it("separates residual decode and finish time into decodeMs/mergeMs instead of fetchWaitMs", async () => {
    const rawKey = "processed/request/year=2026/month=12/day=21/hour=10/window=1797847200-1797847500-r1-n5.parquet";
    const rawBuf = new ArrayBuffer(64);
    const rawFile: ManifestFile = {
      key: rawKey,
      start: new Date(T0).toISOString(),
      end: new Date(T0 + 300_000).toISOString(),
      size: rawBuf.byteLength,
      rows: 5,
      etag: '"res-timing-v1"',
    };
    const telemetry: RollupTelemetry[] = [];
    const source = {
      cacheScope: `res-timing-${Math.random().toString(36).slice(2)}`,
      onRollupTelemetry: (sample: RollupTelemetry) => telemetry.push(sample),
      async fetchJson() {
        return { files: [], next_cursor: null, complete: true };
      },
      async fetchFile() {
        return { bytes: rawBuf, cached: true };
      },
    };
    const residual = {
      id: "timing-test-residual",
      columns: ["timestamp"],
      maxBytes: 1024 * 1024,
      keys: new Set(["dims/proto"]),
      accumulate() {
        return {
          async add() {
            await new Promise((resolve) => setTimeout(resolve, 45));
          },
          finish(): Rollup {
            const agg = emptyAgg();
            agg.requests = 5;
            return {
              dims: new Map([["proto", new Map([["h2", agg]])]]),
              series: new Map(),
              seriesStepMs: 300_000,
              fields: new Map(),
              truncated: new Set(),
              present: new Set(["dims/proto"]),
            };
          },
        };
      },
    };
    const res = await queryRollup(source, {
      fromMs: T0,
      toMs: T0 + 300_000,
      residual,
      manifest: {
        raw: { files: [rawFile], complete: true },
        summaries: { files: [], complete: true },
        summaryFirst: false,
      },
    });
    expect(res).not.toBeNull();
    expect(telemetry).toHaveLength(1);
    expect(telemetry[0]!.decodeMs).toBeGreaterThanOrEqual(30);
    expect(telemetry[0]!.fetchWaitMs).toBeLessThan(20);
  });

  it("fetchSummaryFirstManifest records empty fetchedRawIntervals and clears them on catalogGeneration change", async () => {
    const startMs = Date.UTC(2026, 11, 20, 0, 0, 0);
    const midMs = startMs + 24 * HOUR;
    const endMs = startMs + 2 * 24 * HOUR;
    const day0: ManifestFile = {
      key: "processed/summary_bundle/request/day_bundle=20.parquet",
      start: new Date(startMs).toISOString(),
      end: new Date(midMs).toISOString(),
      size: 1024,
      rows: 10,
      kind: "day",
    };

    // Uncovered day with empty raw listing records the empty interval.
    clearManifestCache();
    const emptyManifest = await fetchSummaryFirstManifest(
      async (url) => {
        if (url.includes("view=summary")) {
          return { files: [day0], next_cursor: null, complete: true, catalog_generation: 5 };
        }
        return { files: [], next_cursor: null, complete: true, catalog_generation: 5 };
      },
      startMs,
      endMs,
    );
    expect(emptyManifest?.raw.files).toEqual([]);
    expect(emptyManifest?.fetchedRawIntervals).toEqual([{ startMs: midMs, endMs }]);

    // Generation mismatch between summary and raw clears fetchedRawIntervals.
    clearManifestCache();
    const mismatchManifest = await fetchSummaryFirstManifest(
      async (url) => {
        if (url.includes("view=summary")) {
          return { files: [day0], next_cursor: null, complete: true, catalog_generation: 5 };
        }
        return { files: [], next_cursor: null, complete: true, catalog_generation: 6 };
      },
      startMs,
      endMs,
    );
    expect(mismatchManifest?.fetchedRawIntervals).toBeUndefined();

    // Generation mismatch across raw day chunks clears fetchedRawIntervals.
    clearManifestCache();
    const chunkMismatch = await fetchSummaryFirstManifest(
      async (url) => {
        if (url.includes("view=summary")) {
          return { files: [], next_cursor: null, complete: true };
        }
        const parsed = new URL(`http://localhost${url}`);
        const gen = parsed.searchParams.get("from")?.includes("2026-12-20") ? 7 : 8;
        return { files: [], next_cursor: null, complete: true, catalog_generation: gen };
      },
      startMs,
      endMs,
    );
    expect(chunkMismatch?.fetchedRawIntervals).toBeUndefined();
    expect(chunkMismatch?.rawManifests).toBeUndefined();

    // When raw advances past summary, keep fetchedRawIntervals empty but forward complete rawManifests for worker seeding.
    expect(emptyManifest?.rawManifests).toBeUndefined();
    expect(mismatchManifest?.rawManifests).toEqual([
      {
        from: new Date(midMs).toISOString(),
        to: new Date(endMs).toISOString(),
        manifest: { files: [], complete: true, catalogGeneration: 6 },
      },
    ]);

    // When raw lags behind summary, omit both fetchedRawIntervals and rawManifests.
    clearManifestCache();
    const staleRawManifest = await fetchSummaryFirstManifest(
      async (url) => {
        if (url.includes("view=summary")) {
          return { files: [day0], next_cursor: null, complete: true, catalog_generation: 7 };
        }
        return { files: [], next_cursor: null, complete: true, catalog_generation: 6 };
      },
      startMs,
      endMs,
    );
    expect(staleRawManifest?.fetchedRawIntervals).toBeUndefined();
    expect(staleRawManifest?.rawManifests).toBeUndefined();
  });

  it("fetchSummaryFirstManifest reuses closed-hour summary prefix on reload and lists live open-hour raw files in one call for <=26h", async () => {
    vi.useFakeTimers({ toFake: ["Date"] });
    const stores = new Map<string, Map<string, Response>>();
    vi.stubGlobal("caches", {
      open: async (name: string) => {
        const entries = stores.get(name) ?? new Map<string, Response>();
        stores.set(name, entries);
        return {
          match: async (url: string) => entries.get(String(url))?.clone(),
          put: async (url: string, value: Response) => void entries.set(String(url), value.clone()),
          delete: async (url: string) => entries.delete(String(url)),
        } as unknown as Cache;
      },
      delete: async (name: string) => stores.delete(name),
    });
    try {
      const closedStart = Date.UTC(2026, 10, 5, 0, 5, 0);
      const closedEnd = Date.UTC(2026, 10, 6, 0, 0, 0);
      const coldEnd = Date.UTC(2026, 10, 6, 0, 5, 0);
      vi.setSystemTime(coldEnd);
      const closedBundle: ManifestFile = {
        key: "processed/summary_bundle/request/hour_bundle=23.parquet",
        start: new Date(closedEnd - HOUR).toISOString(),
        end: new Date(closedEnd).toISOString(),
        size: 1024,
        rows: 10,
        kind: "hour",
      };
      const liveOpenFile: ManifestFile = {
        key: "processed/request/year=2026/month=11/day=06/hour=00/window=live-n2.parquet",
        start: new Date(closedEnd + 60_000).toISOString(),
        end: new Date(closedEnd + 7 * 60_000).toISOString(),
        size: 512,
        rows: 2,
      };
      const calls: URLSearchParams[] = [];
      let gen = 100;
      const fetchJson = Object.assign(
        vi.fn(async (url: string) => {
          const params = new URL(url, "http://localhost").searchParams;
          calls.push(params);
          if (params.get("view") === "summary") {
            return { files: [closedBundle], next_cursor: null, complete: true, catalog_generation: gen };
          }
          return {
            files: gen > 100 ? [liveOpenFile] : [],
            next_cursor: null,
            complete: true,
            catalog_generation: gen,
            ...(params.has("since_generation")
              ? { base_generation: Number(params.get("since_generation")), changes: [], summary_partitions: [] }
              : {}),
          };
        }),
        { manifestCacheScope: () => '["prefix-reuse-test","service"]' },
      );

      clearManifestCache();
      await fetchSummaryFirstManifest(fetchJson, closedStart, coldEnd, undefined, {
        reuseClosedSummaryPrefix: true,
      });
      // closedBundle splits uncovered into [00:05, 23:00) and [00:00, 00:05).
      expect(calls.map((c) => c.get("view"))).toEqual(["summary", null, null]);

      // Reload 2 minutes later with a newly arrived live open-hour file.
      gen = 101;
      vi.setSystemTime(coldEnd + 120_001);
      calls.length = 0;
      vi.resetModules();
      const mod = await import("./rollup-query");
      const reloaded = await mod.fetchSummaryFirstManifest(
        fetchJson,
        closedStart + 120_000,
        coldEnd + 120_001,
        undefined,
        { reuseClosedSummaryPrefix: true },
      );
      expect(calls.map((c) => c.get("view"))).toEqual([null, null]);
      expect(calls.every((c) => c.get("since_generation") === "100")).toBe(true);
      expect(reloaded?.summaries.files).toEqual([closedBundle]);
      expect(reloaded?.raw.files).toEqual([liveOpenFile]);
      expect(reloaded?.fetchedRawIntervals).toBeUndefined();

      // When no bundle splits the 24h+1s range across UTC midnight, raw stays one inline request.
      const emptyCalls: URLSearchParams[] = [];
      const emptyFetch = Object.assign(
        vi.fn(async (url: string) => {
          const params = new URL(url, "http://localhost").searchParams;
          emptyCalls.push(params);
          return {
            files: [],
            next_cursor: null,
            complete: true,
            catalog_generation: 10,
            ...(params.has("since_generation")
              ? { base_generation: Number(params.get("since_generation")), changes: [], summary_partitions: [] }
              : {}),
          };
        }),
        { manifestCacheScope: () => '["prefix-reuse-empty-24h","service"]' },
      );
      vi.setSystemTime(coldEnd);
      await mod.fetchSummaryFirstManifest(emptyFetch, closedStart, coldEnd, undefined, {
        reuseClosedSummaryPrefix: true,
      });
      expect(emptyCalls.map((c) => c.get("view"))).toEqual(["summary", null]);
      vi.setSystemTime(coldEnd + 120_001);
      emptyCalls.length = 0;
      await mod.fetchSummaryFirstManifest(emptyFetch, closedStart + 120_000, coldEnd + 120_001, undefined, {
        reuseClosedSummaryPrefix: true,
      });
      expect(emptyCalls.map((c) => c.get("view"))).toEqual([null]);
      expect(emptyCalls[0].get("since_generation")).toBe("10");
    } finally {
      vi.useRealTimers();
      vi.unstubAllGlobals();
    }
  });

  it("reports rejectReason from readDashboardSummaryViaRollup for decode_null, bounds, missing_custom, and slice_bounds", async () => {
    const makeBuf = (
      version: string,
      rows: { bundle: string; bucket: bigint | null; field: string; value: string | null; pivot?: string | null; pivot_value?: string | null; requests?: bigint | null; count?: bigint | null }[],
    ) =>
      parquetWriteBuffer({
        kvMetadata: [{ key: "flp_summary", value: version }],
        columnData: [
          { name: "bundle", type: "STRING", data: rows.map((r) => r.bundle) },
          { name: "bucket", type: "INT64", data: rows.map((r) => r.bucket) },
          { name: "field", type: "STRING", data: rows.map((r) => r.field) },
          { name: "value", type: "STRING", data: rows.map((r) => r.value) },
          { name: "truncated", type: "BOOLEAN", data: rows.map(() => false) },
          { name: "pivot", type: "STRING", data: rows.map((r) => r.pivot ?? null) },
          { name: "pivot_value", type: "STRING", data: rows.map((r) => r.pivot_value ?? null) },
          { name: "requests", type: "INT64", data: rows.map((r) => r.requests ?? null) },
          { name: "count", type: "INT64", data: rows.map((r) => r.count ?? null) },
        ],
      });

    const bufs: Record<string, ArrayBuffer> = {
      v2: makeBuf("2", [{ bundle: "overview", bucket: null, field: "all", value: "all", requests: BigInt(1) }]),
      bounds: makeBuf("3", [{ bundle: "time_series", bucket: BigInt(T0 - 60_000), field: "all", value: "all", requests: BigInt(1) }]),
      custom: makeBuf("3", [{ bundle: "time_series", bucket: BigInt(T0), field: "all", value: "all", requests: BigInt(1) }]),
      sliceBounds: makeBuf("3", [{ bundle: "slice_ts", bucket: BigInt(T0 - 60_000), field: "all", value: "all", pivot: "status", pivot_value: "200", requests: BigInt(1) }]),
    };
    const fileFor = (k: string): ManifestFile => ({
      key: k,
      start: new Date(T0).toISOString(),
      end: new Date(T0 + 300_000).toISOString(),
      size: bufs[k].byteLength,
      rows: 1,
      etag: `"${k}-etag"`,
    });
    const source = {
      cacheScope: `reject-reason-${Math.random().toString(36).slice(2)}`,
      fetchJson: async () => ({ files: [], next_cursor: null, complete: true }),
      fetchFile: async (key: string) => ({ bytes: bufs[key].slice(0), cached: false }),
      hasFile: async () => false,
    };
    const { DASHBOARD_FILTERED_SUMMARY_SPEC } = await import("./engine");

    const rV2 = await readDashboardSummaryViaRollup(source, fileFor("v2"), DASHBOARD_SUMMARY_SPEC, T0, T0 + 300_000);
    expect(rV2.decoded).toBeNull();
    expect(rV2.rejectReason).toBe("decode_null");

    const rBounds = await readDashboardSummaryViaRollup(source, fileFor("bounds"), DASHBOARD_SUMMARY_SPEC, T0, T0 + 300_000);
    expect(rBounds.decoded).toBeNull();
    expect(rBounds.rejectReason).toBe("bounds");

    const rCustom = await readDashboardSummaryViaRollup(
      source,
      fileFor("custom"),
      DASHBOARD_SUMMARY_SPEC,
      T0,
      T0 + 300_000,
      [{ id: "tenant_id", type: "string" }],
    );
    expect(rCustom.decoded).toBeNull();
    expect(rCustom.rejectReason).toBe("missing_custom");

    const rSlice = await readDashboardSummaryViaRollup(
      source,
      fileFor("sliceBounds"),
      DASHBOARD_FILTERED_SUMMARY_SPEC,
      T0,
      T0 + 300_000,
      [],
      undefined,
      { slices: true },
    );
    expect(rSlice.decoded).toBeNull();
    expect(rSlice.rejectReason).toBe("slice_bounds");
  });

  it("decodes flp_ins_source footer metadata identically to ins_source rows and falls back when malformed", async () => {
    const build = (kvExtra: { key: string; value: string }[]) =>
      parquetWriteBuffer({
        codec: "UNCOMPRESSED",
        rowGroupSize: 1,
        kvMetadata: [
          { key: "flp_summary", value: "4" },
          { key: "flp_summary_layout", value: JSON.stringify({ v: 1, rg: [["overview"], ["ins_source"]] }) },
          ...kvExtra,
        ],
        columnData: [
          { name: "bundle", type: "STRING", data: ["overview", "dim_totals"] },
          { name: "bucket", type: "TIMESTAMP", data: [new Date(T0), new Date(T0)] },
          { name: "field", type: "STRING", data: ["", "!sampling:unsampled_v2"] },
          { name: "value", type: "STRING", data: ["", "ins_source"] },
          { name: "truncated", type: "BOOLEAN", data: [false, false] },
          { name: "requests", type: "INT64", data: [BigInt(12), BigInt(0)] },
        ],
      });

    const specWithIns = defineSummarySpec({
      groups: ["overview", "ins_source", "dim_totals"],
      columns: ["requests"],
    });
    const specWithoutIns = defineSummarySpec({
      groups: ["overview"],
      columns: ["requests"],
    });
    const specFilteredIns = defineSummarySpec({
      groups: ["overview", "ins_source", "dim_totals"],
      columns: ["requests"],
      fields: { ins_source: ["method"] },
    });

    const legacy = build([]);
    const withMeta = build([{
      key: "flp_ins_source",
      value: JSON.stringify({ v: 1, f: ["!capture:bounded_v1", "!sampling:unsampled_v2", "method"] }),
    }]);
    const legacyDecoded = (await decodeRollup(legacy, 300_000, specWithIns))!;
    const metaDecoded = (await decodeRollup(withMeta, 300_000, specWithIns))!;
    expect(new Set(metaDecoded.present)).toEqual(new Set([
      "ins_source/!capture:bounded_v1",
      "ins_source/!sampling:unsampled_v2",
      "ins_source/method",
    ]));
    expect(metaDecoded.weightsExact).toBe(true);
    expect(new Set(legacyDecoded.present)).toEqual(new Set(["ins_source/!sampling:unsampled_v2"]));
    expect(legacyDecoded.weightsExact).toBe(true);

    // Respects spec.groups and spec.fields allowlist.
    const filtered = (await decodeRollup(withMeta, 300_000, specFilteredIns))!;
    expect(new Set(filtered.present)).toEqual(new Set(["ins_source/method"]));
    expect(filtered.weightsExact).toBe(false);
    expect(() => (metaDecoded.present! as Set<string>).has("ins_source/method")).not.toThrow();
    const withoutIns = (await decodeRollup(withMeta, 300_000, specWithoutIns))!;
    expect(withoutIns.weightsExact).toBe(false);

    // Empty flp_ins_source is authoritative (never invents unsampled or complete).
    const emptyMeta = build([{ key: "flp_ins_source", value: JSON.stringify({ v: 1, f: [] }) }]);
    const emptyDecoded = (await decodeRollup(emptyMeta, 300_000, specWithIns))!;
    expect(new Set(emptyDecoded.present)).toEqual(new Set());
    expect(emptyDecoded.weightsExact).toBe(false);

    // Malformed flp_ins_source falls back cleanly to the ins_source row group.
    const malformed = build([{ key: "flp_ins_source", value: "{bad" }]);
    const fallbackDecoded = (await decodeRollup(malformed, 300_000, specWithIns))!;
    expect(new Set(fallbackDecoded.present)).toEqual(new Set(legacyDecoded.present));
    expect(fallbackDecoded.weightsExact).toBe(true);

    // End-to-end projection (dropping ins_source row group) decodes byte-identically to legacy.
    const legacyMatch = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: 1,
      kvMetadata: [
        { key: "flp_summary", value: "4" },
        { key: "flp_summary_layout", value: JSON.stringify({ v: 1, rg: [["overview"], ["ins_source"], ["asset_urls"]] }) },
      ],
      columnData: [
        { name: "bundle", type: "STRING", data: ["overview", "dim_totals", "asset_urls"] },
        { name: "bucket", type: "TIMESTAMP", data: [new Date(T0), new Date(T0), new Date(T0)] },
        { name: "field", type: "STRING", data: ["", "!sampling:unsampled_v2", ""] },
        { name: "value", type: "STRING", data: ["", "ins_source", "a".repeat(1200 * 1024)] },
        { name: "truncated", type: "BOOLEAN", data: [false, false, false] },
        { name: "requests", type: "INT64", data: [BigInt(12), BigInt(0), BigInt(1)] },
      ],
    });
    const metaMatch = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: 1,
      kvMetadata: [
        { key: "flp_summary", value: "4" },
        { key: "flp_summary_layout", value: JSON.stringify({ v: 1, rg: [["overview"], ["ins_source"], ["asset_urls"]] }) },
        { key: "flp_ins_source", value: JSON.stringify({ v: 1, f: ["!sampling:unsampled_v2"] }) },
      ],
      columnData: [
        { name: "bundle", type: "STRING", data: ["overview", "dim_totals", "asset_urls"] },
        { name: "bucket", type: "TIMESTAMP", data: [new Date(T0), new Date(T0), new Date(T0)] },
        { name: "field", type: "STRING", data: ["", "!sampling:unsampled_v2", ""] },
        { name: "value", type: "STRING", data: ["", "ins_source", "a".repeat(1200 * 1024)] },
        { name: "truncated", type: "BOOLEAN", data: [false, false, false] },
        { name: "requests", type: "INT64", data: [BigInt(12), BigInt(0), BigInt(1)] },
      ],
    });
    const makeSrc = (buf: ArrayBuffer) => ({
      cacheScope: `r28-e2e-${Math.random().toString(36).slice(2)}`,
      fetchJson: async () => ({ files: [], next_cursor: null, complete: true }),
      fetchFile: async () => ({ bytes: buf.slice(0), cached: false }),
      hasFile: async () => false,
      fetchRange: async (_f: ManifestFile, s: number, e: number) => buf.slice(s, e),
      readDerivedFile: async () => null,
      writeDerivedFile: async () => {},
    });
    const projLegacy = await readSummaryProjection(
      makeSrc(legacyMatch),
      { key: "l.parquet", start: new Date(T0).toISOString(), end: new Date(T0 + 300_000).toISOString(), size: legacyMatch.byteLength, rows: 1, etag: '"l"' },
      specWithIns,
    );
    const projMeta = await readSummaryProjection(
      makeSrc(metaMatch),
      { key: "m.parquet", start: new Date(T0).toISOString(), end: new Date(T0 + 300_000).toISOString(), size: metaMatch.byteLength, rows: 1, etag: '"m"' },
      specWithIns,
    );
    expect(parquetMetadata(projLegacy.parts[0]).row_groups).toHaveLength(2);
    expect(parquetMetadata(projMeta.parts[0]).row_groups).toHaveLength(1);
    const decodedProjLegacy = (await decodeRollup(projLegacy.parts, 300_000, specWithIns))!;
    const decodedProjMeta = (await decodeRollup(projMeta.parts, 300_000, specWithIns))!;
    expect(new Set(decodedProjMeta.present)).toEqual(new Set(decodedProjLegacy.present));
    expect(decodedProjMeta.weightsExact).toBe(decodedProjLegacy.weightsExact);
    expect(decodedProjMeta.overview).toEqual(decodedProjLegacy.overview);
  });

  it("overlays only requested keys in overlayPartKeys without mutating base, leaking fieldTotals, or weakening sampling metadata", () => {
    const base: Rollup = {
      dims: new Map([["proto", new Map([["HTTP/2", { ...emptyAgg(), requests: 100 }]])]]),
      series: new Map(),
      seriesStepMs: 300_000,
      fields: new Map([["method", new Map([["GET", 100]])]]),
      fieldTotals: new Map([["method", 100]]),
      fieldIpSketches: new Map([["ja4", new Map([["old", new Hll()]])]]),
      groups: new Map([
        ["ins_ip", new Map([["ip", new Map([["198.51.100.1", { ...emptyAgg(), count: 3 }]])]])],
      ]),
      truncated: new Set(["ins_ip/ip_ca"]),
      uncutGroups: new Set(["dims/proto"]),
      present: new Set(["dims/proto", "ins_source/!sampling:unsampled_v2", "ins_ip/ip"]),
      weightsExact: true,
      minSampleProb: 1,
    };
    const patchHll = new Hll();
    patchHll.add("198.51.100.9");
    const patch: Rollup = {
      dims: new Map(),
      series: new Map(),
      seriesStepMs: 300_000,
      fields: new Map([["method", new Map([["WRONG", 999]])]]),
      fieldIpSketches: new Map([["ja3", new Map([["j3", patchHll]])]]),
      groups: new Map([
        ["ins_ip", new Map([["ip_ca", new Map([["198.51.100.9", { ...emptyAgg(), requests: 5, elapsedSum: 50 }]])]])],
      ]),
      truncated: new Set(),
      uncutGroups: new Set(["ins_ip/ip_ca", "all_fields_ip/ja3"]),
      present: new Set(["ins_ip/ip_ca", "all_fields_ip/ja3"]),
      weightsExact: false,
      minSampleProb: 0.25,
    };
    const keys = new Set(["ins_ip/ip_ca", "all_fields_ip/ja3"]);
    const merged = overlayPartKeys(base, patch, keys);

    // Base is untouched.
    expect(base.groups?.get("ins_ip")?.has("ip_ca")).toBe(false);
    expect(base.fieldIpSketches?.has("ja3")).toBe(false);
    expect(base.truncated.has("ins_ip/ip_ca")).toBe(true);
    expect(base.present?.has("ins_source/!sampling:unsampled_v2")).toBe(true);
    expect(base.weightsExact).toBe(true);

    // Patched keys replaced; unpatched keys and fieldTotals preserved.
    expect(merged.dims.get("proto")?.get("HTTP/2")?.requests).toBe(100);
    expect(merged.fields.get("method")?.get("GET")).toBe(100);
    expect(merged.fieldTotals?.get("method")).toBe(100);
    expect(merged.groups?.get("ins_ip")?.get("ip")?.get("198.51.100.1")?.count).toBe(3);
    expect(merged.groups?.get("ins_ip")?.get("ip_ca")?.get("198.51.100.9")).toMatchObject({ requests: 5, elapsedSum: 50 });
    expect(merged.fieldIpSketches?.get("ja4")?.has("old")).toBe(true);
    expect(merged.fieldIpSketches?.get("ja3")?.get("j3")?.count()).toBe(1);
    expect(merged.present?.has("ins_ip/ip_ca")).toBe(true);
    expect(merged.uncutGroups?.has("ins_ip/ip_ca")).toBe(true);
    expect(merged.truncated.has("ins_ip/ip_ca")).toBe(false);

    // Uncertified sampled patch must downgrade sampling metadata conservatively.
    expect(merged.present?.has("ins_source/!sampling:unsampled_v2")).toBe(false);
    expect(merged.weightsExact).toBe(false);
    expect(merged.minSampleProb).toBe(0.25);
  });

  it("coalesces overlapping fillMissingGroups patch reads onto one projected read per raw file and resolves clipped/adjacent target intervals", async () => {
    clearRollupQueryCache();
    const startMs = Date.parse("2026-11-26T00:00:00Z");
    const h1End = startMs + 3_600_000;
    const h2End = startMs + 7_200_000;
    const h3End = startMs + 10_800_000;
    const rawKey = "processed/request/year=2026/month=11/day=26/compact=shared-patch.parquet";
    const s1Key = "processed/summary_bundle/request/year=2026/month=11/day=26/hour_bundle=00-c1-n1-h1.parquet";
    const s2Key = "processed/summary_bundle/request/year=2026/month=11/day=26/hour_bundle=01-c1-n1-h2.parquet";
    const s3Key = "processed/summary_bundle/request/year=2026/month=11/day=26/hour_bundle=02-c1-n1-h3.parquet";

    const rowCount = 400;
    const rawBytes = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: 100,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: rowCount }, (_, i) => new Date(startMs + i * 25_000)) },
        { name: "col_a", type: "STRING", data: Array.from({ length: rowCount }, (_, i) => `a-${i}-${"x".repeat(350)}`) },
        { name: "col_b", type: "STRING", data: Array.from({ length: rowCount }, (_, i) => `b-${i}-${"y".repeat(350)}`) },
        { name: "unused_pad", type: "STRING", data: Array.from({ length: rowCount }, (_, i) => `u-${i}-${"z".repeat(1200)}`) },
      ],
    });
    expect(rawBytes.byteLength).toBeGreaterThan(256 * 1024);

    const makeSummary = (presentKeys: string[], marker: string): ArrayBuffer => {
      const entries = ["ins_ip/base", ...presentKeys].map((k) => {
        const [group, field] = k.split("/");
        return { bundle: "dim_totals", field, value: group };
      });
      return parquetWriteBuffer({
        kvMetadata: [{ key: "flp_summary", value: "3" }],
        columnData: [
          { name: "bundle", type: "STRING", data: ["dims", ...entries.map((e) => e.bundle)] },
          { name: "bucket", type: "INT64", data: [BigInt(startMs), ...entries.map(() => null)] },
          { name: "field", type: "STRING", data: ["proto", ...entries.map((e) => e.field)] },
          { name: "value", type: "STRING", data: [marker, ...entries.map((e) => e.value)] },
          { name: "truncated", type: "BOOLEAN", data: [false, ...entries.map(() => false)] },
          { name: "requests", type: "INT64", data: [BigInt(1), ...entries.map(() => null)] },
        ],
      });
    };

    const s1Bytes = makeSummary(["ins_ip/a"], "s1"); // missing b
    const s2Bytes = makeSummary(["ins_ip/b"], "s2"); // missing a
    const s3Bytes = makeSummary(["ins_ip/b"], "s3"); // same missing key as s2, adjacent interval on same raw compact

    const rawFile = {
      key: rawKey,
      start: new Date(startMs).toISOString(),
      end: new Date(h3End).toISOString(),
      size: rawBytes.byteLength,
      rows: rowCount,
      etag: '"etag-shared-patch-1"',
      row_group_spans: [
        [startMs, startMs + 99 * 25_000],
        [startMs + 100 * 25_000, startMs + 199 * 25_000],
        [startMs + 200 * 25_000, startMs + 299 * 25_000],
        [startMs + 300 * 25_000, startMs + 399 * 25_000],
      ] as const,
    };
    const s1File = { key: s1Key, kind: "hour" as const, sources: 1, start: new Date(startMs).toISOString(), end: new Date(h1End).toISOString(), size: s1Bytes.byteLength, rows: 1, etag: '"e-s1"' };
    const s2File = { key: s2Key, kind: "hour" as const, sources: 1, start: new Date(h1End).toISOString(), end: new Date(h2End).toISOString(), size: s2Bytes.byteLength, rows: 1, etag: '"e-s2"' };
    const s3File = { key: s3Key, kind: "hour" as const, sources: 1, start: new Date(h2End).toISOString(), end: new Date(h3End).toISOString(), size: s3Bytes.byteLength, rows: 1, etag: '"e-s3"' };

    const files = new Map<string, ArrayBuffer>([
      [rawKey, rawBytes],
      [s1Key, s1Bytes],
      [s2Key, s2Bytes],
      [s3Key, s3Bytes],
    ]);

    const footerRangeCalls: number[] = [];
    const dataRangeCalls: Array<[number, number]> = [];
    const forKeysCalls: string[][] = [];

    const makePartialResidual = (keys: ReadonlySet<string>): RollupResidual => {
      const cols = ["timestamp"];
      if (keys.has("ins_ip/a")) cols.push("col_a");
      if (keys.has("ins_ip/b")) cols.push("col_b");
      return {
        id: `test-partial:${[...keys].sort().join(",")}`,
        columns: cols,
        maxBytes: 64 * 1024 * 1024,
        preferRanges: true,
        keys,
        forKeys: (requested) => {
          const matched = [...requested].filter((k) => keys.has(k)).sort();
          forKeysCalls.push(matched);
          return matched.length ? makePartialResidual(new Set(matched)) : null;
        },
        accumulate: (ivStart, ivEnd) => {
          const counts = new Map<string, number>();
          return {
            async add(buf) {
              const { rows, columns } = await readColumns(buf, cols);
              const ts = columns.get("timestamp") ?? [];
              for (let i = 0; i < rows; i++) {
                const t = ts[i] instanceof Date ? (ts[i] as Date).getTime() : Number(ts[i]);
                if (!(t >= ivStart && t < ivEnd)) continue;
                for (const key of keys) {
                  counts.set(key, (counts.get(key) ?? 0) + 1);
                }
              }
            },
            finish() {
              const ipFields = new Map<string, Map<string, ReturnType<typeof emptyAgg>>>();
              for (const key of keys) {
                const field = key.split("/")[1];
                ipFields.set(field, new Map([["patched", { ...emptyAgg(), count: counts.get(key) ?? 0 }]]));
              }
              return {
                dims: new Map(),
                series: new Map(),
                seriesStepMs: 300_000,
                fields: new Map(),
                truncated: new Set(),
                groups: new Map([["ins_ip", ipFields]]),
                present: new Set(keys),
                weightsExact: true,
                minSampleProb: 1,
              };
            },
          };
        },
      };
    };

    const fullResidual = makePartialResidual(new Set(["ins_ip/a", "ins_ip/b"]));
    const source = {
      cacheScope: "coalesce-patch-groups-test",
      fetchJson: async () => ({ files: [], complete: true }),
      fetchFile: async (key: string) => ({ bytes: files.get(key)!.slice(0), cached: false }),
      fetchRange: async (file: { key: string }, start: number, end: number) => {
        const buf = files.get(file.key)!;
        if (end === buf.byteLength) footerRangeCalls.push(start);
        else dataRangeCalls.push([start, end]);
        return buf.slice(start, end);
      },
    };

    const res = await queryRollup(source, {
      fromMs: startMs,
      toMs: h3End,
      signal: new AbortController().signal,
      residual: fullResidual,
      fillMissingGroups: "summary-disagreement",
      manifest: {
        raw: { files: [rawFile], complete: true },
        summaries: { files: [s1File, s2File, s3File], complete: true },
        summaryFirst: true,
      },
    });

    expect(res).not.toBeNull();
    expect(res!.rollup.present?.has("ins_ip/a")).toBe(true);
    expect(res!.rollup.present?.has("ins_ip/b")).toBe(true);
    let expectedA = 0;
    let expectedB = 0;
    for (let i = 0; i < rowCount; i++) {
      const t = startMs + i * 25_000;
      if (t >= h1End && t < h3End) expectedA++;
      if (t >= startMs && t < h1End) expectedB++;
    }
    expect(res!.rollup.groups?.get("ins_ip")?.get("a")?.get("patched")?.count).toBe(expectedA);
    expect(res!.rollup.groups?.get("ins_ip")?.get("b")?.get("patched")?.count).toBe(expectedB);
    // One footer probe and one coalesced union read across both patch groups (no overlapping re-fetches).
    expect(footerRangeCalls).toHaveLength(1);
    expect(forKeysCalls.some((keys) => keys.length === 2)).toBe(true);
    const sortedRanges = [...dataRangeCalls].sort((x, y) => x[0] - y[0]);
    for (let i = 1; i < sortedRanges.length; i++) {
      expect(sortedRanges[i][0]).toBeGreaterThanOrEqual(sortedRanges[i - 1][1]);
    }
  });

  it("skips fillMissingGroups raw patch reads when gapBytes exceeds patchMaxBytes even if maxBytes is larger", async () => {
    clearRollupQueryCache();
    const startMs = Date.parse("2026-12-31T00:00:00.000Z");
    const h1End = startMs + 3_600_000;
    const h2End = startMs + 7_200_000;
    const rowCount = 4;
    const rawKey = "processed/request/year=2026/month=12/day=31/compact=patch-cap.parquet";
    const s1Key = "processed/summary_bundle/request/year=2026/month=12/day=31/hour_bundle=00-c1-n1-patch-cap-00.parquet";
    const s2Key = "processed/summary_bundle/request/year=2026/month=12/day=31/hour_bundle=01-c1-n1-patch-cap-01.parquet";
    const rawBuf = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: rowCount }, (_, i) => new Date(startMs + i * 1_800_000)) },
        { name: "status", type: "INT32", data: Array.from({ length: rowCount }, () => 200) },
      ],
    });
    const makeSummaryBuf = (presentKeys: string[], marker: string) => {
      const entries = ["ins_ip/base", ...presentKeys].map((k) => {
        const [group, field] = k.split("/");
        return { bundle: "dim_totals", field, value: group };
      });
      return parquetWriteBuffer({
        kvMetadata: [{ key: "flp_summary", value: "3" }],
        columnData: [
          { name: "bundle", type: "STRING", data: ["dims", ...entries.map((e) => e.bundle)] },
          { name: "bucket", type: "INT64", data: [BigInt(startMs), ...entries.map(() => null)] },
          { name: "field", type: "STRING", data: ["proto", ...entries.map((e) => e.field)] },
          { name: "value", type: "STRING", data: [marker, ...entries.map((e) => e.value)] },
          { name: "truncated", type: "BOOLEAN", data: [false, ...entries.map(() => false)] },
          { name: "requests", type: "INT64", data: [BigInt(1), ...entries.map(() => null)] },
        ],
      });
    };
    const s1Buf = makeSummaryBuf(["ins_ip/a", "ins_ip/b"], "s1");
    const s2Buf = makeSummaryBuf(["ins_ip/a"], "s2");
    const buffers = new Map<string, ArrayBuffer>([[rawKey, rawBuf], [s1Key, s1Buf], [s2Key, s2Buf]]);
    const rawFile = { key: rawKey, start: new Date(startMs).toISOString(), end: new Date(h2End).toISOString(), size: rawBuf.byteLength, rows: rowCount, etag: '"e-raw-cap"' };
    const s1File = { key: s1Key, kind: "hour" as const, sources: 1, start: new Date(startMs).toISOString(), end: new Date(h1End).toISOString(), size: s1Buf.byteLength, rows: 2, etag: '"e-s1-cap"' };
    const s2File = { key: s2Key, kind: "hour" as const, sources: 1, start: new Date(h1End).toISOString(), end: new Date(h2End).toISOString(), size: s2Buf.byteLength, rows: 1, etag: '"e-s2-cap"' };
    const rawFetches: string[] = [];
    const makeResidual = (keys: ReadonlySet<string>): RollupResidual => ({
      id: `patch-cap:${[...keys].sort().join(",")}`,
      columns: ["timestamp", "status"],
      maxBytes: 256 * 1024 * 1024,
      patchMaxBytes: rawBuf.byteLength - 1,
      keys,
      forKeys: (requested) => {
        const matched = [...requested].filter((k) => keys.has(k));
        return matched.length ? makeResidual(new Set(matched)) : null;
      },
      accumulate: () => ({
        add: async () => {},
        finish: () => ({
          dims: new Map(),
          series: new Map(),
          seriesStepMs: 300_000,
          fields: new Map(),
          truncated: new Set(),
          present: new Set(keys),
          weightsExact: true,
          minSampleProb: 1,
        }),
      }),
    });
    const res = await queryRollup(
      {
        cacheScope: "patch-max-bytes-test",
        fetchJson: async () => ({ files: [], complete: true }),
        fetchFile: async (key: string) => {
          if (key === rawKey) rawFetches.push(key);
          return { bytes: buffers.get(key)!.slice(0), cached: false };
        },
        fetchRange: async (file: { key: string }, start: number, end: number) => {
          if (file.key === rawKey) rawFetches.push(file.key);
          return buffers.get(file.key)!.slice(start, end);
        },
      },
      {
        fromMs: startMs,
        toMs: h2End,
        signal: new AbortController().signal,
        residual: makeResidual(new Set(["ins_ip/a", "ins_ip/b"])),
        fillMissingGroups: "summary-disagreement",
        manifest: {
          raw: { files: [rawFile], complete: true },
          summaries: { files: [s1File, s2File], complete: true },
          summaryFirst: true,
        },
      },
    );
    expect(res).not.toBeNull();
    expect(rawFetches).toEqual([]);
    expect(res!.rollup.present?.has("ins_ip/a")).toBe(true);
    expect(res!.rollup.present?.has("ins_ip/b")).toBe(false);
    expect(res!.missingRanges?.has("ins_ip/b")).toBe(true);
  });
});

describe("residual read pipelining", () => {
  it("overlaps fetches with serialized decodes, bounds queued buffers, and propagates decode errors", async () => {
    const startMs = Date.parse("2026-01-01T00:00:00.000Z");
    const files = Array.from({ length: 12 }, (_, i) => ({
      key: `raw/f${i}.parquet`,
      start: new Date(startMs + i * 60_000).toISOString(),
      end: new Date(startMs + (i + 1) * 60_000).toISOString(),
      size: 100,
      rows: 1,
      etag: `"e${i}"`,
    }));
    const rawBuf = new ArrayBuffer(16);
    let inFlightFetches = 0;
    let fetchStartedDuringDecode = false;
    let activeDecodes = 0;
    let maxActiveDecodes = 0;
    let decodedCount = 0;
    let pendingDecodeBuffers = 0;
    let maxPendingDecodeBuffers = 0;
    let releaseFirstDecode!: () => void;
    const firstDecodeBlocked = new Promise<void>((r) => { releaseFirstDecode = r; });
    let markFirstDecodeEntered!: () => void;
    const firstDecodeEntered = new Promise<void>((r) => {
      markFirstDecodeEntered = r;
    });

    const makeResidual = (failOnIndex: number | null) => ({
      id: "pipe-test",
      columns: ["timestamp"],
      keys: new Set(["ins_ip/a"]),
      maxBytes: 1024 * 1024,
      accumulate() {
        return {
          async add() {
            activeDecodes++;
            maxActiveDecodes = Math.max(maxActiveDecodes, activeDecodes);
            decodedCount++;
            try {
              if (decodedCount === 1) {
                markFirstDecodeEntered();
                await firstDecodeBlocked;
              }
              if (failOnIndex !== null && decodedCount === failOnIndex) {
                throw new Error("boom-decode");
              }
            } finally {
              activeDecodes--;
              pendingDecodeBuffers--;
            }
          },
          finish() {
            return {
              dims: new Map(), series: new Map(), seriesStepMs: 300_000,
              fields: new Map(), truncated: new Set<string>(), present: new Set(["ins_ip/a"]),
            };
          },
        };
      },
    });

    const source = {
      cacheScope: "pipe-overlap-test",
      fetchJson: async () => ({ files: [], complete: true }),
      fetchFile: async () => {
        if (activeDecodes > 0) fetchStartedDuringDecode = true;
        inFlightFetches++;
        await Promise.resolve();
        inFlightFetches--;
        pendingDecodeBuffers++;
        maxPendingDecodeBuffers = Math.max(maxPendingDecodeBuffers, pendingDecodeBuffers);
        return { bytes: rawBuf.slice(0), cached: false };
      },
    };

    const runPromise = queryRollup(source, {
      fromMs: startMs,
      toMs: startMs + 12 * 60_000,
      signal: new AbortController().signal,
      residual: makeResidual(null),
      manifest: { raw: { files, complete: true }, summaries: { files: [], complete: true } },
    });
    await Promise.race([
      firstDecodeEntered,
      runPromise.then((v) => {
        throw new Error(`runPromise finished before first decode entered: ${String(v)}`);
      }),
    ]);
    for (let i = 0; i < 20; i++) await Promise.resolve();
    releaseFirstDecode();
    const res = await runPromise;
    expect(res).not.toBeNull();
    expect(decodedCount).toBe(12);
    expect(fetchStartedDuringDecode).toBe(true);
    expect(maxActiveDecodes).toBe(1);
    expect(maxPendingDecodeBuffers).toBeLessThanOrEqual(8 + 8);
    expect(inFlightFetches).toBe(0);

    decodedCount = 0;
    pendingDecodeBuffers = 0;
    const unhandled: unknown[] = [];
    const onUnhandled = (e: unknown) => unhandled.push(e);
    process.on("unhandledRejection", onUnhandled);
    try {
      await expect(queryRollup({
        ...source,
        cacheScope: "pipe-error-test",
        fetchFile: async () => ({ bytes: rawBuf.slice(0), cached: false }),
      }, {
        fromMs: startMs,
        toMs: startMs + 12 * 60_000,
        signal: new AbortController().signal,
        residual: {
          ...makeResidual(2),
          accumulate() {
            return {
              async add() {
                decodedCount++;
                if (decodedCount === 2) throw new Error("boom-decode");
              },
              finish() {
                return {
                  dims: new Map(), series: new Map(), seriesStepMs: 300_000,
                  fields: new Map(), truncated: new Set<string>(), present: new Set(["ins_ip/a"]),
                };
              },
            };
          },
        },
        manifest: { raw: { files, complete: true }, summaries: { files: [], complete: true } },
      })).rejects.toThrow("boom-decode");
      await new Promise((r) => setTimeout(r, 10));
      expect(unhandled).toEqual([]);
      expect(decodedCount).toBe(2);
    } finally {
      process.off("unhandledRejection", onUnhandled);
    }
  });
});
