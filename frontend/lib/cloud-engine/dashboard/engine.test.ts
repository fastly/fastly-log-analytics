// @vitest-environment node
import { describe, expect, it, vi } from "vitest";
import { parquetWriteBuffer } from "hyparquet-writer";
import {
  Aggregator,
  DASHBOARD_FILTERED_SUMMARY_SPEC,
  DASHBOARD_SUMMARY_SPEC,
  clearDashboardMemo,
  runDashboard,
  searchFieldValues,
} from "./engine";
import { summaryProjectionLimits } from "./summary-projection";
import { loadSummaryFixtures } from "./summary-fixtures";
import { getDuckDBEngine } from "./duckdb";
import { fetchManifest } from "./manifest";
import { SNAPSHOT_REUSE_MS } from "./catalog-manifest";
import { readColumns } from "./parquet";
import { wholeFileIdentity } from "./projected-read";
import { parseFilters, serializeFilter, type DashboardFilter } from "./filters";
import {
  fixtureSource,
  fixtureSourceMarker,
  manifestEntry,
  parquetFixture,
  rangedReadsOnly,
  type FixtureRow,
} from "./test-fixtures";

const T0 = Date.parse("2026-10-29T10:00:00Z");
const row = (offsetS: number, extra: Partial<FixtureRow> = {}): FixtureRow => ({
  timestamp: T0 + offsetS * 1000,
  status: 200,
  cache: "HIT",
  resp_bytes: 100,
  host: "a.example",
  country: "US",
  ...extra,
});

describe("runDashboard", () => {
  it("hands the complete manifest and range to the source's cache pruner", async () => {
    const page = { files: [], next_cursor: null, complete: true };
    const source = fixtureSource([page], {});
    const pruneCache = vi.fn(async () => {});
    await runDashboard(
      { ...source, pruneCache },
      { from: "2026-10-29T10:00:00Z", to: "2026-10-29T11:00:00Z" },
    );
    expect(pruneCache).toHaveBeenCalledWith(
      expect.objectContaining({ files: [], complete: true }),
      Date.parse("2026-10-29T10:00:00Z"),
      Date.parse("2026-10-29T11:00:00Z"),
    );
  });

  it("reads <=512 KiB dashboard hour_bundles whole at the 256 KiB global default, projects >512 KiB, and keeps 256 KiB for >8 unbundled files", async () => {
    clearDashboardMemo();
    expect(DASHBOARD_SUMMARY_SPEC.wholeBelowBytes).toBe(512 * 1024);
    expect(DASHBOARD_FILTERED_SUMMARY_SPEC.wholeBelowBytes).toBe(512 * 1024);
    const prevLimit = summaryProjectionLimits.wholeBelowBytes;
    expect(prevLimit).toBe(256 * 1024);
    try {
      const { files, buffers } = loadSummaryFixtures("../dashboard/__fixtures__/summaries");
      const raw08 = files("raw", (e) => e.key.includes("/hour=08/"));
      const hour08 = files("hour", (e) => e.sources === 4 && e.key.includes("hour_bundle=08"))[0];
      const smallHour = { ...hour08, size: 400 * 1024 };
      const smallRange = vi.fn(async () => {
        throw new Error("unexpected footer probe on 400 KiB dashboard hour bundle");
      });
      const smallBase = fixtureSource(
        [{ files: raw08, next_cursor: null, complete: true }],
        buffers,
        undefined,
        [{ files: [smallHour], next_cursor: null, complete: true }],
      );
      const smallFetchFile = vi.spyOn(smallBase, "fetchFile");
      const smallRanged = {
        ...smallBase,
        fetchRange: smallRange,
        readDerivedFile: async () => null,
        writeDerivedFile: async () => {},
      };
      const smallResult = await runDashboard(
        smallRanged,
        {
          from: "2027-01-15T08:00:00Z",
          to: "2027-01-15T09:00:00Z",
        },
      );
      expect(smallResult.totalRequests).toBe(800);
      expect(smallRange).not.toHaveBeenCalled();
      expect(smallFetchFile).toHaveBeenCalledTimes(1);

      clearDashboardMemo();
      const sizedHour = { ...hour08, size: 900 * 1024 };
      const fetchRange = vi.fn(async () => {
        throw new Error("expected footer probe on 900 KiB dashboard hour bundle");
      });
      const base = fixtureSource(
        [{ files: raw08, next_cursor: null, complete: true }],
        buffers,
        undefined,
        [{ files: [sizedHour], next_cursor: null, complete: true }],
      );
      const ranged = {
        ...base,
        fetchRange,
        readDerivedFile: async () => null,
        writeDerivedFile: async () => {},
      };
      const result = await runDashboard(
        ranged,
        {
          from: "2027-01-15T08:00:00Z",
          to: "2027-01-15T09:00:00Z",
        },
      );
      expect(result.totalRequests).toBe(800);
      expect(fetchRange).toHaveBeenCalled();

      summaryProjectionLimits.wholeBelowBytes = 1024 * 1024;
      clearDashboardMemo();
      const largeHour = { ...hour08, size: 2.5 * 1024 * 1024 };
      const largeRange = vi.fn(async () => {
        throw new Error("expected footer probe on 2.5 MiB dashboard hour bundle");
      });
      const largeBase = fixtureSource(
        [{ files: raw08, next_cursor: null, complete: true }],
        buffers,
        undefined,
        [{ files: [largeHour], next_cursor: null, complete: true }],
      );
      const largeRanged = {
        ...largeBase,
        fetchRange: largeRange,
        readDerivedFile: async () => null,
        writeDerivedFile: async () => {},
      };
      const largeResult = await runDashboard(
        largeRanged,
        {
          from: "2027-01-15T08:00:00Z",
          to: "2027-01-15T09:00:00Z",
        },
      );
      expect(largeResult.totalRequests).toBe(800);
      expect(largeRange).toHaveBeenCalled();

      const unbundledRaw = Array.from({ length: 9 }, (_, i) => ({
        ...raw08[0],
        key: `processed/request/year=2027/month=01/day=15/hour=08/window=${1799999900 + i * 300}-${1800000200 + i * 300}-u${i}-n${raw08[0].rows}.parquet`,
        start: new Date(Date.parse("2027-01-15T08:00:00Z") + i * 300_000).toISOString(),
        end: new Date(Date.parse("2027-01-15T08:05:00Z") + i * 300_000).toISOString(),
      }));
      const unbundledBuf = buffers[files("window", (e) => e.key.includes("/hour=08/"))[0].key];
      const unbundledSummaries = unbundledRaw.map((r, i) => ({
        ...r,
        key: `processed/summary/request/year=2027/month=01/day=15/hour=08/summary=${1799999900 + i * 300}-${1800000200 + i * 300}-u${i}-n${raw08[0].rows}.parquet`,
        size: 768 * 1024,
      }));
      const unbundledBuffers = {
        ...Object.fromEntries(unbundledSummaries.map((s) => [s.key, unbundledBuf])),
        ...Object.fromEntries(unbundledRaw.map((r) => [r.key, buffers[raw08[0].key]])),
      };
      const unbundledRange = vi.fn(async () => {
        throw new Error("expected footer probe on >8 unbundled summaries");
      });
      const unbundledBase = fixtureSource(
        [{ files: unbundledRaw, next_cursor: null, complete: true }],
        { ...buffers, ...unbundledBuffers },
        undefined,
        [{ files: unbundledSummaries, next_cursor: null, complete: true }],
      );
      const unbundledRanged = {
        ...unbundledBase,
        fetchRange: unbundledRange,
        readDerivedFile: async () => null,
        writeDerivedFile: async () => {},
      };
      await runDashboard(
        unbundledRanged,
        {
          from: "2027-01-15T08:00:00Z",
          to: "2027-01-15T09:00:00Z",
        },
      );
      expect(unbundledRange).toHaveBeenCalled();

      // At the 256 KiB default, >8 unbundled 400 KiB summaries must not be raised to 512 KiB.
      clearDashboardMemo();
      summaryProjectionLimits.wholeBelowBytes = prevLimit;
      const midSummaries = unbundledSummaries.map((s) => ({ ...s, size: 400 * 1024 }));
      const midRange = vi.fn(async () => {
        throw new Error("expected footer probe on 400 KiB unbundled summary");
      });
      const midBase = fixtureSource(
        [{ files: unbundledRaw, next_cursor: null, complete: true }],
        {
          ...buffers,
          ...Object.fromEntries(midSummaries.map((s) => [s.key, unbundledBuf])),
          ...Object.fromEntries(unbundledRaw.map((r) => [r.key, buffers[raw08[0].key]])),
        },
        undefined,
        [{ files: midSummaries, next_cursor: null, complete: true }],
      );
      const midRanged = {
        ...midBase,
        fetchRange: midRange,
        readDerivedFile: async () => null,
        writeDerivedFile: async () => {},
      };
      await runDashboard(
        midRanged,
        {
          from: "2027-01-15T08:00:00Z",
          to: "2027-01-15T09:00:00Z",
        },
      );
      expect(midRange).toHaveBeenCalled();
    } finally {
      summaryProjectionLimits.wholeBelowBytes = prevLimit;
    }
  });

  it("reads only the hour_bundle= when both hour_bundle= and its constituent summary= files are listed", async () => {
    clearDashboardMemo();
    const { files, buffers } = loadSummaryFixtures("../dashboard/__fixtures__/summaries");
    const raw08 = files("raw", (e) => e.key.includes("/hour=08/"));
    const summaries08 = files("window", (e) => e.key.includes("/hour=08/"));
    const hour08Bundle = files("hour", (e) => e.sources === 4 && e.key.includes("hour_bundle=08"));
    expect(summaries08).toHaveLength(4);
    expect(hour08Bundle).toHaveLength(1);

    const source = fixtureSource(
      [{ files: raw08, next_cursor: null, complete: true }],
      buffers,
      undefined,
      [{ files: [...summaries08, ...hour08Bundle], next_cursor: null, complete: true }],
    );
    const result = await runDashboard(source, {
      from: "2027-01-15T08:00:00Z",
      to: "2027-01-15T09:00:00Z",
    });
    expect(result.totalRequests).toBe(800);
    expect(source.log.files).toEqual([hour08Bundle[0].key]);
  });

  const rows = [
    row(5),
    row(10, { cache: "MISS", host: "b.example", resp_bytes: 50 }),
    row(70, { status: 404, country: null }),
    row(75, { status: 503, cache: null, resp_bytes: null }),
    row(7200),
  ];

  it("decodes real Parquet bytes and aggregates exactly within the range", async () => {
    const key = "pq/a.parquet";
    const source = fixtureSource(
      [
        {
          files: [
            manifestEntry(
              key,
              "2026-10-29T10:00:00Z",
              "2026-10-29T10:05:00Z",
              5,
            ),
          ],
          next_cursor: null,
          complete: true,
        },
      ],
      { [key]: await parquetFixture(rows) },
    );
    const result = await runDashboard(source, {
      from: "2026-10-29T10:00:00Z",
      to: "2026-10-29T10:03:00Z",
    });
    expect(result.totalRequests).toBe(4);
    expect(result.buckets).toEqual([
      {
        t: T0,
        requests: 2,
        bytes: 150,
        s4xx: 0,
        s5xx: 0,
        hits: 1,
        misses: 1,
        cacheRows: 2,
      },
      {
        t: T0 + 60_000,
        requests: 2,
        bytes: 100,
        s4xx: 1,
        s5xx: 1,
        hits: 1,
        misses: 0,
        cacheRows: 1,
      },
    ]);
    expect(result.cards.host).toMatchObject({
      total: 4,
      distinct: 2,
      top: [
        { value: "a.example", count: 3 },
        { value: "b.example", count: 1 },
      ],
    });
    expect(result.cards.country.total).toBe(3);
    expect(result.cards.edge.total).toBe(0);
    expect(result.cards.url.total).toBe(0);
    expect(result.stats).toMatchObject({
      listed: 1,
      fetched: 1,
      cached: 0,
      rows: 5,
    });
  });

  it("keeps 24 file fetches in flight by default", async () => {
    const keys = Array.from({ length: 30 }, (_, i) => `pq/${i}.parquet`);
    const bytes = await parquetFixture([row(5)]);
    const source = fixtureSource(
      [
        {
          files: keys.map((k) =>
            manifestEntry(k, "2026-10-29T10:00:00Z", "2026-10-29T10:05:00Z", 1),
          ),
          next_cursor: null,
          complete: true,
        },
      ],
      Object.fromEntries(keys.map((k) => [k, bytes])),
    );
    let inFlight = 0;
    let peak = 0;
    const fetchFile: typeof source.fetchFile = async (...args) => {
      peak = Math.max(peak, ++inFlight);
      await new Promise((r) => setTimeout(r, 5));
      inFlight--;
      return source.fetchFile(...args);
    };
    await runDashboard(
      { ...source, fetchFile },
      { from: "2026-10-29T10:00:00Z", to: "2026-10-29T10:03:00Z" },
    );
    expect(peak).toBe(24);
  });

  it("probes browser caches for every file before network lanes bound it", async () => {
    const keys = Array.from({ length: 40 }, (_, i) => `pq/${i}.parquet`);
    const bytes = await parquetFixture([row(5)]);
    const source = fixtureSource(
      [
        {
          files: keys.map((k) =>
            manifestEntry(k, "2026-10-29T10:00:00Z", "2026-10-29T10:05:00Z", 1),
          ),
          next_cursor: null,
          complete: true,
        },
      ],
      Object.fromEntries(keys.map((k) => [k, bytes])),
    );
    let inFlight = 0;
    let peak = 0;
    await runDashboard(
      {
        ...source,
        hasFile: async () => {
          peak = Math.max(peak, ++inFlight);
          await new Promise((r) => setTimeout(r, 5));
          inFlight--;
          return false;
        },
      },
      { from: "2026-10-29T10:00:00Z", to: "2026-10-29T10:03:00Z" },
    );
    expect(peak).toBe(40);
  });

  it("starts fetching a cache miss while other files are still being probed", async () => {
    const bytes = await parquetFixture([row(5)]);
    const source = fixtureSource(
      [
        {
          files: [
            manifestEntry("fast", "2026-10-29T10:01:00Z", "2026-10-29T10:02:00Z", 1),
            manifestEntry("slow", "2026-10-29T10:00:00Z", "2026-10-29T10:01:00Z", 1),
          ],
          next_cursor: null,
          complete: true,
        },
      ],
      { fast: bytes, slow: bytes },
    );
    let releaseSlowProbe!: () => void;
    const slowProbeGate = new Promise<void>((resolve) => {
      releaseSlowProbe = resolve;
    });
    let slowProbeSettled = false;
    let fastFetchedBeforeSlowProbeSettled = false;
    await runDashboard(
      {
        ...source,
        hasFile: async (key: string) => {
          if (key === "slow") {
            await slowProbeGate;
            slowProbeSettled = true;
          }
          return false;
        },
        fetchFile: async (key, signal, mode) => {
          if (key === "fast") {
            fastFetchedBeforeSlowProbeSettled = !slowProbeSettled;
            releaseSlowProbe();
          }
          return source.fetchFile(key, signal, mode);
        },
      },
      { from: "2026-10-29T10:00:00Z", to: "2026-10-29T10:03:00Z" },
    );
    expect(fastFetchedBeforeSlowProbeSettled).toBe(true);
  });

  it("fetches network misses newest first at high priority", async () => {
    const hours = ["07", "08", "09", "10"];
    const keys = hours.map((h) => `pq/${h}.parquet`);
    const bytes = await parquetFixture([row(5)]);
    const source = fixtureSource(
      [
        {
          files: hours.map((h, i) =>
            manifestEntry(keys[i], `2026-10-29T${h}:00:00Z`, `2026-10-29T${h}:05:00Z`, 1),
          ),
          next_cursor: null,
          complete: true,
        },
      ],
      Object.fromEntries(keys.map((k) => [k, bytes])),
    );
    const order: string[] = [];
    const priorities = new Set<unknown>();
    await runDashboard(
      {
        ...source,
        fetchFile: async (key, signal, mode) => {
          order.push(key);
          priorities.add(mode?.priority);
          return source.fetchFile(key, signal, mode);
        },
      },
      {
        from: "2026-10-29T07:00:00Z",
        to: "2026-10-29T10:03:00Z",
        concurrency: 1,
      },
    );
    expect(order).toEqual([...keys].reverse());
    expect([...priorities]).toEqual(["high"]);
  });

  const cacheRaceSource = async (opfsKeys: readonly string[] = []) => {
    const net = Array.from({ length: 6 }, (_, i) => `net-${i}`);
    const local = Array.from({ length: 3 }, (_, i) => `local-${i}`);
    const keys = [...net, ...local, ...opfsKeys];
    const bytes = await parquetFixture([row(5)]);
    const base = fixtureSource(
      [
        {
          files: keys.map((k) =>
            manifestEntry(k, "2026-10-29T10:00:00Z", "2026-10-29T10:05:00Z", 1),
          ),
          next_cursor: null,
          complete: true,
        },
      ],
      {},
    );
    const events: string[] = [];
    const hitCount = local.length + opfsKeys.length;
    const slowNetwork = async () => {
      const deadline = Date.now() + 1000;
      while (
        Date.now() < deadline &&
        events.filter((e) => e.startsWith("cache:") || e.startsWith("opfs:"))
          .length < hitCount
      ) {
        await new Promise((r) => setTimeout(r, 5));
      }
    };
    const source = {
      ...base,
      readRollup: undefined,
      writeRollup: undefined,
      hasFile: async (key: string) => key.startsWith("local-"),
      hasPersistentFile: async (file: { key: string }) =>
        file.key.startsWith("opfs-"),
      fetchFile: async (key: string) => {
        if (key.startsWith("local-")) {
          events.push(`cache:${key}`);
          return { bytes: bytes.slice(0), cached: true };
        }
        await slowNetwork();
        events.push(`net:${key}`);
        return { bytes: bytes.slice(0), cached: false };
      },
    };
    return { source, events, slowNetwork, bytes, local };
  };

  it("serves browser-cache hits without queueing behind network fetches", async () => {
    const { source, events, local } = await cacheRaceSource();
    const result = await runDashboard(source, {
      from: "2026-10-29T10:00:00Z",
      to: "2026-10-29T10:03:00Z",
      concurrency: 2,
    });
    expect(result.totalRequests).toBe(9);
    expect(result.stats).toMatchObject({ cached: 3, fetched: 6 });
    expect(events.slice(0, local.length).sort()).toEqual(
      local.map((k) => `cache:${k}`),
    );
  });

  it("drops a browser-cache hit that resolves after a cache epoch change", async () => {
    const { source } = await cacheRaceSource();
    const delivered: string[] = [];
    const run = runDashboard(
      {
        ...source,
        fetchFile: async (key: string, ...rest: unknown[]) => {
          const read = await (
            source.fetchFile as (
              ...a: unknown[]
            ) => Promise<{ bytes: ArrayBuffer; cached: boolean }>
          )(key, ...rest);
          if (key === "local-0") void getDuckDBEngine().reset();
          delivered.push(key);
          return read;
        },
      },
      {
        from: "2026-10-29T10:00:00Z",
        to: "2026-10-29T10:03:00Z",
        concurrency: 2,
      },
    );
    await expect(run).rejects.toThrow(/generation expired/);
    expect(delivered).toContain("local-0");
    // At most the two in-flight network reads finish; no queued file starts.
    expect(
      delivered.filter((k) => k.startsWith("net-")).length,
    ).toBeLessThanOrEqual(2);
  });

  it("opens browser-cache and OPFS hits without a network probe or slot", async () => {
    const { source, events, slowNetwork, bytes, local } = await cacheRaceSource(
      ["opfs-0"],
    );
    const result = await runDashboard(
      {
        ...source,
        openParquet: async (file) => {
          if (file.key.startsWith("opfs-")) {
            events.push(`opfs:${file.key}`);
            return { kind: "buffer", bytes: bytes.slice(0), cached: true };
          }
          events.push(`probe:${file.key}`);
          await slowNetwork();
          return { kind: "http", url: `https://x/${file.key}`, cached: false };
        },
      },
      {
        from: "2026-10-29T10:00:00Z",
        to: "2026-10-29T10:03:00Z",
        concurrency: 2,
      },
    );
    expect(result.totalRequests).toBe(10);
    expect(events.some((e) => e.startsWith("probe:local-"))).toBe(false);
    const firstProbeDone = events.findIndex((e) => e.startsWith("net:"));
    const hits = events
      .map((e, i) => [e, i] as const)
      .filter(([e]) => e.startsWith("cache:") || e.startsWith("opfs:"));
    expect(hits.map(([e]) => e).sort()).toEqual(
      [...local.map((k) => `cache:${k}`), "opfs:opfs-0"].sort(),
    );
    expect(hits.every(([, i]) => i < firstProbeDone)).toBe(true);
  });

  it("treats a missing column as no samples and counts cached files", async () => {
    const buffers = {
      a: await parquetFixture(rows, ["host"]),
      b: await parquetFixture([row(20)]),
    };
    const source = fixtureSource(
      [
        {
          files: [
            manifestEntry(
              "a",
              "2026-10-29T10:00:00Z",
              "2026-10-29T10:05:00Z",
              5,
            ),
            manifestEntry(
              "b",
              "2026-10-29T10:00:00Z",
              "2026-10-29T10:05:00Z",
              1,
            ),
          ],
          next_cursor: null,
          complete: true,
        },
      ],
      buffers,
    );
    const first = await runDashboard(source, {
      from: "2026-10-29T10:00:00Z",
      to: "2026-10-29T10:03:00Z",
      concurrency: 1,
    });
    expect(first.cards.host.total).toBe(1);
    const second = await runDashboard(source, {
      from: "2026-10-29T10:00:00Z",
      to: "2026-10-29T10:03:00Z",
    });
    expect(second.stats).toMatchObject({ fetched: 0, cached: 2 });
  });

  it("counts every HIT* CDN cache state as a CDN hit", async () => {
    const states = ["HIT", "HIT-STALE", "MISS", null];
    const keys = states.map((_, i) => `cdn-${i}`);
    const bytes = await parquetFixture([row(20)]);
    const source = fixtureSource(
      [
        {
          files: keys.map((key) =>
            manifestEntry(
              key,
              "2026-10-29T10:00:00Z",
              "2026-10-29T10:05:00Z",
              1,
            ),
          ),
          next_cursor: null,
          complete: true,
        },
      ],
      Object.fromEntries(keys.map((key) => [key, bytes])),
    );
    const fetchFile = source.fetchFile.bind(source);
    source.fetchFile = async (key, signal) => ({
      ...(await fetchFile(key, signal)),
      cdn: states[keys.indexOf(key)],
    });
    const result = await runDashboard(source, {
      from: "2026-10-29T10:00:00Z",
      to: "2026-10-29T10:05:00Z",
    });
    expect(result.stats.cdnHits).toBe(2);
  });

  it("reuses persisted per-file rollups for interior files and only fetches newly added files", async () => {
    const buffers = {
      f1: await parquetFixture([
        row(10, { host: "a.example", country: "US", resp_bytes: 120 }),
        row(20, {
          host: "b.example",
          country: "DE",
          status: 404,
          cache: "MISS",
          resp_bytes: 80,
        }),
      ]),
      f2: await parquetFixture([
        row(75, {
          host: "a.example",
          country: "CA",
          status: 503,
          resp_bytes: 200,
        }),
      ]),
      f3: await parquetFixture([
        row(130, { host: "c.example", country: "US", resp_bytes: 300 }),
      ]),
    };
    const pages = [
      {
        files: [
          manifestEntry(
            "f1",
            "2026-10-29T10:00:00Z",
            "2026-10-29T10:01:00Z",
            2,
          ),
          manifestEntry(
            "f2",
            "2026-10-29T10:01:00Z",
            "2026-10-29T10:02:00Z",
            1,
          ),
        ],
        next_cursor: null,
        complete: true,
      },
    ];
    const source = fixtureSource(pages, buffers);
    const first = await runDashboard(source, {
      from: "2026-10-29T10:00:00Z",
      to: "2026-10-29T10:05:00Z",
      concurrency: 1,
    });
    expect(first.stats).toMatchObject({
      listed: 2,
      fetched: 2,
      cached: 0,
      rows: 3,
    });
    expect([...source.log.files].sort()).toEqual(["f1", "f2"]);

    pages[0] = {
      files: [
        manifestEntry("f1", "2026-10-29T10:00:00Z", "2026-10-29T10:01:00Z", 2),
        manifestEntry("f2", "2026-10-29T10:01:00Z", "2026-10-29T10:02:00Z", 1),
        manifestEntry("f3", "2026-10-29T10:02:00Z", "2026-10-29T10:03:00Z", 1),
      ],
      next_cursor: null,
      complete: true,
    };
    vi.useFakeTimers({ toFake: ["Date"] });
    vi.setSystemTime(Date.now() + SNAPSHOT_REUSE_MS);
    let second;
    try {
      second = await runDashboard(source, {
        from: "2026-10-29T10:00:00Z",
        to: "2026-10-29T10:05:00Z",
        concurrency: 1,
      });
    } finally {
      vi.useRealTimers();
    }
    expect(second.stats).toMatchObject({
      listed: 3,
      fetched: 1,
      cached: 2,
      rows: 4,
    });
    expect([...source.log.files].sort()).toEqual(["f1", "f2", "f3"]);

    const coldSource = fixtureSource(pages, buffers);
    const cold = await runDashboard(coldSource, {
      from: "2026-10-29T10:00:00Z",
      to: "2026-10-29T10:05:00Z",
      concurrency: 1,
    });
    expect(second.totalRequests).toBe(cold.totalRequests);
    expect(second.hasBytes).toBe(cold.hasBytes);
    expect(second.buckets).toEqual(cold.buckets);
    const unordered = (cards: typeof cold.cards) =>
      Object.fromEntries(
        Object.entries(cards).map(([field, card]) => [
          field,
          card.all
            ? {
                ...card,
                all: [...card.all].sort((a, b) =>
                  String(a.value).localeCompare(String(b.value)),
                ),
              }
            : card,
        ]),
      );
    expect(unordered(second.cards)).toEqual(unordered(cold.cards));
  });

  it("combines boundary-file DuckDB queries with interior-file rollups without re-fetching", async () => {
    const buffers = {
      boundary: await parquetFixture([
        row(10, { host: "edge.example", country: "US" }),
        row(240, { host: "late.example", country: "FR" }),
      ]),
      interior: await parquetFixture([
        row(30, { host: "core.example", country: "US" }),
      ]),
    };
    const source = fixtureSource(
      [
        {
          files: [
            manifestEntry(
              "boundary",
              "2026-10-29T10:00:00Z",
              "2026-10-29T10:05:00Z",
              2,
            ),
            manifestEntry(
              "interior",
              "2026-10-29T10:00:00Z",
              "2026-10-29T10:01:00Z",
              1,
            ),
          ],
          next_cursor: null,
          complete: true,
        },
      ],
      buffers,
    );
    const narrow = await runDashboard(source, {
      from: "2026-10-29T10:00:00Z",
      to: "2026-10-29T10:03:00Z",
      concurrency: 1,
    });
    expect(narrow.totalRequests).toBe(2);
    expect(narrow.stats).toMatchObject({
      listed: 2,
      fetched: 2,
      cached: 0,
      rows: 3,
    });
    expect(source.log.files).toEqual(["boundary", "interior"]);

    const wide = await runDashboard(source, {
      from: "2026-10-29T10:00:00Z",
      to: "2026-10-29T10:05:00Z",
      concurrency: 1,
    });
    expect(wide.totalRequests).toBe(3);
    expect(wide.stats).toMatchObject({
      listed: 2,
      fetched: 0,
      cached: 2,
      rows: 3,
    });
    expect(source.log.files).toEqual(["boundary", "interior"]);

    const reloadProgress = vi.fn();
    const reloadedSource = {
      ...source,
      cacheScope: "reloaded-worker",
    };
    const narrowReload = await runDashboard(reloadedSource, {
      from: "2026-10-29T10:00:00Z",
      to: "2026-10-29T10:03:00Z",
      concurrency: 1,
      onProgress: reloadProgress,
    });
    expect(narrowReload.totalRequests).toBe(2);
    expect(narrowReload.stats).toMatchObject({
      listed: 2,
      fetched: 0,
      cached: 2,
      rows: 3,
    });
    expect(reloadProgress).not.toHaveBeenCalled();

    let fakeClock = 1_000;
    const slowCachedProgress = vi.fn();
    await runDashboard(reloadedSource, {
      from: "2026-10-29T10:00:00Z",
      to: "2026-10-29T10:05:00Z",
      concurrency: 1,
      now: () => {
        const current = fakeClock;
        fakeClock += 300;
        return current;
      },
      onProgress: slowCachedProgress,
    });
    expect(slowCachedProgress).toHaveBeenCalled();
    for (const [progress] of slowCachedProgress.mock.calls) {
      expect(progress).toMatchObject({ toFetch: 0, toDecode: 0, done: 0 });
    }
    expect(slowCachedProgress).toHaveBeenLastCalledWith(
      expect.objectContaining({ cached: 2, toFetch: 0, toDecode: 0, done: 0 }),
    );
  });

  it("reports no file work on a warm run where every rollup is cached", async () => {
    const buffers = {
      a: await parquetFixture([row(10)]),
      b: await parquetFixture([row(70)]),
      c: await parquetFixture([row(130)]),
    };
    const source = fixtureSource(
      [
        {
          files: [
            manifestEntry(
              "a",
              "2026-10-29T10:00:00Z",
              "2026-10-29T10:01:00Z",
              1,
            ),
            manifestEntry(
              "b",
              "2026-10-29T10:01:00Z",
              "2026-10-29T10:02:00Z",
              1,
            ),
            manifestEntry(
              "c",
              "2026-10-29T10:02:00Z",
              "2026-10-29T10:03:00Z",
              1,
            ),
          ],
          next_cursor: null,
          complete: true,
        },
      ],
      buffers,
    );
    const range = { from: "2026-10-29T10:00:00Z", to: "2026-10-29T10:05:00Z" };
    const coldProgress = vi.fn();
    let coldClock = 0;
    await runDashboard(source, {
      ...range,
      concurrency: 1,
      now: () => (coldClock += 300),
      onProgress: coldProgress,
    });
    const allBytes = Object.values(buffers).reduce(
      (sum, b) => sum + b.byteLength,
      0,
    );
    expect(coldProgress).toHaveBeenCalledWith({
      phase: "files",
      cached: 0,
      toFetch: 3,
      toDecode: 0,
      done: 0,
      downloadedBytes: 0,
      cachedBytes: 0,
    });
    expect(coldProgress).toHaveBeenLastCalledWith({
      phase: "aggregate",
      cached: 0,
      toFetch: 3,
      toDecode: 0,
      done: 3,
      downloadedBytes: allBytes,
      cachedBytes: 0,
    });

    const warmProgress = vi.fn();
    let warmClock = 0;
    const warm = await runDashboard(
      { ...source, cacheScope: "warm-reload" },
      {
        ...range,
        concurrency: 1,
        now: () => (warmClock += 300),
        onProgress: warmProgress,
      },
    );
    expect(warm.totalRequests).toBe(3);
    expect([...source.log.files].sort()).toEqual(["a", "b", "c"]);
    for (const [progress] of warmProgress.mock.calls) {
      expect(progress.toFetch + progress.toDecode).toBe(0);
    }
    expect(warmProgress).toHaveBeenLastCalledWith(
      expect.objectContaining({
        phase: "aggregate",
        downloadedBytes: 0,
        cachedBytes: allBytes,
      }),
    );
  });

  it("counts persisted selective files as cache bytes and flags unmeasured range reads", async () => {
    const buffers = {
      local: await parquetFixture([row(10)]),
      remote: await parquetFixture([row(70)]),
    };
    const entry = (key: keyof typeof buffers, start: string, end: string) => ({
      ...manifestEntry(key, start, end, 1),
      size: buffers[key].byteLength,
    });
    const source = fixtureSource(
      [
        {
          files: [
            entry("local", "2026-10-29T10:00:00Z", "2026-10-29T10:01:00Z"),
            entry("remote", "2026-10-29T10:01:00Z", "2026-10-29T10:02:00Z"),
          ],
          next_cursor: null,
          complete: true,
        },
      ],
      buffers,
    );
    const progress = vi.fn();
    let clock = 0;
    const result = await runDashboard(
      {
        ...source,
        openParquet: async (file) => ({
          kind: "buffer",
          bytes: buffers[file.key as keyof typeof buffers],
          cached: file.key === "local",
        }),
      },
      {
        from: "2026-10-29T10:00:00Z",
        to: "2026-10-29T10:05:00Z",
        concurrency: 1,
        now: () => (clock += 300),
        onProgress: progress,
      },
    );
    expect(result.totalRequests).toBe(2);
    expect(progress).toHaveBeenLastCalledWith(
      expect.objectContaining({
        done: 2,
        downloadedBytes: 0,
        cachedBytes: buffers.local.byteLength,
        rangedFiles: 1,
      }),
    );
  });

  it("reads unpersisted filtered selective files whole instead of through serial HTTP ranges", async () => {
    const buffers = {
      a: await parquetFixture([row(10, { country: "US" }), row(20, { country: "DE" })]),
      b: await parquetFixture([row(70, { country: "US" })]),
    };
    const entry = (key: keyof typeof buffers, start: string, end: string) => ({
      ...manifestEntry(key, start, end, buffers[key] === buffers.a ? 2 : 1),
      size: buffers[key].byteLength,
    });
    const source = fixtureSource(
      [
        {
          files: [
            entry("a", "2026-10-29T10:00:00Z", "2026-10-29T10:01:00Z"),
            entry("b", "2026-10-29T10:01:00Z", "2026-10-29T10:02:00Z"),
          ],
          next_cursor: null,
          complete: true,
        },
      ],
      buffers,
    );
    const fetchFile = vi.spyOn(source, "fetchFile");
    const query = vi.spyOn(getDuckDBEngine(), "queryParquetIntoAggregator");
    try {
      const result = await runDashboard(
        {
          ...source,
          openParquet: async (file) => ({
            kind: "http",
            url: `https://fla.example/api/file/${file.key}`,
            cached: false,
          }),
        },
        {
          from: "2026-10-29T10:00:00Z",
          to: "2026-10-29T10:05:00Z",
          filters: [{ mode: "include", field: "country", value: "US" }],
          concurrency: 1,
        },
      );
      expect(result.totalRequests).toBe(2);
      expect(fetchFile.mock.calls.map(([key]) => key).sort()).toEqual(["a", "b"]);
      expect(query.mock.calls.flatMap(([files]) => [files].flat().map((access) => access.kind))).toEqual(["buffer", "buffer"]);
      expect(result.stats).toMatchObject({ fetched: 2, cached: 0 });
    } finally {
      query.mockRestore();
    }
  });

  it("reads hour compacts above 8 MiB whole and keeps HTTP ranges only above the whole-read cap", async () => {
    const MiB = 1024 * 1024;
    const buffers = {
      hour: await parquetFixture([row(10, { country: "US" })]),
      huge: await parquetFixture([row(70, { country: "US" })]),
    };
    const sizes = { hour: 12 * MiB, huge: 80 * MiB };
    const source = fixtureSource([{
      files: [
        { ...manifestEntry("hour", "2026-10-29T10:00:00Z", "2026-10-29T10:01:00Z", 1), size: sizes.hour },
        { ...manifestEntry("huge", "2026-10-29T10:01:00Z", "2026-10-29T10:02:00Z", 1), size: sizes.huge },
      ],
      next_cursor: null,
      complete: true,
    }], buffers);
    const fetchFile = vi.spyOn(source, "fetchFile");
    const kinds: string[] = [];
    const query = vi.spyOn(getDuckDBEngine(), "queryParquetIntoAggregator").mockImplementation(async (files) => {
      kinds.push(...[files].flat().map((access) => access.kind));
    });
    try {
      await runDashboard({
        ...source,
        openParquet: async (file) => ({
          kind: "http",
          url: `https://fla.example/api/file/${file.key}`,
          cached: false,
        }),
      }, {
        from: "2026-10-29T10:00:00Z",
        to: "2026-10-29T10:05:00Z",
        filters: [{ mode: "include", field: "country", value: "US" }],
        concurrency: 1,
      });
      expect(fetchFile.mock.calls.map(([key]) => key)).toEqual(["hour"]);
      expect(kinds.sort()).toEqual(["buffer", "http"]);
    } finally {
      query.mockRestore();
    }
  });

  it("reads unpersisted filtered raw compacts as column-projected ranges with whole-file results", async () => {
    rangedReadsOnly();
    // `rid` is read by no card or filter, and big enough that the footer probe doesn't cover the file.
    const compact = (offset: number) => {
      const n = 3000;
      const at = (i: number) => i % 7;
      let seed = offset;
      const hex = () => Array.from({ length: 4 }, () => {
        seed = (seed * 1103515245 + 12345) % 2147483648;
        return seed.toString(16).padStart(8, "0");
      }).join("");
      return parquetWriteBuffer({
        codec: "SNAPPY",
        columnData: [
          { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: n }, (_, i) => new Date(T0 + (offset + i % 50) * 1000)) },
          { name: "status", type: "INT32", data: Array.from({ length: n }, (_, i) => (at(i) === 3 ? 503 : 200)) },
          { name: "cache", type: "STRING", data: Array.from({ length: n }, (_, i) => (at(i) < 4 ? "HIT" : "MISS")) },
          { name: "resp_bytes", type: "INT64", data: Array.from({ length: n }, (_, i) => BigInt(100 + at(i))) },
          { name: "country", type: "STRING", data: Array.from({ length: n }, (_, i) => (at(i) < 5 ? "US" : "DE")) },
          { name: "edge", type: "BOOLEAN", data: Array.from({ length: n }, (_, i) => i % 3 !== 0) },
          { name: "tenant", type: "STRING", data: Array.from({ length: n }, (_, i) => `t${i % 4}`) },
          { name: "plan", type: "STRING", data: Array.from({ length: n }, (_, i) => (i % 2 ? "pro" : "free")) },
          { name: "rid", type: "STRING", data: Array.from({ length: n }, hex) },
          { name: "_fla_source_fields_v1", type: "STRING", data: Array.from({ length: n }, () => fixtureSourceMarker(["country", "plan"])) },
        ],
      });
    };
    const buffers = { a: compact(5), b: compact(65) };
    const files = (["a", "b"] as const).map((key, i) => ({
      ...manifestEntry(key, `2026-10-29T10:0${i}:00Z`, `2026-10-29T10:0${i + 1}:00Z`, 3000),
      size: buffers[key].byteLength,
    }));
    const page = { files, next_cursor: null, complete: true };
    const http = async (file: { key: string }) => ({
      kind: "http" as const, url: `https://fla.example/api/file/${file.key}`, cached: false,
    });
    const options = {
      from: "2026-10-29T10:00:00Z",
      to: "2026-10-29T10:05:00Z",
      filters: [
        { mode: "include" as const, field: "country", value: "US" },
        { mode: "include" as const, field: "plan", value: "pro" },
      ],
      edgeOnly: true,
      customFields: [{ id: "tenant", type: "string" as const }],
      filterFields: [{ id: "plan", type: "string" as const }],
      concurrency: 1,
    };
    const expected = await runDashboard({ ...fixtureSource([page], buffers), openParquet: http }, options);
    expect(expected.totalRequests).toBeGreaterThan(0);
    expect(expected.cards.tenant.top.length).toBeGreaterThan(0);

    const source = fixtureSource([page], buffers);
    const fetchFile = vi.spyOn(source, "fetchFile");
    const ranges: [string, number, number][] = [];
    const derived = new Map<string, { bytes: ArrayBuffer; meta: string }>();
    const ranged = {
      ...source,
      openParquet: http,
      fetchRange: async (file: { key: string }, start: number, end: number) => {
        ranges.push([file.key, start, end]);
        return buffers[file.key as keyof typeof buffers].slice(start, end);
      },
      readDerivedFile: async (key: string, identity: string) => {
        const hit = derived.get(`${key}|${identity}`);
        return hit ? { byteLength: hit.bytes.byteLength, meta: hit.meta, bytes: async () => hit.bytes.slice(0) } : null;
      },
      writeDerivedFile: async (key: string, identity: string, bytes: ArrayBuffer, meta: string) => {
        derived.set(`${key}|${identity}`, { bytes: bytes.slice(0), meta });
      },
    };
    const result = await runDashboard(ranged, options);
    expect(fetchFile).not.toHaveBeenCalled();
    expect(new Set(ranges.map(([key]) => key))).toEqual(new Set(["a", "b"]));
    const fetched = ranges.reduce((sum, [, start, end]) => sum + end - start, 0);
    expect(fetched).toBeLessThan(buffers.a.byteLength + buffers.b.byteLength);
    expect(result.stats.bytes).toBe(fetched);
    const { stats: _stats, ...answer } = result;
    const { stats: _expectedStats, ...wholeAnswer } = expected;
    expect(answer).toEqual(wholeAnswer);

    const again = await runDashboard(ranged, options);
    expect(ranges.reduce((sum, [, start, end]) => sum + end - start, 0)).toBe(fetched);
    expect(fetchFile).not.toHaveBeenCalled();
    const { stats: _againStats, ...againAnswer } = again;
    expect(againAnswer).toEqual(wholeAnswer);
  });

  it("reads only the row groups of an unfiltered edge compact whose timestamps reach into the range", async () => {
    rangedReadsOnly();
    const n = 1200;
    const at = (i: number) => T0 + Math.floor(i / 200) * 600_000 + (i % 200) * 3000;
    let seed = 7;
    const hex = () => Array.from({ length: 16 }, () => {
      seed = (seed * 1103515245 + 12345) % 2147483648;
      return seed.toString(16).padStart(8, "0");
    }).join("");
    const hour = parquetWriteBuffer({
      codec: "SNAPPY",
      rowGroupSize: 200,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: n }, (_, i) => new Date(at(i))) },
        { name: "status", type: "INT32", data: Array.from({ length: n }, (_, i) => (i % 7 === 3 ? 503 : 200)) },
        { name: "cache", type: "STRING", data: Array.from({ length: n }, (_, i) => (i % 7 < 4 ? "HIT" : "MISS")) },
        { name: "resp_bytes", type: "INT64", data: Array.from({ length: n }, (_, i) => BigInt(100 + (i % 7))) },
        { name: "edge", type: "BOOLEAN", data: Array.from({ length: n }, (_, i) => i % 3 !== 0) },
        // A card column big enough that the footer probe covers only the last row group or so.
        { name: "url", type: "STRING", data: Array.from({ length: n }, hex) },
      ],
    });
    const buffers = { hour };
    const page = {
      files: [{ ...manifestEntry("hour", "2026-10-29T10:00:00Z", "2026-10-29T11:00:00Z", n), size: hour.byteLength }],
      next_cursor: null,
      complete: true,
    };
    const http = async (file: { key: string }) => ({
      kind: "http" as const, url: `https://fla.example/api/file/${file.key}`, cached: false,
    });
    // Starts 70 rows into the last row group.
    const options = { from: "2026-10-29T10:53:30Z", to: "2026-10-29T11:30:00Z", concurrency: 1 };
    const expected = await runDashboard({ ...fixtureSource([page], buffers), openParquet: http }, options);
    expect(expected.totalRequests).toBe(130);

    const source = fixtureSource([page], buffers);
    const fetchFile = vi.spyOn(source, "fetchFile");
    const ranges: [number, number][] = [];
    const result = await runDashboard({
      ...source,
      openParquet: http,
      fetchRange: async (_file: { key: string }, start: number, end: number) => {
        ranges.push([start, end]);
        return hour.slice(start, end);
      },
    }, options);
    expect(fetchFile).not.toHaveBeenCalled();
    expect(hour.byteLength).toBeGreaterThan(140_000);
    expect(ranges.reduce((sum, [start, end]) => sum + end - start, 0)).toBeLessThan(hour.byteLength / 2);
    const { stats: _stats, ...answer } = result;
    const { stats: _expectedStats, ...wholeAnswer } = expected;
    expect(answer).toEqual(wholeAnswer);
  });

  it("skips a boundary compact whose row groups all fall outside the range", async () => {
    rangedReadsOnly();
    const n = 1000;
    const at = (i: number) => T0 + Math.floor(i / 200) * 60_000 + (i % 200) * 200;
    let seed = 11;
    const hex = () => Array.from({ length: 16 }, () => {
      seed = (seed * 1103515245 + 12345) % 2147483648;
      return seed.toString(16).padStart(8, "0");
    }).join("");
    const hour = parquetWriteBuffer({
      codec: "SNAPPY",
      rowGroupSize: 200,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: n }, (_, i) => new Date(at(i))) },
        { name: "status", type: "INT32", data: Array.from({ length: n }, () => 200) },
        { name: "cache", type: "STRING", data: Array.from({ length: n }, () => "HIT") },
        { name: "resp_bytes", type: "INT64", data: Array.from({ length: n }, () => BigInt(128)) },
        { name: "edge", type: "BOOLEAN", data: Array.from({ length: n }, () => true) },
        { name: "url", type: "STRING", data: Array.from({ length: n }, hex) },
      ],
    });
    const buffers = { hour };
    // Manifest claims [10:00, 10:55] while actual row groups end before 10:05.
    const page = {
      files: [{ ...manifestEntry("hour", "2026-10-29T10:00:00Z", "2026-10-29T10:55:00Z", n), size: hour.byteLength }],
      next_cursor: null,
      complete: true,
    };
    const source = fixtureSource([page], buffers);
    const fetchFile = vi.spyOn(source, "fetchFile");
    const result = await runDashboard({
      ...source,
      openParquet: async (file) => ({
        kind: "http" as const,
        url: `https://fla.example/api/file/${file.key}`,
        cached: false,
      }),
      fetchRange: async (_file, start, end) => hour.slice(start, end),
    }, { from: "2026-10-29T10:54:00Z", to: "2026-10-29T11:30:00Z", concurrency: 1 });
    expect(fetchFile).not.toHaveBeenCalled();
    expect(result.totalRequests).toBe(0);
    expect(result.stats.fetched).toBe(1);
    expect(result.stats.bytes).toBeGreaterThan(0);
  });

  it("does not prefetch an edge-straddling multi-row-group file whole into OPFS when range reads are available", async () => {
    rangedReadsOnly();
    const n = 1200;
    const at = (i: number) => T0 + Math.floor(i / 200) * 600_000 + (i % 200) * 3000;
    let seed = 7;
    const hex = () => Array.from({ length: 16 }, () => {
      seed = (seed * 1103515245 + 12345) % 2147483648;
      return seed.toString(16).padStart(8, "0");
    }).join("");
    const hour = parquetWriteBuffer({
      codec: "SNAPPY",
      rowGroupSize: 200,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: n }, (_, i) => new Date(at(i))) },
        { name: "status", type: "INT32", data: Array.from({ length: n }, (_, i) => (i % 7 === 3 ? 503 : 200)) },
        { name: "cache", type: "STRING", data: Array.from({ length: n }, (_, i) => (i % 7 < 4 ? "HIT" : "MISS")) },
        { name: "resp_bytes", type: "INT64", data: Array.from({ length: n }, (_, i) => BigInt(100 + (i % 7))) },
        { name: "edge", type: "BOOLEAN", data: Array.from({ length: n }, (_, i) => i % 3 !== 0) },
        { name: "url", type: "STRING", data: Array.from({ length: n }, hex) },
      ],
    });
    const page = {
      files: [{ ...manifestEntry("hour", "2026-10-29T10:00:00Z", "2026-10-29T11:00:00Z", n), size: hour.byteLength }],
      next_cursor: null,
      complete: true,
    };
    const source = fixtureSource([page], { hour });
    const fetchFile = vi.spyOn(source, "fetchFile");
    const persistFile = vi.fn(async () => ({ downloaded: true }));
    const ranges: [number, number][] = [];
    const result = await runDashboard(
      {
        ...source,
        openParquet: async (file) => ({
          kind: "http" as const,
          url: `https://fla.example/api/file/${file.key}`,
          cached: false,
        }),
        hasPersistentFile: async () => false,
        persistFile,
        fetchRange: async (_file: { key: string }, start: number, end: number) => {
          ranges.push([start, end]);
          return hour.slice(start, end);
        },
      },
      { from: "2026-10-29T10:53:30Z", to: "2026-10-29T11:30:00Z", concurrency: 1 },
    );
    expect(result.totalRequests).toBe(130);
    expect(persistFile).not.toHaveBeenCalled();
    expect(fetchFile).not.toHaveBeenCalled();
    expect(ranges.reduce((sum, [start, end]) => sum + end - start, 0)).toBeLessThan(hour.byteLength / 2);
  });

  it("starts the range-edge compact's read before the newer files", async () => {
    rangedReadsOnly();
    const n = 600;
    const at = (i: number) => T0 + Math.floor(i / 100) * 600_000 + (i % 100) * 6000;
    const hour = parquetWriteBuffer({
      codec: "SNAPPY",
      rowGroupSize: 100,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: n }, (_, i) => new Date(at(i))) },
        { name: "status", type: "INT32", data: Array.from({ length: n }, (_, i) => (i % 5 === 0 ? 503 : 200)) },
        { name: "cache", type: "STRING", data: Array.from({ length: n }, () => "HIT") },
        { name: "resp_bytes", type: "INT64", data: Array.from({ length: n }, () => BigInt(100)) },
      ],
    });
    const windows = ["11:00", "11:02", "11:04"].map((start, i) => ({
      key: `w${i}`,
      start: `2026-10-29T${start}:00Z`,
      end: `2026-10-29T11:0${2 * i + 2}:00Z`,
    }));
    const buffers: Record<string, ArrayBuffer> = { hour };
    for (const [i, w] of windows.entries()) buffers[w.key] = await parquetFixture([row(3600 + 120 * i + 5)]);
    const page = {
      files: [
        { ...manifestEntry("hour", "2026-10-29T10:00:00Z", "2026-10-29T11:00:00Z", n), size: hour.byteLength },
        ...windows.map((w) => ({ ...manifestEntry(w.key, w.start, w.end, 1), size: buffers[w.key].byteLength })),
      ],
      next_cursor: null,
      complete: true,
    };
    const source = fixtureSource([page], buffers);
    const order: string[] = [];
    const result = await runDashboard({
      ...source,
      openParquet: async (file) => ({
        kind: "http" as const, url: `https://fla.example/api/file/${file.key}`, cached: false,
      }),
      fetchFile: async (key, signal, mode) => {
        order.push(key);
        return source.fetchFile(key, signal, mode);
      },
      fetchRange: async (file: { key: string }, start: number, end: number) => {
        order.push(file.key);
        return hour.slice(start, end);
      },
    }, { from: "2026-10-29T10:53:30Z", to: "2026-10-29T11:30:00Z", concurrency: 1 });
    expect(order[0]).toBe("hour");
    expect([...new Set(order)]).toEqual(["hour", "w2", "w1", "w0"]);
    expect(result.totalRequests).toBe(65 + 3);
  });

  it("parallelizes whole selective fallback within a bounded 160 MiB budget", async () => {
    const MiB = 1024 * 1024;
    const keys = ["a", "b", "c", "d"] as const;
    const buffers = Object.fromEntries(await Promise.all(keys.map(async (key, i) =>
      [key, await parquetFixture([row(10 + i, { country: "US" })])] as const)));
    const source = fixtureSource([{
      files: keys.map((key, i) => ({
        ...manifestEntry(key, `2026-10-29T10:0${i}:00Z`, `2026-10-29T10:0${i + 1}:00Z`, 1),
        size: 40 * MiB,
      })),
      next_cursor: null,
      complete: true,
    }], buffers);
    const keyOf = new Map<ArrayBuffer, string>();
    const realFetch = source.fetchFile.bind(source);
    let held = 0;
    let maxHeld = 0;
    const query = vi.spyOn(getDuckDBEngine(), "queryParquetIntoAggregator").mockImplementation(async (files) => {
      await new Promise((resolve) => setTimeout(resolve, 10));
      for (const access of [files].flat()) {
        if (access.kind === "buffer" && keyOf.has(access.bytes)) held -= 40 * MiB;
      }
    });
    try {
      await runDashboard({
        ...source,
        fetchFile: async (key, signal, mode) => {
          held += 40 * MiB;
          maxHeld = Math.max(maxHeld, held);
          const result = await realFetch(key, signal, mode);
          keyOf.set(result.bytes, key);
          return result;
        },
        openParquet: async (file) => ({
          kind: "http",
          url: `https://fla.example/api/file/${file.key}`,
          cached: false,
        }),
      }, {
        from: "2026-10-29T10:00:00Z",
        to: "2026-10-29T10:10:00Z",
        filters: [{ mode: "include", field: "country", value: "US" }],
      });
      expect(keyOf.size).toBe(keys.length);
      expect(held).toBe(0);
      expect(maxHeld).toBe(160 * MiB);
    } finally {
      query.mockRestore();
    }
  });

  it("reuses cached micro compacts with canonical whole-file identity on filtered selective runs", async () => {
    const key = "pq/micro-cached.parquet";
    const bytes = await parquetFixture([row(10, { country: "US" }), row(20, { country: "DE" })]);
    const file = {
      ...manifestEntry(key, "2026-10-29T10:00:00Z", "2026-10-29T10:02:00Z", 2),
      size: bytes.byteLength,
      etag: '"micro-v1"',
    };
    const source = fixtureSource([{ files: [file], next_cursor: null, complete: true }], { [key]: bytes });
    const expectedIdentity = wholeFileIdentity(source.cacheScope, file);
    const hasFile = vi.fn(async (_key: string, mode?: { identity?: string; expectedEtag?: string }) =>
      mode?.identity === expectedIdentity && mode?.expectedEtag === file.etag);
    const fetchFile = vi.fn(async (_key: string, _signal?: AbortSignal, mode?: { identity?: string; expectedEtag?: string }) => ({
      bytes: bytes.slice(0),
      cached: mode?.identity === expectedIdentity && mode?.expectedEtag === file.etag,
    }));
    const persistFile = vi.fn(async () => ({ downloaded: true }));
    const openParquet = vi.fn(async () => ({
      kind: "http" as const,
      url: `https://fla.example/api/file/${key}`,
      cached: false,
    }));
    const fetchRange = vi.fn(async (_f: { key: string }, start: number, end: number) => bytes.slice(start, end));
    const result = await runDashboard(
      {
        ...source,
        readRollup: undefined,
        writeRollup: undefined,
        hasFile,
        hasPersistentFile: async () => false,
        persistFile,
        openParquet,
        fetchRange,
        fetchFile,
      },
      {
        from: "2026-10-29T10:00:00Z",
        to: "2026-10-29T10:05:00Z",
        filters: [{ mode: "include", field: "country", value: "US" }],
        wallNow: () => Date.parse("2026-10-29T10:10:00Z"),
      },
    );
    expect(result.totalRequests).toBe(1);
    expect(result.stats).toMatchObject({ cached: 1, fetched: 0 });
    expect(hasFile).toHaveBeenCalledWith(key, {
      identity: expectedIdentity,
      expectedEtag: file.etag,
    });
    expect(persistFile).not.toHaveBeenCalled();
    expect(openParquet).not.toHaveBeenCalled();
    expect(fetchRange).not.toHaveBeenCalled();
    expect(fetchFile).toHaveBeenCalledWith(
      key,
      undefined,
      expect.objectContaining({
        transfer: true,
        identity: expectedIdentity,
        expectedEtag: file.etag,
      }),
    );
  });

  it.each([
    { label: "filtered", filters: [{ mode: "include" as const, field: "country", value: "US" }], expectedRequests: 1, expectedTransfer: true },
    { label: "unfiltered", filters: [], expectedRequests: 2, expectedTransfer: false },
  ])("passes canonical whole-file identity to hasFile and fetchFile without openParquet ($label)", async ({
    filters,
    expectedRequests,
    expectedTransfer,
  }) => {
    const key = `pq/raw-id-${expectedRequests}.parquet`;
    const bytes = await parquetFixture([row(10, { country: "US" }), row(20, { country: "DE" })]);
    const file = {
      ...manifestEntry(key, "2026-10-29T10:00:00Z", "2026-10-29T10:02:00Z", 2),
      size: bytes.byteLength,
      etag: '"raw-v1"',
    };
    const source = fixtureSource([{ files: [file], next_cursor: null, complete: true }], { [key]: bytes });
    const expectedIdentity = wholeFileIdentity(source.cacheScope, file);
    const hasFile = vi.fn(async (_key: string, mode?: { identity?: string; expectedEtag?: string }) =>
      mode?.identity === expectedIdentity && mode?.expectedEtag === file.etag);
    const fetchFile = vi.fn(async (_key: string, _signal?: AbortSignal, mode?: { identity?: string; expectedEtag?: string }) => ({
      bytes: bytes.slice(0),
      cached: mode?.identity === expectedIdentity && mode?.expectedEtag === file.etag,
    }));
    const result = await runDashboard(
      {
        ...source,
        readRollup: undefined,
        writeRollup: undefined,
        hasFile,
        fetchFile,
      },
      {
        from: "2026-10-29T10:00:00Z",
        to: "2026-10-29T10:05:00Z",
        filters,
      },
    );
    expect(result.totalRequests).toBe(expectedRequests);
    expect(result.stats).toMatchObject({ cached: 1, fetched: 0 });
    expect(hasFile).toHaveBeenCalledWith(key, {
      identity: expectedIdentity,
      expectedEtag: file.etag,
    });
    expect(fetchFile).toHaveBeenCalledWith(
      key,
      undefined,
      expectedTransfer
        ? expect.objectContaining({
            transfer: true,
            identity: expectedIdentity,
            expectedEtag: file.etag,
          })
        : {
            priority: "high",
            identity: expectedIdentity,
            expectedEtag: file.etag,
          },
    );
  });

  it("coalesces filtered selective files that arrive while DuckDB is busy into one query", async () => {
    const keys = ["a", "b", "c", "d", "e", "f"] as const;
    const buffers = Object.fromEntries(await Promise.all(keys.map(async (key, i) =>
      [key, await parquetFixture([row(10 + i, { country: "US" }), row(20 + i, { country: "DE" })])] as const)));
    const source = fixtureSource([{
      files: keys.map((key, i) => ({
        ...manifestEntry(key, `2026-10-29T10:0${i}:00Z`, `2026-10-29T10:0${i + 1}:00Z`, 2),
        size: buffers[key].byteLength,
      })),
      next_cursor: null,
      complete: true,
    }], buffers);
    const query = vi.spyOn(getDuckDBEngine(), "queryParquetIntoAggregator");
    try {
      const result = await runDashboard({
        ...source,
        openParquet: async (file) => ({ kind: "buffer", bytes: buffers[file.key as keyof typeof buffers] }),
      }, {
        from: "2026-10-29T10:00:00Z",
        to: "2026-10-29T10:10:00Z",
        filters: [{ mode: "include", field: "country", value: "US" }],
      });
      expect(result.totalRequests).toBe(keys.length);
      expect(result.stats).toMatchObject({ fetched: keys.length });
      expect(query.mock.calls.flatMap(([files]) => [files].flat())).toHaveLength(keys.length);
      expect(query.mock.calls.length).toBeLessThan(keys.length);
    } finally {
      query.mockRestore();
    }
  });

  it("settles and releases queued selective files when a fatal batch failure poisons the read context", async () => {
    const keys = ["a", "b", "c", "d", "e", "f"] as const;
    const buffers = Object.fromEntries(await Promise.all(keys.map(async (key, i) =>
      [key, await parquetFixture([row(10 + i, { country: "US" })])] as const)));
    const source = fixtureSource([{
      files: keys.map((key, i) => ({
        ...manifestEntry(key, `2026-10-29T10:0${i}:00Z`, `2026-10-29T10:0${i + 1}:00Z`, 1),
        size: buffers[key].byteLength,
      })),
      next_cursor: null,
      complete: true,
    }], buffers);
    const engine = getDuckDBEngine();
    const fatal = new Error("Out of Memory Error");
    let poisoned = false;
    const realLease = engine.lease.bind(engine);
    const lease = vi.spyOn(engine, "lease").mockImplementation((fields) => {
      const inner = realLease(fields);
      return {
        ...inner,
        readContext: (...args: Parameters<typeof inner.readContext>) => {
          if (poisoned) throw fatal;
          return inner.readContext(...args);
        },
      };
    });
    const query = vi.spyOn(engine, "queryParquetIntoAggregator").mockImplementation(async () => {
      await new Promise((resolve) => setTimeout(resolve, 20));
      poisoned = true;
      throw fatal;
    });
    let opened = 0;
    let released = 0;
    try {
      await expect(runDashboard({
        ...source,
        openParquet: async (file) => {
          opened += 1;
          return {
            kind: "buffer",
            bytes: buffers[file.key as keyof typeof buffers],
            release: () => { released += 1; },
          };
        },
      }, {
        from: "2026-10-29T10:00:00Z",
        to: "2026-10-29T10:10:00Z",
        filters: [{ mode: "include", field: "country", value: "US" }],
      })).rejects.toThrow("Out of Memory Error");
      await vi.waitFor(() => expect(released).toBe(opened), { timeout: 1_000 });
      expect(opened).toBeGreaterThan(1);
    } finally {
      query.mockRestore();
      lease.mockRestore();
    }
  });

  it("counts boundary files whose bytes are local as decode work, not fetches", async () => {
    const buffers = {
      edge: await parquetFixture([row(10), row(250)]),
      inner: await parquetFixture([row(70)]),
    };
    const source = fixtureSource(
      [
        {
          files: [
            manifestEntry(
              "edge",
              "2026-10-29T10:00:00Z",
              "2026-10-29T10:05:00Z",
              2,
            ),
            manifestEntry(
              "inner",
              "2026-10-29T10:01:00Z",
              "2026-10-29T10:02:00Z",
              1,
            ),
          ],
          next_cursor: null,
          complete: true,
        },
      ],
      buffers,
    );
    await runDashboard(source, {
      from: "2026-10-29T10:00:00Z",
      to: "2026-10-29T10:05:00Z",
      concurrency: 1,
    });
    const progress = vi.fn();
    const result = await runDashboard(
      { ...source, cacheScope: "decode-reload" },
      {
        from: "2026-10-29T10:00:00Z",
        to: "2026-10-29T10:03:00Z",
        concurrency: 1,
        now: () => 0,
        onProgress: progress,
      },
    );
    expect(result.totalRequests).toBe(2);
    expect(progress).not.toHaveBeenCalled();

    const slowProgress = vi.fn();
    let clock = 0;
    await runDashboard(
      { ...source, cacheScope: "decode-reload-slow" },
      {
        from: "2026-10-29T10:00:00Z",
        to: "2026-10-29T10:03:00Z",
        concurrency: 1,
        now: () => (clock += 300),
        onProgress: slowProgress,
      },
    );
    expect(slowProgress).toHaveBeenLastCalledWith(
      expect.objectContaining({ cached: 1, toFetch: 0, toDecode: 1, done: 1 }),
    );
  });

  it("counts custom card fields, keeping their rollups apart from built-in ones", async () => {
    const buffers = {
      f1: await parquetFixture([
        row(10, { tenant: "acme", score: 2 }),
        row(20, { tenant: "acme", score: 2 }),
        row(30, { tenant: "globex", score: 7 }),
      ]),
      f2: await parquetFixture([row(75, { tenant: null })]),
    };
    const pages = [
      {
        files: [
          manifestEntry(
            "f1",
            "2026-10-29T10:00:00Z",
            "2026-10-29T10:01:00Z",
            3,
          ),
          manifestEntry(
            "f2",
            "2026-10-29T10:01:00Z",
            "2026-10-29T10:02:00Z",
            1,
          ),
        ],
        next_cursor: null,
        complete: true,
      },
    ];
    const source = fixtureSource(pages, buffers);
    const range = {
      from: "2026-10-29T10:00:00Z",
      to: "2026-10-29T10:05:00Z",
      concurrency: 1,
    };
    const plain = await runDashboard(source, range);
    expect(plain.cards.tenant).toBeUndefined();

    const customFields = [
      { id: "tenant", type: "string" as const },
      { id: "score", type: "number" as const },
    ];
    const custom = await runDashboard(source, { ...range, customFields });
    expect(custom.cards.tenant).toMatchObject({
      total: 3,
      top: [
        { value: "acme", count: 2 },
        { value: "globex", count: 1 },
      ],
    });
    expect(custom.cards.score).toMatchObject({
      total: 3,
      distinct: 2,
      top: [
        { value: 2, count: 2 },
        { value: 7, count: 1 },
      ],
    });
    expect([...source.log.files].sort()).toEqual(["f1", "f1", "f2", "f2"]);

    const again = await runDashboard(source, { ...range, customFields });
    expect(again.cards.tenant).toEqual(custom.cards.tenant);
    expect(source.log.files).toHaveLength(4);

    expect(
      await searchFieldValues(source, {
        ...range,
        column: "tenant",
        query: "GLO",
        customFields,
      }),
    ).toEqual([{ value: "globex", count: 1 }]);

    const filtered = await runDashboard(fixtureSource(pages, buffers), {
      ...range,
      customFields,
      filters: parseFilters(["+tenant:acme"], ["tenant"]),
    });
    expect(filtered.totalRequests).toBe(2);
    expect(filtered.cards.tenant.top).toEqual([{ value: "acme", count: 2 }]);
  });

  it("refuses an incomplete manifest", async () => {
    const source = fixtureSource(
      [{ files: [], next_cursor: null, complete: false }],
      {},
    );
    await expect(
      runDashboard(source, {
        from: "2026-10-29T10:00:00Z",
        to: "2026-10-29T11:00:00Z",
      }),
    ).rejects.toThrow(/incomplete/);
  });

  it("aggregates top-10 on high-cardinality columns without sorting every unique key", () => {
    const rowCount = 40_000;
    const timestamps = new Float64Array(rowCount);
    const urls = new Array<string>(rowCount);
    const digests = new Array<string>(rowCount);
    for (let i = 0; i < rowCount; i++) {
      timestamps[i] = T0 + 1000;
      const hash = ((i + 1) * 2654435761) >>> 0;
      urls[i] = `/item/${hash}`;
      digests[i] = `digest-${hash.toString(16).padStart(8, "0")}`;
    }
    urls[0] = "/item/10";
    urls[1] = "/item/10";
    urls[2] = "/item/2";
    urls[3] = "/item/2";

    const agg = new Aggregator("2026-10-29T10:00:00Z", "2026-10-29T10:05:00Z");
    agg.add(
      rowCount,
      new Map<string, ArrayLike<unknown>>([
        ["timestamp", timestamps],
        ["url", urls],
        ["digest", digests],
      ]),
    );

    const started = performance.now();
    const res = agg.result();
    const elapsedMs = performance.now() - started;

    expect(res.cards.url.total).toBe(rowCount);
    expect(res.cards.url.top.slice(0, 2)).toEqual([
      { value: "/item/2", count: 2 },
      { value: "/item/10", count: 2 },
    ]);
    expect(res.cards.url).toMatchObject({
      topNLimit: 10,
      topNCutoffCount: 1,
      topNTieCount: 39_996,
      topNOrder: "count_desc_value_asc",
    });
    expect(res.cards.url.top).toHaveLength(10);
    expect(res.cards.digest.top).toHaveLength(10);
    expect(elapsedMs).toBeLessThan(300);
  });

  it("bounds high-cardinality rankings without quadratic tie comparisons", () => {
    const hosts = [
      ...Array.from({ length: 8192 }, (_, i) => `host-${8191 - i}`),
      ...Array<string>(9).fill("hot"),
      "host-04094",
    ];
    const agg = new Aggregator(T0, T0 + 60_000, ["host"]);
    agg.add(
      hosts.length,
      new Map<string, ArrayLike<unknown>>([
        ["timestamp", new Float64Array(hosts.length).fill(T0 + 1)],
        ["host", hosts],
      ]),
    );
    const compare = new Intl.Collator(undefined, { numeric: true }).compare;
    const expected = [...agg.counts.get("host")!]
      .sort((a, b) => b[1] - a[1] || compare(String(a[0]), String(b[0])))
      .slice(0, 4096);
    const descriptor = Object.getOwnPropertyDescriptor(
      Intl.Collator.prototype,
      "compare",
    )!;
    let comparisons = 0;
    Object.defineProperty(Intl.Collator.prototype, "compare", {
      ...descriptor,
      get() {
        comparisons++;
        return descriptor.get!.call(this);
      },
    });
    try {
      agg.boundRankings();
    } finally {
      Object.defineProperty(Intl.Collator.prototype, "compare", descriptor);
    }

    expect(comparisons).toBeLessThan(400_000);
    expect([...agg.counts.get("host")!]).toEqual(expected);
    expect(agg.totalRequests).toBe(hosts.length);
    expect(agg.result().cards.host).toMatchObject({
      total: hosts.length,
      approximate: true,
      top: expected.slice(0, 10).map(([value, count]) => ({ value, count })),
    });
  }, 30_000);
});

describe("manifest paging and ranges", () => {
  const file = (n: number) =>
    manifestEntry(`k${n}`, "2026-10-29T10:00:00Z", "2026-10-29T10:01:00Z", 1);

  it("rejects an incomplete final page after following its cursors", async () => {
    const source = fixtureSource(
      [
        { files: [file(1), file(2)], next_cursor: "1", complete: true },
        { files: [file(2), file(3)], next_cursor: null, complete: false },
      ],
      {},
    );
    await expect(
      fetchManifest(
        source.fetchJson,
        "2026-10-29T10:00:00Z",
        "2026-10-29T11:00:00Z",
      ),
    ).rejects.toThrow(/incomplete/);
    expect(source.log.json[1]).toContain("cursor=1");
  });

  it("reports a paged listing complete when the final page is", async () => {
    const source = fixtureSource(
      [
        { files: [file(1)], next_cursor: "1", complete: false },
        { files: [file(2)], next_cursor: null, complete: true },
      ],
      {},
    );
    const manifest = await fetchManifest(
      source.fetchJson,
      "2026-10-29T10:00:00Z",
      "2026-10-29T11:00:00Z",
    );
    expect(manifest.complete).toBe(true);
  });

  it("rejects a repeating cursor", async () => {
    const source = fixtureSource(
      [{ files: [], next_cursor: "0", complete: true }],
      {},
    );
    await expect(
      fetchManifest(
        source.fetchJson,
        "2026-10-29T10:00:00Z",
        "2026-10-29T11:00:00Z",
      ),
    ).rejects.toThrow(/repeated/);
  });
});

describe("dashboard filters", () => {
  const rows = [
    row(1, { host: "a.example", country: "US", status: 200 }),
    row(2, { host: "a.example", country: "DE", status: 404 }),
    row(3, { host: "b.example", country: "US", status: 200 }),
    row(4, { host: "api.b.example", country: null, status: 503 }),
  ];

  async function run(filters: DashboardFilter[]) {
    const key = "pq/f.parquet";
    const source = fixtureSource(
      [
        {
          files: [
            manifestEntry(
              key,
              "2026-10-29T10:00:00Z",
              "2026-10-29T10:05:00Z",
              4,
            ),
          ],
          next_cursor: null,
          complete: true,
        },
      ],
      { [key]: await parquetFixture(rows) },
    );
    return runDashboard(source, {
      from: "2026-10-29T10:00:00Z",
      to: "2026-10-29T10:05:00Z",
      filters,
    });
  }
  const f = (
    mode: DashboardFilter["mode"],
    field: string,
    value: string,
  ): DashboardFilter => ({ mode, field, value });

  it("includes OR within a field and AND across fields", async () => {
    expect((await run([f("include", "country", "US")])).totalRequests).toBe(2);
    expect(
      (
        await run([
          f("include", "country", "US"),
          f("include", "country", "DE"),
        ])
      ).totalRequests,
    ).toBe(3);
    const both = await run([
      f("include", "country", "US"),
      f("include", "host", "b.example"),
    ]);
    expect(both.totalRequests).toBe(1);
    expect(both.cards.host.top).toEqual([{ value: "b.example", count: 1 }]);
  });

  it("excludes drop matches but keep null values", async () => {
    const result = await run([f("exclude", "country", "US")]);
    expect(result.totalRequests).toBe(2);
    expect(result.cards.country.top).toEqual([{ value: "DE", count: 1 }]);
  });

  it("matches numeric columns as text and supports wildcards", async () => {
    expect((await run([f("include", "status", "404")])).totalRequests).toBe(1);
    expect((await run([f("include", "host", "*.example")])).totalRequests).toBe(
      4,
    );
    expect(
      (await run([f("exclude", "host", "*b.example")])).totalRequests,
    ).toBe(2);
  });

  it("gives identical numeric filter counts on the hyparquet and DuckDB paths", async () => {
    const numericRows = [
      row(1, { ttl: 3600, age: 0 }),
      row(2, { ttl: 3600, age: 120 }),
      row(3, { ttl: 60, age: 120 }),
      row(4, { ttl: 3600.5, age: 7 }),
      row(5, { ttl: null, age: null }),
    ];
    const from = "2026-10-29T10:00:00Z";
    const to = "2026-10-29T10:05:00Z";
    const cases: [DashboardFilter[], number][] = [
      [[f("include", "ttl", "3600")], 2],
      [[f("include", "ttl", "3600.0")], 2],
      [[f("exclude", "ttl", "3600")], 3],
      [[f("include", "ttl", "3600.5")], 1],
      [[f("include", "ttl", "*00")], 2],
      [[f("include", "ttl", "36*")], 3],
      [[f("include", "age", "120")], 2],
      [[f("include", "age", "0")], 1],
      [[f("exclude", "age", "120"), f("include", "ttl", "3600")], 1],
    ];

    const files = await Promise.all(
      numericRows.map(async (r, i) => ({
        key: `pq/numeric-${i}.parquet`,
        bytes: await parquetFixture([r]),
      })),
    );
    const manifest = [
      {
        files: files.map(({ key }) => manifestEntry(key, from, to, 1)),
        next_cursor: null,
        complete: true,
      },
    ];
    const buffers = Object.fromEntries(files.map((x) => [x.key, x.bytes]));
    const warm = fixtureSource(manifest, buffers);
    await runDashboard(warm, { from, to });

    const decoded = await readColumns(await parquetFixture(numericRows), [
      "timestamp",
      "ttl",
      "age",
    ]);

    for (const [filters, expected] of cases) {
      const hyparquet = new Aggregator(from, to, ["ttl", "age"], filters);
      hyparquet.add(decoded.rows, decoded.columns);

      const duckdbRun = await runDashboard(fixtureSource(manifest, buffers), {
        from,
        to,
        filters,
      });

      const fetchedBefore = warm.log.files.length;
      const warmRun = await runDashboard(warm, { from, to, filters });
      if (fetchedBefore === files.length) {
        // ttl/age were removed from CARD_FIELDS (376428652), so only the first filtered pass fetches for DuckDB.
        expect(warm.log.files.length).toBe(fetchedBefore + files.length);
      } else {
        expect(warm.log.files.length).toBe(fetchedBefore);
      }

      expect({
        filters,
        hyparquet: hyparquet.totalRequests,
        duckdb: duckdbRun.totalRequests,
        warm: warmRun.totalRequests,
      }).toEqual({
        filters,
        hyparquet: expected,
        duckdb: expected,
        warm: expected,
      });
    }
  });

  it("serves numeric card-field filters from cached rollups without re-fetching", async () => {
    const statusRows = [
      row(1, { status: 200 }),
      row(2, { status: 404 }),
      row(3, { status: 500 }),
    ];
    const from = "2026-10-29T10:00:00Z";
    const to = "2026-10-29T10:05:00Z";
    const files = await Promise.all(
      statusRows.map(async (r, i) => ({
        key: `pq/card-num-${i}.parquet`,
        bytes: await parquetFixture([r]),
      })),
    );
    const manifest = [
      {
        files: files.map(({ key }) => manifestEntry(key, from, to, 1)),
        next_cursor: null,
        complete: true,
      },
    ];
    const buffers = Object.fromEntries(files.map((x) => [x.key, x.bytes]));
    const warm = fixtureSource(manifest, buffers);
    await runDashboard(warm, { from, to });
    const fetchedBefore = warm.log.files.length;
    expect(fetchedBefore).toBe(files.length);

    const byStatus = await runDashboard(warm, {
      from,
      to,
      filters: [f("include", "status", "404")],
    });
    const byWildcard = await runDashboard(warm, {
      from,
      to,
      filters: [f("exclude", "status", "5*")],
    });
    expect(warm.log.files.length).toBe(fetchedBefore);
    expect(byStatus.totalRequests).toBe(1);
    expect(byWildcard.totalRequests).toBe(2);
  });

  it("matches conn_requests display bucket filters across hyparquet, DuckDB, and cached rollups", async () => {
    const connRows = [
      row(1),
      row(2),
      row(3),
      row(4),
      row(5),
      row(6),
    ];
    const connVals = [BigInt(1), BigInt(2), BigInt(5), BigInt(12), BigInt(25), null];
    const from = "2026-10-29T10:00:00Z";
    const to = "2026-10-29T10:05:00Z";
    const key = "pq/conn.parquet";
    const bytes = await parquetWriteBuffer({
      codec: "SNAPPY",
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: connRows.map((r) => new Date(r.timestamp)) },
        { name: "status", type: "INT32", data: connRows.map((r) => r.status) },
        { name: "cache", type: "STRING", data: connRows.map((r) => r.cache) },
        { name: "resp_bytes", type: "INT64", data: connRows.map((r) => BigInt(r.resp_bytes!)) },
        { name: "conn_requests", type: "INT64", data: connVals },
        { name: "_fla_source_fields_v1", type: "STRING", data: connRows.map(() => fixtureSourceMarker(["conn_requests"])) },
      ],
    });
    const manifest = [
      { files: [manifestEntry(key, from, to, connRows.length)], next_cursor: null, complete: true },
    ];
    const buffers = { [key]: bytes };
    const warm = fixtureSource(manifest, buffers);
    await runDashboard(warm, { from, to });

    const decoded = await readColumns(bytes, ["timestamp", "conn_requests"]);
    const cases: [DashboardFilter[], number][] = [
      [[parseFilters(["+conn_requests:1"])[0]!], 1],
      [[parseFilters(["+conn_requests:2\u20135"])[0]!], 2],
      [[parseFilters(["+conn_requests:6\u201320"])[0]!], 1],
      [[parseFilters(["+conn_requests:21+"])[0]!], 1],
      [[parseFilters(["-conn_requests:2\u20135"])[0]!], 4],
    ];
    for (const [filters, expected] of cases) {
      const hyparquet = new Aggregator(from, to, ["conn_requests"], filters);
      hyparquet.add(decoded.rows, decoded.columns);
      const duckdbRun = await runDashboard(fixtureSource(manifest, buffers), { from, to, filters });
      const rollupRun = await runDashboard(warm, { from, to, filters });
      expect({
        filters,
        hyparquet: hyparquet.totalRequests,
        duckdb: duckdbRun.totalRequests,
        rollup: rollupRun.totalRequests,
      }).toEqual({
        filters,
        hyparquet: expected,
        duckdb: expected,
        rollup: expected,
      });
    }
  });

  it("keeps the filtered range's top user agents beyond the card's top 10 for bot classification", async () => {
    const uas = [
      ...Array.from({ length: 12 }, (_, i) => ({ ua: `Browser/${i}`, country: "US", n: 3 })),
      { ua: "Mozilla/5.0 (compatible; Googlebot/2.1)", country: "US", n: 1 },
      { ua: "curl/8.4.0", country: "CA", n: 9 },
    ].flatMap(({ ua, country, n }) => Array.from({ length: n }, () => ({ ua, country })));
    const bytes = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: uas.map((_, i) => new Date(T0 + i * 1000)) },
        { name: "status", type: "INT32", data: uas.map(() => 200) },
        { name: "ua", type: "STRING", data: uas.map((r) => r.ua) },
        { name: "country", type: "STRING", data: uas.map((r) => r.country) },
        { name: "_fla_source_fields_v1", type: "STRING", data: uas.map(() => fixtureSourceMarker(["country"])) },
      ],
    });
    const key = "pq/ua-ranked.parquet";
    const result = await runDashboard(
      fixtureSource(
        [{ files: [manifestEntry(key, "2026-10-29T10:00:00Z", "2026-10-29T10:05:00Z", uas.length)], next_cursor: null, complete: true }],
        { [key]: bytes },
      ),
      { from: "2026-10-29T10:00:00Z", to: "2026-10-29T10:05:00Z", filters: [f("include", "country", "US")] },
    );
    expect(result.cards.ua.top).toHaveLength(10);
    expect(result.cards.ua.ranked).toHaveLength(13);
    expect(result.cards.ua.ranked?.at(-1)).toEqual({ value: "Mozilla/5.0 (compatible; Googlebot/2.1)", count: 1 });
    expect(result.cards.ua.ranked?.some((e) => e.value === "curl/8.4.0")).toBe(false);
  });

  it("executes repeated filtered queries in-memory via DuckDB-Wasm without re-fetching files", async () => {
    const key = "pq/f-persistent.parquet";
    const source = fixtureSource(
      [
        {
          files: [
            manifestEntry(
              key,
              "2026-10-29T10:00:00Z",
              "2026-10-29T10:05:00Z",
              4,
            ),
          ],
          next_cursor: null,
          complete: true,
        },
      ],
      { [key]: await parquetFixture(rows) },
    );
    const first = await runDashboard(source, {
      from: "2026-10-29T10:00:00Z",
      to: "2026-10-29T10:05:00Z",
      filters: [f("include", "country", "US")],
    });
    expect(first.totalRequests).toBe(2);
    expect(first.stats).toMatchObject({ fetched: 1, cached: 0 });

    const second = await runDashboard(source, {
      from: "2026-10-29T10:00:00Z",
      to: "2026-10-29T10:05:00Z",
      filters: [f("exclude", "country", "US")],
    });
    expect(second.totalRequests).toBe(2);
    expect(second.stats).toMatchObject({ fetched: 0, cached: 1 });

    const third = await runDashboard(source, {
      from: "2026-10-29T10:00:00Z",
      to: "2026-10-29T10:05:00Z",
      filters: [
        f("include", "host", "*.example"),
        f("include", "status", "503"),
      ],
    });
    expect(third.totalRequests).toBe(1);
    expect(third.stats).toMatchObject({ fetched: 0, cached: 1 });
    expect(source.log.files).toEqual([key]);
  });

  async function customFilterWindow(selective: boolean) {
    const buffers: Record<string, ArrayBuffer> = {
      f1: await parquetFixture([
        row(10, { tenant: "acme", country: "US" }),
        row(20, { tenant: "acme", country: "DE" }),
        row(30, { tenant: "globex", country: "US" }),
      ]),
      f2: await parquetFixture([row(75, { tenant: "acme", country: "US" })]),
    };
    const entry = (key: string, start: string, end: string, rows: number) => ({
      ...manifestEntry(key, start, end, rows),
      size: buffers[key].byteLength,
    });
    const pages = [
      {
        files: [
          entry("f1", "2026-10-29T10:00:00Z", "2026-10-29T10:01:00Z", 3),
          entry("f2", "2026-10-29T10:01:00Z", "2026-10-29T10:02:00Z", 1),
        ],
        next_cursor: null,
        complete: true,
      },
    ];
    const newSource = () => {
      const source = fixtureSource(pages, buffers);
      return selective
        ? {
            ...source,
            openParquet: async (file: { key: string }) => ({
              kind: "buffer" as const,
              bytes: buffers[file.key],
              cached: false,
            }),
          }
        : source;
    };
    const run = (
      source: ReturnType<typeof newSource>,
      filters: DashboardFilter[] = [],
      filterFields = [{ id: "tenant", type: "string" as const }],
    ) =>
      runDashboard(source, {
        from: "2026-10-29T10:00:00Z",
        to: "2026-10-29T10:05:00Z",
        concurrency: 1,
        filters,
        filterFields,
      });
    return { newSource, run };
  }
  const paths = [
    ["selective Parquet", true],
    ["resident DuckDB", false],
  ] as const;

  it.each(paths)(
    "applies a cold filter on a custom field that is not a card (%s)",
    async (_path, selective) => {
      const { newSource, run } = await customFilterWindow(selective);
      for (const [value, count] of [["nope-xyz", 0], ["acme", 3]] as const) {
        const cold = await run(newSource(), [f("include", "tenant", value)]);
        expect(cold.totalRequests).toBe(count);
        expect(cold.cards.tenant).toBeUndefined();
      }
    },
  );

  it.each(paths)(
    "applies a custom-field filter after an unfiltered run cached the window (%s)",
    async (_path, selective) => {
      const { newSource, run } = await customFilterWindow(selective);
      const warm = newSource();
      expect((await run(warm)).totalRequests).toBe(4);
      expect((await run(warm, [f("include", "country", "US")])).totalRequests).toBe(3);
      expect((await run(warm, [f("include", "tenant", "nope-xyz")])).totalRequests).toBe(0);
      const filtered = await run(warm, [f("include", "tenant", "acme")]);
      expect(filtered.totalRequests).toBe(3);
      expect(filtered.cards.tenant).toBeUndefined();
      expect(filtered.cards.country.top).toEqual([
        { value: "US", count: 2 },
        { value: "DE", count: 1 },
      ]);
      expect(
        (await run(warm, [f("exclude", "tenant", "acme")])).totalRequests,
      ).toBe(1);
    },
  );

  it.each(paths)(
    "rejects a filter on a field it has no type for instead of ignoring it (%s)",
    async (_path, selective) => {
      const { newSource, run } = await customFilterWindow(selective);
      await expect(
        run(newSource(), [f("include", "tenant", "acme")], []),
      ).rejects.toThrow("Unknown dashboard filter field: tenant");
    },
  );

  it("round-trips URL tokens and rejects unknown fields", () => {
    const filter = f("exclude", "ua", "a:b,c");
    expect(parseFilters([serializeFilter(filter), "+nope:x", "bad"])).toEqual([
      filter,
    ]);
  });

  it("filters to edge==true when edgeOnly is enabled and keeps files without an edge column", async () => {
    const kWithEdge = "pq/with-edge.parquet";
    const kWithoutEdge = "pq/no-edge.parquet";
    const source = fixtureSource(
      [
        {
          files: [
            manifestEntry(
              kWithEdge,
              "2026-10-29T10:00:00Z",
              "2026-10-29T10:05:00Z",
              3,
            ),
            manifestEntry(
              kWithoutEdge,
              "2026-10-29T10:00:00Z",
              "2026-10-29T10:05:00Z",
              2,
            ),
          ],
          next_cursor: null,
          complete: true,
        },
      ],
      {
        [kWithEdge]: await parquetFixture([
          row(5, { edge: true, host: "edge.example" }),
          row(10, { edge: false, host: "shield.example" }),
          row(15, { edge: null, host: "null.example" }),
        ]),
        [kWithoutEdge]: await parquetFixture(
          [
            row(20, { host: "legacy1.example" }),
            row(25, { host: "legacy2.example" }),
          ],
          ["edge"],
        ),
      },
    );

    const allRows = await runDashboard(source, {
      from: "2026-10-29T10:00:00Z",
      to: "2026-10-29T10:05:00Z",
      edgeOnly: false,
    });
    expect(allRows.totalRequests).toBe(5);

    const edgeRows = await runDashboard(source, {
      from: "2026-10-29T10:00:00Z",
      to: "2026-10-29T10:05:00Z",
      edgeOnly: true,
    });
    expect(edgeRows.totalRequests).toBe(3);
    expect(edgeRows.stats).toMatchObject({ fetched: 0, cached: 2 });
    expect(source.log.files).toEqual([kWithEdge, kWithoutEdge]);
    expect(edgeRows.cards.host.top.map((r) => r.value)).toEqual([
      "edge.example",
      "legacy1.example",
      "legacy2.example",
    ]);
  });

  it("prunes 0%-match files and merges 100%-match interior rollups without re-reading Parquet files", async () => {
    const kNone = "pq/none.parquet";
    const kAll = "pq/all.parquet";
    const kPartial = "pq/partial.parquet";
    const source = fixtureSource(
      [
        {
          files: [
            manifestEntry(
              kNone,
              "2026-10-29T10:00:00Z",
              "2026-10-29T10:01:00Z",
              2,
            ),
            manifestEntry(
              kAll,
              "2026-10-29T10:01:00Z",
              "2026-10-29T10:02:00Z",
              2,
            ),
            manifestEntry(
              kPartial,
              "2026-10-29T10:02:00Z",
              "2026-10-29T10:03:00Z",
              2,
            ),
          ],
          next_cursor: null,
          complete: true,
        },
      ],
      {
        [kNone]: await parquetFixture([
          row(5, { host: "other.example", country: "DE" }),
          row(10, { host: "other.example", country: "FR" }),
        ]),
        [kAll]: await parquetFixture([
          row(65, { host: "target.example", country: "US" }),
          row(70, { host: "target.example", country: "US" }),
        ]),
        [kPartial]: await parquetFixture([
          row(125, { host: "target.example", country: "CA" }),
          row(130, { host: "other.example", country: "GB" }),
        ]),
      },
    );

    const unfiltered = await runDashboard(source, {
      from: "2026-10-29T10:00:00Z",
      to: "2026-10-29T10:05:00Z",
      concurrency: 1,
    });
    expect(unfiltered.totalRequests).toBe(6);
    expect([...source.log.files].sort()).toEqual(
      [kNone, kAll, kPartial].sort(),
    );

    const filtered = await runDashboard(source, {
      from: "2026-10-29T10:00:00Z",
      to: "2026-10-29T10:05:00Z",
      filters: [f("include", "host", "target.example")],
      concurrency: 1,
    });
    expect(filtered.totalRequests).toBe(3);
    expect(filtered.cards.country.top).toEqual([
      { value: "US", count: 2 },
      { value: "CA", count: 1 },
    ]);
    expect([...source.log.files].sort()).toEqual(
      [kNone, kAll, kPartial, kPartial].sort(),
    );
  });

  it("refuses filtered results when historical field coverage is unknown", async () => {
    const key = "pq/legacy-filter.parquet";
    const source = fixtureSource([{
      files: [manifestEntry(key, "2026-10-29T10:00:00Z", "2026-10-29T10:05:00Z", 1)],
      next_cursor: null,
      complete: true,
    }], { [key]: await parquetFixture([row(5, { country: null })], ["_fla_source_fields_v1"]) });
    await expect(runDashboard(source, {
      from: "2026-10-29T10:00:00Z",
      to: "2026-10-29T10:05:00Z",
      filters: [f("include", "country", "US")],
      concurrency: 1,
    })).rejects.toThrow(/source.*coverage/i);
  });

  it("filters legacy Parquet when every historical status value is present", async () => {
    const key = "pq/legacy-status.parquet";
    const from = "2026-10-29T10:00:00Z";
    const to = "2026-10-29T10:05:00Z";
    const source = fixtureSource([{
      files: [manifestEntry(key, from, to, 3)],
      next_cursor: null,
      complete: true,
    }], { [key]: parquetFixture([
      row(5), row(10, { status: 500 }), row(15),
    ], ["_fla_source_fields_v1"]) });
    const result = await runDashboard(source, {
      from, to, filters: [f("include", "status", "200")], concurrency: 1,
    });
    expect(result.totalRequests).toBe(2);
  });

  it("filters legacy status through projected Parquet range reads", async () => {
    rangedReadsOnly();
    const key = "pq/legacy-status-ranged.parquet";
    const n = 6000;
    let seed = 7;
    const id = () => Array.from({ length: 12 }, () => {
      seed = (seed * 1103515245 + 12345) % 2147483648;
      return seed.toString(16).padStart(8, "0");
    }).join("");
    const bytes = parquetWriteBuffer({ codec: "SNAPPY", columnData: [
      { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: n }, (_, i) => new Date(T0 + i)) },
      { name: "status", type: "INT32", data: Array.from({ length: n }, (_, i) => i % 2 ? 500 : 200) },
      { name: "rid", type: "STRING", data: Array.from({ length: n }, id) },
    ] });
    const from = "2026-10-29T10:00:00Z";
    const to = "2026-10-29T10:05:00Z";
    const page = { files: [{ ...manifestEntry(key, from, to, n), size: bytes.byteLength }], next_cursor: null, complete: true };
    const source = fixtureSource([page], { [key]: bytes });
    const ranges: [number, number][] = [];
    const result = await runDashboard({
      ...source,
      openParquet: async () => ({ kind: "http", url: "https://example.test/legacy", cached: false }),
      fetchRange: async (_file, start, end) => {
        ranges.push([start, end]);
        return bytes.slice(start, end);
      },
    }, { from, to, filters: [f("include", "status", "200")], concurrency: 1 });
    expect(result.totalRequests).toBe(n / 2);
    expect(ranges.length).toBeGreaterThan(0);
    expect(ranges.reduce((total, [start, end]) => total + end - start, 0)).toBeLessThan(bytes.byteLength);
  });

  it("searches legacy status values without inferring coverage from a missing row", async () => {
    const key = "pq/legacy-status-search.parquet";
    const from = "2026-10-29T10:00:00Z";
    const to = "2026-10-29T10:05:00Z";
    const makeSource = (rows: FixtureRow[]) => fixtureSource([{
      files: [manifestEntry(key, from, to, rows.length)],
      next_cursor: null,
      complete: true,
    }], { [key]: parquetFixture(rows, ["_fla_source_fields_v1"]) });
    expect(await searchFieldValues(makeSource([row(5), row(10, { status: 500 })]), {
      from, to, column: "status", query: "20",
    })).toEqual([{ value: 200, count: 1 }]);
    await expect(searchFieldValues(makeSource([row(5), row(10, { status: null })]), {
      from, to, column: "status", query: "20",
    })).rejects.toThrow(/source.*coverage/i);
  });

  it("does not trust legacy cached rollups for filters or field search", async () => {
    const key = "pq/legacy-rollup.parquet";
    const from = "2026-10-29T10:00:00Z";
    const to = "2026-10-29T10:05:00Z";
    const source = fixtureSource([{
      files: [manifestEntry(key, from, to, 1)],
      next_cursor: null,
      complete: true,
    }], { [key]: parquetFixture([row(5, { country: null })], ["_fla_source_fields_v1"]) });
    await runDashboard(source, { from, to });
    await expect(runDashboard(source, {
      from, to, filters: [f("exclude", "country", "US")],
    })).rejects.toThrow(/source.*coverage/i);
    await expect(searchFieldValues(source, {
      from, to, column: "country", query: "",
    })).rejects.toThrow(/source.*coverage/i);
  });

  it("reuses a covered selective-file rollup for a later filter", async () => {
    const key = "pq/covered-rollup.parquet";
    const from = "2026-10-29T10:00:00Z";
    const to = "2026-10-29T10:05:00Z";
    const bytes = parquetFixture([row(5, { country: "US" })]);
    const source = fixtureSource([{
      files: [manifestEntry(key, from, to, 1)],
      next_cursor: null,
      complete: true,
    }], { [key]: bytes });
    const openParquet = vi.fn(async () => ({ kind: "buffer" as const, bytes }));
    const selective = { ...source, openParquet };
    await runDashboard(selective, { from, to });
    const result = await runDashboard(selective, { from, to, filters: [f("include", "country", "US")] });
    expect(result.totalRequests).toBe(1);
    expect(openParquet).toHaveBeenCalledTimes(1);
  });

  it("searchFieldValues filters case-insensitively and ignores its own column filter while honoring other filters", async () => {
    const key = "pq/search.parquet";
    const source = fixtureSource(
      [
        {
          files: [
            manifestEntry(
              key,
              "2026-10-29T10:00:00Z",
              "2026-10-29T10:05:00Z",
              4,
            ),
          ],
          next_cursor: null,
          complete: true,
        },
      ],
      {
        [key]: await parquetFixture([
          row(5, { host: "Alpha.Example.com", country: "US" }),
          row(10, { host: "alpha.example.com", country: "US" }),
          row(15, { host: "beta.example.com", country: "US" }),
          row(20, { host: "alpha-eu.example.com", country: "DE" }),
        ]),
      },
    );

    const results = await searchFieldValues(source, {
      from: "2026-10-29T10:00:00Z",
      to: "2026-10-29T10:05:00Z",
      column: "host",
      query: "ALPHA",
      filters: [
        f("include", "host", "beta.example.com"),
        f("include", "country", "US"),
      ],
    });
    expect(results).toEqual([
      { value: "alpha.example.com", count: 1 },
      { value: "Alpha.Example.com", count: 1 },
    ]);
  });

  it("finds rare values through the Cloud selective source without building every card's rollup", async () => {
    const key = "pq/selective-search.parquet";
    const rows = [
      ...Array.from({ length: 4200 }, (_, i) =>
        Array.from({ length: 3 }, () => row(5, { host: `common-${i}.example` }))).flat(),
      row(10, { host: "rare_100%.example" }),
      row(15, { host: "rare_100%.example" }),
      row(20, { host: "rare_100%.example", country: "DE" }),
      row(30, { host: "rare_100%.example" }),
    ];
    const bytes = await parquetFixture(rows);
    const source = fixtureSource([{
      files: [manifestEntry(key, "2026-10-29T10:00:00Z", "2026-10-29T10:05:00Z", rows.length)],
      next_cursor: null,
      complete: true,
    }], { [key]: bytes });
    const writeRollup = vi.spyOn(source, "writeRollup");
    const result = await searchFieldValues({
      ...source,
      openParquet: async () => ({ kind: "buffer", bytes }),
    }, {
      from: "2026-10-29T10:00:00Z",
      to: "2026-10-29T10:00:30Z",
      column: "host",
      query: "RARE_100%",
      filters: [
        f("include", "host", "common-1.example"),
        f("include", "country", "US"),
      ],
    });
    expect(result).toEqual([{ value: "rare_100%.example", count: 2 }]);
    expect(writeRollup).not.toHaveBeenCalled();
  });

  it("scans only the searched field for a complete Cloud window", async () => {
    const key = "pq/field-only.parquet";
    const bytes = await parquetFixture([row(5)]);
    const source = fixtureSource([{
      files: [manifestEntry(key, "2026-10-29T10:00:00Z", "2026-10-29T10:05:00Z", 1)],
      next_cursor: null,
      complete: true,
    }], { [key]: bytes });
    const query = vi.spyOn(getDuckDBEngine(), "queryParquetIntoAggregator");
    const writeRollup = vi.spyOn(source, "writeRollup");
    try {
      expect(await searchFieldValues({
        ...source,
        openParquet: async () => ({ kind: "buffer", bytes }),
      }, {
        from: "2026-10-29T10:00:00Z",
        to: "2026-10-29T10:05:00Z",
        column: "host",
        query: "",
      })).toEqual([{ value: "a.example", count: 1 }]);
      expect(query.mock.calls[0][4].fields).toEqual(["host"]);
      expect(writeRollup).not.toHaveBeenCalled();
    } finally {
      query.mockRestore();
    }
  });

  it.each([
    ["ttl", "100000000000000000000", 1e20],
    ["host", "i\u0307stanbul", "İSTANBUL.example"],
  ] as const)("preserves JavaScript search text for %s on the selective path", async (column, query, value) => {
    const key = "pq/search-text.parquet";
    const bytes = await parquetFixture([row(5, { [column]: value })]);
    const source = fixtureSource([{
      files: [manifestEntry(key, "2026-10-29T10:00:00Z", "2026-10-29T10:05:00Z", 1)],
      next_cursor: null, complete: true,
    }], { [key]: bytes });
    expect(await searchFieldValues({
      ...source,
      openParquet: async () => ({ kind: "buffer", bytes }),
    }, {
      from: "2026-10-29T10:00:00Z",
      to: "2026-10-29T10:05:00Z",
      column, query,
    })).toEqual([{ value, count: 1 }]);
  });
});

describe("query beacon", () => {
  const run = async (
    beacon: (body: Record<string, number>) => Promise<void>,
  ) => {
    const key = "pq/a.parquet";
    const source = {
      ...fixtureSource(
        [
          {
            files: [
              manifestEntry(
                key,
                "2026-10-29T10:00:00Z",
                "2026-10-29T10:05:00Z",
                1,
              ),
            ],
            next_cursor: null,
            complete: true,
          },
        ],
        { [key]: await parquetFixture([row(5)]) },
      ),
      beacon,
    };
    return runDashboard(source, {
      from: "2026-10-29T10:00:00Z",
      to: "2026-10-29T10:03:00Z",
    });
  };

  it("sends exactly one beacon per completed query", async () => {
    const beacon = vi.fn(async () => {});
    const result = await run(beacon);
    expect(beacon).toHaveBeenCalledTimes(1);
    expect(beacon).toHaveBeenCalledWith(
      expect.objectContaining({
        files_listed: 1,
        files_fetched: 1,
        files_cached: 0,
        cdn_hits: 0,
        rows_scanned: 1,
      }),
    );
    expect(result.totalRequests).toBe(1);
  });

  it("never fails the query when the beacon rejects or throws", async () => {
    await expect(
      run(async () => Promise.reject(new Error("x"))),
    ).resolves.toBeTruthy();
    await expect(
      run(() => {
        throw new Error("sync");
      }),
    ).resolves.toBeTruthy();
  });

  it("scales boundRankings per-field entry cap when custom fields push field count high", () => {
    const fields = Array.from({ length: 50 }, (_, i) => `f_${i}`);
    const agg = new Aggregator("2026-10-29T10:00:00Z", "2026-10-29T11:00:00Z", fields);
    for (const field of fields) {
      const counts = agg.counts.get(field)!;
      for (let i = 0; i < 4200; i++) counts.set(`v${i}`, 1);
    }
    agg.boundRankings();
    let totalEntries = 0;
    for (const counts of agg.counts.values()) {
      expect(counts.size).toBeLessThanOrEqual(3000);
      totalEntries += counts.size;
    }
    expect(totalEntries).toBeLessThanOrEqual(150_000);
  });
});

describe("readSummary rejection telemetry and sampled supplement tolerance", () => {
  it("records read_error, decode_null, and bounds without leaking raw error messages", async () => {
    clearDashboardMemo();
    const { files, buffers } = loadSummaryFixtures("../dashboard/__fixtures__/summaries");
    const raw08 = files("raw", (e) => e.key.includes("/hour=08/"));
    const hour08 = files("hour", (e) => e.sources === 4 && e.key.includes("hour_bundle=08"))[0];
    const from = hour08.start;
    const to = hour08.end;
    const warnSpy = vi.spyOn(console, "warn").mockImplementation(() => {});
    try {
      const errSource = fixtureSource(
        [{ files: raw08, next_cursor: null, complete: true }],
        Object.fromEntries(raw08.map((f) => [f.key, buffers[f.key]])),
        { json: [], files: [] },
        [{ files: [hour08], next_cursor: null, complete: true }],
      );
      const resErr = await runDashboard(
        {
          ...errSource,
          fetchFile: async (key, signal, mode) => {
            if (key === hour08.key) throw new Error("secret-sentinel-payload");
            return errSource.fetchFile(key, signal, mode);
          },
        },
        { from, to, concurrency: 1 },
      );
      expect(resErr.stats.summaryRejections).toEqual({ read_error: 1 });
      expect(resErr.totalRequests).toBeGreaterThan(0);
      const warnText = warnSpy.mock.calls.map((c) => c.join(" ")).join("\n");
      expect(warnText).toContain("reasons=read_error=1");
      expect(warnText).not.toContain("secret-sentinel-payload");

      clearDashboardMemo();
      warnSpy.mockClear();
      const v2Buf = parquetWriteBuffer({
        kvMetadata: [{ key: "flp_summary", value: "2" }],
        columnData: [
          { name: "bundle", type: "STRING", data: ["overview"] },
          { name: "bucket", type: "INT64", data: [null] },
          { name: "field", type: "STRING", data: ["all"] },
          { name: "value", type: "STRING", data: ["all"] },
          { name: "truncated", type: "BOOLEAN", data: [false] },
          { name: "requests", type: "INT64", data: [BigInt(1)] },
        ],
      });
      const v2Hour = { ...hour08, size: v2Buf.byteLength, etag: '"v2-rej-etag"' };
      const resV2 = await runDashboard(
        fixtureSource(
          [{ files: raw08, next_cursor: null, complete: true }],
          { ...Object.fromEntries(raw08.map((f) => [f.key, buffers[f.key]])), [v2Hour.key]: v2Buf },
          { json: [], files: [] },
          [{ files: [v2Hour], next_cursor: null, complete: true }],
        ),
        { from, to, concurrency: 1 },
      );
      expect(resV2.stats.summaryRejections).toEqual({ decode_null: 1 });
      expect(resV2.totalRequests).toBeGreaterThan(0);
    } finally {
      warnSpy.mockRestore();
    }
  });

  it("accepts a sampled supplement whose float total matches within countsEqual tolerance", async () => {
    clearDashboardMemo();
    const { files } = loadSummaryFixtures("../dashboard/__fixtures__/summaries");
    const raw08 = files("raw", (e) => e.key.includes("/hour=08/"));
    const hour08 = files("hour", (e) => e.sources === 4 && e.key.includes("hour_bundle=08"))[0];
    const startMs = Date.parse(hour08.start);
    const endMs = Date.parse(hour08.end);
    // 3 rows with sample_prob=0.3: JS sum is 10.000000000000002 while summary reports 10.
    const rawSampled = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(startMs + 10_000), new Date(startMs + 20_000), new Date(startMs + 30_000)] },
        { name: "sample_prob", type: "DOUBLE", data: [0.3, 0.3, 0.3] },
        { name: "status", type: "INT32", data: [200, 200, 200] },
        { name: "cache", type: "STRING", data: ["HIT", "HIT", "HIT"] },
        { name: "resp_bytes", type: "INT32", data: [100, 100, 100] },
        { name: "tenant_tag", type: "STRING", data: ["acme", "acme", "beta"] },
      ],
    });
    const rawFile = {
      ...raw08[0],
      key: raw08[0].key.replace(/-n\d+\.parquet$/, "-n3.parquet"),
      start: new Date(startMs + 10_000).toISOString(),
      end: new Date(startMs + 30_000).toISOString(),
      size: rawSampled.byteLength,
      rows: 3,
      etag: '"sampled-raw-1"',
    };
    const sumBuf = parquetWriteBuffer({
      kvMetadata: [{ key: "flp_summary", value: "4" }, { key: "flp_summary_weights_exact", value: "1" }],
      columnData: [
        { name: "bundle", type: "STRING", data: ["time_series"] },
        { name: "bucket", type: "INT64", data: [BigInt(startMs)] },
        { name: "field", type: "STRING", data: ["all"] },
        { name: "value", type: "STRING", data: ["all"] },
        { name: "truncated", type: "BOOLEAN", data: [false] },
        { name: "requests", type: "DOUBLE", data: [10] },
        { name: "cache_state_v2_requests", type: "DOUBLE", data: [10] },
        { name: "status_4xx", type: "DOUBLE", data: [0] },
        { name: "status_5xx", type: "DOUBLE", data: [0] },
        { name: "hits", type: "DOUBLE", data: [10] },
        { name: "miss_requests", type: "DOUBLE", data: [0] },
        { name: "cache_total", type: "DOUBLE", data: [10] },
        { name: "resp_bytes_sum", type: "DOUBLE", data: [1000] },
      ],
    });
    const sumFile = {
      ...hour08,
      key: rawFile.key.replace("/processed/request/", "/processed/summary/request/").replace("/window=", "/summary="),
      size: sumBuf.byteLength,
      rows: 3,
      etag: '"sampled-sum-1"',
    };
    const res = await runDashboard(
      fixtureSource(
        [{ files: [rawFile], next_cursor: null, complete: true }],
        { [rawFile.key]: rawSampled, [sumFile.key]: sumBuf },
        { json: [], files: [] },
        [{ files: [sumFile], next_cursor: null, complete: true }],
      ),
      {
        from: new Date(startMs).toISOString(),
        to: new Date(endMs).toISOString(),
        customFields: [{ id: "tenant_tag", type: "string" }],
        builtinFields: [],
        concurrency: 1,
      },
    );
    expect(res.stats.summaryRejections).toBeUndefined();
    expect(res.cards.tenant_tag.top).toEqual([
      { value: "acme", count: expect.closeTo(2 / 0.3, 9) },
      { value: "beta", count: expect.closeTo(1 / 0.3, 9) },
    ]);
  });
});

describe("unfiltered dashboard summary-first discovery", () => {
  it("lists view=summary first, skips raw listing for bundled hours, and keeps unbundled open-hour rows", async () => {
    clearDashboardMemo();
    const { files, buffers } = loadSummaryFixtures("../dashboard/__fixtures__/summaries");
    const hour08 = files("hour", (e) => e.sources === 4 && e.key.includes("hour_bundle=08"))[0];
    const hour08Start = Date.parse(hour08.start);
    const openStart = hour08Start + 3_600_000;
    const openEnd = openStart + 3_600_000;
    const openRawBuf = await parquetFixture([
      { timestamp: openStart + 10_000, status: 200, cache: "HIT", resp_bytes: 100, host: "open.example", country: "US" },
      { timestamp: openStart + 20_000, status: 500, cache: "MISS", resp_bytes: 50, host: "open.example", country: "US" },
    ]);
    const openRawFile = {
      key: "processed/request/year=2027/month=01/day=15/hour=09/window=1800003600-1800003720-live-n2.parquet",
      start: new Date(openStart).toISOString(),
      end: new Date(openStart + 120_000).toISOString(),
      size: openRawBuf.byteLength,
      rows: 2,
      etag: '"open-live-1"',
    };
    const requests: string[] = [];
    const pruneCache = vi.fn(async () => {});
    const base = fixtureSource(
      [],
      { ...buffers, [openRawFile.key]: openRawBuf },
      { json: [], files: [], summary: [] },
      [],
    );
    const result = await runDashboard(
      {
        ...base,
        pruneCache,
        async fetchJson(url) {
          requests.push(url);
          const params = new URL(url, "http://x").searchParams;
          if (params.get("view") === "summary") {
            return { files: [hour08], next_cursor: null, complete: true };
          }
          const reqFrom = Date.parse(params.get("from")!);
          const reqTo = Date.parse(params.get("to")!);
          const rawPool = [openRawFile];
          return {
            files: rawPool.filter((f) => Date.parse(f.end) > reqFrom && Date.parse(f.start) < reqTo),
            next_cursor: null,
            complete: true,
          };
        },
      },
      {
        from: new Date(hour08Start).toISOString(),
        to: new Date(openEnd).toISOString(),
        concurrency: 1,
      },
    );
    expect(result.totalRequests).toBe(802);
    expect(requests.some((u) => new URL(u, "http://x").searchParams.get("summaries") === "1")).toBe(false);
    expect(new URL(requests[0], "http://x").searchParams.get("view")).toBe("summary");
    const rawCalls = requests.filter((u) => new URL(u, "http://x").searchParams.get("view") !== "summary");
    expect(rawCalls).toHaveLength(1);
    expect(Date.parse(new URL(rawCalls[0], "http://x").searchParams.get("from")!)).toBe(openStart);
    expect(Date.parse(new URL(rawCalls[0], "http://x").searchParams.get("to")!)).toBe(openEnd);
    expect(pruneCache).toHaveBeenCalledWith(
      expect.objectContaining({ complete: false }),
      hour08Start,
      openEnd,
    );
  });

  it("lazily fetches view=raw only for rejected bundled hours and supplements missing custom fields", async () => {
    clearDashboardMemo();
    const { files, buffers } = loadSummaryFixtures("../dashboard/__fixtures__/summaries");
    const raw08 = files("raw", (e) => e.key.includes("/hour=08/"));
    const hour08 = files("hour", (e) => e.sources === 4 && e.key.includes("hour_bundle=08"))[0];
    const hour08Start = Date.parse(hour08.start);
    const hour09Start = hour08Start + 3_600_000;
    const hour09End = hour09Start + 3_600_000;
    const badRawBuf = await parquetFixture([
      { timestamp: hour09Start + 10_000, status: 200, cache: "HIT", resp_bytes: 100, host: "bad.example", country: "DE" },
      { timestamp: hour09Start + 20_000, status: 404, cache: "MISS", resp_bytes: 50, host: "bad.example", country: "DE" },
    ]);
    const badRawFile = {
      key: "processed/request/year=2027/month=01/day=15/hour=09/window=1800003600-1800003720-bad-n2.parquet",
      start: new Date(hour09Start).toISOString(),
      end: new Date(hour09End).toISOString(),
      size: badRawBuf.byteLength,
      rows: 2,
      etag: '"bad-raw-09"',
    };
    const badSumBuf = parquetWriteBuffer({
      kvMetadata: [{ key: "flp_summary", value: "2" }],
      columnData: [
        { name: "bundle", type: "STRING", data: ["overview"] },
        { name: "bucket", type: "INT64", data: [null] },
        { name: "field", type: "STRING", data: ["all"] },
        { name: "value", type: "STRING", data: ["all"] },
        { name: "truncated", type: "BOOLEAN", data: [false] },
        { name: "requests", type: "INT64", data: [BigInt(2)] },
      ],
    });
    const badBundle = {
      key: "processed/summary_bundle/request/year=2027/month=01/day=15/hour_bundle=09-c1-n2-h0000000000000001.parquet",
      start: new Date(hour09Start).toISOString(),
      end: new Date(hour09End).toISOString(),
      size: badSumBuf.byteLength,
      rows: 2,
      sources: 1,
      etag: '"bad-bundle-09"',
    };
    const requests: string[] = [];
    const base = fixtureSource(
      [],
      { ...buffers, [badRawFile.key]: badRawBuf, [badBundle.key]: badSumBuf },
      { json: [], files: [], summary: [] },
      [],
    );
    const warnSpy = vi.spyOn(console, "warn").mockImplementation(() => {});
    try {
      const result = await runDashboard(
        {
          ...base,
          async fetchJson(url) {
            requests.push(url);
            const params = new URL(url, "http://x").searchParams;
            if (params.get("view") === "summary") {
              return { files: [hour08, badBundle], next_cursor: null, complete: true };
            }
            const reqFrom = Date.parse(params.get("from")!);
            const reqTo = Date.parse(params.get("to")!);
            return {
              files: [...raw08, badRawFile].filter((f) => Date.parse(f.end) > reqFrom && Date.parse(f.start) < reqTo),
              next_cursor: null,
              complete: true,
            };
          },
        },
        {
          from: new Date(hour08Start).toISOString(),
          to: new Date(hour09End).toISOString(),
          concurrency: 1,
        },
      );
      expect(result.totalRequests).toBe(802);
      expect(result.stats.summaryRejections).toEqual({ decode_null: 1 });
      const rawCalls = requests.filter((u) => new URL(u, "http://x").searchParams.get("view") !== "summary");
      expect(rawCalls).toHaveLength(1);
      expect(Date.parse(new URL(rawCalls[0], "http://x").searchParams.get("from")!)).toBe(hour09Start);
      expect(Date.parse(new URL(rawCalls[0], "http://x").searchParams.get("to")!)).toBe(hour09End);
    } finally {
      warnSpy.mockRestore();
    }

    clearDashboardMemo();
    const suppRawBuf = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(hour09Start + 10_000), new Date(hour09Start + 20_000)] },
        { name: "status", type: "INT32", data: [200, 200] },
        { name: "cache", type: "STRING", data: ["HIT", "HIT"] },
        { name: "resp_bytes", type: "INT32", data: [100, 100] },
        { name: "tenant_tag", type: "STRING", data: ["acme", "beta"] },
      ],
    });
    const suppRawFile = {
      key: "processed/request/year=2027/month=01/day=15/hour=09/window=1800003600-1800003720-sup-n2.parquet",
      start: new Date(hour09Start).toISOString(),
      end: new Date(hour09End).toISOString(),
      size: suppRawBuf.byteLength,
      rows: 2,
      etag: '"sup-raw-09"',
    };
    const suppSumBuf = parquetWriteBuffer({
      kvMetadata: [{ key: "flp_summary", value: "4" }, { key: "flp_summary_weights_exact", value: "1" }],
      columnData: [
        { name: "bundle", type: "STRING", data: ["time_series"] },
        { name: "bucket", type: "INT64", data: [BigInt(hour09Start)] },
        { name: "field", type: "STRING", data: ["all"] },
        { name: "value", type: "STRING", data: ["all"] },
        { name: "truncated", type: "BOOLEAN", data: [false] },
        { name: "requests", type: "DOUBLE", data: [2] },
        { name: "cache_state_v2_requests", type: "DOUBLE", data: [2] },
        { name: "status_4xx", type: "DOUBLE", data: [0] },
        { name: "status_5xx", type: "DOUBLE", data: [0] },
        { name: "hits", type: "DOUBLE", data: [2] },
        { name: "miss_requests", type: "DOUBLE", data: [0] },
        { name: "cache_total", type: "DOUBLE", data: [2] },
        { name: "resp_bytes_sum", type: "DOUBLE", data: [200] },
      ],
    });
    const suppBundle = {
      key: "processed/summary_bundle/request/year=2027/month=01/day=15/hour_bundle=09-c1-n2-h0000000000000002.parquet",
      start: new Date(hour09Start).toISOString(),
      end: new Date(hour09End).toISOString(),
      size: suppSumBuf.byteLength,
      rows: 2,
      sources: 1,
      etag: '"sup-bundle-09"',
    };
    const suppRequests: string[] = [];
    const suppBase = fixtureSource(
      [],
      { [suppRawFile.key]: suppRawBuf, [suppBundle.key]: suppSumBuf },
      { json: [], files: [], summary: [] },
      [],
    );
    const suppResult = await runDashboard(
      {
        ...suppBase,
        async fetchJson(url) {
          suppRequests.push(url);
          const params = new URL(url, "http://x").searchParams;
          if (params.get("view") === "summary") {
            return { files: [suppBundle], next_cursor: null, complete: true };
          }
          return { files: [suppRawFile], next_cursor: null, complete: true };
        },
      },
      {
        from: new Date(hour09Start).toISOString(),
        to: new Date(hour09End).toISOString(),
        customFields: [{ id: "tenant_tag", type: "string" }],
        builtinFields: [],
        concurrency: 1,
      },
    );
    expect(suppResult.totalRequests).toBe(2);
    expect(suppResult.stats.summaryRejections).toBeUndefined();
    expect(suppResult.cards.tenant_tag.top).toEqual([
      { value: "acme", count: 1 },
      { value: "beta", count: 1 },
    ]);
    expect(suppRequests.some((u) => new URL(u, "http://x").searchParams.get("summaries") === "1")).toBe(false);
    expect(suppRequests.filter((u) => new URL(u, "http://x").searchParams.get("view") !== "summary")).toHaveLength(1);
  });

  it("clips a bridging day_compact returned for an uncovered boundary hour without double-counting bundled hours", async () => {
    clearDashboardMemo();
    const { files, buffers } = loadSummaryFixtures("../dashboard/__fixtures__/summaries");
    const hour08 = files("hour", (e) => e.sources === 4 && e.key.includes("hour_bundle=08"))[0];
    const hour08Start = Date.parse(hour08.start);
    const fromMs = hour08Start - 1_800_000;
    const toMs = hour08Start + 3_600_000;
    const dayStart = Date.parse("2027-01-15T00:00:00Z");
    const dayEnd = dayStart + 86_400_000;
    const dayCompactBuf = await parquetFixture([
      { timestamp: fromMs + 60_000, status: 200, cache: "HIT", resp_bytes: 100, host: "edge.example", country: "US" },
      { timestamp: hour08Start + 60_000, status: 200, cache: "HIT", resp_bytes: 100, host: "dup.example", country: "US" },
    ]);
    const dayCompactFile = {
      key: "processed/request/year=2027/month=01/day=15/compact=1800000000-1800086400-c24-n2-aaaa.parquet",
      start: new Date(dayStart).toISOString(),
      end: new Date(dayEnd).toISOString(),
      size: dayCompactBuf.byteLength,
      rows: 2,
      etag: '"dc-bridge-1"',
    };
    const base = fixtureSource(
      [],
      { ...buffers, [dayCompactFile.key]: dayCompactBuf },
      { json: [], files: [], summary: [] },
      [],
    );
    const requests: string[] = [];
    const result = await runDashboard(
      {
        ...base,
        async fetchJson(url) {
          requests.push(url);
          const params = new URL(url, "http://x").searchParams;
          if (params.get("view") === "summary") {
            return { files: [hour08], next_cursor: null, complete: true };
          }
          return { files: [dayCompactFile], next_cursor: null, complete: true };
        },
      },
      {
        from: new Date(fromMs).toISOString(),
        to: new Date(toMs).toISOString(),
        concurrency: 1,
      },
    );
    // 800 from hour_bundle=08 + 1 from [07:30, 08:00), NOT the duplicate row at 08:01.
    expect(result.totalRequests).toBe(801);
    expect(requests.some((u) => new URL(u, "http://x").searchParams.get("summaries") === "1")).toBe(false);
  });

  it("accepts boundary-hour sub_bundle files over a bridging hour compact and clips the compact to the uncovered edge", async () => {
    clearDashboardMemo();
    const hourStart = Date.parse("2027-01-15T07:00:00Z");
    const q30Start = hourStart + 30 * 60_000;
    const q45Start = hourStart + 45 * 60_000;
    const hourEnd = hourStart + 3_600_000;
    const fromMs = hourStart + 24 * 60_000;

    const makeSubBuf = (bucketMs: number, count: number) => parquetWriteBuffer({
      kvMetadata: [{ key: "flp_summary", value: "4" }, { key: "flp_summary_weights_exact", value: "1" }],
      columnData: [
        { name: "bundle", type: "STRING", data: ["time_series"] },
        { name: "bucket", type: "INT64", data: [BigInt(bucketMs)] },
        { name: "field", type: "STRING", data: ["all"] },
        { name: "value", type: "STRING", data: ["all"] },
        { name: "truncated", type: "BOOLEAN", data: [false] },
        { name: "requests", type: "DOUBLE", data: [count] },
        { name: "cache_state_v2_requests", type: "DOUBLE", data: [count] },
        { name: "status_4xx", type: "DOUBLE", data: [0] },
        { name: "status_5xx", type: "DOUBLE", data: [0] },
        { name: "hits", type: "DOUBLE", data: [count] },
        { name: "miss_requests", type: "DOUBLE", data: [0] },
        { name: "cache_total", type: "DOUBLE", data: [count] },
        { name: "resp_bytes_sum", type: "DOUBLE", data: [count * 100] },
      ],
    });
    const sub30Buf = makeSubBuf(q30Start, 3);
    const sub45Buf = makeSubBuf(q45Start, 5);
    const sub30 = {
      key: `processed/summary_bundle/request/sha256=${"c".repeat(64)}/year=2027/month=01/day=15/sub_bundle=07-30-c2-n3-h0000000000000030.parquet`,
      start: new Date(q30Start).toISOString(),
      end: new Date(q45Start).toISOString(),
      size: sub30Buf.byteLength,
      rows: 3,
      sources: 2,
      kind: "hour" as const,
      etag: '"sub-07-30"',
    };
    const sub45 = {
      key: `processed/summary_bundle/request/sha256=${"c".repeat(64)}/year=2027/month=01/day=15/sub_bundle=07-45-c2-n5-h0000000000000045.parquet`,
      start: new Date(q45Start).toISOString(),
      end: new Date(hourEnd).toISOString(),
      size: sub45Buf.byteLength,
      rows: 5,
      sources: 2,
      kind: "hour" as const,
      etag: '"sub-07-45"',
    };
    const compactBuf = await parquetFixture([
      { timestamp: hourStart + 25 * 60_000, status: 200, cache: "HIT", resp_bytes: 100, host: "edge.example", country: "US" },
      { timestamp: q30Start + 5 * 60_000, status: 200, cache: "HIT", resp_bytes: 100, host: "dup30.example", country: "US" },
      { timestamp: q45Start + 5 * 60_000, status: 200, cache: "HIT", resp_bytes: 100, host: "dup45.example", country: "US" },
    ]);
    const compactFile = {
      key: `processed/request/year=2027/month=01/day=15/hour=07/compact=${hourStart / 1000}-${hourEnd / 1000}-c6-n3-deadbeefcafe0007.parquet`,
      start: new Date(hourStart).toISOString(),
      end: new Date(hourEnd).toISOString(),
      size: compactBuf.byteLength,
      rows: 3,
      etag: '"cmp-07-bridge"',
    };
    const base = fixtureSource(
      [],
      { [sub30.key]: sub30Buf, [sub45.key]: sub45Buf, [compactFile.key]: compactBuf },
      { json: [], files: [], summary: [] },
      [],
    );
    const requests: string[] = [];
    const result = await runDashboard(
      {
        ...base,
        async fetchJson(url) {
          requests.push(url);
          const params = new URL(url, "http://x").searchParams;
          if (params.get("view") === "summary") {
            return { files: [sub30, sub45], next_cursor: null, complete: true };
          }
          return { files: [compactFile], next_cursor: null, complete: true };
        },
      },
      {
        from: new Date(fromMs).toISOString(),
        to: new Date(hourEnd + 30 * 60_000).toISOString(),
        builtinFields: [],
        concurrency: 1,
      },
    );
    // 1 row from [07:24, 07:30) + 3 from sub_bundle=07-30 + 5 from sub_bundle=07-45.
    expect(result.totalRequests).toBe(9);
    const rawCalls = requests.filter((u) => new URL(u, "http://x").searchParams.get("view") !== "summary");
    expect(rawCalls).toHaveLength(2);
    expect(Date.parse(new URL(rawCalls[0], "http://x").searchParams.get("from")!)).toBe(fromMs);
    expect(Date.parse(new URL(rawCalls[0], "http://x").searchParams.get("to")!)).toBe(q30Start);
    expect(Date.parse(new URL(rawCalls[1], "http://x").searchParams.get("from")!)).toBe(hourEnd);
    expect(Date.parse(new URL(rawCalls[1], "http://x").searchParams.get("to")!)).toBe(hourEnd + 30 * 60_000);
  });

  it("projects boundary-hour request compacts via ranges instead of blind whole-file HTTP 200s on wide dashboard scans", async () => {
    clearDashboardMemo();
    const hourStart = Date.parse("2026-10-29T10:00:00Z");
    const hourEnd = hourStart + 3_600_000;
    const fromMs = hourStart + 24 * 60_000;
    const n = 1200;
    const at = (i: number) => hourStart + Math.floor(i / 200) * 600_000 + (i % 200) * 3000;
    let seed = 13;
    const hex = (len: number) => Array.from({ length: len }, () => {
      seed = (seed * 1103515245 + 12345) % 2147483648;
      return seed.toString(16).padStart(8, "0");
    }).join("");
    const compactBuf = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: 200,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: n }, (_, i) => new Date(at(i))) },
        { name: "status", type: "INT32", data: Array.from({ length: n }, () => 200) },
        { name: "cache", type: "STRING", data: Array.from({ length: n }, () => "HIT") },
        { name: "resp_bytes", type: "INT64", data: Array.from({ length: n }, () => BigInt(100)) },
        { name: "edge", type: "BOOLEAN", data: Array.from({ length: n }, () => true) },
        { name: "url", type: "STRING", data: Array.from({ length: n }, () => `/${hex(16)}`) },
        { name: "unused_wide", type: "STRING", data: Array.from({ length: n }, () => hex(64)) },
      ],
    });
    expect(compactBuf.byteLength).toBeGreaterThan(256 * 1024);
    expect(compactBuf.byteLength).toBeLessThan(6 * 1024 * 1024);
    const compactFile = {
      key: `processed/request/year=2026/month=10/day=29/hour=10/compact=${hourStart / 1000}-${hourEnd / 1000}-c6-n${n}-deadbeefcafe0010.parquet`,
      start: new Date(hourStart).toISOString(),
      end: new Date(hourEnd).toISOString(),
      size: compactBuf.byteLength,
      rows: n,
      etag: '"boundary-wide-1"',
    };
    const expectedCount = Array.from({ length: n }, (_, i) => at(i)).filter((ts) => ts >= fromMs && ts < hourEnd).length;
    const http = async (file: { key: string }) => ({
      kind: "http" as const,
      url: `https://fla.example/api/file/${file.key}`,
      cached: false,
    });

    // 1. Unbundled boundary compact (readEdge, 60% overlap).
    const baseEdge = fixtureSource(
      [{ files: [compactFile], next_cursor: null, complete: true }],
      { [compactFile.key]: compactBuf },
      undefined,
      [{ files: [], next_cursor: null, complete: true }],
    );
    const edgeFetchFile = vi.spyOn(baseEdge, "fetchFile");
    let edgeRanges = 0;
    const edgeResult = await runDashboard(
      {
        ...baseEdge,
        openParquet: http,
        fetchRange: async (_file, start, end) => {
          edgeRanges++;
          return compactBuf.slice(start, end);
        },
      },
      {
        from: new Date(fromMs).toISOString(),
        to: new Date(hourEnd + 3_600_000).toISOString(),
        concurrency: 1,
      },
    );
    expect(edgeResult.totalRequests).toBe(expectedCount);
    expect(edgeFetchFile).not.toHaveBeenCalled();
    expect(edgeRanges).toBeGreaterThan(0);

    // 2. Clipped boundary compact alongside an accepted sub_bundle (getClippedReader, 60% overlap).
    clearDashboardMemo();
    const hour11Start = hourEnd;
    const q11End = hour11Start + 15 * 60_000;
    const sub11Buf = parquetWriteBuffer({
      kvMetadata: [{ key: "flp_summary", value: "4" }, { key: "flp_summary_weights_exact", value: "1" }],
      columnData: [
        { name: "bundle", type: "STRING", data: ["time_series"] },
        { name: "bucket", type: "INT64", data: [BigInt(hour11Start)] },
        { name: "field", type: "STRING", data: ["all"] },
        { name: "value", type: "STRING", data: ["all"] },
        { name: "truncated", type: "BOOLEAN", data: [false] },
        { name: "requests", type: "DOUBLE", data: [4] },
        { name: "cache_state_v2_requests", type: "DOUBLE", data: [4] },
        { name: "status_4xx", type: "DOUBLE", data: [0] },
        { name: "status_5xx", type: "DOUBLE", data: [0] },
        { name: "hits", type: "DOUBLE", data: [4] },
        { name: "miss_requests", type: "DOUBLE", data: [0] },
        { name: "cache_total", type: "DOUBLE", data: [4] },
        { name: "resp_bytes_sum", type: "DOUBLE", data: [400] },
      ],
    });
    const sub11 = {
      key: `processed/summary_bundle/request/sha256=${"d".repeat(64)}/year=2026/month=10/day=29/sub_bundle=11-00-c2-n4-h0000000000000011.parquet`,
      start: new Date(hour11Start).toISOString(),
      end: new Date(q11End).toISOString(),
      size: sub11Buf.byteLength,
      rows: 4,
      sources: 2,
      kind: "hour" as const,
      etag: '"sub-11-00"',
    };
    const bridgeFile = {
      ...compactFile,
      key: `processed/request/year=2026/month=10/day=29/hour=10/compact=${hourStart / 1000}-${q11End / 1000}-c6-n${n}-deadbeefcafe0011.parquet`,
      end: new Date(q11End).toISOString(),
      etag: '"boundary-clip-1"',
    };
    const baseClip = fixtureSource(
      [],
      { [bridgeFile.key]: compactBuf, [sub11.key]: sub11Buf },
      { json: [], files: [], summary: [] },
      [],
    );
    const clipFetchFile = vi.spyOn(baseClip, "fetchFile");
    let clipRanges = 0;
    const clipResult = await runDashboard(
      {
        ...baseClip,
        openParquet: http,
        async fetchJson(url) {
          const params = new URL(url, "http://x").searchParams;
          if (params.get("view") === "summary") {
            return { files: [sub11], next_cursor: null, complete: true };
          }
          return { files: [bridgeFile], next_cursor: null, complete: true };
        },
        fetchRange: async (_file, start, end) => {
          clipRanges++;
          return compactBuf.slice(start, end);
        },
      },
      {
        from: new Date(fromMs).toISOString(),
        to: new Date(hour11Start + 30 * 60_000).toISOString(),
        builtinFields: [],
        concurrency: 1,
      },
    );
    expect(clipResult.totalRequests).toBe(expectedCount + 4);
    expect(clipFetchFile.mock.calls.map(([key]) => key)).not.toContain(bridgeFile.key);
    expect(clipRanges).toBeGreaterThan(0);
  });

  it("projects unfiltered full-card request compacts above wholeReadLimits with _fla_source_fields_v1 and keeps small/cached reads whole", async () => {
    clearDashboardMemo();
    const hourStart = Date.parse("2026-10-29T10:00:00Z");
    const hourEnd = hourStart + 3_600_000;
    const n = 1200;
    const at = (i: number) => hourStart + Math.floor(i / 200) * 600_000 + (i % 200) * 3000;
    let seed = 29;
    const hex = (len: number) => Array.from({ length: len }, () => {
      seed = (seed * 1103515245 + 12345) % 2147483648;
      return seed.toString(16).padStart(8, "0");
    }).join("");
    const marker = fixtureSourceMarker(["status", "cache", "resp_bytes", "edge", "url", "country", "waf_sig"]);
    const compactBuf = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: 200,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: n }, (_, i) => new Date(at(i))) },
        { name: "status", type: "INT32", data: Array.from({ length: n }, (_, i) => (i % 9 === 0 ? 404 : 200)) },
        { name: "cache", type: "STRING", data: Array.from({ length: n }, (_, i) => (i % 3 === 0 ? "MISS" : "HIT")) },
        { name: "resp_bytes", type: "INT64", data: Array.from({ length: n }, (_, i) => BigInt(150 + (i % 11))) },
        { name: "edge", type: "BOOLEAN", data: Array.from({ length: n }, (_, i) => i % 4 !== 0) },
        { name: "url", type: "STRING", data: Array.from({ length: n }, () => `/${hex(12)}`) },
        { name: "country", type: "STRING", data: Array.from({ length: n }, (_, i) => (i % 2 === 0 ? "US" : "GB")) },
        { name: "waf_sig", type: "STRING", data: Array.from({ length: n }, (_, i) => (i % 5 === 0 ? "sig-a" : "sig-b")) },
        { name: "_fla_source_fields_v1", type: "STRING", data: Array.from({ length: n }, () => marker) },
        { name: "unused_wide", type: "STRING", data: Array.from({ length: n }, () => hex(64)) },
      ],
    });
    expect(compactBuf.byteLength).toBeGreaterThan(256 * 1024);
    expect(compactBuf.byteLength).toBeLessThan(6 * 1024 * 1024);
    const compactFile = {
      key: `processed/request/year=2026/month=10/day=29/hour=10/compact=${hourStart / 1000}-${hourEnd / 1000}-c6-n${n}-deadbeefcafe0020.parquet`,
      start: new Date(hourStart).toISOString(),
      end: new Date(hourEnd).toISOString(),
      size: compactBuf.byteLength,
      rows: n,
      etag: '"full-card-compact-1"',
    };
    const http = async (file: { key: string }) => ({
      kind: "http" as const,
      url: `https://fla.example/api/file/${file.key}`,
      cached: false,
    });
    const options = {
      from: new Date(hourStart).toISOString(),
      to: new Date(hourEnd).toISOString(),
      concurrency: 1,
    };

    const unprojectedRollups = new Map<string, unknown>();
    const unprojected = await runDashboard(
      {
        ...fixtureSource(
          [{ files: [compactFile], next_cursor: null, complete: true }],
          { [compactFile.key]: compactBuf },
        ),
        openParquet: http,
        readRollup: async () => null,
        writeRollup: async (key, rollup) => {
          unprojectedRollups.set(key, rollup);
        },
      },
      options,
    );
    clearDashboardMemo();

    const projectedRollups = new Map<string, unknown>();
    const baseProj = fixtureSource(
      [{ files: [compactFile], next_cursor: null, complete: true }],
      { [compactFile.key]: compactBuf },
    );
    const projFetchFile = vi.spyOn(baseProj, "fetchFile");
    const projRanges: [number, number][] = [];
    const projected = await runDashboard(
      {
        ...baseProj,
        openParquet: http,
        fetchRange: async (_file, start, end) => {
          projRanges.push([start, end]);
          return compactBuf.slice(start, end);
        },
        readRollup: async () => null,
        writeRollup: async (key, rollup) => {
          projectedRollups.set(key, rollup);
        },
      },
      options,
    );
    expect(projected.totalRequests).toBe(n);
    expect(projFetchFile).not.toHaveBeenCalled();
    expect(projRanges.length).toBeGreaterThan(0);
    const projBytes = projRanges.reduce((sum, [start, end]) => sum + end - start, 0);
    expect(projBytes).toBeLessThan(compactBuf.byteLength);
    const { stats: _pStats, ...projAnswer } = projected;
    const { stats: _uStats, ...unprojAnswer } = unprojected;
    expect(projAnswer).toEqual(unprojAnswer);
    const projRollup = projectedRollups.get(compactFile.key) as { sourceFields?: string[] } | undefined;
    const unprojRollup = unprojectedRollups.get(compactFile.key) as { sourceFields?: string[] } | undefined;
    expect(projRollup?.sourceFields).toBeDefined();
    expect(projRollup?.sourceFields?.sort()).toEqual(unprojRollup?.sourceFields?.sort());
    expect(projRollup?.sourceFields).toEqual(
      expect.arrayContaining(["status", "cache", "edge", "url", "country", "waf_sig"]),
    );

    // Tiny 2-min windows (both <=256 KiB and >256 KiB), <=256 KiB compacts, and cached-whole compacts skip footer probes.
    const smallBuf = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(hourStart + 1000), new Date(hourStart + 2000)] },
        { name: "status", type: "INT32", data: [200, 200] },
        { name: "cache", type: "STRING", data: ["HIT", "HIT"] },
        { name: "resp_bytes", type: "INT64", data: [BigInt(100), BigInt(100)] },
        { name: "edge", type: "BOOLEAN", data: [true, true] },
        { name: "url", type: "STRING", data: ["/a", "/b"] },
      ],
    });
    expect(smallBuf.byteLength).toBeLessThan(256 * 1024);
    const twoMinSmall = {
      key: `processed/request/year=2026/month=10/day=29/hour=10/window=${hourStart / 1000}-${hourStart / 1000 + 120}-n2-s1.parquet`,
      start: new Date(hourStart).toISOString(),
      end: new Date(hourStart + 120_000).toISOString(),
      size: smallBuf.byteLength,
      rows: 2,
      etag: '"win-small"',
    };
    const twoMinLarge = {
      ...compactFile,
      key: `processed/request/year=2026/month=10/day=29/hour=10/window=${hourStart / 1000}-${hourStart / 1000 + 120}-n${n}-s2.parquet`,
      end: new Date(hourStart + 120_000).toISOString(),
      etag: '"win-large"',
    };
    const smallCompact = {
      ...twoMinSmall,
      key: `processed/request/year=2026/month=10/day=29/hour=10/compact=${hourStart / 1000}-${hourEnd / 1000}-c6-n2-small.parquet`,
      end: new Date(hourEnd).toISOString(),
      etag: '"compact-small"',
    };
    for (const [label, file, buf, hasFile] of [
      ["2-min <=256 KiB", twoMinSmall, smallBuf, false],
      ["2-min >256 KiB", twoMinLarge, compactBuf, false],
      ["compact <=256 KiB", smallCompact, smallBuf, false],
      ["cached-whole compact", compactFile, compactBuf, true],
    ] as const) {
      clearDashboardMemo();
      const base = fixtureSource(
        [{ files: [file], next_cursor: null, complete: true }],
        { [file.key]: buf },
      );
      const fetchFile = vi.spyOn(base, "fetchFile");
      const fetchRange = vi.fn(async (_f: unknown, start: number, end: number) => buf.slice(start, end));
      const res = await runDashboard(
        {
          ...base,
          openParquet: http,
          fetchRange,
          hasFile: async () => hasFile,
        },
        options,
      );
      expect(res.totalRequests, label).toBe(file.rows);
      expect(fetchFile, label).toHaveBeenCalledTimes(1);
      expect(fetchRange, label).not.toHaveBeenCalled();
    }

    // Wide coverageProjection (>60% across >=5 row groups) tail-stitches in 2 range calls instead of 6+ 206s.
    clearDashboardMemo();
    const wideBuf = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: 200,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: n }, (_, i) => new Date(at(i))) },
        { name: "status", type: "INT32", data: Array.from({ length: n }, () => 200) },
        { name: "cache", type: "STRING", data: Array.from({ length: n }, () => "HIT") },
        { name: "resp_bytes", type: "INT64", data: Array.from({ length: n }, () => BigInt(100)) },
        { name: "edge", type: "BOOLEAN", data: Array.from({ length: n }, () => true) },
        { name: "url", type: "STRING", data: Array.from({ length: n }, () => `/${hex(44)}`) },
        { name: "_fla_source_fields_v1", type: "STRING", data: Array.from({ length: n }, () => marker) },
        { name: "unused_gap", type: "STRING", data: Array.from({ length: n }, () => hex(24)) },
      ],
    });
    expect(wideBuf.byteLength).toBeGreaterThan(256 * 1024);
    const wideFile = {
      ...compactFile,
      key: `processed/request/year=2026/month=10/day=29/hour=10/compact=${hourStart / 1000}-${hourEnd / 1000}-c6-n${n}-deadbeefcafe0021.parquet`,
      size: wideBuf.byteLength,
      etag: '"full-card-wide-1"',
    };
    const wideUnproj = await runDashboard(
      {
        ...fixtureSource([{ files: [wideFile], next_cursor: null, complete: true }], { [wideFile.key]: wideBuf }),
        openParquet: http,
      },
      options,
    );
    clearDashboardMemo();
    const wideBase = fixtureSource(
      [{ files: [wideFile], next_cursor: null, complete: true }],
      { [wideFile.key]: wideBuf },
    );
    const wideFetchFile = vi.spyOn(wideBase, "fetchFile");
    const wideRanges: [number, number][] = [];
    const wideProj = await runDashboard(
      {
        ...wideBase,
        openParquet: http,
        fetchRange: async (_file, start, end) => {
          wideRanges.push([start, end]);
          return wideBuf.slice(start, end);
        },
      },
      options,
    );
    expect(wideFetchFile).not.toHaveBeenCalled();
    expect(wideRanges).toHaveLength(2);
    expect(wideRanges.reduce((sum, [start, end]) => sum + end - start, 0)).toBe(wideBuf.byteLength);
    const { stats: _wpStats, ...wideProjAnswer } = wideProj;
    const { stats: _wuStats, ...wideUnprojAnswer } = wideUnproj;
    expect(wideProjAnswer).toEqual(wideUnprojAnswer);
  });
});
