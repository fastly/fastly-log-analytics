// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { streamCloudRange } from "./chunk-runner";
import { setCloudModeRuntime } from "./mode";
import { cloudNetworkShielding, resetShieldingCache } from "./network-adapter";

vi.mock("./chunk-runner", () => ({
  streamCloudRange: vi.fn(),
}));

describe("cloudNetworkShielding telemetry", () => {
  const start = "2027-01-15T08:00:00.000Z";
  const end = "2027-01-15T09:00:00.000Z";

  const makeDeps = () => ({
    assertAdapterEpoch: vi.fn(),
    customFieldType: () => "string" as const,
    decodeUriStrict: (s: string) => s,
    extractRowGroupFilters: () => [],
    jsonResponse: (body: unknown) =>
      new Response(JSON.stringify(body), { headers: { "content-type": "application/json" } }),
    loadCloudCatalog: async () => ({ fields: [] }),
    withAnalyticalQueue: async <T,>(work: () => Promise<T>) => work(),
    withLoading: async <T,>(_stage: unknown, work: () => Promise<T>) => work(),
  });

  beforeEach(() => {
    resetShieldingCache();
    setCloudModeRuntime(true);
  });

  afterEach(() => {
    setCloudModeRuntime(false);
    vi.mocked(streamCloudRange).mockReset();
  });

  it("emits fla:cloud-worker telemetry with exact rowsScanned on scan and cache hit", async () => {
    const events: Record<string, unknown>[] = [];
    const listener = (event: Event) => events.push((event as CustomEvent).detail as Record<string, unknown>);
    globalThis.addEventListener("fla:cloud-worker", listener);

    let call = 0;
    vi.mocked(streamCloudRange).mockImplementation(async (_from, _to, _signal, _datasets, _options, onChunk) => {
      call += 1;
      const isPhase1 = call === 1;
      await onChunk(
        {
          assertCurrent: () => {},
          release: () => {},
          getPresentColumns: async () => new Set(["prid", "rid", "edge", "pop", "ottfb", "ts_ms"]),
          getCustomColumnTypes: () => new Map(),
          getFileMeta: () => undefined,
          querySql: async () => [],
          executeSql: async () => [],
          forEachRow: async (_sql, visit) => {
            if (isPhase1) {
              visit({ prid: "r1", pop: "IAD", ottfb_us: 10_000, ts_ms: Date.parse(start) + 1_000 });
              visit({ prid: "", pop: "IAD", ottfb_us: 10_000, ts_ms: Date.parse(start) + 2_000 });
            } else {
              visit({ rid: "r1", pop: "EWR", ottfb_us: 25_000 });
            }
          },
        },
        { from: start, to: end, fromMs: Date.parse(start), toMs: Date.parse(end) },
      );
      return { chunksProcessed: 1, wasChunked: false };
    });

    try {
      const makeReq = () =>
        new Request("http://localhost/api/network-health", {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ start_time: start, end_time: end, sections: ["shielding_analysis"] }),
        });

      const first = await cloudNetworkShielding(makeReq(), "/api/network-health", 0, makeDeps());
      expect(first).not.toBeNull();
      expect(await first!.json()).toMatchObject({
        available: true,
        shielding_analysis: { has_data: true, rows: [{ edge_pop: "EWR", shield_pop: "IAD", requests: 1 }] },
      });
      expect(events).toHaveLength(1);
      expect(events[0].rowsScanned).toBe(3);
      expect(typeof events[0].clientElapsedMs).toBe("number");

      const cached = await cloudNetworkShielding(makeReq(), "/api/network-health", 0, makeDeps());
      expect(cached).not.toBeNull();
      expect(events).toHaveLength(2);
      expect(events[1].rowsScanned).toBe(0);
      expect(events[1].filesFetched).toBe(0);
      expect(typeof events[1].clientElapsedMs).toBe("number");
    } finally {
      globalThis.removeEventListener("fla:cloud-worker", listener);
    }
  });

  it("chunks Phase 2 rid IN filters instead of dropping them when shieldByPrid exceeds 5000 keys", async () => {
    const totalKeys = 5002;
    const phase2Sqls: string[] = [];
    let call = 0;
    vi.mocked(streamCloudRange).mockImplementation(async (_from, _to, _signal, _datasets, _options, onChunk) => {
      call += 1;
      const isPhase1 = call === 1;
      await onChunk(
        {
          assertCurrent: () => {},
          release: () => {},
          getPresentColumns: async () => new Set(["prid", "rid", "edge", "pop", "ottfb", "ts_ms"]),
          getCustomColumnTypes: () => new Map(),
          getFileMeta: () => undefined,
          querySql: async () => [],
          executeSql: async () => [],
          forEachRow: async (sql, visit) => {
            if (isPhase1) {
              for (let i = 0; i < totalKeys; i++) {
                visit({ prid: `r${i}`, pop: "IAD", ottfb_us: 10_000, ts_ms: Date.parse(start) + 1_000 });
              }
            } else {
              phase2Sqls.push(sql);
              if (sql.includes("'r0'")) visit({ rid: "r0", pop: "EWR", ottfb_us: 25_000 });
              if (sql.includes("'r5001'")) visit({ rid: "r5001", pop: "EWR", ottfb_us: 30_000 });
            }
          },
        },
        { from: start, to: end, fromMs: Date.parse(start), toMs: Date.parse(end) },
      );
      return { chunksProcessed: 1, wasChunked: false };
    });

    const resp = await cloudNetworkShielding(
      new Request("http://localhost/api/network-health", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ start_time: start, end_time: end, sections: ["shielding_analysis"] }),
      }),
      "/api/network-health",
      0,
      makeDeps(),
    );
    expect(resp).not.toBeNull();
    expect(phase2Sqls).toHaveLength(2);
    expect(phase2Sqls[0]).toContain('AND "rid" IN (');
    expect(phase2Sqls[1]).toContain('AND "rid" IN (');
    expect(phase2Sqls[0]).toContain("'r0'");
    expect(phase2Sqls[0]).not.toContain("'r5001'");
    expect(phase2Sqls[1]).toContain("'r5001'");
    expect(await resp!.json()).toMatchObject({
      available: true,
      shielding_analysis: { has_data: true, rows: [{ edge_pop: "EWR", shield_pop: "IAD", requests: 2 }] },
    });
  });
});
