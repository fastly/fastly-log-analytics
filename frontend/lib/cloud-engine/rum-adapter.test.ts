import { expect, it, vi } from "vitest";
import { streamCloudRange } from "./chunk-runner";
import { currentStoreMetaEpoch } from "./dashboard/file-store";
import { enrichRumRollupResourceTimings } from "./rum-adapter";

vi.mock("./chunk-runner", () => ({ streamCloudRange: vi.fn() }));

it("asks request logs only for the beacons' own requests, however many there are", async () => {
  const T0 = 1_700_000_000_000;
  const rids = Array.from({ length: 6_000 }, (_, i) => ({ rid: `rid-${i}` }));
  const requestSql: string[] = [];
  const read = (answer: (sql: string) => unknown[]) => ({
    assertCurrent: () => {},
    getPresentColumns: async () => new Set<string>(),
    executeSql: async (sql: string) => answer(sql),
  });
  const beacons = read((sql) => {
    if (sql.includes("MIN(ts_ms)")) return [{ min_ts: T0, max_ts: T0 + 1 }];
    return sql.includes("SELECT DISTINCT") ? rids : [];
  });
  const requests = read((sql) => {
    requestSql.push(sql);
    return [];
  });
  vi.mocked(streamCloudRange).mockImplementation(async (_from, _to, _signal, datasets, _options, onChunk) => {
    await onChunk((datasets?.[0] === "rum" ? beacons : requests) as never, {} as never);
    return { chunksProcessed: 1, wasChunked: false };
  });

  await enrichRumRollupResourceTimings(
    new Date(T0).toISOString(), new Date(T0 + 1).toISOString(), {}, "svc-1",
    new AbortController().signal, currentStoreMetaEpoch(), { withAnalyticalQueue: (work) => work() },
  );

  expect(requestSql).toHaveLength(1);
  expect(requestSql[0].match(/'rid-\d+'/g)).toHaveLength(rids.length);
});
