import { test, expect } from "vitest";
import { QueryConsolidator } from "./consolidator";
import { getDuckDBEngine, type DuckDBAnalyticalEngine } from "./duckdb";

test("QueryConsolidator consolidates multiple queries into one pass with mixed orderBy types and params", async () => {
  const engine = getDuckDBEngine();
  try {
    await engine.executeSql(`CREATE TABLE my_test_logs (url VARCHAR, elapsed INT)`);
    await engine.executeSql(`INSERT INTO my_test_logs VALUES ('a', 10), ('a', 20), ('b', 5), ('c', 30)`);

    let callCount = 0;
    const interceptingEngine: Pick<DuckDBAnalyticalEngine, "executeSql"> = {
      executeSql: async <T = Record<string, unknown>>(
        sql: string,
        params?: readonly unknown[],
        signal?: AbortSignal,
      ) => {
        callCount++;
        return engine.executeSql<T>(sql, params, signal);
      },
    };

    const consolidator = new QueryConsolidator(interceptingEngine);
    consolidator.add({
      key: "t1",
      dimensions: ["url"],
      metrics: { count: "COUNT(*)" },
      having: "url IS NOT NULL AND count > 0",
      orderBy: "count DESC, url ASC",
      limit: 2,
    });

    consolidator.add({
      key: "t2",
      dimensions: [],
      metrics: { sum_elapsed: "SUM(elapsed)::BIGINT" },
    });

    const out = await consolidator.execute(`FROM my_test_logs WHERE elapsed >= ?`, [5]);
    expect(callCount).toBe(1);
    expect(out.t1).toEqual([
      { url: "a", count: 2 },
      { url: "b", count: 1 },
    ]);
    expect(out.t2).toEqual([{ sum_elapsed: 65 }]);

    const noWindow = new QueryConsolidator(interceptingEngine);
    noWindow.add({ key: "a", dimensions: ["url"], metrics: { c: "COUNT(*)::BIGINT" } });
    noWindow.add({ key: "b", dimensions: [], metrics: { total: "SUM(elapsed)::BIGINT" } });
    const out2 = await noWindow.execute(`FROM my_test_logs`);
    expect(out2.b).toEqual([{ total: 65 }]);
    expect(out2.a).toHaveLength(3);

    await engine.executeSql(`CREATE TABLE my_order_logs (asn VARCHAR, ms INT)`);
    await engine.executeSql(
      `INSERT INTO my_order_logs VALUES ('AS1', 10), ('AS1', 20), ('AS2', 500), ('AS2', 600), ('AS3', 100)`,
    );
    const ordered = new QueryConsolidator(interceptingEngine);
    ordered.add({
      key: "top_asns",
      dimensions: ["asn"],
      metrics: { p99: "MAX(ms)" },
      orderBy: "p99 DESC NULLS LAST, asn ASC",
      limit: 3,
    });
    ordered.add({ key: "totals", dimensions: [], metrics: { cnt: "COUNT(*)::BIGINT" } });
    const out3 = await ordered.execute(`FROM my_order_logs`);
    expect(out3.top_asns.map((r) => r.asn)).toEqual(["AS2", "AS3", "AS1"]);
  } finally {
    await engine.reset();
  }
});
