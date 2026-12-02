import { test, expect } from "vitest";
import { buildM4TimeSeriesSql } from "./m4";
import { getDuckDBEngine } from "./duckdb";

test("buildM4TimeSeriesSql zero-span", async () => {
  const engine = getDuckDBEngine();
  await engine.executeSql(`CREATE TABLE raw_m4_data (t INT, v INT)`);
  await engine.executeSql(`INSERT INTO raw_m4_data VALUES (10, 100), (10, 100)`);

  const sql = buildM4TimeSeriesSql("t", "v", 10, 10, 100).replace("${TABLE_PLACEHOLDER}", "raw_m4_data");
  const res = await engine.executeSql(sql);
  expect(res.length).toBeGreaterThan(0);
});
