import { describe, expect, test, vi } from "vitest";
import { bubbleupCloud } from "./bubbleup";
import { ExpiredDuckDBReadError } from "./dashboard/duckdb-bindings";

describe("bubbleupCloud", () => {
  test("returns empty if no rows", async () => {
    const executeSql = vi.fn().mockResolvedValue([]);
    const getCols = vi.fn().mockResolvedValue(new Set());
    const result = await bubbleupCloud({}, executeSql, getCols);
    expect(result.dimensions).toEqual([]);
  });

  test("computes divergence correctly", async () => {
    const getCols = vi.fn().mockResolvedValue(new Set(["status"]));
    const executeSql = vi.fn().mockImplementation((sql) => {
      if (sql.includes("sel_total")) {
        return Promise.resolve([{ sel_total: 100, base_total: 100 }]);
      }
      return Promise.resolve([
        { val: "200", c_sel: 50, c_base: 50 },
        { val: "500", c_sel: 50, c_base: 0 },
      ]);
    });

    const req = {
      start_time: 100, end_time: 200,
      baseline_start_time: 0, baseline_end_time: 100,
      dimensions: ["status"],
      maskIps: false
    };

    const result = await bubbleupCloud(req, executeSql, getCols);
    expect(result.dimensions).toHaveLength(1);
    expect(result.dimensions[0].dimension).toBe("status");
    expect(result.dimensions[0].values).toHaveLength(2);
    // JS/TVD = 0.5 * (|0.5 - 0.5| + |0.5 - 0.0|) = 0.25
    expect(result.dimensions[0].divergence).toBeCloseTo(0.25);
  });

  test("handles empty baseline_start_time and baseline_end_time without NaN bounds", async () => {
    const getCols = vi.fn().mockResolvedValue(new Set(["status"]));
    const executeSql = vi.fn().mockImplementation((sql, params: unknown[] = []) => {
      for (const p of params) {
        expect(Number.isNaN(p)).toBe(false);
      }
      if (sql.includes("sel_total")) {
        return Promise.resolve([{ sel_total: 20, base_total: 0 }]);
      }
      return Promise.resolve([{ val: "503", c_sel: 20, c_base: 0 }]);
    });

    const result = await bubbleupCloud(
      {
        start_time: "2026-11-06T00:00:00Z",
        end_time: "2026-11-06T01:00:00Z",
        baseline_start_time: "",
        baseline_end_time: "",
        dimensions: ["status"],
      },
      executeSql,
      getCols,
    );
    expect(result.dimensions).toHaveLength(1);
    expect(result.dimensions[0].dimension).toBe("status");
  });

  test("strips PII filter keys, scrubs embedded IPs, and merges scrubbed counts when maskIps is true", async () => {
    const getCols = vi.fn().mockResolvedValue(new Set(["url", "ip", "edge_sid"]));
    const seenSql: string[] = [];
    const executeSql = vi.fn().mockImplementation((sql: string) => {
      seenSql.push(sql);
      if (sql.includes("sel_total")) {
        return Promise.resolve([{ sel_total: 50, base_total: 50 }]);
      }
      return Promise.resolve([
        { val: "https://shop.test/users/203.0.113.1/pay", c_sel: 10, c_base: 2 },
        { val: "https://shop.test/users/203.0.113.2/pay", c_sel: 15, c_base: 3 },
      ]);
    });

    const result = await bubbleupCloud(
      {
        start_time: 100,
        end_time: 200,
        baseline_start_time: 0,
        baseline_end_time: 100,
        maskIps: true,
        dimensions: ["url", "client_ip", "edge_sid"],
        filters: {
          ip: { mode: "include", values: ["203.0.113.1"] },
          client_ip_1: { mode: "include", values: ["203.0.113.2"] },
          c_ip: { mode: "include", values: ["203.0.113.3"] },
          oip: { mode: "include", values: ["203.0.113.4"] },
          origin_ip: { mode: "include", values: ["203.0.113.5"] },
          xff: { mode: "include", values: ["203.0.113.6"] },
          edge_sid: { mode: "include", values: ["sid-secret"] },
          cookie_session: { mode: "include", values: ["cs-secret"] },
          cid: { mode: "include", values: ["cid-secret"] },
          client_id: { mode: "include", values: ["clid-secret"] },
          session_id: { mode: "include", values: ["sess-secret"] },
          status: { mode: "include", values: ["500"] },
        },
      },
      executeSql,
      getCols,
    );

    expect(seenSql.some((s) => s.includes("203.0.113"))).toBe(false);
    expect(seenSql.some((s) => s.includes("sid-secret"))).toBe(false);
    expect(seenSql.some((s) => s.includes('"status"') && s.includes("500"))).toBe(true);
    expect(seenSql.some((s) => s.includes("IS NOT NULL AND CAST(split_part(url, '?', 1) AS VARCHAR) != ''"))).toBe(true);
    expect(result.dimensions).toHaveLength(1);
    expect(result.dimensions[0].dimension).toBe("url");
    expect(result.dimensions[0].values).toEqual([
      {
        value: "https://shop.test/users/0.0.0.0/pay",
        sel_share: 0.5,
        base_share: 0.1,
        delta: 0.4,
        lift: 5,
      },
    ]);
    expect(result.dimensions[0].unique_ratio).toBeCloseTo(1 / 50);
    expect(result.dimensions[0].divergence).toBeCloseTo(0.2);
  });

  test("retains disappearing baseline values where cBase >= 5 and cSel < 5", async () => {
    const getCols = vi.fn().mockResolvedValue(new Set(["pop"]));
    const executeSql = vi.fn().mockImplementation((sql: string) => {
      if (sql.includes("sel_total")) {
        return Promise.resolve([{ sel_total: 100, base_total: 100 }]);
      }
      return Promise.resolve([
        { val: "IAD", c_sel: 100, c_base: 50 },
        { val: "SJC", c_sel: 0, c_base: 50 },
      ]);
    });

    const result = await bubbleupCloud(
      {
        start_time: 100,
        end_time: 200,
        baseline_start_time: 0,
        baseline_end_time: 100,
        dimensions: ["pop"],
      },
      executeSql,
      getCols,
    );

    expect(result.dimensions).toHaveLength(1);
    expect(result.dimensions[0].values).toEqual([
      { value: "IAD", sel_share: 1, base_share: 0.5, delta: 0.5, lift: 2 },
      { value: "SJC", sel_share: 0, base_share: 0.5, delta: 0.5, lift: 0 },
    ]);
    expect(result.dimensions[0].divergence).toBeCloseTo(0.5);
  });

  test("rethrows aborted, ExpiredDuckDBReadError, and fatal DuckDB errors from dimension queries", async () => {
    const getCols = vi.fn().mockResolvedValue(new Set(["status"]));
    const makeSql = (err: unknown) =>
      vi.fn().mockImplementation((sql: string) => {
        if (sql.includes("sel_total")) return Promise.resolve([{ sel_total: 10, base_total: 10 }]);
        return Promise.reject(err);
      });

    await expect(
      bubbleupCloud({ dimensions: ["status"] }, makeSql(new ExpiredDuckDBReadError()), getCols),
    ).rejects.toBeInstanceOf(ExpiredDuckDBReadError);

    await expect(
      bubbleupCloud(
        { dimensions: ["status"] },
        makeSql(new Error("Out of Memory Error: could not allocate")),
        getCols,
      ),
    ).rejects.toThrow(/Out of Memory Error/);

    const ac = new AbortController();
    ac.abort();
    await expect(
      bubbleupCloud({ dimensions: ["status"] }, makeSql(new Error("aborted")), getCols, ac.signal),
    ).rejects.toThrow(/aborted/);
  });
});
