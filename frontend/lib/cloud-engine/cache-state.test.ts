// @vitest-environment node
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import spec from "../../../catalog_data/fastly_cache_states.json";
import {
  CACHE_OUTCOMES,
  CACHE_RATIOS,
  cacheNoOriginSql,
  cacheOriginSql,
  cacheRatio,
  cacheRatioSql,
  cacheOutcomeInSql,
  cacheOutcomeSql,
  classifyCacheState,
  type CacheOutcome,
} from "./cache-state";

type Conn = { query(sql: string): { toArray(): Record<string, unknown>[] }; close(): void };
type Db = { instantiate(): Promise<void>; reset(): void | Promise<void>; connect(): Conn };

const sqlString = (value: string) => `'${value.replaceAll("'", "''")}'`;

const suffixes = Object.keys(spec.suffixes);
const extraStates: (string | null)[] = [
  ...Object.keys(spec.base_states).flatMap((base) => [
    base,
    base.toLowerCase(),
    ...suffixes.map((s) => `${base}-${s}`),
    ...suffixes.flatMap((a) => suffixes.map((b) => `${base}-${a}-${b}`)),
    `${base}-REFRESH-WAIT-CLUSTER`,
    `${base}X`,
  ]),
  ...Object.keys(spec.base_prefixes).flatMap((prefix) => [
    prefix,
    `${prefix}X`,
    `${prefix}X-CLUSTER`,
    `${prefix.slice(0, -1)}`,
    `${prefix.slice(0, -1)}-CLUSTER`,
    `${prefix.slice(0, -1)}-WAIT-REFRESH`,
  ]),
  "-CLUSTER", "WAIT", "REFRESH", "HIT--CLUSTER", "HIT-CLUSTER-", "\tmiss-wait\n", "HIT STALE", "O'HIT",
];

describe("classifyCacheState", () => {
  it.each(spec.cases)("classifies $state per the canonical spec", (c) => {
    expect(classifyCacheState(c.state)).toEqual({
      outcome: c.outcome, origin: c.origin, clustered: c.clustered, collapsed: c.collapsed, refreshed: c.refreshed,
    });
  });

  it("treats non-string values as unknown state", () => {
    expect(classifyCacheState(undefined)).toEqual({
      outcome: "other", origin: "unknown", clustered: false, collapsed: false, refreshed: false,
    });
    expect(classifyCacheState(42).outcome).toBe("other");
  });
});

describe("cache ratios", () => {
  it("defines hit_ratio as hits over hits plus misses", () => {
    expect(CACHE_RATIOS.hit_ratio).toEqual({ numerator: ["hit"], denominator: ["hit", "miss"], description: expect.any(String) });
    expect(cacheRatio({ hit: 3, miss: 1, pass: 10, synthetic: 5, error: 2, other: 7 })).toBe(0.75);
    expect(cacheRatio({ hit: 3, miss: 1 }, "hit_ratio", 100)).toBe(75);
    expect(cacheRatio({ pass: 10, synthetic: 4 })).toBeNull();
  });
});

describe("generated DuckDB cache-state SQL", () => {
  let db: Db;
  let conn: Conn;

  beforeAll(async () => {
    const getBuiltin = (process as unknown as { getBuiltinModule: (id: string) => unknown }).getBuiltinModule;
    const req = (getBuiltin("module") as { createRequire: (url: string) => (id: string) => unknown })
      .createRequire(import.meta.url);
    const path = getBuiltin("path") as { resolve: (...p: string[]) => string; join: (...p: string[]) => string };
    const duckdb = req("@duckdb/duckdb-wasm/dist/duckdb-node-blocking") as {
      createDuckDB(bundles: unknown, logger: unknown, runtime: unknown): Promise<Db>;
      VoidLogger: new () => unknown;
      NODE_RUNTIME: unknown;
    };
    const dist = path.resolve(process.cwd(), "node_modules/@duckdb/duckdb-wasm/dist");
    db = await duckdb.createDuckDB({ eh: {
      mainModule: path.join(dist, "duckdb-eh.wasm"), mainWorker: path.join(dist, "duckdb-node-eh.worker.cjs"),
    } }, new duckdb.VoidLogger(), duckdb.NODE_RUNTIME);
    await db.instantiate();
    conn = db.connect();
  }, 60_000);

  afterAll(async () => {
    conn?.close();
    await db?.reset();
  });

  const states = [...spec.cases.map((c) => c.state), ...extraStates];

  it("avoids per-row ASCII translation of canonical states in Origin and Performance scans", () => {
    conn.query(`CREATE TEMP MACRO translate(src, a, b) AS
      CASE WHEN src IN ('HIT', 'MISS-CLUSTER', 'HIT-REFRESH-WAIT', 'PASS')
        THEN error('already normalized') ELSE system.translate(src, a, b) END`);
    try {
      const [row] = conn.query(`SELECT
        count(*) FILTER (WHERE ${cacheNoOriginSql("cache")}) AS no_origin,
        count(*) FILTER (WHERE ${cacheOutcomeInSql("cache", ["miss"])}) AS misses,
        count(*) FILTER (WHERE ${cacheOutcomeInSql("cache", ["pass"])}) AS passes
        FROM (VALUES ('HIT'), ('MISS-CLUSTER'), ('HIT-REFRESH-WAIT'), ('PASS'),
          (' hit-wait '), ('miSs'), (NULL)) t(cache)`).toArray();
      expect([Number(row.no_origin), Number(row.misses), Number(row.passes)]).toEqual([2, 2, 1]);
    } finally {
      conn.query("DROP MACRO translate");
    }
  });

  function evaluate(table: string, valuesSql: string) {
    conn.query(`CREATE OR REPLACE TABLE ${table} AS SELECT * FROM (VALUES ${valuesSql}) t(i, cache)`);
    const predicates = CACHE_OUTCOMES.map((o) => `${cacheOutcomeInSql("cache", [o])} AS is_${o}`).join(", ");
    return conn.query(`SELECT i, ${cacheOutcomeSql("cache")} AS outcome, ${cacheOriginSql("cache")} AS origin,
      ${predicates}, ${cacheOutcomeInSql("cache", ["miss", "pass", "error"])} AS is_miss_pass_error
      FROM ${table} ORDER BY i`).toArray();
  }

  function expectAgreement(rows: Record<string, unknown>[], input: unknown[]) {
    expect(rows).toHaveLength(input.length);
    for (const row of rows) {
      const state = input[Number(row.i)];
      const expected = classifyCacheState(state);
      const actual: Record<string, unknown> = { state, outcome: row.outcome, origin: row.origin };
      for (const o of CACHE_OUTCOMES) actual[`is_${o}`] = row[`is_${o}`];
      actual.is_miss_pass_error = row.is_miss_pass_error;
      const want: Record<string, unknown> = { state, outcome: expected.outcome, origin: expected.origin };
      for (const o of CACHE_OUTCOMES) want[`is_${o}`] = expected.outcome === o;
      want.is_miss_pass_error = (["miss", "pass", "error"] as CacheOutcome[]).includes(expected.outcome);
      expect(actual).toEqual(want);
    }
  }

  it("agrees with the TS classifier and the spec on every VARCHAR case", () => {
    const values = states.map((s, i) => `(${i}, ${s === null ? "NULL::VARCHAR" : sqlString(s)})`).join(", ");
    const rows = evaluate("cache_cases", values);
    expectAgreement(rows, states);
    for (const c of spec.cases) {
      const row = rows[states.indexOf(c.state)];
      expect({ state: c.state, outcome: row.outcome, origin: row.origin })
        .toEqual({ state: c.state, outcome: c.outcome, origin: c.origin });
    }
  });

  it("computes every spec ratio like the TS helper", () => {
    const values = states.map((s, i) => `(${i}, ${s === null ? "NULL::VARCHAR" : sqlString(s)})`).join(", ");
    conn.query(`CREATE OR REPLACE TABLE ratio_cases AS SELECT * FROM (VALUES ${values}) t(i, cache)`);
    const counts: Partial<Record<CacheOutcome, number>> = {};
    for (const s of states) {
      const o = classifyCacheState(s).outcome;
      counts[o] = (counts[o] ?? 0) + 1;
    }
    for (const name of Object.keys(CACHE_RATIOS) as (keyof typeof CACHE_RATIOS)[]) {
      const [row] = conn.query(`SELECT ${cacheRatioSql("cache", name, 100)} AS pct, ${cacheRatioSql("cache", name, 1, "i < 0")} AS none
        FROM ratio_cases`).toArray();
      expect(Number(row.pct)).toBeCloseTo(cacheRatio(counts, name, 100)!, 10);
      expect(row.none).toBeNull();
    }
  });

  it("casts non-VARCHAR columns the same way", () => {
    const rows = evaluate("cache_ints", "(0, 7), (1, NULL::INTEGER)");
    expectAgreement(rows, [7, null]);
  });
});
