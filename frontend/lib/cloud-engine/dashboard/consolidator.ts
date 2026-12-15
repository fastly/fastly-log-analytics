import type { DuckDBAnalyticalEngine } from "./duckdb";
import { requireSafeIdent } from "../sql-validator";

export interface ConsolidationTarget {
  key: string;
  dimensions: string[];
  metrics: Record<string, string>;
  having?: string;
  orderBy?: string;
  limit?: number;
}

export class QueryConsolidator {
  private targets: ConsolidationTarget[] = [];

  constructor(
    private engine:
      | Pick<DuckDBAnalyticalEngine, "executeSql">
      | { query: (sql: string, params?: unknown[], signal?: AbortSignal) => Promise<Record<string, unknown>[]> },
  ) {}

  add(target: ConsolidationTarget) {
    this.targets.push(target);
  }

  private rewriteExpr(expr: string, key: string, metricAliases: readonly string[]): string {
    let out = expr;
    for (const alias of metricAliases) {
      out = out.replace(new RegExp(`\\b${alias}\\b`, "g"), `${key}__${alias}`);
    }
    return out;
  }

  async execute(
    fromWhere: string,
    params: unknown[] = [],
    signal?: AbortSignal,
  ): Promise<Record<string, Record<string, unknown>[]>> {
    if (this.targets.length === 0) return {};

    const allDims = new Set<string>();
    const allMetrics = new Map<string, string>();

    for (const target of this.targets) {
      const safeKey = requireSafeIdent(target.key, "target.key");
      for (const dim of target.dimensions) {
        if (dim) allDims.add(requireSafeIdent(dim, "dimension"));
      }
      for (const [alias, expr] of Object.entries(target.metrics)) {
        const safeAlias = requireSafeIdent(alias, "metric.alias");
        const scopedAlias = `${safeKey}__${safeAlias}`;
        allMetrics.set(scopedAlias, expr);
      }
    }

    const sets = this.targets.map((t) =>
      t.dimensions.length > 0 ? `(${t.dimensions.join(", ")})` : `()`,
    );

    const groupingCase = this.targets.map((target) => {
      if (allDims.size === 0) return `WHEN true THEN '${target.key}'`;
      const checks = [...allDims].map((d) => {
        return target.dimensions.includes(d) ? `GROUPING(${d}) = 0` : `GROUPING(${d}) = 1`;
      });
      return `WHEN ${checks.join(" AND ")} THEN '${target.key}'`;
    });

    const dimsSelect = [...allDims].join(", ");
    const metricsSelect = [...allMetrics.entries()]
      .map(([alias, expr]) => `${expr} AS ${alias}`)
      .join(",\n          ");

    const havingTargets = this.targets.filter((t) => t.having);
    const havingClauses = havingTargets.map(
      (t) =>
        `(grouping_key = '${t.key}' AND (${this.rewriteExpr(t.having!, t.key, Object.keys(t.metrics))}))`,
    );
    const havingOr =
      havingClauses.length > 0
        ? `WHERE ${havingClauses.join(" OR ")} OR grouping_key NOT IN (${havingTargets.map((t) => `'${t.key}'`).join(", ")})`
        : "";

    const hasWindowQualify = this.targets.some((t) => Boolean(t.orderBy || t.limit));
    const rankArms: string[] = [];
    const qualifyClauses = hasWindowQualify
      ? this.targets.map((t) => {
          let clause = `grouping_key = '${t.key}'`;
          if (t.orderBy || t.limit) {
            const rewrittenOrder = t.orderBy
              ? this.rewriteExpr(t.orderBy, t.key, Object.keys(t.metrics))
              : "";
            const orderPart = rewrittenOrder ? ` ORDER BY ${rewrittenOrder}` : "";
            const rnExpr = `ROW_NUMBER() OVER (PARTITION BY grouping_key${orderPart})`;
            if (rewrittenOrder) {
              rankArms.push(`WHEN grouping_key = '${t.key}' THEN ${rnExpr}`);
            }
            const limitPart =
              t.limit !== undefined ? ` <= ${Math.max(0, Math.trunc(t.limit))}` : " <= 1000000";
            clause = `(${clause} AND ${rnExpr}${limitPart})`;
          }
          return clause;
        })
      : [];
    const qualifyExpr =
      qualifyClauses.length > 0 ? `QUALIFY ${qualifyClauses.join(" OR ")}` : "";
    const rankSelect =
      rankArms.length > 0 ? `, CASE ${rankArms.join(" ")} ELSE 0 END AS __consolidator_rank` : "";
    const orderByExpr =
      rankArms.length > 0 ? "ORDER BY grouping_key ASC, __consolidator_rank ASC" : "";

    const sql = `
      WITH grouped AS (
        SELECT
          CASE
            ${groupingCase.join("\n            ")}
          END AS grouping_key
          ${dimsSelect ? ", " + dimsSelect : ""}
          ${metricsSelect ? ",\n          " + metricsSelect : ""}
        ${fromWhere}
        GROUP BY GROUPING SETS (${sets.join(", ")})
      )
      SELECT *${rankSelect} FROM grouped
      ${havingOr}
      ${qualifyExpr}
      ${orderByExpr}
    `;

    let rows: Record<string, unknown>[];
    if ("query" in this.engine) {
      rows = await this.engine.query(sql, params, signal);
    } else {
      rows = await (
        this.engine as Pick<DuckDBAnalyticalEngine, "executeSql">
      ).executeSql(sql, params, signal);
    }

    const byKey = new Map(this.targets.map((t) => [t.key, t] as const));
    const result: Record<string, Record<string, unknown>[]> = {};
    for (const target of this.targets) {
      result[target.key] = [];
    }

    for (const row of rows) {
      const key = String(row.grouping_key);
      const target = byKey.get(key);
      if (!target) continue;
      const clean: Record<string, unknown> = {};
      for (const dim of target.dimensions) {
        if (dim) clean[dim] = row[dim];
      }
      for (const alias of Object.keys(target.metrics)) {
        clean[alias] = row[`${target.key}__${alias}`];
      }
      result[key].push(clean);
    }

    return result;
  }
}
