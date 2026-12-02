import { requireSafeIdent } from "../sql-validator";

export function buildM4TimeSeriesSql(
  timeColumn: string,
  valueColumn: string,
  startTimeMs: number,
  endTimeMs: number,
  widthPx: number,
  fromSource = "${TABLE_PLACEHOLDER}",
): string {
  const safeTimeCol = requireSafeIdent(timeColumn, "timeColumn");
  const safeValCol = requireSafeIdent(valueColumn, "valueColumn");
  if (!Number.isFinite(startTimeMs) || !Number.isFinite(endTimeMs) || !Number.isFinite(widthPx)) {
    throw new Error("Invalid M4 time range or pixel width");
  }
  const safeSource =
    fromSource === "${TABLE_PLACEHOLDER}" ||
    (/^\(\s*SELECT\b/i.test(fromSource.trim()) && !fromSource.includes(";"))
      ? fromSource
      : requireSafeIdent(fromSource, "fromSource");

  // Guard against divide by zero or invalid ranges
  const safeStart = Math.trunc(startTimeMs);
  const safeEnd = Math.max(safeStart + 1, Math.trunc(endTimeMs));
  const safeWidth = Math.max(1, Math.trunc(widthPx));

  // m4 queries need 4 points per pixel for 0.0% spike loss
  // width_bucket starts at 1
  return `
    WITH m4_buckets AS (
      SELECT
        CAST(FLOOR(${safeWidth} * (TRY_CAST(${safeTimeCol} AS DOUBLE) - ${safeStart}) / (${safeEnd} - ${safeStart})) AS BIGINT) + 1 AS bucket,
        MIN(${safeTimeCol}) AS min_t,
        MAX(${safeTimeCol}) AS max_t,
        ARG_MIN(${safeTimeCol}, ${safeValCol}) AS argmin_t,
        ARG_MAX(${safeTimeCol}, ${safeValCol}) AS argmax_t,
        MIN(${safeValCol}) AS min_v,
        MAX(${safeValCol}) AS max_v,
        ARG_MIN(${safeValCol}, ${safeTimeCol}) AS first_v,
        ARG_MAX(${safeValCol}, ${safeTimeCol}) AS last_v
      FROM ${safeSource}
      GROUP BY bucket
    ), expanded AS (
      SELECT
        UNNEST([min_t, max_t, argmin_t, argmax_t]) AS ts,
        UNNEST([first_v, last_v, min_v, max_v]) AS val
      FROM m4_buckets
    )
    SELECT ts, val
    FROM expanded
    WHERE ts IS NOT NULL AND val IS NOT NULL
    ORDER BY ts ASC
  `;
}
