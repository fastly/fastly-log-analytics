import { parquetWriteBuffer } from "hyparquet-writer";
import {
  GENERATED_CLOUD_WIRE_SLOTS,
  GENERATED_SOURCE_MARKER_COMPLETE_PROBABILITY_V2_BIT,
} from "../../generated/catalogMeta.generated";

// Kept free of the DuckDB engine so Playwright specs, compiled as CommonJS, can import it.
export type FixtureRow = {
  timestamp: number;
  status: number | null;
  cache: string | null;
  resp_bytes: number | null;
  host?: string | null;
  country?: string | null;
  edge?: boolean | null;
  ttl?: number | null;
  age?: number | null;
  /** A custom string field, written only when some row sets it. */
  tenant?: string | null;
  /** A custom numeric field, written only when some row sets it. */
  score?: number | null;
};

const OPTIONAL_DOUBLE_COLUMNS = ["ttl", "age"] as const;

export function fixtureSourceMarker(
  fields: readonly string[],
  options: { completeProbability?: boolean } = {},
): string {
  const slots = fields.map((field) => GENERATED_CLOUD_WIRE_SLOTS[field]).filter((slot) => slot !== undefined);
  if (options.completeProbability) slots.push(GENERATED_SOURCE_MARKER_COMPLETE_PROBABILITY_V2_BIT);
  const bits = new Uint8Array(Math.floor(Math.max(0, ...slots) / 8) + 1);
  for (const slot of slots) bits[Math.floor(slot / 8)] |= 1 << (slot % 8);
  const custom = fields.filter((field) => GENERATED_CLOUD_WIRE_SLOTS[field] === undefined);
  return `${[...bits].map((byte) => byte.toString(16).padStart(2, "0")).join("")}:${custom.join(",")}`;
}

export function parquetFixture(rows: FixtureRow[], omit: string[] = []) {
  const captured = [
    "timestamp", "status", "cache", "resp_bytes", "host", "country", "edge",
    ...OPTIONAL_DOUBLE_COLUMNS.filter((name) => rows.some((row) => row[name] !== undefined)),
    ...(["tenant", "score"] as const).filter((name) => rows.some((row) => row[name] !== undefined)),
  ].filter((field) => !omit.includes(field));
  const marker = fixtureSourceMarker(captured);
  const columns = [
    {
      name: "timestamp",
      type: "TIMESTAMP" as const,
      data: rows.map((r) => new Date(r.timestamp)),
    },
    { name: "status", type: "INT32" as const, data: rows.map((r) => r.status) },
    { name: "cache", type: "STRING" as const, data: rows.map((r) => r.cache) },
    {
      name: "resp_bytes",
      type: "INT64" as const,
      data: rows.map((r) =>
        r.resp_bytes === null ? null : BigInt(r.resp_bytes),
      ),
    },
    {
      name: "host",
      type: "STRING" as const,
      data: rows.map((r) => r.host ?? null),
    },
    {
      name: "country",
      type: "STRING" as const,
      data: rows.map((r) => r.country ?? null),
    },
    {
      name: "edge",
      type: "BOOLEAN" as const,
      data: rows.map((r) => r.edge ?? null),
    },
    {
      name: "_fla_source_fields_v1",
      type: "STRING" as const,
      data: rows.map(() => marker),
    },
    ...OPTIONAL_DOUBLE_COLUMNS.filter((name) =>
      rows.some((r) => r[name] !== undefined),
    ).map((name) => ({
      name,
      type: "DOUBLE" as const,
      data: rows.map((r) => r[name] ?? null),
    })),
    ...(rows.some((r) => r.tenant !== undefined)
      ? [
          {
            name: "tenant",
            type: "STRING" as const,
            data: rows.map((r) => r.tenant ?? null),
          },
        ]
      : []),
    ...(rows.some((r) => r.score !== undefined)
      ? [
          {
            name: "score",
            type: "INT64" as const,
            data: rows.map((r) => (r.score == null ? null : BigInt(r.score))),
          },
        ]
      : []),
  ].filter((column) => !omit.includes(column.name));
  return parquetWriteBuffer({ columnData: columns, codec: "SNAPPY" });
}
