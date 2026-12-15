import {
  GENERATED_CLOUD_WIRE_SLOTS,
  GENERATED_SOURCE_MARKER_COMPLETE_PROBABILITY_V2_BIT,
} from "../generated/catalogMeta.generated";

const SOURCE_MARKER_COMPLETE_PROBABILITY_V2_BIT = GENERATED_SOURCE_MARKER_COMPLETE_PROBABILITY_V2_BIT;
const SOURCE_MARKER_MAX_BITMAP_HEX_LENGTH = 64;
const SOURCE_MARKER_MAX_CUSTOM_LENGTH = 64 * 50;
const allowedBits = new Uint8Array(32);
allowedBits[31] = 128;
const hasReservedSlotCollision = Object.values(GENERATED_CLOUD_WIRE_SLOTS)
  .some((slot) => slot >= SOURCE_MARKER_COMPLETE_PROBABILITY_V2_BIT);
for (const slot of Object.values(GENERATED_CLOUD_WIRE_SLOTS)) {
  if (slot < SOURCE_MARKER_COMPLETE_PROBABILITY_V2_BIT) allowedBits[Math.floor(slot / 8)] |= 1 << (slot % 8);
}

export function sourceMarkerCompleteProbabilityV2(marker: unknown): boolean | null {
  const match = typeof marker === "string" ? /^([0-9a-fA-F]{64}):((?:!?[a-z0-9_]+(?:,!?[a-z0-9_]+)*)?)$/.exec(marker) : null;
  if (!match || match[2].length > SOURCE_MARKER_MAX_CUSTOM_LENGTH) return null;
  if (hasReservedSlotCollision) return null;
  const bits = Uint8Array.from({ length: 32 }, (_, i) => parseInt(match[1].slice(i * 2, i * 2 + 2), 16));
  if (!(bits[31] & 128) || bits.some((byte, i) => (byte & ~allowedBits[i]) !== 0)) return null;
  const slot = GENERATED_CLOUD_WIRE_SLOTS.sample_prob;
  return (bits[Math.floor(slot / 8)] & (1 << (slot % 8))) !== 0;
}

export class SourceCoverageError extends Error {
  constructor() {
    super("Source field coverage is unknown for the selected range.");
    this.name = "SourceCoverageError";
  }
}

export const UNSAMPLED_SOURCE_COVERAGE = "ins_source/!sampling:unsampled_v2";

export function rangeSources(fields: readonly string[]) {
  let covered = new Set(fields);
  let previous: unknown = Symbol();
  return {
    observe(marker: unknown) {
      if (!covered.size || marker === previous) return;
      previous = marker;
      covered = sourceFieldsFromMarker(marker, covered);
    },
    has: (field: string) => covered.has(field),
    keys: () => [...covered].map(field => `ins_source/${field}`),
  };
}

const unsampledBitmapPattern = Array.from({ length: 64 }, (_, position) => {
  const mask = (allowedBits[Math.floor(position / 2)] >> (position % 2 ? 0 : 4)) & 15;
  const reservedPosition = Math.floor(SOURCE_MARKER_COMPLETE_PROBABILITY_V2_BIT / 8) * 2;
  const digits = [..."0123456789abcdef"].filter((_, digit) =>
    (digit & ~mask) === 0 && (position !== reservedPosition || (digit & 8) !== 0)).join("");
  return `[${digits}]`;
}).join("");

export function unsampledCoverageSql(columns: ReadonlySet<string>): string {
  if (!columns.has("_fla_source_fields_v1") || hasReservedSlotCollision) return "(FALSE)";
  const probability = columns.has("sample_prob") ? '"sample_prob"' : "NULL::DOUBLE";
  return `COALESCE((
    regexp_full_match("_fla_source_fields_v1", '([0-9a-fA-F]{2})*:((!?[a-z0-9_]+)(,!?[a-z0-9_]+)*)?')
    AND length(split_part("_fla_source_fields_v1", ':', 2)) <= ${SOURCE_MARKER_MAX_CUSTOM_LENGTH}
    AND regexp_full_match(lower(split_part("_fla_source_fields_v1", ':', 1)), '${unsampledBitmapPattern}')
    AND CASE WHEN ${sourceFieldCoverageSql(columns, "sample_prob")}
      THEN ${probability} = 1 ELSE ${probability} IS NULL END
  ), FALSE)`;
}

export function sourceFieldsFromMarker(marker: unknown, fields: ReadonlySet<string>): Set<string> {
  if (typeof marker !== "string"
      || marker.length > SOURCE_MARKER_MAX_BITMAP_HEX_LENGTH + 1 + SOURCE_MARKER_MAX_CUSTOM_LENGTH) return new Set();
  const match = /^((?:[0-9a-fA-F]{2})*):((?:!?[a-z0-9_]+(?:,!?[a-z0-9_]+)*)?)$/.exec(marker);
  if (!match || match[1].length > SOURCE_MARKER_MAX_BITMAP_HEX_LENGTH
      || match[2].length > SOURCE_MARKER_MAX_CUSTOM_LENGTH) return new Set();
  const custom = new Set(match[2].split(",").filter((field) => field && !field.startsWith("!")));
  return new Set([...fields].filter((field) => {
    if (!Object.hasOwn(GENERATED_CLOUD_WIRE_SLOTS, field)) return custom.has(field);
    const slot = GENERATED_CLOUD_WIRE_SLOTS[field];
    const byte = match[1].slice(Math.floor(slot / 8) * 2, Math.floor(slot / 8) * 2 + 2);
    return byte.length === 2 && (parseInt(byte, 16) & (1 << (slot % 8))) !== 0;
  }));
}

export function sourceFieldsFromRow(
  marker: unknown,
  fields: ReadonlySet<string>,
  valueOf: (field: string) => unknown,
): Set<string> {
  if (marker != null) return sourceFieldsFromMarker(marker, fields);
  return new Set([...fields].filter((field) => {
    const value = valueOf(field);
    return legacyFieldHasValueEvidence(field) && value != null
      && !(typeof value === "number" && Number.isNaN(value));
  }));
}

// Legacy string and custom fields can be truncated to an empty or partial value.
export function legacyFieldHasValueEvidence(field: string): boolean {
  return field === "status";
}

export function statusCoverageSql(columns: ReadonlySet<string>): string {
  return sourceFieldCoverageSql(columns, "status");
}

export function sourceFieldCoverageSql(columns: ReadonlySet<string>, field: string): string {
  const legacy = field === "status" && columns.has("status") ? '"status" IS NOT NULL' : "FALSE";
  if (!columns.has("_fla_source_fields_v1")) return `(${legacy})`;
  const slot = GENERATED_CLOUD_WIRE_SLOTS[field];
  if (slot === undefined) return "(FALSE)";
  const bit = slot % 8;
  const position = Math.floor(slot / 8) * 2 + (bit < 4 ? 2 : 1);
  const mask = 1 << (bit % 4);
  const digits = [..."0123456789abcdef"].filter((_, n) => (n & mask) !== 0).join("");
  return `(CASE WHEN "_fla_source_fields_v1" IS NULL THEN ${legacy}
    WHEN regexp_full_match("_fla_source_fields_v1", '([0-9a-fA-F]{2})*:((!?[a-z0-9_]+)(,!?[a-z0-9_]+)*)?')
    THEN length(split_part("_fla_source_fields_v1", ':', 1)) <= ${SOURCE_MARKER_MAX_BITMAP_HEX_LENGTH}
      AND length(split_part("_fla_source_fields_v1", ':', 2)) <= ${SOURCE_MARKER_MAX_CUSTOM_LENGTH}
      AND strpos('${digits}', lower(substr("_fla_source_fields_v1", ${position}, 1))) > 0
      AND length(split_part("_fla_source_fields_v1", ':', 1)) >= ${position}
    ELSE FALSE END)`;
}
