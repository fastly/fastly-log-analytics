import {
  GENERATED_CLOUD_WIRE_SLOTS,
  GENERATED_SOURCE_MARKER_COMPLETE_PROBABILITY_V2_BIT,
} from "../generated/catalogMeta.generated";

const SOURCE_MARKER_COMPLETE_PROBABILITY_V2_BIT = GENERATED_SOURCE_MARKER_COMPLETE_PROBABILITY_V2_BIT;
const allowedBits = new Uint8Array(32);
allowedBits[31] = 128;
const hasReservedSlotCollision = Object.values(GENERATED_CLOUD_WIRE_SLOTS)
  .some((slot) => slot >= SOURCE_MARKER_COMPLETE_PROBABILITY_V2_BIT);
for (const slot of Object.values(GENERATED_CLOUD_WIRE_SLOTS)) {
  if (slot < SOURCE_MARKER_COMPLETE_PROBABILITY_V2_BIT) allowedBits[Math.floor(slot / 8)] |= 1 << (slot % 8);
}

export function sourceMarkerCompleteProbabilityV2(marker: unknown): boolean | null {
  const match = typeof marker === "string" ? /^([0-9a-fA-F]{64}):((?:!?[a-z0-9_]+(?:,!?[a-z0-9_]+)*)?)$/.exec(marker) : null;
  if (!match || match[2].length > 64 * 50) return null;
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

export function sourceFieldsFromMarker(marker: unknown, fields: ReadonlySet<string>): Set<string> {
  const match = typeof marker === "string" ? /^((?:[0-9a-fA-F]{2})*):((?:!?[a-z0-9_]+(?:,!?[a-z0-9_]+)*)?)$/.exec(marker) : null;
  const custom = new Set(match?.[2].split(",").filter((field) => field && !field.startsWith("!")) ?? []);
  return new Set([...fields].filter((field) => {
    if (!match) return false;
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
