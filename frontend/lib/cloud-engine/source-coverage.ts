import { GENERATED_CLOUD_WIRE_SLOTS } from "../generated/catalogMeta.generated";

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
