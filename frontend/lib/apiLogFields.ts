import {
  GENERATED_CANONICAL_SYSTEM_FIELD_NAMES,
  GENERATED_SCORING_ATTACH_FIELDS,
  GENERATED_SYSTEM_FIELD_PREFIXES,
} from "./generated/catalogMeta.generated";
import type { components } from "@/types/api.generated";
import type { LogFieldsConfig } from "@/types/api";

export type LogFieldsCatalogLike =
  | components["schemas"]["LogFieldsCatalogResponse"]
  | null
  | undefined;

export function activeLogFieldIds(
  bootstrap: Pick<components["schemas"]["BootstrapResponse"], "services" | "active_service_id" | "active_log_field_ids"> | undefined,
  serviceId: string | null | undefined,
): string[] | undefined {
  const selected = bootstrap?.services?.find(service => service.service_id === serviceId);
  if (Array.isArray(selected?.active_log_field_ids)) return selected.active_log_field_ids;
  const unscoped = !bootstrap?.active_service_id && !bootstrap?.services?.length;
  return unscoped || !serviceId || serviceId === bootstrap?.active_service_id ? bootstrap?.active_log_field_ids : undefined;
}

const PARQUET_SQL_TYPES: Record<string, string> = {
  Utf8: "VARCHAR", Int64: "BIGINT", Float64: "DOUBLE", Boolean: "BOOLEAN",
};

export function withCustomLogFields(
  catalog: NonNullable<LogFieldsCatalogLike>,
  customFields: readonly Record<string, unknown>[],
): NonNullable<LogFieldsCatalogLike> {
  const fields = [...(catalog.fields ?? [])];
  for (const field of customFields) {
    if (field.enabled === false || typeof field.name !== "string") continue;
    const id = field.name;
    const parquetType = typeof field.parquet_type === "string" ? field.parquet_type : undefined;
    const sqlType = parquetType
      ? PARQUET_SQL_TYPES[parquetType] ?? parquetType
      : String(field.duckdb_type ?? field.sql_type ?? "VARCHAR");
    const entry = {
      id,
      label: String(field.label ?? id),
      description: String(field.description ?? ""),
      group: "custom",
      duckdb_type: sqlType,
      sql_type: sqlType,
      value_type: typeof field.value_type === "string" ? field.value_type : undefined,
      is_custom: true,
      filterable: field.filterable !== false,
      show_in_dashboard: field.show_in_dashboard === true,
      show_in_logs: field.show_in_logs !== false,
    };
    const index = fields.findIndex(existing => existing.id === id);
    if (index < 0) fields.push(entry);
    else fields[index] = entry;
  }
  return { ...catalog, fields };
}

function applyGroupDependencies<T extends string | null>(
  groups: Set<T>,
  catalog: LogFieldsCatalogLike,
): void {
  const catalogGroups = catalog?.groups || [];
  let changed = true;
  while (changed) {
    changed = false;
    catalogGroups.forEach((g) => {
      if (
        g.id != null &&
        groups.has(g.id as T) &&
        g.requires &&
        !groups.has(g.requires as T)
      ) {
        groups.add(g.requires as T);
        changed = true;
      }
    });
  }
}

export function resolveEnabledGroupsWithDeps(
  groups: string[] | undefined,
  catalog: LogFieldsCatalogLike,
): Set<string | null> {
  const enabledGroups = new Set<string | null>([null, ...(groups || [])]);
  applyGroupDependencies(enabledGroups, catalog);
  return enabledGroups;
}

export type LogFieldCatalogEntryLike = {
  id: string;
  group?: string | null;
  typical_bytes?: number | null;
  default_off?: boolean | null;
};

export type LogFieldCatalogGroupLike = {
  id?: string | null;
  locked?: boolean;
  requires?: string | null;
  fields?: string[];
};

export const NON_BUILTIN_LOGGABLE_GROUPS = new Set(["METRICS", "VIRTUAL", "INTERNAL"]);
export const NON_LOGGABLE_GROUPS = new Set([...NON_BUILTIN_LOGGABLE_GROUPS, "custom"]);

export const CANONICAL_SYSTEM_FIELD_NAMES = new Set<string>(GENERATED_CANONICAL_SYSTEM_FIELD_NAMES);
export const SCORING_ATTACH_FIELD_NAMES = new Set<string>(
  GENERATED_SCORING_ATTACH_FIELDS.map((f) => f.name),
);

export function isSystemCustomFieldName(name: string): boolean {
  return (
    CANONICAL_SYSTEM_FIELD_NAMES.has(name) ||
    GENERATED_SYSTEM_FIELD_PREFIXES.some((prefix) => name.startsWith(prefix))
  );
}

export function customFieldPickerLabel(id: string, label: string): string {
  return !label || label === id ? id : `${label} (${id})`;
}

export function resolveEnabledLogGroups(
  config: LogFieldsConfig | undefined,
  catalog: LogFieldsCatalogLike,
): Set<string | null> {
  return resolveEnabledGroupsWithDeps(config?.groups, catalog);
}

export function isCatalogFieldEnabled(
  field: LogFieldCatalogEntryLike,
  config: LogFieldsConfig | undefined,
  catalog: LogFieldsCatalogLike,
  resolvedGroups?: Set<string | null>,
): boolean {
  if (field.group != null && NON_LOGGABLE_GROUPS.has(field.group)) {
    return false;
  }
  if (field.group == null) {
    return true;
  }
  const override = config?.field_overrides?.[field.id];
  if (typeof override === "boolean") {
    return override;
  }
  if (field.default_off) {
    return false;
  }
  return (resolvedGroups ?? resolveEnabledLogGroups(config, catalog)).has(field.group);
}

export function estimateGroupEnabledBytes(
  group: LogFieldCatalogGroupLike,
  config: LogFieldsConfig | undefined,
  catalog: LogFieldsCatalogLike,
  resolvedGroups?: Set<string | null>,
): number {
  const fields = catalog?.fields || [];
  const memberIds = group.fields ? new Set(group.fields) : null;
  const groupsSet = resolvedGroups ?? resolveEnabledLogGroups(config, catalog);
  let total = 0;
  for (const field of fields) {
    if (memberIds ? !memberIds.has(field.id) : field.group !== group.id) {
      continue;
    }
    if (isCatalogFieldEnabled(field, config, catalog, groupsSet)) {
      total += field.typical_bytes || 0;
    }
  }
  return total;
}

function removeGroupsWithDependents(
  groups: Set<string>,
  catalog: LogFieldsCatalogLike,
  roots: readonly string[],
): void {
  const queue = [...roots];
  while (queue.length > 0) {
    const removed = queue.pop()!;
    if (!groups.delete(removed) && !roots.includes(removed)) continue;
    for (const cg of catalog?.groups || []) {
      if (cg.id != null && cg.requires === removed && groups.has(cg.id)) {
        queue.push(cg.id);
      }
    }
  }
}

function stripOrphanedOverrides(
  previousGroups: string[],
  nextGroups: Set<string>,
  catalog: LogFieldsCatalogLike,
  overrides: Record<string, boolean> | undefined,
): Record<string, boolean> | undefined {
  if (!overrides || !catalog?.fields) return overrides;
  const updated = { ...overrides };
  let changed = false;
  for (const field of catalog.fields) {
    if (
      field.id in updated &&
      field.group != null &&
      previousGroups.includes(field.group) &&
      !nextGroups.has(field.group)
    ) {
      delete updated[field.id];
      changed = true;
    }
  }
  return changed ? updated : overrides;
}

export function toggleLogFieldGroup(
  prev: LogFieldsConfig,
  catalog: LogFieldsCatalogLike,
  groupId: string,
  checked: boolean,
): LogFieldsConfig {
  const nextGroups = new Set<string>(prev.groups || []);
  let nextOverrides = prev.field_overrides;
  if (checked) {
    nextGroups.add(groupId);
    applyGroupDependencies(nextGroups, catalog);
  } else {
    removeGroupsWithDependents(nextGroups, catalog, [groupId]);
    nextOverrides = stripOrphanedOverrides(prev.groups ?? [], nextGroups, catalog, prev.field_overrides);
  }
  return { ...prev, groups: Array.from(nextGroups), field_overrides: nextOverrides };
}

export function toggleLogFieldOverride(
  prev: LogFieldsConfig,
  fieldId: string,
  checked: boolean,
  defaultEnabledByGroup: boolean,
): LogFieldsConfig {
  const overrides = { ...(prev.field_overrides || {}) };
  if (checked === defaultEnabledByGroup) {
    delete overrides[fieldId];
  } else {
    overrides[fieldId] = checked;
  }
  return { ...prev, field_overrides: overrides };
}

export function updateLogFieldLimit(
  prev: LogFieldsConfig,
  fieldId: string,
  limit?: number,
): LogFieldsConfig {
  const field_limits = { ...(prev.field_limits || {}) };
  if (limit === undefined) {
    delete field_limits[fieldId];
  } else {
    field_limits[fieldId] = limit;
  }
  return { ...prev, field_limits };
}

export function isLogFieldPresetActive(
  config: LogFieldsConfig | undefined,
  groups: string[],
  presetOverrides?: Record<string, boolean> | null,
): boolean {
  if (!groups.length) return false;
  const currentGroups = new Set(config?.groups || []);
  if (!groups.every((g) => currentGroups.has(g))) return false;
  if (presetOverrides) {
    const currentOverrides = config?.field_overrides || {};
    for (const [fid, val] of Object.entries(presetOverrides)) {
      if (currentOverrides[fid] !== val) return false;
    }
  }
  return true;
}

export function toggleLogFieldPreset(
  prev: LogFieldsConfig,
  catalog: LogFieldsCatalogLike,
  presetGroups: string[],
  _isPresetActiveFn?: (
    groups: string[],
    presetOverrides?: Record<string, boolean> | null,
  ) => boolean,
  presetOverrides?: Record<string, boolean> | null,
): LogFieldsConfig {
  const checkActive = (groups: string[], overrides?: Record<string, boolean> | null) =>
    isLogFieldPresetActive(prev, groups, overrides);
  const allActive = checkActive(presetGroups, presetOverrides);
  const nextGroups = new Set<string>(prev.groups || []);
  let nextOverrides = prev.field_overrides ? { ...prev.field_overrides } : undefined;

  if (allActive) {
    const otherActivePresetsGroups = new Set<string>();
    const otherActiveOverrides = new Map<string, boolean>();
    if (catalog?.presets) {
      Object.values(catalog.presets).forEach((preset) => {
        const pOverrides = (preset as { field_overrides?: Record<string, boolean> | null })
          .field_overrides;
        const samePreset =
          preset.groups.length === presetGroups.length &&
          preset.groups.every((g: string) => presetGroups.includes(g)) &&
          overridesEqual(pOverrides || undefined, presetOverrides || undefined);
        if (!samePreset && checkActive(preset.groups, pOverrides)) {
          preset.groups.forEach((g: string) => otherActivePresetsGroups.add(g));
          if (pOverrides) {
            Object.entries(pOverrides).forEach(([k, v]) => otherActiveOverrides.set(k, v));
          }
        }
      });
    }

    const groupsToRemove = presetGroups.filter((g) => !otherActivePresetsGroups.has(g));
    if (groupsToRemove.length > 0) {
      removeGroupsWithDependents(nextGroups, catalog, groupsToRemove);
    }
    for (const grpId of [...nextGroups]) {
      if (otherActivePresetsGroups.has(grpId)) continue;
      const cg = catalog?.groups?.find((g) => g.id === grpId);
      if (cg?.requires && !nextGroups.has(cg.requires)) {
        nextGroups.delete(grpId);
      }
    }
    if (presetOverrides && nextOverrides) {
      for (const fid of Object.keys(presetOverrides)) {
        if (otherActiveOverrides.has(fid)) {
          nextOverrides[fid] = otherActiveOverrides.get(fid)!;
        } else {
          delete nextOverrides[fid];
        }
      }
    }
    nextOverrides = stripOrphanedOverrides(prev.groups ?? [], nextGroups, catalog, nextOverrides);
  } else {
    presetGroups.forEach((g) => nextGroups.add(g));
    applyGroupDependencies(nextGroups, catalog);
    if (presetOverrides) {
      nextOverrides = { ...(nextOverrides || {}), ...presetOverrides };
    }
  }

  return {
    ...prev,
    groups: Array.from(nextGroups),
    ...(nextOverrides !== undefined ? { field_overrides: nextOverrides } : {}),
  };
}

export function estimateLogFieldBytesPerLine(
  config: LogFieldsConfig | undefined,
  catalog: LogFieldsCatalogLike,
): number {
  if (!catalog?.fields) return 0;
  const groupsSet = resolveEnabledLogGroups(config, catalog);
  let total = 0;
  for (const field of catalog.fields) {
    if (isCatalogFieldEnabled(field, config, catalog, groupsSet)) {
      total += field.typical_bytes || 0;
    }
  }
  return total;
}

function overridesEqual(
  a: Record<string, boolean> | undefined,
  b: Record<string, boolean> | undefined,
): boolean {
  const entriesA = Object.entries(a || {});
  const entriesB = Object.entries(b || {});
  if (entriesA.length !== entriesB.length) return false;
  return entriesA.every(([k, v]) => (b || {})[k] === v);
}

function resolvedFieldIds(
  groups: string[] | undefined,
  overrides: Record<string, boolean> | undefined,
  catalog: LogFieldsCatalogLike,
): Set<string> | null {
  const fields = catalog?.fields;
  if (!fields || fields.length === 0) return null;
  const cfg: LogFieldsConfig = {
    groups: groups || [],
    ...(overrides ? { field_overrides: overrides } : {}),
    custom_fields: [],
  };
  const resolvedGroups = resolveEnabledLogGroups(cfg, catalog);
  const active = new Set<string>();
  for (const field of fields) {
    if (isCatalogFieldEnabled(field, cfg, catalog, resolvedGroups)) {
      active.add(field.id);
    }
  }
  return active;
}

function stringSetsEqual(a: Set<string>, b: Set<string>): boolean {
  if (a.size !== b.size) return false;
  for (const v of a) {
    if (!b.has(v)) return false;
  }
  return true;
}

export function evaluateLogFieldPresetSummary(
  config: LogFieldsConfig | undefined,
  catalog: LogFieldsCatalogLike,
): {
  enabledGroupsSet: Set<string>;
  bestPresetName: string | null;
  disabledCount: number;
} {
  const enabledGroupsSet = new Set(config?.groups || []);
  const overrides = config?.field_overrides || {};
  const actualResolved = resolvedFieldIds(config?.groups, overrides, catalog);
  let bestPresetName: string | null = null;

  if (catalog?.presets) {
    for (const [key, preset] of Object.entries(catalog.presets)) {
      const presetGroups = preset.groups;
      const presetOverrides = (preset as { field_overrides?: Record<string, boolean> | null })
        .field_overrides;
      if (
        presetGroups.length !== enabledGroupsSet.size ||
        !presetGroups.every((g) => enabledGroupsSet.has(g))
      ) {
        continue;
      }
      const presetResolved = resolvedFieldIds(presetGroups, presetOverrides || undefined, catalog);
      const matches =
        actualResolved && presetResolved
          ? stringSetsEqual(actualResolved, presetResolved)
          : overridesEqual(overrides, presetOverrides || undefined);
      if (matches) {
        bestPresetName = preset.label || key;
        break;
      }
    }
  }

  const disabledCount = (catalog?.groups || []).filter(
    (g) => !(g.id != null && NON_LOGGABLE_GROUPS.has(g.id)) && !(g.locked || (g.id != null && enabledGroupsSet.has(g.id))),
  ).length;

  return { enabledGroupsSet, bestPresetName, disabledCount };
}
