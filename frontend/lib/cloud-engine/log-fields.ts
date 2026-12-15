import type { components } from "@/types/api.generated";
import { withCustomLogFields } from "@/lib/apiLogFields";
import {
  GENERATED_IP_PII_FIELDS,
  GENERATED_SESSION_PII_FIELDS,
} from "../generated/catalogMeta.generated";
import { isIpFamilyField } from "@/lib/utils";
import { parquetColumns } from "./schema";

type Catalog = components["schemas"]["LogFieldsCatalogResponse"];

const PII_SCHEMA_KEYS = new Set(
  [...GENERATED_IP_PII_FIELDS, ...GENERATED_SESSION_PII_FIELDS].flatMap((k) => [
    k,
    k.replace(/[^\w]/g, ""),
  ]),
);

function isPiiSchemaColumn(name: string): boolean {
  const raw = name.trim().toLowerCase();
  if (!raw) return false;
  if (isIpFamilyField(raw) || PII_SCHEMA_KEYS.has(raw)) return true;
  let stripped = raw.replace(/^(?:xfilter_|filter_|_cf_)/, "");
  if (isIpFamilyField(stripped) || PII_SCHEMA_KEYS.has(stripped)) return true;
  stripped = stripped.replace(/[^\w]/g, "");
  return isIpFamilyField(stripped) || PII_SCHEMA_KEYS.has(stripped);
}

export function cloudLogFieldsCatalog(
  catalog: Catalog,
  logFields?: { custom_fields?: Array<Record<string, unknown>> },
): Catalog {
  const { fields } = withCustomLogFields(catalog, logFields?.custom_fields ?? []);
  return {
    ...catalog,
    fields: (fields ?? []).map((field) => ({
      ...field,
      sql_type: String(field.sql_type ?? field.duckdb_type ?? "VARCHAR"),
    })),
    groups: (catalog.groups ?? []).filter((group) => group.id !== "custom"),
  };
}

export function cloudSchema(
  catalog: Catalog,
  activeFieldIds?: ReadonlySet<string>,
  maskIps = false,
) {
  const physical = (catalog.fields ?? []).filter(
    (field) =>
      field.group !== "METRICS" &&
      (!activeFieldIds || field.id === "timestamp" || activeFieldIds.has(field.id)) &&
      (!maskIps || !isPiiSchemaColumn(field.id)),
  );
  const columns = parquetColumns({
    fields: physical.map((field) => ({
      ...field,
      duckdb_type: String(field.duckdb_type ?? field.sql_type ?? "VARCHAR"),
    })),
  });
  return {
    table_name: "logs",
    schema: columns.map((column) => ({ ...column, column: column.name })),
    columns,
  };
}
