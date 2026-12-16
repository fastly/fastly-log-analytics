import { describe, expect, it } from "vitest";
import {
  estimateGroupEnabledBytes,
  estimateLogFieldBytesPerLine,
  evaluateLogFieldPresetSummary,
  isCatalogFieldEnabled,
  isLogFieldPresetActive,
  toggleLogFieldGroup,
  toggleLogFieldPreset,
  type LogFieldsCatalogLike,
} from "@/lib/apiLogFields";
import type { LogFieldsConfig } from "@/types/api";

const CATALOG = {
  groups: [
    {
      id: null,
      label: "Core Delivery",
      description: "",
      locked: true,
      requires: null,
      note: null,
      recommended_with: null,
      total_bytes: 20,
      fields: ["timestamp"],
    },
    {
      id: "H",
      label: "Security",
      description: "",
      locked: false,
      requires: null,
      note: null,
      recommended_with: null,
      total_bytes: 120,
      fields: ["ja4", "tls_ciphers_sha", "tls_cipher"],
    },
    {
      id: "L",
      label: "Origin",
      description: "",
      locked: false,
      requires: null,
      note: null,
      recommended_with: null,
      total_bytes: 40,
      fields: ["ottfb", "trace_id"],
    },
    {
      id: "METRICS",
      label: "Aggregate Metrics",
      description: "",
      locked: true,
      requires: null,
      note: null,
      recommended_with: null,
      total_bytes: 0,
      fields: ["requests"],
    },
  ],
  fields: [
    { id: "timestamp", group: null, label: "Timestamp", description: "", sql_type: "TIMESTAMP", typical_bytes: 20 },
    { id: "ja4", group: "H", label: "JA4", description: "", sql_type: "VARCHAR", typical_bytes: 43, individually_toggleable: true },
    { id: "tls_ciphers_sha", group: "H", label: "Cipher SHA", description: "", sql_type: "VARCHAR", typical_bytes: 41, individually_toggleable: true },
    { id: "tls_cipher", group: "H", label: "Cipher", description: "", sql_type: "VARCHAR", typical_bytes: 36, individually_toggleable: true, default_off: true },
    { id: "ottfb", group: "L", label: "OTTFB", description: "", sql_type: "UBIGINT", typical_bytes: 16 },
    { id: "trace_id", group: "L", label: "Trace", description: "", sql_type: "VARCHAR", typical_bytes: 24, default_off: true },
    { id: "requests", group: "METRICS", label: "Requests", description: "", sql_type: "BIGINT", typical_bytes: 0 },
  ],
  insights: [],
  presets: {
    security: {
      label: "Security",
      description: "",
      groups: ["H"],
      field_overrides: { tls_ciphers_sha: true },
    },
  },
} as unknown as LogFieldsCatalogLike;

describe("apiLogFields opt-in and preset helpers", () => {
  it("retains standalone RUM capture when removing an unrelated group or preset", () => {
    const catalog = {
      ...CATALOG,
      fields: [...CATALOG!.fields!, { id: "rid", group: "L" }],
    } as LogFieldsCatalogLike;
    const cfg = { groups: ["H"], field_overrides: { rid: true, tls_ciphers_sha: true } };
    expect(toggleLogFieldGroup(cfg, catalog, "H", false).field_overrides).toEqual({ rid: true });
    expect(toggleLogFieldPreset(cfg, catalog, ["H"], undefined, { tls_ciphers_sha: true }).field_overrides)
      .toEqual({ rid: true });
  });

  it("excludes default_off fields and non-loggable groups unless opted in", () => {
    const cfg: LogFieldsConfig = { groups: ["H", "L"], custom_fields: [] };
    const fields = CATALOG!.fields!;
    expect(isCatalogFieldEnabled(fields[0], cfg, CATALOG)).toBe(true);
    expect(isCatalogFieldEnabled(fields[1], cfg, CATALOG)).toBe(true);
    expect(isCatalogFieldEnabled(fields[3], cfg, CATALOG)).toBe(false);
    expect(isCatalogFieldEnabled(fields[5], cfg, CATALOG)).toBe(false);
    expect(isCatalogFieldEnabled(fields[6], cfg, CATALOG)).toBe(false);

    expect(estimateGroupEnabledBytes(CATALOG!.groups![1], cfg, CATALOG)).toBe(84);
    expect(estimateLogFieldBytesPerLine(cfg, CATALOG)).toBe(20 + 84 + 16);

    const withOverrideDisabled: LogFieldsConfig = {
      ...cfg,
      field_overrides: { ja4: false, tls_cipher: true },
    };
    expect(estimateGroupEnabledBytes(CATALOG!.groups![1], withOverrideDisabled, CATALOG)).toBe(41 + 36);
  });

  it("strips default_off opt-ins when unchecking their parent group", () => {
    const cfg: LogFieldsConfig = {
      groups: ["H"],
      field_overrides: { tls_cipher: true },
      custom_fields: [],
    };
    const unchecked = toggleLogFieldGroup(cfg, CATALOG, "H", false);
    expect(unchecked.groups).toEqual([]);
    expect(unchecked.field_overrides?.tls_cipher).toBeUndefined();
  });

  it("honors preset field_overrides in activation, toggling, and summary matching", () => {
    const base: LogFieldsConfig = { groups: [], custom_fields: [] };
    const preset = CATALOG!.presets!.security as { groups: string[]; field_overrides?: Record<string, boolean> };
    const activated = toggleLogFieldPreset(base, CATALOG, preset.groups, undefined, preset.field_overrides);
    expect(activated.groups).toEqual(["H"]);
    expect(activated.field_overrides).toEqual({ tls_ciphers_sha: true });
    expect(isLogFieldPresetActive(activated, preset.groups, preset.field_overrides)).toBe(true);
    expect(evaluateLogFieldPresetSummary(activated, CATALOG).bestPresetName).toBe("Security");

    const deactivated = toggleLogFieldPreset(
      activated,
      CATALOG,
      preset.groups,
      undefined,
      preset.field_overrides,
    );
    expect(deactivated.groups).toEqual([]);
    expect(deactivated.field_overrides).toEqual({});
  });

  it("cascades dependent group removal and strips default_off opt-ins cleanly", () => {
    const depCatalog = {
      groups: [
        ...(CATALOG!.groups ?? []),
        {
          id: "F",
          label: "Security Base",
          description: "",
          locked: false,
          requires: null,
          note: null,
          recommended_with: null,
          total_bytes: 10,
          fields: ["f1"],
        },
        {
          id: "G",
          label: "Security Extended",
          description: "",
          locked: false,
          requires: "F",
          note: null,
          recommended_with: null,
          total_bytes: 20,
          fields: ["g1"],
        },
        {
          id: "METRICS",
          label: "Aggregate Metrics",
          description: "",
          locked: true,
          requires: null,
          note: null,
          recommended_with: null,
          total_bytes: 0,
          fields: [],
        },
      ],
      fields: [
        ...(CATALOG!.fields ?? []),
        { id: "f1", label: "F1", group: "F", typical_bytes: 10 },
        { id: "g1", label: "G1", group: "G", typical_bytes: 20, default_off: true },
      ],
      presets: {
        ...(CATALOG!.presets ?? {}),
        sec_no_cipher: {
          label: "Sec No Cipher",
          description: "",
          groups: ["H"],
          field_overrides: { tls_ciphers_sha: true, ja4: false },
        },
      },
    } as unknown as LogFieldsCatalogLike;

    const withDep: LogFieldsConfig = {
      groups: ["F", "G"],
      field_overrides: { g1: true },
      custom_fields: [],
    };
    const afterUncheckF = toggleLogFieldGroup(withDep, depCatalog, "F", false);
    expect(afterUncheckF.groups).toEqual([]);
    expect(afterUncheckF.field_overrides?.g1).toBeUndefined();

    const bothPresets: LogFieldsConfig = {
      groups: ["H"],
      field_overrides: { tls_ciphers_sha: true, tls_cipher: true, ja4: false },
      custom_fields: [],
    };
    const toggledOffNoCipher = toggleLogFieldPreset(
      bothPresets,
      depCatalog,
      ["H"],
      undefined,
      { tls_ciphers_sha: true, ja4: false },
    );
    expect(toggledOffNoCipher.groups).toEqual(["H"]);
    expect(toggledOffNoCipher.field_overrides?.tls_ciphers_sha).toBe(true);
    expect(toggledOffNoCipher.field_overrides?.ja4).toBeUndefined();

    const toggledOffAllSecurity = toggleLogFieldPreset(
      toggledOffNoCipher,
      depCatalog,
      ["H"],
      undefined,
      { tls_ciphers_sha: true },
    );
    expect(toggledOffAllSecurity.groups).toEqual([]);
    expect(toggledOffAllSecurity.field_overrides?.tls_cipher).toBeUndefined();
    expect(toggledOffAllSecurity.field_overrides?.tls_ciphers_sha).toBeUndefined();

    expect(evaluateLogFieldPresetSummary({ groups: [], custom_fields: [] }, depCatalog).disabledCount).toBe(4);
  });
});
