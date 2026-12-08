// @vitest-environment node
import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { describe, expect, it } from "vitest";
import { INSIGHT_DEFINITIONS } from "./insights";
import { getQueryPresets } from "./query";
import catalogData from "../../../catalog_data/catalogs.json";

type CatalogParityFixture = {
  insight_definitions: unknown[];
  query_presets: unknown[];
};

const fixture = JSON.parse(
  readFileSync(resolve(__dirname, "../../../tests/contract/fixtures/catalog_parity.json"), "utf8"),
) as CatalogParityFixture;

describe("catalog parity", () => {
  it("loads the neutral catalog as the canonical source", () => {
    const queryPresets = catalogData.query_presets.map((preset) => ({
      ...preset,
      sql: preset.sql.replace("{table}", "__TABLE__"),
    }));

    expect(catalogData.insight_definitions.map(({ cloud_rollup: _rollup, ...definition }) => definition))
      .toEqual(fixture.insight_definitions);
    expect(queryPresets).toEqual(fixture.query_presets);
  });

  it("matches the canonical backend and Cloud catalogs exactly", () => {
    expect(INSIGHT_DEFINITIONS).toEqual(fixture.insight_definitions);
    expect(getQueryPresets("svc-parity", "__TABLE__")).toEqual(fixture.query_presets);
  });
});
