import { describe, expect, it } from "vitest";

import { sourceFieldsFromMarker } from "./source-coverage";

describe("source coverage wire markers", () => {
  const fields = new Set(["ip", "conn_requests", "edge_sid", "old_field"]);

  it("distinguishes captured, disabled, and unknown fields", () => {
    expect(sourceFieldsFromMarker("04000000:edge_sid,!old_field", fields)).toEqual(
      new Set(["ip", "edge_sid"]),
    );
    expect(sourceFieldsFromMarker("04000004:edge_sid,!old_field", fields)).toEqual(
      new Set(["ip", "conn_requests", "edge_sid"]),
    );
    expect(sourceFieldsFromMarker(null, fields)).toEqual(new Set());
  });

  it("does not allow a custom name to override a disabled catalog slot", () => {
    expect(sourceFieldsFromMarker("00000000:ip", fields)).toEqual(new Set());
  });

  it("recognizes custom names that match inherited object properties", () => {
    expect(sourceFieldsFromMarker("00:constructor", new Set(["constructor"]))).toEqual(
      new Set(["constructor"]),
    );
    expect(sourceFieldsFromMarker("00:!constructor", new Set(["constructor"]))).toEqual(
      new Set(),
    );
  });

  it.each(["04:edge_sid,", "04:edge_sid,!invalid-name", "04:edge_sid,,another"])(
    "rejects malformed marker %s",
    (marker) => {
      expect(sourceFieldsFromMarker(marker, fields)).toEqual(new Set());
    },
  );
});
