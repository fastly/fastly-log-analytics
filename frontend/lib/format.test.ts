import { describe, expect, it } from "vitest";
import { resolveCountryName } from "./format";

describe("resolveCountryName", () => {
  it("uses the High-Scale country names for codes with differing Intl labels", () => {
    expect(resolveCountryName("KR")).toBe("Korea, Republic of");
    expect(resolveCountryName("CZ")).toBe("Czech Republic");
  });
});
