import { describe, expect, it } from "vitest";
import {
  GENERATED_IP_PII_FIELDS,
  GENERATED_SESSION_PII_FIELDS,
} from "../generated/catalogMeta.generated";
import { isIpPiiColumn, isPiiSchemaColumn, isSessionPiiColumn } from "./query";

const PREFIXES = ["", "filter_", "xfilter_", "_cf_"] as const;
const SPELLINGS = (name: string) => [name, name.toUpperCase(), ` ${name} `];

type Row = [field: string, ip: boolean, session: boolean];

const rows: Row[] = [];
for (const name of GENERATED_IP_PII_FIELDS) {
  for (const prefix of PREFIXES) {
    for (const field of SPELLINGS(prefix + name)) rows.push([field, true, false]);
  }
}
for (const name of GENERATED_SESSION_PII_FIELDS) {
  for (const prefix of PREFIXES) {
    for (const field of SPELLINGS(prefix + name)) rows.push([field, false, true]);
  }
}
for (const field of [
  "",
  "status",
  "filter_",
  "xfilter_",
  "_cf_",
  "filter_filter_ip",
  "xfilter_filter_sid",
  "_cf_status",
  "ip_country",
  "sid_hash",
  "prefix_ip",
  "cf_ip",
  "x_filter_ip",
]) {
  rows.push([field, false, false]);
}

describe("PII column predicates", () => {
  it("covers every generated PII name under each prefix", () => {
    expect(rows.length).toBe(
      (GENERATED_IP_PII_FIELDS.length + GENERATED_SESSION_PII_FIELDS.length) * PREFIXES.length * 3 + 13,
    );
  });

  it.each(rows)("classifies %j as ip=%s session=%s", (field, ip, session) => {
    expect(isIpPiiColumn(field)).toBe(ip);
    expect(isSessionPiiColumn(field)).toBe(session);
    expect(isPiiSchemaColumn(field)).toBe(ip || session);
  });
});
