import { describe, expect, it } from "vitest";
import {
  bodyOrHeaderServiceId,
  bodyQueryOrHeaderServiceId,
  explicitBodyOrHeaderServiceId,
  queryOrHeaderServiceId,
} from "./query-params";

const QUERY = [undefined, "", "q-1", "q%2F1"] as const;
const HEADER = [undefined, "", "h-1"] as const;
const BODY: readonly unknown[] = [undefined, null, "", "b-1", "b%2F1", "b%ZZ", 7, 0, false];

function request(query: string | undefined, header: string | undefined): { request: Request; query: URLSearchParams } {
  const url = new URL("http://localhost/api/x");
  if (query !== undefined) url.searchParams.set("service_id", query);
  const headers = new Headers();
  if (header !== undefined) headers.set("x-service-id", header);
  return { request: new Request(url, { headers }), query: url.searchParams };
}

function cases() {
  const out: Array<{ query: string | undefined; header: string | undefined; body: unknown; hasBody: boolean }> = [];
  for (const query of QUERY) {
    for (const header of HEADER) {
      out.push({ query, header, body: undefined, hasBody: false });
      for (const body of BODY) out.push({ query, header, body, hasBody: true });
    }
  }
  return out;
}

describe("query-then-header service id (??)", () => {
  const previous = (req: Request, query: URLSearchParams) =>
    query.get("service_id") ?? req.headers.get("x-service-id");

  it.each([
    [undefined, undefined, null],
    [undefined, "", ""],
    [undefined, "h-1", "h-1"],
    ["", "h-1", ""],
    ["q-1", "h-1", "q-1"],
    ["q%2F1", undefined, "q%2F1"],
  ] as const)("query=%j header=%j -> %j", (query, header, expected) => {
    const r = request(query, header);
    expect(queryOrHeaderServiceId(r.request, r.query)).toBe(expected);
  });

  it("matches the pre-migration expression across every query/header combination", () => {
    for (const { query, header } of cases()) {
      const r = request(query, header);
      expect(queryOrHeaderServiceId(r.request, r.query)).toBe(previous(r.request, r.query));
    }
  });
});

describe("body-then-header service id (??), decoded when truthy", () => {
  const tag = (raw: string) => `decoded(${raw})`;
  const previous = (req: Request, body: { service_id?: unknown }, decode: (raw: string) => string) => {
    const rawServiceId = body.service_id ?? req.headers.get("x-service-id");
    return rawServiceId ? decode(String(rawServiceId)) : undefined;
  };
  const bodyOf = (hasBody: boolean, value: unknown): { service_id?: unknown } => (hasBody ? { service_id: value } : {});

  it.each([
    [false, undefined, undefined, undefined],
    [false, undefined, "", undefined],
    [false, undefined, "h-1", "decoded(h-1)"],
    [true, null, "h-1", "decoded(h-1)"],
    [true, undefined, "h-1", "decoded(h-1)"],
    [true, "", "h-1", undefined],
    [true, "b-1", "h-1", "decoded(b-1)"],
    [true, 7, "h-1", "decoded(7)"],
    [true, 0, "h-1", undefined],
    [true, false, "h-1", undefined],
  ] as const)("hasBody=%j body=%j header=%j -> %j", (hasBody, body, header, expected) => {
    const r = request(undefined, header);
    expect(bodyOrHeaderServiceId(r.request, bodyOf(hasBody, body), tag)).toBe(expected);
  });

  it("decodes with the caller's decoder and lets its error escape", () => {
    const r = request(undefined, undefined);
    expect(bodyOrHeaderServiceId(r.request, { service_id: "b%2F1" }, decodeURIComponent)).toBe("b/1");
    expect(() => bodyOrHeaderServiceId(r.request, { service_id: "b%ZZ" }, decodeURIComponent)).toThrow(URIError);
  });

  it("matches the pre-migration expression across every body/header combination", () => {
    for (const { header, body, hasBody } of cases()) {
      const r = request(undefined, header);
      expect(bodyOrHeaderServiceId(r.request, bodyOf(hasBody, body), tag)).toBe(previous(r.request, bodyOf(hasBody, body), tag));
    }
  });
});

describe("body-string, then query, then header service id (||)", () => {
  const previous = (req: Request, params: { service_id?: unknown }, searchParams: URLSearchParams) =>
    (typeof params.service_id === "string" && params.service_id) ||
    searchParams.get("service_id") ||
    req.headers.get("x-service-id") ||
    undefined;
  const bodyOf = (hasBody: boolean, value: unknown): { service_id?: unknown } => (hasBody ? { service_id: value } : {});

  it.each([
    [false, undefined, undefined, undefined, undefined],
    [true, "", "", "", undefined],
    [true, "", "", "h-1", "h-1"],
    [true, "", "q-1", "h-1", "q-1"],
    [true, "b-1", "q-1", "h-1", "b-1"],
    [true, 7, "q-1", "h-1", "q-1"],
    [true, null, undefined, "h-1", "h-1"],
    [false, undefined, "q%2F1", undefined, "q%2F1"],
  ] as const)("hasBody=%j body=%j query=%j header=%j -> %j", (hasBody, body, query, header, expected) => {
    const r = request(query, header);
    expect(bodyQueryOrHeaderServiceId(r.request, bodyOf(hasBody, body), r.query)).toBe(expected);
  });

  it("matches the pre-migration expression across every body/query/header combination", () => {
    for (const { query, header, body, hasBody } of cases()) {
      const r = request(query, header);
      expect(bodyQueryOrHeaderServiceId(r.request, bodyOf(hasBody, body), r.query)).toBe(previous(r.request, bodyOf(hasBody, body), r.query));
    }
  });
});

describe("non-empty body string, else header service id (??)", () => {
  const previous = (req: Request, params: { service_id?: unknown }) =>
    typeof params.service_id === "string" && params.service_id.length > 0
      ? params.service_id
      : (req.headers.get("x-service-id") ?? undefined);
  const bodyOf = (hasBody: boolean, value: unknown): { service_id?: unknown } => (hasBody ? { service_id: value } : {});

  it.each([
    [false, undefined, undefined, undefined],
    [false, undefined, "h-1", "h-1"],
    [false, undefined, "", ""],
    [true, "", "h-1", "h-1"],
    [true, "", "", ""],
    [true, "", undefined, undefined],
    [true, "b-1", "h-1", "b-1"],
    [true, 7, "h-1", "h-1"],
    [true, null, undefined, undefined],
  ] as const)("hasBody=%j body=%j header=%j -> %j", (hasBody, body, header, expected) => {
    const r = request("q-ignored", header);
    expect(explicitBodyOrHeaderServiceId(r.request, bodyOf(hasBody, body))).toBe(expected);
  });

  it("matches the pre-migration expression across every body/query/header combination", () => {
    for (const { query, header, body, hasBody } of cases()) {
      const r = request(query, header);
      expect(explicitBodyOrHeaderServiceId(r.request, bodyOf(hasBody, body))).toBe(previous(r.request, bodyOf(hasBody, body)));
    }
  });
});
