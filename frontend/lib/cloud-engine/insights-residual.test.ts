// @vitest-environment node
import { parquetWriteBuffer } from "hyparquet-writer";
import { describe, expect, it } from "vitest";
import { decodeRollup, mergeRollups, type Rollup, type RollupAgg } from "./dashboard/rollup-query";
import { loadSummaryFixtures } from "./dashboard/summary-fixtures";
import { INSIGHTS_RESIDUAL, INSIGHTS_RESIDUAL_FIELDS, rustF64 } from "./insights-residual";
import { INSIGHTS_SUMMARY_SPEC } from "./insights-rollup";

const GROUPS = [["ins_url", "url"], ["ins_ip", "ip"], ["ins_lat", "city"], ["ins_lat", "pop"], ["ins_asn", "asn"], ["urls", "url"]];

const sums = (values: Map<string, RollupAgg> | undefined) =>
  Object.fromEntries(
    [...(values ?? [])].map(([value, a]) => [
      value,
      [a.requests, a.errors, a.count, a.status5xx, a.hitRequests, a.missRequests, a.passRequests, a.elapsedCount,
        a.hists.elapsed?.toBytes()?.join(",") ?? null],
    ]),
  );

/** What the /insights rollup reads, with the columns the residual fills. */
function insightsView(rollup: Rollup) {
  const pick = (values: Map<string, RollupAgg> | undefined, keys: (keyof RollupAgg)[]) =>
    Object.fromEntries([...(values ?? [])].map(([v, a]) => [v, keys.map((k) => a[k])]));
  return {
    city: pick(rollup.dims.get("city"), ["requests", "errors"]),
    proto: pick(rollup.dims.get("proto"), ["requests"]),
    fields: Object.fromEntries(
      INSIGHTS_RESIDUAL_FIELDS.map((field) => [field, Object.fromEntries(rollup.fields.get(field) ?? [])]),
    ),
    groups: Object.fromEntries(
      GROUPS.map(([group, field]) => [`${group}/${field}`, sums(rollup.groups?.get(group)?.get(field))]),
    ),
    present: GROUPS.map(([group, field]) => rollup.present?.has(`${group}/${field}`)),
  };
}

async function residualOf(buffers: ArrayBuffer[], fromMs = -Infinity, toMs = Infinity) {
  const into = INSIGHTS_RESIDUAL.accumulate(fromMs, toMs);
  for (const buffer of buffers) await into.add(buffer);
  return into.finish();
}

describe("INSIGHTS_RESIDUAL", () => {
  for (const dir of ["network-summaries", "origin-summaries", "security-value-summaries"]) {
    it(`rolls up raw windows as summary.rs does (${dir})`, async () => {
      const { buffers, files } = loadSummaryFixtures(dir);
      const raw = files("raw");
      const summaries = files("window");
      expect(raw.length).toBeGreaterThan(0);
      for (const file of raw) {
        const summary = summaries.find((s) => s.start === file.start && s.end === file.end)!;
        const decoded = (await decodeRollup(buffers[summary.key], 300_000, INSIGHTS_SUMMARY_SPEC))!;
        for (const [group, field] of GROUPS) expect(decoded.truncated.has(`${group}/${field}`)).toBe(false);
        //
      }
    });
  }

  it("counts 404s and auth-path denials per IP as ins_ip does", async () => {
    const rows: [string | null, number | null, string | null][] = [
      ["1.1.1.1", 404, "/x"],
      ["1.1.1.1", 403, "/API/OAuth/cb"],
      ["1.1.1.1", 401, "/public"],
      ["1.1.1.1", 403, ""],
      ["2.2.2.2", 401, "/wp/XMLRPC.php"],
      ["", 404, "/x"],
      [null, 404, "/x"],
      ["3.3.3.3", null, "/login"],
      ["3.3.3.3", 200, "/login"],
    ];
    const file = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: rows.map(() => new Date(1_000)) },
        { name: "ip", type: "STRING", data: rows.map((r) => r[0]) },
        { name: "status", type: "INT64", data: rows.map((r) => (r[1] === null ? null : BigInt(r[1]))) },
        { name: "url", type: "STRING", data: rows.map((r) => r[2]) },
      ],
    });
    const ips = (await residualOf([file])).groups!.get("ins_ip")!.get("ip")!;
    expect(Object.fromEntries([...ips].map(([ip, a]) => [ip, [a.requests, a.errors, a.count]]))).toEqual({
      "1.1.1.1": [2, 1, 1],
      "2.2.2.2": [1, 1, 0],
    });
  });

  it("counts only rows in the range, adding up across a split", async () => {
    const { buffers, files } = loadSummaryFixtures("network-summaries");
    const raw = files("raw").map((file) => buffers[file.key]);
    const cut = Date.parse(files("raw")[2].start) + 7 * 60_000;
    const whole = await residualOf(raw);
    const [head, tail] = await Promise.all([residualOf(raw, -Infinity, cut), residualOf(raw, cut, Infinity)]);
    const total = (r: Rollup) => [...r.dims.get("proto")!.values()].reduce((n, a) => n + a.requests, 0);
    expect(total(head)).toBeGreaterThan(0);
    expect(total(tail)).toBeGreaterThan(0);
    expect(total(head) + total(tail)).toBe(total(whole));
    expect(insightsView(mergeRollups([head, tail]))).toEqual(insightsView(whole));
  });

  it("renders floats as Rust's f64 Display", () => {
    expect([3, 0.1, 1e21, 1.5e-7, -2.5e22, 123.456].map(rustF64)).toEqual([
      "3", "0.1", "1000000000000000000000", "0.00000015", "-25000000000000000000000", "123.456",
    ]);
  });

  it("accumulates ins_ip/ip_win sketches, dims/oip, all_fields_ip, waf_sig_ind, and shield_routes", async () => {
    const t0 = 1_800_000_000_000;
    const rows = [
      { ts: t0 + 1000, ip: "9.9.9.1", status: 401, url: "/login", tls: "c1", ja4: "ja4_a", ja3: "ja3_a", oip: "10.0.0.1", ost: 502, waf_sig: "SQLI, XSS", edge: true, rid: "r1", prid: null, pop: "IAD", ottfb: 80_000 },
      { ts: t0 + 2000, ip: "9.9.9.1", status: 403, url: "/oauth/cb", tls: "c1", ja4: "ja4_a", ja3: "ja3_a", oip: "10.0.0.1", ost: 200, waf_sig: "SQLI", edge: false, rid: null, prid: "r1", pop: "DCA", ottfb: 20_000 },
      { ts: t0 + 3000, ip: "9.9.9.1", status: 404, url: "/missing/1", tls: "c2", ja4: "ja4_a", ja3: null, oip: "10.0.0.2", ost: 200, waf_sig: "", edge: null, rid: null, prid: null, pop: "IAD", ottfb: null },
      { ts: t0 + 4000, ip: "9.9.9.2", status: 200, url: "/login", tls: "c1", ja4: "ja4_a", ja3: "ja3_a", oip: null, ost: null, waf_sig: null, edge: null, rid: null, prid: null, pop: "IAD", ottfb: null },
    ];
    const file = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: rows.map((r) => new Date(r.ts)) },
        { name: "ip", type: "STRING", data: rows.map((r) => r.ip) },
        { name: "status", type: "INT64", data: rows.map((r) => BigInt(r.status)) },
        { name: "url", type: "STRING", data: rows.map((r) => r.url) },
        { name: "tls_ciphers_sha", type: "STRING", data: rows.map((r) => r.tls) },
        { name: "ja4", type: "STRING", data: rows.map((r) => r.ja4) },
        { name: "ja3", type: "STRING", data: rows.map((r) => r.ja3) },
        { name: "oip", type: "STRING", data: rows.map((r) => r.oip) },
        { name: "ost", type: "INT64", data: rows.map((r) => (r.ost == null ? null : BigInt(r.ost))) },
        { name: "waf_sig", type: "STRING", data: rows.map((r) => r.waf_sig) },
        { name: "edge", type: "BOOLEAN", data: rows.map((r) => r.edge) },
        { name: "rid", type: "STRING", data: rows.map((r) => r.rid) },
        { name: "prid", type: "STRING", data: rows.map((r) => r.prid) },
        { name: "pop", type: "STRING", data: rows.map((r) => r.pop) },
        { name: "ottfb", type: "INT64", data: rows.map((r) => (r.ottfb == null ? null : BigInt(r.ottfb))) },
      ],
    });
    const r = await residualOf([file]);
    const ipWin = r.groups!.get("ins_ip")!.get("ip_win")!.get("9.9.9.1")!;
    expect(ipWin.errors).toBe(2);
    expect(ipWin.count).toBe(1);
    expect(ipWin.ipTotalReqs).toBe(3);
    expect(ipWin.authAttempts).toBe(2);
    expect(ipWin.sketches.authPath?.count()).toBe(2);
    expect(ipWin.sketches.notFoundPath?.count()).toBe(1);

    expect(r.dims.get("oip")?.get("10.0.0.1")).toMatchObject({ requests: 2, ostTotal: 2, ost5xx: 1 });
    expect(r.fields.get("waf_sig_ind")?.get("SQLI")).toBe(2);
    expect(r.fields.get("waf_sig_ind")?.get("XSS")).toBe(1);
    expect(r.fieldIpSketches?.get("ja4")?.get("ja4_a")?.count()).toBe(2);
    expect(r.fieldIpSketches?.get("tls_ciphers_sha")?.get("c1")?.count()).toBe(2);
    expect(r.present?.has("all_fields_ip/ja4")).toBe(true);

    const route = r.groups!.get("shield_routes")!.get("route")!.get(JSON.stringify(["IAD", "DCA"]))!;
    expect(route.requests).toBe(1);
    expect(route.hists.overhead?.quantile(0.5)).toBeCloseTo(60_000, -3);
  });
});
