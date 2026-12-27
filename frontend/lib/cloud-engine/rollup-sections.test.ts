// @vitest-environment node
import { describe, expect, it } from "vitest";
import { isFixedRelativeRange, normalizeContentType, originRollupSections, originStatusFilter, singleLowCardFilter } from "./rollup-sections";

describe("normalizeContentType", () => {
  it.each([
    // Canonical labels (idempotency)
    ["html", "html"],
    ["json", "json"],
    ["js", "js"],
    ["css", "css"],
    ["image", "image"],
    ["video", "video"],
    ["audio", "audio"],
    ["font", "font"],
    ["xml", "xml"],
    ["text", "text"],
    ["binary", "binary"],
    ["form", "form"],
    ["other", "other"],
    // Case & parameter stripping
    ["  HTML  ", "html"],
    ["JSON; charset=utf-8", "json"],
    // Sentinels -> ""
    ["", ""],
    ["   ", ""],
    ["-", ""],
    [" - ; x=1", ""],
    ["(null)", ""],
    ["(NULL)", ""],
    ["null", ""],
    ["Null", ""],
    ["none", ""],
    ["NONE", ""],
    ["unknown", ""],
    ["Unknown", ""],
    ["; charset=utf-8", ""],
    // html
    ["text/html", "html"],
    ["text/html; charset=utf-8", "html"],
    ["application/xhtml+xml", "html"],
    // json
    ["application/json", "json"],
    ["application/json; charset=utf-8", "json"],
    ["application/problem+json", "json"],
    ["application/ld+json", "json"],
    ["application/manifest+json", "json"],
    ["application/reports+json", "json"],
    ["application/vnd.api+json", "json"],
    ["text/json", "json"],
    ["application/ndjson", "json"],
    ["application/x-ndjson", "json"],
    ["application/json-seq", "json"],
    ["application/csp-report", "json"],
    ["model/gltf+json", "json"],
    // js
    ["text/javascript", "js"],
    ["text/javascript; charset=utf-8", "js"],
    ["text/x-javascript", "js"],
    ["application/javascript", "js"],
    ["application/x-javascript", "js"],
    ["application/ecmascript", "js"],
    ["text/ecmascript", "js"],
    ["text/typescript", "js"],
    ["text/x-typescript", "js"],
    ["application/typescript", "js"],
    ["application/x-typescript", "js"],
    // css
    ["text/css", "css"],
    ["TEXT/CSS; charset=utf-8", "css"],
    // image
    ["image/png", "image"],
    ["image/webp", "image"],
    ["image/svg+xml", "image"],
    ["image/avif", "image"],
    // video (including HLS/DASH overrides of audio/mpegurl and +xml)
    ["video/mp4", "video"],
    ["video/webm", "video"],
    ["application/vnd.apple.mpegurl", "video"],
    ["application/vnd.apple.mpegurl; charset=utf-8", "video"],
    ["application/x-mpegurl", "video"],
    ["audio/mpegurl", "video"],
    ["audio/x-mpegurl", "video"],
    ["application/dash+xml", "video"],
    ["application/vnd.ms-sstr+xml", "video"],
    // audio
    ["audio/mpeg", "audio"],
    ["audio/mp4", "audio"],
    ["audio/ogg", "audio"],
    ["audio/wav", "audio"],
    ["audio/flac", "audio"],
    // font
    ["font/woff2", "font"],
    ["font/ttf", "font"],
    ["application/font-woff", "font"],
    ["application/x-font-ttf", "font"],
    ["application/vnd.ms-fontobject", "font"],
    ["application/vnd.ms-opentype", "font"],
    ["application/woff2", "font"],
    ["application/woff", "font"],
    ["application/ttf", "font"],
    ["application/otf", "font"],
    ["application/vnd.custom-woff2", "font"],
    ["application/font-sfnt", "font"],
    // xml
    ["text/xml", "xml"],
    ["application/xml", "xml"],
    ["application/atom+xml", "xml"],
    ["application/rss+xml", "xml"],
    // form
    ["application/x-www-form-urlencoded", "form"],
    ["application/x-www-form-urlencoded; charset=UTF-8", "form"],
    ["multipart/form-data; boundary=----abc", "form"],
    ["multipart/mixed", "form"],
    // text
    ["text/plain; charset=utf-8", "text"],
    ["text/csv", "text"],
    ["text/event-stream", "text"],
    ["application/graphql", "text"],
    ["application/sql", "text"],
    ["application/yaml", "text"],
    ["application/x-yaml", "text"],
    ["application/toml", "text"],
    ["application/sdp", "text"],
    ["message/http", "text"],
    // binary
    ["application/octet-stream", "binary"],
    ["application/x-binary", "binary"],
    ["application/pdf", "binary"],
    ["application/rtf", "binary"],
    ["application/epub+zip", "binary"],
    ["application/zip", "binary"],
    ["application/x-zip-compressed", "binary"],
    ["application/gzip", "binary"],
    ["application/x-gzip", "binary"],
    ["application/x-tar", "binary"],
    ["application/x-bzip2", "binary"],
    ["application/x-xz", "binary"],
    ["application/x-7z-compressed", "binary"],
    ["application/zstd", "binary"],
    ["application/x-zstd", "binary"],
    ["application/x-rar-compressed", "binary"],
    ["application/brotli", "binary"],
    ["application/wasm", "binary"],
    ["application/protobuf", "binary"],
    ["application/x-protobuf", "binary"],
    ["application/grpc", "binary"],
    ["application/grpc+proto", "binary"],
    ["application/grpc-web", "binary"],
    ["application/msgpack", "binary"],
    ["application/x-msgpack", "binary"],
    ["application/cbor", "binary"],
    ["application/avro", "binary"],
    ["application/parquet", "binary"],
    ["application/vnd.apache.parquet", "binary"],
    ["application/java-archive", "binary"],
    ["application/x-msdownload", "binary"],
    ["application/x-apple-diskimage", "binary"],
    ["application/vnd.android.package-archive", "binary"],
    ["application/vnd.openxmlformats-officedocument.spreadsheetml.sheet", "binary"],
    ["application/msword", "binary"],
    ["application/vnd.ms-excel", "binary"],
    ["application/vnd.ms-powerpoint", "binary"],
    ["application/x-shockwave-flash", "binary"],
    ["application/ocsp-response", "binary"],
    ["application/pkix-cert", "binary"],
    ["application/x-x509-ca-cert", "binary"],
    ["application/pgp-signature", "binary"],
    ["application/pkcs7-mime", "binary"],
    ["application/dns-message", "binary"],
    ["model/gltf-binary", "binary"],
    // other
    ["application/x-custom", "other"],
    ["application/sqlite3", "other"],
    ["unknown/type", "other"],
  ])("normalizes %j to %j and is idempotent", (raw, expected) => {
    const got = normalizeContentType(raw);
    expect(got).toBe(expected);
    expect(normalizeContentType(got)).toBe(expected);
  });
});

describe("singleLowCardFilter content_type", () => {
  const filterOf = (value: string) =>
    singleLowCardFilter({ content_type: { mode: "include", values: [value] } });

  it("maps raw MIME headers and canonical labels to canonical values", () => {
    expect(filterOf("text/html; charset=utf-8")).toEqual({ field: "content_type", value: "html" });
    expect(filterOf("audio/mpegurl")).toEqual({ field: "content_type", value: "video" });
    expect(filterOf("audio/mpeg")).toEqual({ field: "content_type", value: "audio" });
    expect(filterOf("application/x-www-form-urlencoded")).toEqual({ field: "content_type", value: "form" });
    expect(filterOf("multipart/form-data; boundary=xyz")).toEqual({ field: "content_type", value: "form" });
    expect(filterOf("application/problem+json")).toEqual({ field: "content_type", value: "json" });
    expect(filterOf("application/dash+xml")).toEqual({ field: "content_type", value: "video" });
    expect(filterOf("image/webp")).toEqual({ field: "content_type", value: "image" });
    expect(filterOf("image")).toEqual({ field: "content_type", value: "image" });
    expect(filterOf("application/x-unknown-vendor")).toEqual({ field: "content_type", value: "other" });
  });

  it.each(["", "   ", "-", "(null)", "null", "none", "unknown", "; charset=utf-8"])(
    "returns null for sentinel value %j",
    (sentinel) => {
      expect(filterOf(sentinel)).toBeNull();
    },
  );
});

describe("singleLowCardFilter range alignment and fixed relative ranges", () => {
  const status200 = { status: { mode: "include", values: ["200"] } };

  it("keeps whole-hour alignment by default and accepts unaligned valid ranges when requireHourAlignment is false", () => {
    const unaligned = {
      start_time: "2026-12-24T22:17:00Z",
      end_time: "2026-12-25T22:17:00Z",
    };
    expect(singleLowCardFilter(status200, undefined, unaligned)).toBeNull();
    expect(
      singleLowCardFilter(status200, undefined, unaligned, { requireHourAlignment: false }),
    ).toEqual({ field: "status", value: "200" });
    expect(
      singleLowCardFilter(
        status200,
        undefined,
        { start_time: "2026-12-25T22:17:00Z", end_time: "2026-12-24T22:17:00Z" },
        { requireHourAlignment: false },
      ),
    ).toBeNull();
    expect(
      singleLowCardFilter(status200, undefined, { start_time: null, end_time: null }, { requireHourAlignment: false }),
    ).toBeNull();
  });

  it("recognizes fixed relative ranges with a valid anchor", () => {
    expect(isFixedRelativeRange("24h", "2026-12-25T22:17:26Z")).toBe(true);
    expect(isFixedRelativeRange("1h", "2026-12-25T22:17:26Z")).toBe(true);
    expect(isFixedRelativeRange("30d", "2026-12-25T22:17:26Z")).toBe(true);
    expect(isFixedRelativeRange("auto", "2026-12-25T22:17:26Z")).toBe(false);
    expect(isFixedRelativeRange(null, "2026-12-25T22:17:26Z")).toBe(false);
    expect(isFixedRelativeRange("24h", "")).toBe(false);
    expect(isFixedRelativeRange("24h", "not-a-date")).toBe(false);
  });
});

describe("originStatusFilter and originRollupSections", () => {
  it("normalizes exact non-negative integer status include filters", () => {
    expect(originStatusFilter({ status: { mode: "include", values: ["200"] } })).toEqual(["200"]);
    expect(originStatusFilter({ status: { mode: "include", values: ["404", "200", "200"] } })).toEqual(["200", "404"]);
    expect(originStatusFilter({ status: { mode: "exclude", values: ["200"] } })).toBeNull();
    expect(originStatusFilter({ status: { mode: "include", values: ["0200"] } })).toBeNull();
    expect(originStatusFilter({ status: { mode: "include", values: ["20*"] } })).toBeNull();
    expect(originStatusFilter({ status: { mode: "include", values: ["200"] }, pop: { mode: "include", values: ["IAD"] } })).toBeNull();
    expect(originStatusFilter({ status: { mode: "include", values: ["200"] } }, { tier: { mode: "include", values: ["a"] } })).toBeNull();
  });

  it("limits filteredStatus timeseries to unsplit 5-minute multiples", () => {
    const tables = ["summary", "slow_urls", "status_codes", "path_breakdown", "pop_latency", "ip_health"];
    expect(originRollupSections({ metric: "ttfb", bucketMinutes: 5, splitByLeg: false, filteredStatus: true })).toEqual([
      "timeseries",
      ...tables,
    ]);
    expect(originRollupSections({ metric: "ttfb", bucketMinutes: 60, splitByLeg: false, filteredStatus: true })).toEqual([
      "timeseries",
      ...tables,
    ]);
    expect(originRollupSections({ metric: "ttfb", bucketMinutes: 1, splitByLeg: false, filteredStatus: true })).toEqual(tables);
    expect(originRollupSections({ metric: "ttfb", bucketMinutes: 5, splitByLeg: true, filteredStatus: true })).toEqual(tables);
    expect(originRollupSections({ metric: "ttlb", bucketMinutes: 5, splitByLeg: false, filteredStatus: true })).toEqual(tables);
  });
});
