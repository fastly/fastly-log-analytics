// @scope: recv
sub mock_static_fos_backend_ok {
  set req.http.x-fla-static-backend = "1";
}


// @scope: recv
sub static_fos_allowlist_strips_auth_and_maps_dual_versions {
  testing.mock("fla_static_backend", "mock_static_fos_backend_ok");
  testing.inject_variable("req.is_ssl", true);
  set req.http.Cookie = "fla_session=secret; fla_cdn=secret-cdn";
  set req.http.Authorization = "Bearer secret";
  set req.http.Fastly-Key = "api-secret";
  set req.http.x-fastly-key = "test-cdn-key-not-a-live-secret";
  set req.http.x-fla-front-key = "spoofed";
  set req.http.x-fla-static-fos = "0";
  set req.http.x-fla-static-backend = "1";
  set req.http.x-fla-static-status = "200";
  set req.http.x-fla-fos-service = "AAAAAAAAAAAAAAAAAAAAAA";
  set req.url = "/_next/static/chunks/app-abc123.js";
  testing.call_subroutine("vcl_recv");
  assert.not_error();
  assert.state(lookup);
  assert.equal(req.http.x-fla-static-fos, "1");
  assert.equal(req.http.x-fla-static-backend, "1");
  assert.is_notset(req.http.x-fla-static-status);
  assert.equal(req.http.x-fla-static-class, "immutable");
  assert.equal(req.http.x-fla-static-bucket, "fos-test-static");
  assert.equal(req.http.x-fla-static-region, "us-east-1");
  assert.equal(req.url, "/static/immutable/_next/static/chunks/app-abc123.js");
  assert.is_notset(req.http.Cookie);
  assert.is_notset(req.http.Authorization);
  assert.is_notset(req.http.Fastly-Key);
  assert.is_notset(req.http.x-fastly-key);
  assert.is_notset(req.http.x-fla-front-key);
  assert.is_notset(req.http.x-fla-fos-service);

  testing.table_set(fla_static_hashes, "/_next/static/fla-static-build/_buildManifest.js", "0123456789abcdef");
  set req.url = "/_next/static/fla-static-build/_buildManifest.js";
  testing.call_subroutine("vcl_recv");
  assert.not_error();
  assert.equal(req.http.x-fla-static-class, "mutable");
  assert.equal(req.url, "/static/hash/0123456789abcdef/_next/static/fla-static-build/_buildManifest.js");

  testing.table_set(fla_static_hashes, "/favicon.ico", "1111222233334444");
  set req.url = "/favicon.ico";
  set req.http.Fastly-Orig-Accept-Encoding = "br, gzip";
  testing.call_subroutine("vcl_recv");
  assert.not_error();
  assert.equal(req.http.x-fla-static-class, "mutable");
  assert.equal(req.url, "/static/hash/1111222233334444/favicon.ico");

  testing.table_set(fla_static_hashes, "/fastly.svg", "5555666677778888");
  set req.url = "/fastly.svg";
  set req.http.Fastly-Orig-Accept-Encoding = "br, gzip";
  testing.call_subroutine("vcl_recv");
  assert.not_error();
  assert.equal(req.http.x-fla-static-class, "mutable");
  assert.equal(req.url, "/static/hash/5555666677778888/fastly.svg.br");

  set req.url = "/_next/static/media/inter.woff2";
  set req.http.Fastly-Orig-Accept-Encoding = "br, gzip";
  testing.call_subroutine("vcl_recv");
  assert.not_error();
  assert.equal(req.http.x-fla-static-class, "immutable");
  assert.equal(req.url, "/static/immutable/_next/static/media/inter.woff2");

  set req.url = "/duckdb/1.33.1-dev57.0/extensions/v1.5.4/wasm_eh/parquet.duckdb_extension.wasm";
  set req.http.Fastly-Orig-Accept-Encoding = "br, gzip";
  testing.call_subroutine("vcl_recv");
  assert.not_error();
  assert.equal(req.http.x-fla-static-class, "immutable");
  assert.equal(req.url, "/static/immutable/duckdb/1.33.1-dev57.0/extensions/v1.5.4/wasm_eh/parquet.duckdb_extension.wasm.br");

  testing.table_set(fla_static_hashes, "/maplibre-gl-worker.mjs", "9999aaaabbbbcccc");
  set req.url = "/maplibre-gl-worker.mjs";
  set req.http.Fastly-Orig-Accept-Encoding = "gzip";
  testing.call_subroutine("vcl_recv");
  assert.not_error();
  assert.equal(req.http.x-fla-static-class, "mutable");
  assert.equal(req.url, "/static/hash/9999aaaabbbbcccc/maplibre-gl-worker.mjs.gz");
}


// @scope: recv
sub static_fos_fails_closed_when_mutable_hash_missing_or_invalid {
  testing.mock("fla_static_backend", "mock_static_fos_backend_ok");
  testing.inject_variable("req.is_ssl", true);
  set req.http.x-fla-static-hash = "0123456789abcdef";
  set req.url = "/geo/missing.json";
  testing.call_subroutine("vcl_recv");
  assert.error(623);

  testing.table_set(fla_static_hashes, "/geo/bad-hash.json", "not-16-hex");
  set req.url = "/geo/bad-hash.json";
  testing.call_subroutine("vcl_recv");
  assert.error(623);
}


// @scope: recv
sub static_fos_rejects_writes_and_traversal_attempts {
  testing.inject_variable("req.is_ssl", true);
  set req.method = "POST";
  set req.url = "/_next/static/chunks/app.js";
  testing.call_subroutine("vcl_recv");
  assert.error(405);

  set req.method = "GET";
  set req.url = "/_next/static/../api/secrets";
  testing.call_subroutine("vcl_recv");
  assert.error(400);

  set req.url = "/_next/static/%2e%2e/api/secrets";
  testing.call_subroutine("vcl_recv");
  assert.error(400);

  set req.url = "/geo/world//secret.json";
  testing.call_subroutine("vcl_recv");
  assert.error(400);

  set req.url = "/duckdb/./duckdb-eh.wasm";
  testing.call_subroutine("vcl_recv");
  assert.error(400);

  set req.url = {"/maplibre-gl-foo\bar.mjs"};
  testing.call_subroutine("vcl_recv");
  assert.error(400);
}


// @scope: recv
sub static_fos_fails_closed_when_bucket_dict_unconfigured {
  testing.inject_variable("req.is_ssl", true);
  testing.table_set(fla_static_fos, "bucket", "");
  set req.url = "/_next/static/chunks/app.js";
  testing.call_subroutine("vcl_recv");
  assert.error(623);
}


// @scope: recv
sub static_fos_fails_closed_when_backend_not_configured {
  testing.inject_variable("req.is_ssl", true);
  set req.http.x-fla-static-backend = "1";
  set req.url = "/_next/static/chunks/app.js";
  testing.call_subroutine("vcl_recv");
  assert.error(623);
  assert.is_notset(req.http.x-fla-static-backend);
}


// @scope: error
sub static_fos_unconfigured_error_is_503_no_store {
  set obj.status = 623;
  testing.call_subroutine("vcl_error");
  assert.equal(obj.status, 503);
  assert.equal(obj.http.Cache-Control, "private, no-store");
  assert.state(deliver);
}


// @scope: error
sub static_fos_error_returns_minimal_synthetic_body_preserving_status {
  set req.http.x-fla-static-status = "404";
  set obj.status = 630;
  testing.call_subroutine("vcl_error");
  assert.equal(obj.status, 404);
  assert.equal(obj.http.Content-Type, "text/plain; charset=utf-8");
  assert.equal(obj.http.Cache-Control, "private, no-store");
  assert.equal(obj.response, "Not Found");
  assert.is_notset(req.http.x-fla-static-status);
  assert.state(deliver);

  set req.http.x-fla-static-status = "403";
  set obj.status = 630;
  testing.call_subroutine("vcl_error");
  assert.equal(obj.status, 403);
  assert.equal(obj.http.Cache-Control, "private, no-store");
  assert.state(deliver);

  set req.http.x-fla-static-status = "503";
  set obj.status = 630;
  testing.call_subroutine("vcl_error");
  assert.equal(obj.status, 503);
  assert.equal(obj.http.Cache-Control, "private, no-store");
  assert.state(deliver);
}


// @scope: miss
sub static_fos_signing_uses_static_creds_and_strips_internal_headers {
  testing.fixed_time("2026-10-29 12:34:56");
  set req.method = "GET";
  set req.http.x-fla-static-fos = "1";
  set req.http.x-fla-static-backend = "1";
  set req.http.x-fla-static-bucket = "fos-test-static";
  set req.http.x-fla-static-region = "us-east-1";
  set req.http.x-fla-static-orig-path = "/duckdb/1.33.1/duckdb-eh.wasm";
  set bereq.url = "/static/immutable/duckdb/1.33.1/duckdb-eh.wasm.br";
  set bereq.http.Cookie = "fla_session=private";
  set bereq.http.Authorization = "Bearer must-not-reach-fos";
  set bereq.http.Proxy-Authorization = "Basic must-not-reach-fos";
  set bereq.http.Fastly-Key = "must-not-reach-fos";
  set bereq.http.Range = "bytes=0-10";
  set bereq.http.If-None-Match = "etag-val";
  set bereq.http.Accept-Encoding = "br, gzip";
  set bereq.http.x-fla-front-key = "must-not-reach-fos";
  set bereq.http.x-fla-static-fos = "1";
  set bereq.http.x-fla-static-bucket = "fos-test-static";
  set bereq.http.x-fla-static-backend = "1";
  testing.call_subroutine("vcl_miss");
  assert.not_error();
  assert.equal(bereq.url, "/fos-test-static/static/immutable/duckdb/1.33.1/duckdb-eh.wasm.br");
  assert.equal(bereq.http.host, "us-east-1.object.fastlystorage.app");
  assert.equal(bereq.http.x-amz-date, "20261029T123400Z");
  assert.match(bereq.http.Authorization, "^AWS4-HMAC-SHA256 Credential=fixture-static-access/20261029/us-east-1/s3/aws4_request, ");
  // falco 2.3.0 clears headers removed by header.filter_except to empty string instead of NotSet.
  assert.equal(bereq.http.Cookie, "");
  assert.equal(bereq.http.Proxy-Authorization, "");
  assert.equal(bereq.http.Fastly-Key, "");
  assert.equal(bereq.http.Range, "");
  assert.equal(bereq.http.If-None-Match, "");
  assert.equal(bereq.http.Accept-Encoding, "");
  assert.equal(bereq.http.x-fla-front-key, "");
  assert.equal(bereq.http.x-fla-static-fos, "");
  assert.equal(bereq.http.x-fla-static-bucket, "");
  assert.equal(bereq.http.x-fla-static-backend, "");
}


// @scope: miss
sub static_fos_signing_fails_closed_when_backend_sentinel_missing {
  set req.method = "GET";
  set req.http.x-fla-static-fos = "1";
  set bereq.url = "/static/immutable/_next/static/chunks/app.js";
  unset bereq.http.Authorization;
  testing.call_subroutine("vcl_miss");
  assert.error(623);
  assert.is_notset(bereq.http.Authorization);
}


// @scope: miss
sub static_fos_signing_escapes_literal_plus {
  testing.fixed_time("2026-10-29 12:34:56");
  set req.method = "GET";
  set req.http.x-fla-static-fos = "1";
  set req.http.x-fla-static-backend = "1";
  set bereq.url = "/static/immutable/_next/static/chunks/a+b.js";
  testing.call_subroutine("vcl_miss");
  assert.not_error();
  assert.equal(bereq.url, "/fos-test-static/static/immutable/_next/static/chunks/a%2Bb.js");
}


// @scope: miss
sub static_fos_signing_refuses_paths_outside_static_prefix {
  set req.method = "GET";
  set req.http.x-fla-static-fos = "1";
  set req.http.x-fla-static-backend = "1";
  set bereq.url = "/processed/request/secret.parquet";
  testing.call_subroutine("vcl_miss");
  assert.error(400);

  set bereq.url = "/static/immutable/_next/static/chunks/bad file.js";
  testing.call_subroutine("vcl_miss");
  assert.error(400);

  set bereq.url = "/static/0123456789abcdef0123456789abcdef01234567/geo/asn-names.tsv.br";
  testing.call_subroutine("vcl_miss");
  assert.error(400);

  set bereq.url = "/static/hash/short/geo/asn-names.tsv.br";
  testing.call_subroutine("vcl_miss");
  assert.error(400);

  set bereq.url = "/static/hash/0123456789abcdef/geo/asn-names.tsv.br";
  testing.call_subroutine("vcl_miss");
  assert.not_error();
  assert.equal(bereq.url, "/fos-test-static/static/hash/0123456789abcdef/geo/asn-names.tsv.br");
}


// @scope: fetch
sub static_fos_fetch_preserves_encoding_vary_and_skips_customer_branch {
  set req.http.x-fla-static-fos = "1";
  set req.http.x-fla-static-class = "immutable";
  set req.http.x-fla-static-orig-path = "/duckdb/1.33.1/duckdb-eh.wasm";
  set req.http.x-fla-static-suffix = ".br";
  set req.url = "/static/immutable/duckdb/1.33.1/duckdb-eh.wasm.br";
  set beresp.status = 200;
  set beresp.http.Content-Encoding = "br";
  set beresp.http.Content-Type = "application/wasm";
  set beresp.http.Vary = "Origin";
  set beresp.http.x-amz-request-id = "drop-me";
  testing.call_subroutine("vcl_fetch");
  assert.true(beresp.cacheable);
  assert.false(beresp.gzip);
  assert.equal(beresp.http.Content-Encoding, "br");
  assert.equal(beresp.http.Vary, "Origin, Accept-Encoding");
  assert.equal(beresp.http.Surrogate-Key, "fla-static fla-static-immutable fla-static-wasm");
  assert.equal(beresp.ttl, 31536000s);
  assert.is_notset(beresp.http.x-amz-request-id);
  assert.is_notset(beresp.http.x-fla-fos-cache);
  assert.state(deliver);
}


// @scope: fetch
sub static_fos_fetch_sets_granular_surrogate_keys {
  set req.http.x-fla-static-fos = "1";
  set beresp.status = 200;

  set req.http.x-fla-static-class = "immutable";
  set req.http.x-fla-static-orig-path = "/_next/static/chunks/app.js";
  testing.call_subroutine("vcl_fetch");
  assert.equal(beresp.http.Surrogate-Key, "fla-static fla-static-immutable fla-static-js");

  set req.http.x-fla-static-class = "mutable";
  set req.http.x-fla-static-orig-path = "/maplibre-gl-worker.mjs";
  testing.call_subroutine("vcl_fetch");
  assert.equal(beresp.http.Surrogate-Key, "fla-static fla-static-hash fla-static-js");

  set req.http.x-fla-static-class = "immutable";
  set req.http.x-fla-static-orig-path = "/_next/static/chunks/app.css";
  testing.call_subroutine("vcl_fetch");
  assert.equal(beresp.http.Surrogate-Key, "fla-static fla-static-immutable fla-static-css");

  set req.http.x-fla-static-class = "mutable";
  set req.http.x-fla-static-orig-path = "/geo/asn-names.tsv";
  testing.call_subroutine("vcl_fetch");
  assert.equal(beresp.http.Surrogate-Key, "fla-static fla-static-hash fla-static-geo");

  set req.http.x-fla-static-class = "immutable";
  set req.http.x-fla-static-orig-path = "/_next/static/media/font.woff2";
  testing.call_subroutine("vcl_fetch");
  assert.equal(beresp.http.Surrogate-Key, "fla-static fla-static-immutable fla-static-font");

  set req.http.x-fla-static-class = "mutable";
  set req.http.x-fla-static-orig-path = "/fastly.svg";
  testing.call_subroutine("vcl_fetch");
  assert.equal(beresp.http.Surrogate-Key, "fla-static fla-static-hash fla-static-image");

  set req.http.x-fla-static-class = "mutable";
  set req.http.x-fla-static-orig-path = "/favicon.ico";
  testing.call_subroutine("vcl_fetch");
  assert.equal(beresp.http.Surrogate-Key, "fla-static fla-static-hash fla-static-image");
}


// @scope: deliver
sub static_fos_deliver_sets_mime_fallback_and_csp_security_headers {
  set req.http.x-fla-static-fos = "1";
  set req.http.x-fla-static-orig-path = "/duckdb/1.33.1/duckdb-eh.wasm";
  set resp.status = 200;
  set resp.http.Content-Type = "application/octet-stream";
  set resp.http.x-amz-id-2 = "drop-me";
  set resp.http.server = "FastlyStorage";
  set resp.http.x-fla-static-bucket = "drop-me";
  set resp.http.x-fla-static-backend = "drop-me";
  set resp.http.x-fla-static-status = "drop-me";
  testing.call_subroutine("vcl_deliver");
  assert.equal(resp.http.Content-Type, "application/wasm");
  assert.equal(resp.http.Strict-Transport-Security, "max-age=31536000; includeSubDomains");
  assert.equal(resp.http.X-Content-Type-Options, "nosniff");
  assert.equal(resp.http.Referrer-Policy, "same-origin");
  assert.equal(
    resp.http.Content-Security-Policy,
    "default-src 'self'; script-src 'self' 'wasm-unsafe-eval'; style-src 'self' 'unsafe-inline'; img-src 'self' data: blob:; font-src 'self' data:; connect-src 'self'; worker-src 'self' blob:; frame-ancestors 'none'; base-uri 'self'; form-action 'self'; object-src 'none'"
  );
  assert.is_notset(resp.http.Cross-Origin-Opener-Policy);
  assert.is_notset(resp.http.Cross-Origin-Embedder-Policy);
  assert.is_notset(resp.http.x-amz-id-2);
  assert.is_notset(resp.http.server);
  assert.is_notset(resp.http.x-fla-static-bucket);
  assert.is_notset(resp.http.x-fla-static-backend);
  assert.is_notset(resp.http.x-fla-static-status);
  assert.is_notset(resp.http.x-fla-fos-cache);

  set req.http.x-fla-static-orig-path = "/maplibre-gl-worker.mjs";
  set resp.http.Content-Type = "text/html";
  testing.call_subroutine("vcl_deliver");
  assert.equal(resp.http.Content-Type, "application/javascript");

  set req.http.x-fla-static-orig-path = "/_next/static/chunks/app.bin";
  set resp.http.Content-Type = "text/html";
  testing.call_subroutine("vcl_deliver");
  assert.equal(resp.http.Content-Type, "application/octet-stream");

  set req.http.x-fla-static-orig-path = "/duckdb/1.33.1/duckdb-eh.wasm";
  set resp.status = 404;
  set resp.http.Content-Type = "application/xml";
  testing.call_subroutine("vcl_deliver");
  assert.equal(resp.http.Content-Type, "application/xml");
}


// @scope: hash
sub mock_static_build_hash {
  set req.http.x-test-build-hash = "called";
}


// @scope: hash
sub static_fos_hash_skips_build_hash_and_includes_bucket_region {
  testing.mock("fla_build_hash", "mock_static_build_hash");
  set req.http.x-fla-static-fos = "1";
  set req.http.x-fla-static-bucket = "fos-test-static";
  set req.http.x-fla-static-region = "us-east-1";
  set req.url = "/static/immutable/_next/static/chunks/app.js.br";
  testing.call_subroutine("vcl_hash");
  assert.is_notset(req.http.x-test-build-hash);
  declare local var.first_hash STRING;
  set var.first_hash = req.hash;

  set req.http.x-fla-static-bucket = "fos-other-static";
  testing.call_subroutine("vcl_hash");
  assert.not_equal(req.hash, var.first_hash);

  set req.http.x-fla-static-bucket = "fos-test-static";
  set req.http.x-fla-static-region = "eu-central-1";
  testing.call_subroutine("vcl_hash");
  assert.not_equal(req.hash, var.first_hash);
}
