// @scope: recv
sub fos_requires_header_auth_even_for_cached_objects {
  testing.inject_variable("req.is_ssl", true);
  set req.url = "/fos/AAAAAAAAAAAAAAAAAAAAAA/raw/request/a.gz?key=test-cdn-key-not-a-live-secret";
  testing.call_subroutine("vcl_recv");
  assert.error(622);
}

// @scope: recv
sub fos_unknown_service_is_not_an_app_request {
  testing.inject_variable("req.is_ssl", true);
  set req.url = "/fos/BBBBBBBBBBBBBBBBBBBBBB/raw/a.gz";
  set req.http.x-fastly-key = "test-cdn-key-not-a-live-secret";
  testing.call_subroutine("vcl_recv");
  assert.error(621);
}

// @scope: recv
sub fos_auth_and_registry_fail_closed {
  testing.inject_variable("req.is_ssl", true);
  testing.table_set(fla_front_auth, "cdn_key", "");
  set req.url = "/fos/AAAAAAAAAAAAAAAAAAAAAA/raw/a.gz";
  set req.http.x-fastly-key = "";
  testing.call_subroutine("vcl_recv");
  assert.error(622);
}

// @scope: recv
sub fos_drops_secrets_and_canonicalizes_cache_keys {
  testing.inject_variable("req.is_ssl", true);
  set req.url = "/fos/AAAAAAAAAAAAAAAAAAAAAA/raw/a.gz?key=private&max-keys=10&prefix=a&unexpected=secret";
  set req.http.x-fastly-key = "test-cdn-key-not-a-live-secret";
  set req.http.Cookie = "fla_session=private";
  set req.http.x-fla-fos-region = "attacker";
  testing.call_subroutine("vcl_recv");
  assert.not_error();
  assert.equal(req.url, "/fos/AAAAAAAAAAAAAAAAAAAAAA/raw/a.gz?max-keys=10&prefix=a");
  assert.equal(req.http.x-fla-fos-region, "us-east-1");
  assert.equal(req.http.x-fla-fos-bucket, "fos-test-logs");
  assert.is_notset(req.http.Cookie);
  assert.is_notset(req.http.x-fastly-key);
  assert.is_notset(req.http.x-fla-front-key);
  assert.true(req.enable_segmented_caching);
  assert.equal(segmented_caching.block_size, 20971520);
  assert.state(pass);
}

// @scope: recv
sub client_cannot_route_app_requests_to_storage {
  testing.inject_variable("req.is_ssl", true);
  set req.url = "/sign-in";
  set req.http.x-fla-fos-service = "AAAAAAAAAAAAAAAAAAAAAA";
  set req.http.x-fla-fos-bucket = "private";
  set req.http.x-fla-fos-region = "us-east-1";
  testing.call_subroutine("vcl_recv");
  assert.is_notset(req.http.x-fla-fos-service);
  assert.is_notset(req.http.x-fla-fos-bucket);
  assert.is_notset(req.http.x-fla-fos-region);
}

// @scope: recv
sub fos_does_not_expose_writes {
  testing.inject_variable("req.is_ssl", true);
  set req.url = "/fos/AAAAAAAAAAAAAAAAAAAAAA/raw/a.gz";
  set req.method = "DELETE";
  set req.http.x-fastly-key = "test-cdn-key-not-a-live-secret";
  testing.call_subroutine("vcl_recv");
  assert.error(405);
}

// @scope: miss
sub fos_signing_replaces_authorization_and_strips_app_credentials {
  testing.fixed_time("2026-10-29 12:34:56");
  set req.method = "GET";
  set req.http.x-fla-fos-service = "AAAAAAAAAAAAAAAAAAAAAA";
  set req.http.x-fla-fos-bucket = "fos-test-logs";
  set req.http.x-fla-fos-region = "us-east-1";
  set bereq.url = "/fos/AAAAAAAAAAAAAAAAAAAAAA/raw/request/a b.gz?prefix=a";
  set bereq.http.Authorization = "Bearer must-not-reach-fos";
  set bereq.http.x-fla-front-key = "must-not-reach-fos";
  set bereq.http.Cookie = "fla_session=private";
  testing.call_subroutine("vcl_miss");
  assert.equal(bereq.url, "/fos-test-logs/raw/request/a b.gz?prefix=a");
  assert.equal(bereq.http.host, "us-east-1.object.fastlystorage.app");
  assert.equal(bereq.http.x-amz-date, "20261029T123400Z");
  assert.equal(bereq.http.Authorization, "AWS4-HMAC-SHA256 Credential=fixture-access/20261029/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature=7b52115043fcf7e92968a9510f1172fdde5039d665715e47823fbb2c23802efb");
  assert.is_notset(bereq.http.x-fla-front-key);
  assert.is_notset(bereq.http.Cookie);
  assert.is_notset(bereq.http.x-fla-fos-bucket);
}

// @scope: fetch
sub fos_errors_and_listings_are_never_cached {
  set req.http.x-fla-fos-service = "AAAAAAAAAAAAAAAAAAAAAA";
  set req.url = "/fos/AAAAAAAAAAAAAAAAAAAAAA/?list-type=2";
  set beresp.status = 200;
  testing.call_subroutine("vcl_fetch");
  assert.false(beresp.cacheable);
  assert.state(pass);
}

// @scope: recv
sub immutable_fos_objects_can_use_segmented_cache {
  testing.inject_variable("req.is_ssl", true);
  set req.url = "/fos/AAAAAAAAAAAAAAAAAAAAAA/processed/request/year=2026/month=10/day=30/hour=01/window=a.parquet";
  set req.http.x-fastly-key = "test-cdn-key-not-a-live-secret";
  testing.call_subroutine("vcl_recv");
  assert.not_error();
  assert.state(lookup);
  assert.equal(req.http.x-fla-fos-service, "AAAAAAAAAAAAAAAAAAAAAA");
}

// @scope: recv
sub fos_write_once_meta_objects_are_looked_up {
  testing.inject_variable("req.is_ssl", true);
  set req.url = "/fos/AAAAAAAAAAAAAAAAAAAAAA/meta/cron-runs/dt=2026-10-29/tick-1.json";
  set req.http.x-fastly-key = "test-cdn-key-not-a-live-secret";
  testing.call_subroutine("vcl_recv");
  assert.not_error();
  assert.state(lookup);
}

// @scope: recv
sub fos_listings_always_bypass_cache {
  testing.inject_variable("req.is_ssl", true);
  set req.url = "/fos/AAAAAAAAAAAAAAAAAAAAAA/?list-type=2&prefix=raw%2F";
  set req.http.x-fastly-key = "test-cdn-key-not-a-live-secret";
  testing.call_subroutine("vcl_recv");
  assert.not_error();
  assert.state(pass);
}

// @scope: recv
sub fos_versioned_object_reads_are_looked_up {
  testing.inject_variable("req.is_ssl", true);
  set req.url = "/fos/AAAAAAAAAAAAAAAAAAAAAA/processed/request/a.parquet?versionId=v1";
  set req.http.x-fastly-key = "test-cdn-key-not-a-live-secret";
  testing.call_subroutine("vcl_recv");
  assert.not_error();
  assert.state(lookup);
}

// @scope: fetch
sub fos_versioned_object_fetch_is_cacheable {
  set req.http.x-fla-fos-service = "AAAAAAAAAAAAAAAAAAAAAA";
  set req.url = "/fos/AAAAAAAAAAAAAAAAAAAAAA/processed/request/a.parquet?versionId=v1";
  set beresp.status = 200;
  testing.call_subroutine("vcl_fetch");
  assert.true(beresp.cacheable);
  assert.state(deliver);
}

// @scope: recv
sub corrupted_registry_cannot_select_an_arbitrary_origin {
  testing.inject_variable("req.is_ssl", true);
  testing.table_set(fla_fos_buckets, "AAAAAAAAAAAAAAAAAAAAAA", "fos-test-logs|attacker.example");
  set req.url = "/fos/AAAAAAAAAAAAAAAAAAAAAA/raw/a.gz";
  set req.http.x-fastly-key = "test-cdn-key-not-a-live-secret";
  testing.call_subroutine("vcl_recv");
  assert.error(621);
}

// @scope: hash
sub reprovisioned_bucket_does_not_reuse_previous_object_cache {
  declare local var.expected STRING;
  set req.url = "/fos/AAAAAAAAAAAAAAAAAAAAAA/raw/a.gz";
  set req.http.host = "front.example";
  set req.http.x-fla-fos-service = "AAAAAAAAAAAAAAAAAAAAAA";
  set req.http.x-fla-fos-bucket = "fos-first";
  set req.http.x-fla-fos-region = "us-east-1";
  testing.call_subroutine("vcl_hash");
  # falco (pinned in CI) folds each req.hash += into sha256(previous || value), so rebuild that chain.
  set var.expected = digest.hash_sha256(digest.hash_sha256(digest.hash_sha256(digest.hash_sha256(
    req.url) req.http.host) "fos-first") "us-east-1");
  assert.equal(req.hash, var.expected);
}

// @scope: deliver
sub fos_delivery_reports_synthetic_hits_as_misses() {
  set req.http.x-fla-fos-service = "AAAAAAAAAAAAAAAAAAAAAA";
  testing.inject_variable("fastly_info.state", "HIT-SYNTH");
  testing.call_subroutine("vcl_deliver");
  assert.equal(resp.http.x-fla-fos-cache, "MISS");
}

// @scope: deliver
sub fos_delivery_reports_pass_as_miss() {
  set req.http.x-fla-fos-service = "AAAAAAAAAAAAAAAAAAAAAA";
  testing.inject_variable("fastly_info.state", "PASS");
  testing.call_subroutine("vcl_deliver");
  assert.equal(resp.http.x-fla-fos-cache, "MISS");
}

// @scope: deliver
sub non_fos_delivery_has_no_cache_header() {
  testing.inject_variable("fastly_info.state", "HIT");
  testing.call_subroutine("vcl_deliver");
  assert.is_notset(resp.http.x-fla-fos-cache);
}

// @scope: fetch
sub fos_ops_keys_carry_family_surrogate_keys() {
  set req.http.x-fla-fos-service = "AAAAAAAAAAAAAAAAAAAAAA";
  set req.url = "/fos/AAAAAAAAAAAAAAAAAAAAAA/processed/ops/cron_runs/dt=2026-10-30/a.parquet";
  set beresp.status = 200;
  testing.call_subroutine("vcl_fetch");
  assert.equal(beresp.http.Surrogate-Key, "fla-fos fla-fos-AAAAAAAAAAAAAAAAAAAAAA fla-fos-ops-cron_runs");
  assert.equal(beresp.ttl, 2592000s);
}

// @scope: fetch
sub fos_request_keys_carry_request_surrogate_key() {
  set req.http.x-fla-fos-service = "AAAAAAAAAAAAAAAAAAAAAA";
  set req.url = "/fos/AAAAAAAAAAAAAAAAAAAAAA/processed/request/dt=2026-10-30/a.parquet";
  set beresp.status = 200;
  testing.call_subroutine("vcl_fetch");
  assert.equal(beresp.http.Surrogate-Key, "fla-fos fla-fos-AAAAAAAAAAAAAAAAAAAAAA fla-fos-request");
}

// @scope: recv
sub fos_immutable_raw_objects_are_looked_up() {
  testing.inject_variable("req.is_ssl", true);
  set req.url = "/fos/AAAAAAAAAAAAAAAAAAAAAA/raw/request/a.gz";
  set req.http.x-fastly-key = "test-cdn-key-not-a-live-secret";
  testing.call_subroutine("vcl_recv");
  assert.not_error();
  assert.state(lookup);
}

// @scope: recv
sub fos_prefixed_raw_objects_are_looked_up() {
  testing.inject_variable("req.is_ssl", true);
  set req.url = "/fos/AAAAAAAAAAAAAAAAAAAAAA/logs/edge/raw/rum/a.gz";
  set req.http.x-fastly-key = "test-cdn-key-not-a-live-secret";
  testing.call_subroutine("vcl_recv");
  assert.not_error();
  assert.state(lookup);
}

// @scope: fetch
sub fos_raw_fetch_is_cached_under_the_service_purge_key() {
  set req.http.x-fla-fos-service = "AAAAAAAAAAAAAAAAAAAAAA";
  set req.url = "/fos/AAAAAAAAAAAAAAAAAAAAAA/raw/request/a.gz";
  set beresp.status = 200;
  testing.call_subroutine("vcl_fetch");
  assert.true(beresp.cacheable);
  assert.equal(beresp.ttl, 86400s);
  assert.equal(beresp.http.Surrogate-Key, "fla-fos fla-fos-AAAAAAAAAAAAAAAAAAAAAA");
  assert.state(deliver);
}

// @scope: fetch
sub fos_processed_ttl_never_exceeds_shortest_retention() {
  set req.http.x-fla-fos-service = "AAAAAAAAAAAAAAAAAAAAAA";
  set req.url = "/fos/AAAAAAAAAAAAAAAAAAAAAA/processed/request/year=2026/month=10/day=30/hour=01/window=a.parquet";
  set beresp.status = 200;
  set beresp.http.Cache-Control = "public, max-age=31536000, stale-if-error=604800";
  testing.call_subroutine("vcl_fetch");
  assert.true(beresp.cacheable);
  assert.equal(beresp.ttl, 86400s);
  assert.equal(beresp.stale_if_error, 0s);
  assert.equal(beresp.stale_while_revalidate, 0s);
  assert.state(deliver);
}

// @scope: fetch
sub fos_bundles_and_prefixed_keys_carry_the_service_purge_key() {
  set req.http.x-fla-fos-service = "AAAAAAAAAAAAAAAAAAAAAA";
  set req.url = "/fos/AAAAAAAAAAAAAAAAAAAAAA/logs/edge/processed/summary_bundle/request/year=2026/month=10/day=30/day_bundle=c1-n5-h0.parquet";
  set beresp.status = 200;
  testing.call_subroutine("vcl_fetch");
  assert.equal(beresp.http.Surrogate-Key, "fla-fos fla-fos-AAAAAAAAAAAAAAAAAAAAAA");
  assert.equal(beresp.ttl, 86400s);
}

// @scope: fetch
sub fos_prefixed_ops_keys_carry_family_surrogate_keys() {
  set req.http.x-fla-fos-service = "AAAAAAAAAAAAAAAAAAAAAA";
  set req.url = "/fos/AAAAAAAAAAAAAAAAAAAAAA/logs/edge/processed/ops/cron_runs/year=2026/month=10/day=30/hour=01/a.parquet";
  set beresp.status = 200;
  testing.call_subroutine("vcl_fetch");
  assert.equal(beresp.http.Surrogate-Key, "fla-fos fla-fos-AAAAAAAAAAAAAAAAAAAAAA fla-fos-ops-cron_runs");
  assert.equal(beresp.ttl, 2592000s);
}

// @scope: recv
sub api_file_with_valid_cdn_cookie_rewrites_directly_to_fos_cache_lookup() {
  testing.inject_variable("req.is_ssl", true);
  testing.fixed_time("2026-10-29 12:34:56");
  declare local var.shash STRING;
  declare local var.payload STRING;
  declare local var.sig STRING;
  set var.shash = substr(digest.hash_sha256("test-session"), 0, 16);
  set var.payload = "AAAAAAAAAAAAAAAAAAAAAA~admin~1893456000~" + var.shash + "~logs/edge/";
  set var.sig = substr(digest.hmac_sha256("test-cdn-key-not-a-live-secret", "fla-cdn-v1~" + var.payload), 2, 64);
  set req.url = "/api/file?key=logs%2Fedge%2Fprocessed%2Fops%2Fcron_runs%2Fyear%3D2026%2Fmonth%3D10%2Fday%3D31%2Fcompact%3D29891370.parquet";
  set req.http.Cookie = "fla_session=test-session; fla_cdn=" + var.payload + "~" + var.sig;
  testing.call_subroutine("vcl_recv");
  assert.not_error();
  assert.state(lookup);
  assert.equal(req.url, "/fos/AAAAAAAAAAAAAAAAAAAAAA/logs/edge/processed/ops/cron_runs/year=2026/month=10/day=31/compact=29891370.parquet");
  assert.equal(req.http.x-fla-fos-service, "AAAAAAAAAAAAAAAAAAAAAA");
  assert.equal(req.http.x-fla-fos-bucket, "fos-test-logs");
  assert.equal(req.http.x-fla-fos-region, "us-east-1");
  assert.equal(req.http.x-fla-api-file, "1");
  assert.is_notset(req.http.Cookie);
  assert.true(req.enable_segmented_caching);
}

// @scope: recv
sub api_file_denies_analyst_on_ops_and_allows_request_dataset() {
  testing.inject_variable("req.is_ssl", true);
  testing.fixed_time("2026-10-29 12:34:56");
  declare local var.shash STRING;
  declare local var.payload STRING;
  declare local var.sig STRING;
  set var.shash = substr(digest.hash_sha256("analyst-session"), 0, 16);
  set var.payload = "AAAAAAAAAAAAAAAAAAAAAA~analyst~1893456000~" + var.shash + "~";
  set var.sig = substr(digest.hmac_sha256("test-cdn-key-not-a-live-secret", "fla-cdn-v1~" + var.payload), 2, 64);
  set req.url = "/api/file?key=processed%2Frequest%2Fyear%3D2026%2Fmonth%3D10%2Fday%3D31%2Fwindow%3D1.parquet";
  set req.http.Cookie = "fla_session=analyst-session; fla_cdn=" + var.payload + "~" + var.sig;
  testing.call_subroutine("vcl_recv");
  assert.not_error();
  assert.state(lookup);
  assert.equal(req.url, "/fos/AAAAAAAAAAAAAAAAAAAAAA/processed/request/year=2026/month=10/day=31/window=1.parquet");

  set req.url = "/api/file?key=processed%2Fops%2Fcron_runs%2Fyear%3D2026%2Fmonth%3D10%2Fday%3D31%2Fwindow%3D1.parquet";
  set req.http.Cookie = "fla_session=analyst-session; fla_cdn=" + var.payload + "~" + var.sig;
  testing.call_subroutine("vcl_recv");
  assert.error(624);
}

// @scope: recv
sub api_file_denies_analyst_masked_get_head_and_range_and_invalid_keys() {
  testing.inject_variable("req.is_ssl", true);
  testing.fixed_time("2026-10-29 12:34:56");
  declare local var.shash STRING;
  declare local var.payload STRING;
  declare local var.sig STRING;
  set var.shash = substr(digest.hash_sha256("masked-session"), 0, 16);
  set var.payload = "AAAAAAAAAAAAAAAAAAAAAA~analyst_masked~1893456000~" + var.shash + "~";
  set var.sig = substr(digest.hmac_sha256("test-cdn-key-not-a-live-secret", "fla-cdn-v1~" + var.payload), 2, 64);
  set req.url = "/api/file?key=processed%2Frequest%2Fa.parquet";
  set req.http.Cookie = "fla_session=masked-session; fla_cdn=" + var.payload + "~" + var.sig;
  testing.call_subroutine("vcl_recv");
  assert.error(624);

  set req.method = "HEAD";
  set req.url = "/api/file?key=processed%2Frequest%2Fa.parquet";
  set req.http.Cookie = "fla_session=masked-session; fla_cdn=" + var.payload + "~" + var.sig;
  testing.call_subroutine("vcl_recv");
  assert.error(624);

  set req.method = "GET";
  set req.http.Range = "bytes=0-99";
  set req.url = "/api/file?key=processed%2Frequest%2Fa.parquet";
  set req.http.Cookie = "fla_session=masked-session; fla_cdn=" + var.payload + "~" + var.sig;
  testing.call_subroutine("vcl_recv");
  assert.error(624);

  set req.method = "GET";
  set var.payload = "AAAAAAAAAAAAAAAAAAAAAA~no_pii~1893456000~" + var.shash + "~";
  set var.sig = substr(digest.hmac_sha256("test-cdn-key-not-a-live-secret", "fla-cdn-v1~" + var.payload), 2, 64);
  set req.url = "/api/file?key=processed%2Frequest%2Fa.parquet";
  set req.http.Cookie = "fla_session=masked-session; fla_cdn=" + var.payload + "~" + var.sig;
  testing.call_subroutine("vcl_recv");
  assert.error(624);

  unset req.http.Range;
  set var.shash = substr(digest.hash_sha256("admin-session"), 0, 16);
  set var.payload = "AAAAAAAAAAAAAAAAAAAAAA~admin~1893456000~" + var.shash + "~scope-a/";
  set var.sig = substr(digest.hmac_sha256("test-cdn-key-not-a-live-secret", "fla-cdn-v1~" + var.payload), 2, 64);
  set req.url = "/api/file?key=scope-b%2Fprocessed%2Frequest%2Fa.parquet";
  set req.http.Cookie = "fla_session=admin-session; fla_cdn=" + var.payload + "~" + var.sig;
  testing.call_subroutine("vcl_recv");
  assert.error(626);
}

// @scope: recv
sub api_file_falls_through_when_session_cookie_changes() {
  testing.inject_variable("req.is_ssl", true);
  testing.fixed_time("2026-10-29 12:34:56");
  declare local var.shash STRING;
  declare local var.payload STRING;
  declare local var.sig STRING;
  set var.shash = substr(digest.hash_sha256("old-session"), 0, 16);
  set var.payload = "AAAAAAAAAAAAAAAAAAAAAA~admin~1893456000~" + var.shash + "~";
  set var.sig = substr(digest.hmac_sha256("test-cdn-key-not-a-live-secret", "fla-cdn-v1~" + var.payload), 2, 64);
  set req.url = "/api/file?key=processed%2Frequest%2Fa.parquet";
  set req.http.Cookie = "fla_session=new-session; fla_cdn=" + var.payload + "~" + var.sig;
  testing.call_subroutine("vcl_recv");
  assert.not_error();
  assert.state(pass);
  assert.is_notset(req.http.x-fla-fos-service);
}

// @scope: deliver
sub api_file_delivery_sets_parquet_headers_and_cdn_cache_hit() {
  set req.method = "GET";
  set req.http.x-fla-fos-service = "AAAAAAAAAAAAAAAAAAAAAA";
  set req.http.x-fla-api-file = "1";
  set resp.status = 200;
  testing.call_subroutine("vcl_deliver");
  assert.equal(resp.status, 200);
  assert.equal(resp.http.Content-Type, "application/vnd.apache.parquet");
  assert.equal(resp.http.Cache-Control, "private, max-age=31536000, immutable");
  assert.equal(resp.http.Vary, "Cookie");
  assert.equal(resp.http.x-fla-cdn-cache, "MISS");

  set resp.http.x-fla-fos-cache = "HIT";
  testing.call_subroutine("vcl_deliver");
  assert.equal(resp.http.x-fla-fos-cache, "HIT");
  assert.equal(resp.http.x-fla-cdn-cache, "HIT");
}

// @scope: deliver
sub api_file_delivery_preserves_errors_and_skips_immutable_on_304_416() {
  set req.method = "GET";
  set req.url = "/fos/AAAAAAAAAAAAAAAAAAAAAA/processed/request/a.parquet";
  set req.http.x-fla-fos-service = "AAAAAAAAAAAAAAAAAAAAAA";
  set req.http.x-fla-api-file = "1";

  set resp.status = 404;
  set resp.http.Content-Type = "application/json";
  set resp.http.Cache-Control = "private, no-store";
  testing.call_subroutine("vcl_deliver");
  assert.equal(resp.status, 404);
  assert.equal(resp.http.Content-Type, "application/json");
  assert.equal(resp.http.Cache-Control, "private, no-store");
  assert.equal(resp.http.Vary, "Cookie");
  assert.equal(resp.http.Strict-Transport-Security, "max-age=31536000; includeSubDomains");
  assert.equal(resp.http.X-Content-Type-Options, "nosniff");
  assert.equal(resp.http.Referrer-Policy, "same-origin");

  testing.inject_variable("req.restarts", 1);
  set resp.status = 502;
  set resp.http.Content-Type = "application/json";
  set resp.http.Cache-Control = "private, no-store";
  testing.call_subroutine("vcl_deliver");
  assert.equal(resp.status, 502);
  assert.equal(resp.http.Content-Type, "application/json");
  assert.equal(resp.http.Cache-Control, "private, no-store");
  assert.equal(resp.http.Vary, "Cookie");
  assert.equal(resp.http.Strict-Transport-Security, "max-age=31536000; includeSubDomains");
  assert.equal(resp.http.X-Content-Type-Options, "nosniff");
  assert.equal(resp.http.Referrer-Policy, "same-origin");

  testing.inject_variable("req.restarts", 0);
  set resp.status = 304;
  unset resp.http.Content-Type;
  unset resp.http.Cache-Control;
  testing.call_subroutine("vcl_deliver");
  assert.equal(resp.status, 304);
  assert.is_notset(resp.http.Content-Type);
  assert.is_notset(resp.http.Cache-Control);
  assert.equal(resp.http.Vary, "Cookie");
  assert.equal(resp.http.X-Content-Type-Options, "nosniff");

  set resp.status = 416;
  unset resp.http.Content-Type;
  unset resp.http.Cache-Control;
  testing.call_subroutine("vcl_deliver");
  assert.equal(resp.status, 416);
  assert.is_notset(resp.http.Content-Type);
  assert.is_notset(resp.http.Cache-Control);
  assert.equal(resp.http.Vary, "Cookie");
  assert.equal(resp.http.Referrer-Policy, "same-origin");

  set resp.status = 206;
  testing.call_subroutine("vcl_deliver");
  assert.equal(resp.status, 206);
  assert.equal(resp.http.Content-Type, "application/vnd.apache.parquet");
  assert.equal(resp.http.Cache-Control, "private, max-age=31536000, immutable");
}

// @scope: deliver
sub edge_delivery_appends_cache_state_and_elapsed_to_server_timing() {
  testing.inject_variable("fastly.ff.visits_this_service", "0");
  set req.http.x-fla-fos-service = "AAAAAAAAAAAAAAAAAAAAAA";
  set req.http.x-fla-api-file = "1";
  set resp.status = 200;
  set resp.http.x-fla-fos-cache = "HIT";
  testing.call_subroutine("vcl_deliver");
  assert.match(resp.http.Server-Timing, "^cdn-cache;desc=HIT, edge;desc=[A-Z-]+;dur=[0-9]+$");
}

// @scope: deliver
sub edge_delivery_keeps_compute_server_timing_first() {
  testing.inject_variable("fastly.ff.visits_this_service", "0");
  set resp.http.Server-Timing = "app;dur=4.2, auth;dur=1.0";
  testing.call_subroutine("vcl_deliver");
  assert.match(resp.http.Server-Timing, "^app;dur=4\.2, auth;dur=1\.0, edge;desc=[A-Z-]+;dur=[0-9]+$");
  assert.not_contains(resp.http.Server-Timing, "cdn-cache");
}

// @scope: deliver
sub edge_cached_response_replaces_stale_server_timing() {
  testing.inject_variable("fastly.ff.visits_this_service", "0");
  set resp.http.Age = "30";
  set resp.http.Server-Timing = "app;dur=4.2";
  testing.call_subroutine("vcl_deliver");
  assert.match(resp.http.Server-Timing, "^edge;desc=[A-Z-]+;dur=[0-9]+$");
}

// @scope: recv
sub direct_fos_parquet_path_with_valid_cdn_cookie_rewrites_to_service_fos_lookup() {
  testing.inject_variable("req.is_ssl", true);
  testing.fixed_time("2026-10-29 12:34:56");
  declare local var.shash STRING;
  declare local var.payload STRING;
  declare local var.sig STRING;
  set var.shash = substr(digest.hash_sha256("test-session"), 0, 16);
  set var.payload = "AAAAAAAAAAAAAAAAAAAAAA~admin~1893456000~" + var.shash + "~fixture-scope/";
  set var.sig = substr(digest.hmac_sha256("test-cdn-key-not-a-live-secret", "fla-cdn-v1~" + var.payload), 2, 64);
  set req.url = "/fos/fixture-scope/processed/summary/request/year=2026/month=11/day=04/hour=19/summary=1793819640-1793819760-b1fb986e0bd3s0-n14.parquet";
  set req.http.Cookie = "fla_session=test-session; fla_cdn=" + var.payload + "~" + var.sig;
  testing.call_subroutine("vcl_recv");
  assert.not_error();
  assert.state(lookup);
  assert.equal(req.url, "/fos/AAAAAAAAAAAAAAAAAAAAAA/fixture-scope/processed/summary/request/year=2026/month=11/day=04/hour=19/summary=1793819640-1793819760-b1fb986e0bd3s0-n14.parquet");
  assert.equal(req.http.x-fla-fos-service, "AAAAAAAAAAAAAAAAAAAAAA");
  assert.equal(req.http.x-fla-api-file, "1");
}

// @scope: recv
sub direct_fos_parquet_path_falls_back_to_api_file_when_session_cookie_changes() {
  testing.inject_variable("req.is_ssl", true);
  testing.fixed_time("2026-10-29 12:34:56");
  declare local var.shash STRING;
  declare local var.payload STRING;
  declare local var.sig STRING;
  set var.shash = substr(digest.hash_sha256("old-session"), 0, 16);
  set var.payload = "AAAAAAAAAAAAAAAAAAAAAA~admin~1893456000~" + var.shash + "~fixture-scope/";
  set var.sig = substr(digest.hmac_sha256("test-cdn-key-not-a-live-secret", "fla-cdn-v1~" + var.payload), 2, 64);
  set req.url = "/fos/fixture-scope/processed/request/a.parquet";
  set req.http.Cookie = "fla_session=new-session; fla_cdn=" + var.payload + "~" + var.sig;
  testing.call_subroutine("vcl_recv");
  assert.not_error();
  assert.state(pass);
  assert.equal(req.url, {"/api/file?key=fixture-scope%2Fprocessed%2Frequest%2Fa.parquet"});
}

// @scope: recv
sub fos_constant_time_key_check_rejects_wrong_or_partial_keys {
  testing.inject_variable("req.is_ssl", true);
  set req.url = "/fos/AAAAAAAAAAAAAAAAAAAAAA/raw/a.gz";
  unset req.http.x-fastly-key;
  testing.call_subroutine("vcl_recv");
  assert.error(622);

  set req.http.x-fastly-key = "test-cdn-key-not-a-live-secreX";
  testing.call_subroutine("vcl_recv");
  assert.error(622);

  set req.http.x-fastly-key = "test-cdn-key-not-a-live-secret-extra";
  testing.call_subroutine("vcl_recv");
  assert.error(622);
}

// @scope: recv
sub api_file_and_fos_pq_fall_through_cleanly_on_missing_expired_or_epoch_stale_cdn_cookie {
  testing.inject_variable("req.is_ssl", true);
  testing.fixed_time("2026-10-29 12:34:56");
  declare local var.shash STRING;
  declare local var.payload STRING;
  declare local var.sig STRING;

  set req.url = "/fos/pq/fixture-scope/processed/request/a.parquet";
  set req.http.Cookie = "fla_session=test-session";
  testing.call_subroutine("vcl_recv");
  assert.not_error();
  assert.state(pass);
  assert.equal(req.url, {"/api/file?key=pq%2Ffixture-scope%2Fprocessed%2Frequest%2Fa.parquet&pq_alias=1"});

  // Case B1: valid HMAC but naturally expired (exp <= now) falls through without error
  set var.shash = substr(digest.hash_sha256("test-session"), 0, 16);
  set var.payload = "AAAAAAAAAAAAAAAAAAAAAA~admin~1700000000~" + var.shash + "~fixture-scope/";
  set var.sig = substr(digest.hmac_sha256("test-cdn-key-not-a-live-secret", "fla-cdn-v1~" + var.payload), 2, 64);
  set req.url = "/fos/pq/fixture-scope/processed/request/a.parquet";
  set req.http.Cookie = "fla_session=test-session; fla_cdn=" + var.payload + "~" + var.sig;
  testing.call_subroutine("vcl_recv");
  assert.not_error();
  assert.state(pass);
  assert.equal(req.url, {"/api/file?key=pq%2Ffixture-scope%2Fprocessed%2Frequest%2Fa.parquet&pq_alias=1"});

  // Case B2: epoch-0 v1 cookie falls through cleanly when auth_epoch bumps to 1
  testing.table_set(fla_front_auth, "auth_epoch", "1");
  set var.payload = "AAAAAAAAAAAAAAAAAAAAAA~admin~1893456000~" + var.shash + "~fixture-scope/";
  set var.sig = substr(digest.hmac_sha256("test-cdn-key-not-a-live-secret", "fla-cdn-v1~" + var.payload), 2, 64);
  set req.url = "/api/file?key=fixture-scope%2Fprocessed%2Frequest%2Fa.parquet";
  set req.http.Cookie = "fla_session=test-session; fla_cdn=" + var.payload + "~" + var.sig;
  testing.call_subroutine("vcl_recv");
  assert.not_error();
  assert.state(pass);

  // Case B3: valid v2 HMAC with stale auth_epoch falls through without error
  testing.table_set(fla_front_auth, "auth_epoch", "2");
  set var.payload = "AAAAAAAAAAAAAAAAAAAAAA~admin~1893456000~" + var.shash + "~1~fixture-scope/";
  set var.sig = substr(digest.hmac_sha256("test-cdn-key-not-a-live-secret", "fla-cdn-v2~" + var.payload), 2, 64);
  set req.url = "/api/file?key=fixture-scope%2Fprocessed%2Frequest%2Fa.parquet";
  set req.http.Cookie = "fla_session=test-session; fla_cdn=" + var.payload + "~" + var.sig;
  testing.call_subroutine("vcl_recv");
  assert.not_error();
  assert.state(pass);
}

// @scope: recv
sub api_file_with_valid_v2_epoch_cdn_cookie_rewrites_directly_to_fos_cache_lookup {
  testing.inject_variable("req.is_ssl", true);
  testing.fixed_time("2026-10-29 12:34:56");
  testing.table_set(fla_front_auth, "auth_epoch", "1");
  declare local var.shash STRING;
  declare local var.payload STRING;
  declare local var.sig STRING;
  set var.shash = substr(digest.hash_sha256("test-session"), 0, 16);
  set var.payload = "AAAAAAAAAAAAAAAAAAAAAA~admin~1893456000~" + var.shash + "~1~fixture-scope/";
  set var.sig = substr(digest.hmac_sha256("test-cdn-key-not-a-live-secret", "fla-cdn-v2~" + var.payload), 2, 64);
  set req.url = "/api/file?key=fixture-scope%2Fprocessed%2Frequest%2Fa.parquet";
  set req.http.Cookie = "fla_session=test-session; fla_cdn=" + var.payload + "~" + var.sig;
  testing.call_subroutine("vcl_recv");
  assert.not_error();
  assert.state(lookup);
  assert.equal(req.url, "/fos/AAAAAAAAAAAAAAAAAAAAAA/fixture-scope/processed/request/a.parquet");
  assert.equal(req.http.x-fla-fos-service, "AAAAAAAAAAAAAAAAAAAAAA");
  assert.equal(req.http.x-fla-fos-bucket, "fos-test-logs");
  assert.equal(req.http.x-fla-fos-region, "us-east-1");
  assert.equal(req.http.x-fla-api-file, "1");
  assert.is_notset(req.http.Cookie);
  assert.true(req.enable_segmented_caching);
}

// @scope: recv
sub api_file_and_fos_pq_reject_malformed_or_tampered_cdn_cookie_at_edge {
  testing.inject_variable("req.is_ssl", true);
  testing.fixed_time("2026-10-29 12:34:56");
  declare local var.shash STRING;
  declare local var.valid_payload STRING;
  declare local var.tampered_payload STRING;
  declare local var.sig STRING;

  set req.url = "/api/file?key=processed%2Frequest%2Fa.parquet";
  set req.http.Cookie = "fla_session=test-session; fla_cdn=forged-garbage";
  testing.call_subroutine("vcl_recv");
  assert.error(629);

  set req.url = "/fos/pq/fixture-scope/processed/request/a.parquet";
  set req.http.Cookie = "fla_cdn=forged-garbage";
  testing.call_subroutine("vcl_recv");
  assert.error(629);

  set var.shash = substr(digest.hash_sha256("analyst-session"), 0, 16);
  set var.valid_payload = "AAAAAAAAAAAAAAAAAAAAAA~analyst~1893456000~" + var.shash + "~";
  set var.tampered_payload = "AAAAAAAAAAAAAAAAAAAAAA~admin~1893456000~" + var.shash + "~";
  set var.sig = substr(digest.hmac_sha256("test-cdn-key-not-a-live-secret", "fla-cdn-v1~" + var.valid_payload), 2, 64);
  set req.url = "/api/file?key=processed%2Fops%2Fapi_telemetry%2Fa.parquet";
  set req.http.Cookie = "fla_session=analyst-session; fla_cdn=" + var.tampered_payload + "~" + var.sig;
  testing.call_subroutine("vcl_recv");
  assert.error(629);

  testing.table_set(fla_front_auth, "auth_epoch", "2");
  set var.valid_payload = "AAAAAAAAAAAAAAAAAAAAAA~analyst~1893456000~" + var.shash + "~1~";
  set var.tampered_payload = "AAAAAAAAAAAAAAAAAAAAAA~analyst~1893456000~" + var.shash + "~2~";
  set var.sig = substr(digest.hmac_sha256("test-cdn-key-not-a-live-secret", "fla-cdn-v2~" + var.valid_payload), 2, 64);
  set req.url = "/api/file?key=processed%2Frequest%2Fa.parquet";
  set req.http.Cookie = "fla_session=analyst-session; fla_cdn=" + var.tampered_payload + "~" + var.sig;
  testing.call_subroutine("vcl_recv");
  assert.error(629);
}

// @scope: recv
sub host_fla_cdn_overrides_tossed_fla_cdn_and_supports_multi_segment_fos_prefix {
  testing.inject_variable("req.is_ssl", true);
  testing.fixed_time("2026-10-29 12:34:56");
  declare local var.shash STRING;
  declare local var.payload STRING;
  declare local var.sig STRING;
  declare local var.valid_cookie STRING;

  set var.shash = substr(digest.hash_sha256("test-session"), 0, 16);
  set var.payload = "AAAAAAAAAAAAAAAAAAAAAA~admin~1893456000~" + var.shash + "~tenant/logs/";
  set var.sig = substr(digest.hmac_sha256("test-cdn-key-not-a-live-secret", "fla-cdn-v1~" + var.payload), 2, 64);
  set var.valid_cookie = var.payload + "~" + var.sig;

  set req.url = "/fos/pq/tenant/logs/processed/request/a.parquet";
  set req.http.Cookie = "fla_session=test-session; fla_cdn=tossed_bad; __Host-fla_cdn=" + var.valid_cookie;
  testing.call_subroutine("vcl_recv");
  assert.not_error();
  assert.state(lookup);
  assert.equal(req.url, "/fos/AAAAAAAAAAAAAAAAAAAAAA/tenant/logs/processed/request/a.parquet");

  unset req.http.x-fla-api-file;
  unset req.http.x-fastly-key;
  set var.payload = "AAAAAAAAAAAAAAAAAAAAAA~admin~1893456000~" + var.shash + "~pq/";
  set var.sig = substr(digest.hmac_sha256("test-cdn-key-not-a-live-secret", "fla-cdn-v1~" + var.payload), 2, 64);
  set req.url = "/fos/pq/processed/request/a.parquet";
  set req.http.Cookie = "fla_session=test-session; fla_cdn=" + var.payload + "~" + var.sig;
  testing.call_subroutine("vcl_recv");
  assert.not_error();
  assert.state(lookup);
  assert.equal(req.url, "/fos/AAAAAAAAAAAAAAAAAAAAAA/pq/processed/request/a.parquet");

  unset req.http.x-fla-api-file;
  unset req.http.x-fastly-key;
  set req.url = "/api/file?key=tenant%2Flogs%2Fprocessed%2Frequest%2Fa.parquet";
  set req.http.Cookie = "fla_session=test-session; fla_cdn=; __Host-fla_cdn=" + var.valid_cookie;
  testing.call_subroutine("vcl_recv");
  assert.not_error();
  assert.state(lookup);
  assert.equal(req.url, "/fos/AAAAAAAAAAAAAAAAAAAAAA/tenant/logs/processed/request/a.parquet");

  // Case 3: Unauthenticated multi-slash ////fos/... (falco's `set req.url` uses Go url.Parse,
  // where //// produces a multi-slash path without consuming an authority) is blocked with 622 at edge.
  unset req.http.x-fla-api-file;
  unset req.http.x-fastly-key;
  unset req.http.Cookie;
  set req.url = "////fos/AAAAAAAAAAAAAAAAAAAAAA/raw/a.gz";
  testing.call_subroutine("vcl_recv");
  assert.error(622);
}

// @scope: fetch
sub api_file_raises_628_on_fos_5xx_while_internal_fos_passes_uncached {
  set req.method = "GET";
  set req.http.x-fla-fos-service = "AAAAAAAAAAAAAAAAAAAAAA";
  set req.http.x-fla-api-file = "1";
  set beresp.status = 500;
  testing.call_subroutine("vcl_fetch");
  assert.error(628);

  set beresp.status = 502;
  testing.call_subroutine("vcl_fetch");
  assert.error(628);

  unset req.http.x-fla-api-file;
  set beresp.cacheable = true;
  set beresp.status = 503;
  testing.call_subroutine("vcl_fetch");
  assert.not_error();
  assert.false(beresp.cacheable);
  assert.state(pass);
}

// @scope: fetch
sub api_file_passes_503_and_504_uncached_without_628 {
  set req.method = "GET";
  set req.http.x-fla-fos-service = "AAAAAAAAAAAAAAAAAAAAAA";
  set req.http.x-fla-api-file = "1";
  set beresp.cacheable = true;
  set beresp.status = 503;
  testing.call_subroutine("vcl_fetch");
  assert.not_error();
  assert.false(beresp.cacheable);
  assert.state(pass);

  set beresp.cacheable = true;
  set beresp.status = 504;
  testing.call_subroutine("vcl_fetch");
  assert.not_error();
  assert.false(beresp.cacheable);
  assert.state(pass);
}

// @scope: fetch
sub api_file_raises_628_on_xml_200_or_206_for_parquet_and_bf() {
  set req.method = "GET";
  set req.url = "/fos/AAAAAAAAAAAAAAAAAAAAAA/processed/request/a.parquet";
  set req.http.x-fla-fos-service = "AAAAAAAAAAAAAAAAAAAAAA";
  set req.http.x-fla-api-file = "1";

  set beresp.status = 200;
  set beresp.http.Content-Type = "application/xml";
  testing.call_subroutine("vcl_fetch");
  assert.error(628);

  set beresp.status = 206;
  set beresp.http.Content-Type = "text/xml; charset=utf-8";
  testing.call_subroutine("vcl_fetch");
  assert.error(628);

  set req.url = "/fos/AAAAAAAAAAAAAAAAAAAAAA/processed/bloom/a.bf";
  set beresp.status = 200;
  set beresp.http.Content-Type = "Application/XML";
  testing.call_subroutine("vcl_fetch");
  assert.error(628);

  set beresp.status = 200;
  set beresp.http.Content-Type = "application/octet-stream";
  testing.call_subroutine("vcl_fetch");
  assert.not_error();
  assert.true(beresp.cacheable);
  assert.state(deliver);

  unset req.http.x-fla-api-file;
  set req.url = "/fos/AAAAAAAAAAAAAAAAAAAAAA/processed/request/a.parquet";
  set beresp.status = 200;
  set beresp.http.Content-Type = "application/xml";
  testing.call_subroutine("vcl_fetch");
  assert.not_error();
  assert.false(beresp.cacheable);
  assert.state(pass);
}

// @scope: error
sub api_file_error_restarts_on_edge_get_628_or_non_timeout_5xx_only {
  set req.method = "GET";
  set req.http.x-fla-fos-service = "AAAAAAAAAAAAAAAAAAAAAA";
  testing.inject_variable("fastly.ff.visits_this_service", 0);
  set obj.status = 628;
  testing.call_subroutine("vcl_error");
  assert.state(restart);

  set obj.status = 502;
  testing.call_subroutine("vcl_error");
  assert.state(restart);

  set req.method = "HEAD";
  set obj.status = 628;
  testing.call_subroutine("vcl_error");
  assert.state(restart);
}

// @scope: error
sub api_file_error_does_not_restart_on_timeouts_or_non_get {
  set req.method = "GET";
  set req.http.x-fla-fos-service = "AAAAAAAAAAAAAAAAAAAAAA";
  set obj.status = 503;
  testing.call_subroutine("vcl_error");
  assert.not_restart();

  set obj.status = 504;
  testing.call_subroutine("vcl_error");
  assert.not_restart();

  set req.method = "POST";
  set obj.status = 628;
  testing.call_subroutine("vcl_error");
  assert.equal(obj.status, 502);
  assert.state(deliver);

  unset req.http.x-fla-fos-service;
  set req.method = "GET";
  set obj.status = 503;
  testing.call_subroutine("vcl_error");
  assert.not_restart();
}

// @scope: deliver
sub fos_deliver_restarts_on_edge_get_non_timeout_5xx_only {
  set req.method = "GET";
  set req.http.x-fla-fos-service = "AAAAAAAAAAAAAAAAAAAAAA";
  testing.inject_variable("fastly.ff.visits_this_service", 0);
  set resp.status = 502;
  testing.call_subroutine("vcl_deliver");
  assert.state(restart);

  set req.method = "HEAD";
  set resp.status = 502;
  testing.call_subroutine("vcl_deliver");
  assert.state(restart);
}

// @scope: deliver
sub fos_deliver_does_not_restart_on_timeouts_2xx_or_non_get {
  set req.method = "GET";
  set req.http.x-fla-fos-service = "AAAAAAAAAAAAAAAAAAAAAA";
  set resp.status = 503;
  testing.call_subroutine("vcl_deliver");
  assert.state(deliver);

  set resp.status = 504;
  testing.call_subroutine("vcl_deliver");
  assert.state(deliver);

  set req.method = "GET";
  set resp.status = 200;
  testing.call_subroutine("vcl_deliver");
  assert.state(deliver);

  set req.method = "POST";
  set resp.status = 502;
  testing.call_subroutine("vcl_deliver");
  assert.state(deliver);
}

// @scope: recv
sub api_file_accepts_a_32_source_compact_key_longer_than_512_bytes() {
  testing.inject_variable("req.is_ssl", true);
  testing.fixed_time("2026-10-29 12:34:56");
  declare local var.shash STRING;
  declare local var.payload STRING;
  declare local var.sig STRING;
  set var.shash = substr(digest.hash_sha256("test-session"), 0, 16);
  set var.payload = "AAAAAAAAAAAAAAAAAAAAAA~admin~1893456000~" + var.shash + "~logs/edge/";
  set var.sig = substr(digest.hmac_sha256("test-cdn-key-not-a-live-secret", "fla-cdn-v1~" + var.payload), 2, 64);
  set req.url = "/api/file?key=logs%2Fedge%2Fprocessed%2Frequest%2Fyear%3D2026%2Fmonth%3D10%2Fday%3D31%2Fhour%3D08%2Fcatalog1%2Fabababababababababababababababababababababababababababababababab%2Fcompact%3D1800000000-1800003600-c32-n320-0000000000000000000000000000000100000000000000020000000000000003000000000000000400000000000000050000000000000006000000000000000700000000000000080000000000000009000000000000000a000000000000000b000000000000000c000000000000000d000000000000000e000000000000000f0000000000000010000000000000001100000000000000120000000000000013000000000000001400000000000000150000000000000016000000000000001700000000000000180000000000000019000000000000001a000000000000001b000000000000001c000000000000001d000000000000001e000000000000001f.parquet";
  set req.http.Cookie = "fla_session=test-session; fla_cdn=" + var.payload + "~" + var.sig;
  testing.call_subroutine("vcl_recv");
  assert.not_error();
  assert.state(lookup);
  assert.equal(req.url, "/fos/AAAAAAAAAAAAAAAAAAAAAA/logs/edge/processed/request/year=2026/month=10/day=31/hour=08/catalog1/abababababababababababababababababababababababababababababababab/compact=1800000000-1800003600-c32-n320-0000000000000000000000000000000100000000000000020000000000000003000000000000000400000000000000050000000000000006000000000000000700000000000000080000000000000009000000000000000a000000000000000b000000000000000c000000000000000d000000000000000e000000000000000f0000000000000010000000000000001100000000000000120000000000000013000000000000001400000000000000150000000000000016000000000000001700000000000000180000000000000019000000000000001a000000000000001b000000000000001c000000000000001d000000000000001e000000000000001f.parquet");
}

// @scope: recv
sub api_file_rejects_a_key_longer_than_1024_bytes() {
  testing.inject_variable("req.is_ssl", true);
  testing.fixed_time("2026-10-29 12:34:56");
  declare local var.shash STRING;
  declare local var.payload STRING;
  declare local var.sig STRING;
  set var.shash = substr(digest.hash_sha256("test-session"), 0, 16);
  set var.payload = "AAAAAAAAAAAAAAAAAAAAAA~admin~1893456000~" + var.shash + "~logs/edge/";
  set var.sig = substr(digest.hmac_sha256("test-cdn-key-not-a-live-secret", "fla-cdn-v1~" + var.payload), 2, 64);
  set req.url = "/api/file?key=logs%2Fedge%2Fprocessed%2Frequest%2Fyear%3D2026%2Fmonth%3D10%2Fday%3D31%2Fhour%3D08%2Fcompact%3D11111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111.parquet";
  set req.http.Cookie = "fla_session=test-session; fla_cdn=" + var.payload + "~" + var.sig;
  testing.call_subroutine("vcl_recv");
  assert.error(626);
}

// @scope: recv
sub fos_disables_segmented_caching_for_json_and_root_listing {
  testing.inject_variable("req.is_ssl", true);
  set req.http.x-fastly-key = "test-cdn-key-not-a-live-secret";
  set req.url = "/fos/AAAAAAAAAAAAAAAAAAAAAA/meta/cron-runs/tick-1.json";
  testing.call_subroutine("vcl_recv");
  assert.false(req.enable_segmented_caching);
  assert.state(lookup);

  set req.http.x-fastly-key = "test-cdn-key-not-a-live-secret";
  set req.url = "/fos/AAAAAAAAAAAAAAAAAAAAAA/?list-type=2";
  testing.call_subroutine("vcl_recv");
  assert.false(req.enable_segmented_caching);
  assert.state(pass);
}

// @scope: fetch
sub fos_streams_binary_and_range_and_compresses_json_and_listing {
  set req.http.x-fla-fos-service = "AAAAAAAAAAAAAAAAAAAAAA";

  // Binary parquet 200 and 206 Range stream without compression
  set req.url = "/fos/AAAAAAAAAAAAAAAAAAAAAA/processed/request/a.parquet";
  set beresp.status = 200;
  set beresp.http.Content-Type = "application/vnd.apache.parquet";
  set beresp.do_esi = false;
  set beresp.gzip = false;
  set beresp.brotli = false;
  set beresp.do_stream = false;
  testing.call_subroutine("vcl_fetch");
  assert.true(beresp.do_stream);
  assert.false(beresp.gzip);

  set beresp.status = 206;
  set beresp.do_stream = false;
  testing.call_subroutine("vcl_fetch");
  assert.true(beresp.do_stream);
  assert.false(beresp.gzip);

  // ESI disables streaming miss
  set beresp.status = 200;
  set beresp.do_esi = true;
  set beresp.do_stream = false;
  testing.call_subroutine("vcl_fetch");
  assert.false(beresp.do_stream);
  assert.false(beresp.gzip);

  // Internal FOS JSON (200 only; never 206 Range) compresses dynamically; cdn_request uses set_auto_decompress_gzip(true).
  set req.url = "/fos/AAAAAAAAAAAAAAAAAAAAAA/meta/cron-runs/tick-1.json";
  set beresp.status = 200;
  set beresp.http.Content-Type = "application/json";
  set beresp.do_esi = false;
  set beresp.gzip = false;
  set beresp.do_stream = false;
  testing.call_subroutine("vcl_fetch");
  assert.true(beresp.gzip);
  assert.false(beresp.do_stream);
  assert.equal(beresp.http.Vary, "Accept-Encoding");

  // 206 Range JSON never compresses and streams instead.
  set beresp.status = 206;
  set beresp.gzip = false;
  set beresp.do_stream = false;
  testing.call_subroutine("vcl_fetch");
  assert.false(beresp.gzip);
  assert.true(beresp.do_stream);

  // Already-encoded FOS JSON streams without re-compressing.
  set beresp.status = 200;
  set beresp.http.Content-Encoding = "gzip";
  set beresp.gzip = false;
  set beresp.do_stream = false;
  testing.call_subroutine("vcl_fetch");
  assert.false(beresp.gzip);
  assert.true(beresp.do_stream);
  unset beresp.http.Content-Encoding;

  // Root S3 listing XML compresses dynamically even though uncached (pass).
  set req.url = "/fos/AAAAAAAAAAAAAAAAAAAAAA/?list-type=2";
  set beresp.http.Content-Type = "application/xml";
  set beresp.gzip = false;
  set beresp.do_stream = false;
  testing.call_subroutine("vcl_fetch");
  assert.true(beresp.gzip);
  assert.false(beresp.do_stream);
  assert.false(beresp.cacheable);
  assert.state(pass);

  // 404/500 neither stream nor compress
  set req.url = "/fos/AAAAAAAAAAAAAAAAAAAAAA/meta/missing.json";
  set beresp.status = 404;
  set beresp.http.Content-Type = "application/json";
  set beresp.gzip = false;
  set beresp.do_stream = false;
  testing.call_subroutine("vcl_fetch");
  assert.false(beresp.gzip);
  assert.false(beresp.do_stream);
}
