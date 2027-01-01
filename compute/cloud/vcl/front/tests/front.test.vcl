// @scope: recv
sub http_requests_redirect_to_https {
  testing.inject_variable("req.is_ssl", false);
  set req.url = "/usage?service=fixture";
  set req.http.Host = "fla.example";
  testing.call_subroutine("vcl_recv");
  assert.error(801);
}


// @scope: error
sub https_redirect_preserves_host_path_and_query {
  set obj.status = 801;
  set req.url = "/usage?service=fixture";
  set req.http.Host = "fla.example";
  testing.call_subroutine("vcl_error");
  assert.equal(obj.status, 308);
  assert.equal(obj.http.Location, "https://fla.example/usage?service=fixture");
  assert.state(deliver);
}


// @scope: error
sub https_redirect_normalizes_leading_slashes_and_rejects_malformed_host {
  set obj.status = 801;
  set req.url = "///evil.example/path";
  set req.http.Host = "logs.example.com";
  testing.call_subroutine("vcl_error");
  assert.equal(obj.status, 308);
  assert.equal(obj.http.Location, "https://logs.example.com/evil.example/path");
  assert.state(deliver);

  unset obj.http.Location;
  set obj.status = 801;
  set req.url = "/dashboard?q=1";
  set req.http.Host = "legit.example@evil.example";
  testing.call_subroutine("vcl_error");
  assert.equal(obj.status, 400);
  assert.equal(obj.response, "Bad Request");
  assert.is_notset(obj.http.Location);
  assert.state(deliver);

  unset obj.http.Location;
  set obj.status = 801;
  set req.url = "/dashboard?q=1";
  unset req.http.Host;
  testing.call_subroutine("vcl_error");
  assert.equal(obj.status, 400);
  assert.equal(obj.response, "Bad Request");
  assert.is_notset(obj.http.Location);
  assert.state(deliver);

  set obj.status = 801;
  set req.url = "/dashboard?q=1";
  set req.http.Host = "logs.example.com";
  testing.call_subroutine("vcl_error");
  assert.equal(obj.status, 308);
  assert.equal(obj.http.Location, "https://logs.example.com/dashboard?q=1");
  assert.state(deliver);

  unset obj.http.Location;
  set obj.status = 801;
  set req.url = "/\evil.example/path";
  set req.http.Host = "logs.example.com";
  testing.call_subroutine("vcl_error");
  assert.equal(obj.status, 308);
  assert.equal(obj.http.Location, "https://logs.example.com/evil.example/path");
  assert.state(deliver);

  unset obj.http.Location;
  set obj.status = 801;
  set req.url = "///\evil.example/path";
  set req.http.Host = "logs.example.com";
  testing.call_subroutine("vcl_error");
  assert.equal(obj.status, 308);
  assert.equal(obj.http.Location, "https://logs.example.com/evil.example/path");
  assert.state(deliver);

  unset obj.http.Location;
  set obj.status = 801;
  set req.url = "@evil.example/path";
  set req.http.Host = "logs.example.com";
  testing.call_subroutine("vcl_error");
  assert.equal(obj.status, 400);
  assert.equal(obj.response, "Bad Request");
  assert.is_notset(obj.http.Location);
  assert.state(deliver);

  unset obj.http.Location;
  set obj.status = 801;
  set req.url = "*";
  set req.http.Host = "logs.example.com";
  testing.call_subroutine("vcl_error");
  assert.equal(obj.status, 400);
  assert.equal(obj.response, "Bad Request");
  assert.is_notset(obj.http.Location);
  assert.state(deliver);

  unset obj.http.Location;
  set obj.status = 801;
  set req.url = "/dashboard";
  set req.http.Host = "logs.example.com";
  set req.http.x-fla-fos-service = "spoofed";
  set req.http.x-fla-api-file = "1";
  testing.call_subroutine("vcl_error");
  assert.equal(obj.status, 308);
  assert.is_notset(req.http.x-fla-fos-service);
  assert.is_notset(req.http.x-fla-api-file);
  assert.state(deliver);
}


// @scope: recv
sub http_redirect_scrubs_spoofed_fos_headers_before_error_801 {
  testing.inject_variable("req.is_ssl", false);
  set req.url = "/usage?service=fixture";
  set req.http.Host = "fla.example";
  set req.http.x-fla-fos-service = "spoofed";
  set req.http.x-fla-api-file = "1";
  testing.call_subroutine("vcl_recv");
  assert.is_notset(req.http.x-fla-fos-service);
  assert.is_notset(req.http.x-fla-api-file);
  assert.error(801);
}


// @scope: recv
sub public_shell_queries_share_a_cache_key {
  testing.inject_variable("req.is_ssl", true);
  set req.url = "/usage?campaign=one";
  testing.call_subroutine("vcl_recv");
  assert.equal(req.url, "/usage");
  assert.state(lookup);
}


// @scope: recv
sub mock_fla_static_backend_ok {
  set req.http.x-fla-static-backend = "1";
}


// @scope: recv
sub public_rsc_and_static_asset_queries_share_a_cache_key {
  testing.mock("fla_static_backend", "mock_fla_static_backend_ok");
  testing.inject_variable("req.is_ssl", true);
  set req.url = "/usage/__next._tree.txt?__rsc=abc";
  testing.call_subroutine("vcl_recv");
  assert.equal(req.url, "/usage/__next._tree.txt");
  assert.state(lookup);

  set req.url = "/_next/static/chunks/app.js?v=attacker";
  testing.call_subroutine("vcl_recv");
  assert.equal(req.url, "/static/immutable/_next/static/chunks/app.js");
  assert.equal(req.http.x-fla-static-fos, "1");
  assert.state(lookup);

  testing.table_set(fla_static_hashes, "/duckdb/duckdb-eh.wasm", "0123456789abcdef");
  set req.url = "/duckdb/duckdb-eh.wasm?v=attacker";
  testing.call_subroutine("vcl_recv");
  assert.equal(req.url, "/static/hash/0123456789abcdef/duckdb/duckdb-eh.wasm");
  assert.state(lookup);
}


// @scope: recv
sub private_api_queries_keep_the_complete_cache_key {
  testing.inject_variable("req.is_ssl", true);
  set req.url = "/api/files?from=a&to=b&service=fixture";
  testing.call_subroutine("vcl_recv");
  assert.equal(req.url, "/api/files?from=a&to=b&service=fixture");
  assert.state(pass);
}


// @scope: recv
sub telemetry_beacons_without_origin_get_same_origin_header {
  testing.inject_variable("req.is_ssl", true);
  set req.method = "POST";
  set req.url = "/api/telemetry/query";
  set req.http.Host = "fla.example";
  unset req.http.Origin;
  testing.call_subroutine("vcl_recv");
  assert.equal(req.http.Origin, "https://fla.example");
  assert.state(pass);
}


// @scope: recv
sub overwrites_untrusted_front_key_and_client_ip {
  testing.inject_variable("req.is_ssl", true);
  set req.http.x-fla-front-key = "attacker";
  set req.http.x-fla-front-rl = "attacker";
  set req.http.Fastly-Client-IP = "192.0.2.99";
  testing.inject_variable("client.ip", "192.0.2.10");
  set req.url = "/api/admin/users";
  testing.call_subroutine("vcl_recv");
  assert.equal(req.http.x-fla-front-key, "test-front-key-not-a-live-secret");
  assert.equal(req.http.x-fla-front-rl, "1");
  assert.equal(req.http.Fastly-Client-IP, "192.0.2.10");
  assert.state(pass);
}


// @scope: recv
sub static_assets_drop_cookies {
  testing.mock("fla_static_backend", "mock_fla_static_backend_ok");
  testing.inject_variable("req.is_ssl", true);
  set req.url = "/_next/static/chunks/abc123.js";
  set req.http.Cookie = "fla_session=private";
  testing.call_subroutine("vcl_recv");
  assert.is_notset(req.http.Cookie);
  assert.state(lookup);
}


// @scope: recv
sub setup_is_never_cached {
  testing.inject_variable("req.is_ssl", true);
  set req.url = "/setup?next=/admin";
  testing.call_subroutine("vcl_recv");
  assert.state(pass);
}


// @scope: recv
sub clock_normalizes_query_string_for_sleep_ttl_caching {
  testing.inject_variable("req.is_ssl", true);
  set req.url = "/_tick?b=7";
  testing.call_subroutine("vcl_recv");
  assert.equal(req.url, "/_tick");
  assert.equal(req.http.x-fla-tick, "1");
  assert.state(lookup);
}


// @scope: recv
sub clock_continue_with_the_cdn_key_skips_the_cache {
  testing.inject_variable("req.is_ssl", true);
  set req.url = "/_tick";
  set req.http.x-fla-continue = "1";
  set req.http.x-fastly-key = "test-cdn-key-not-a-live-secret";
  testing.call_subroutine("vcl_recv");
  assert.equal(req.http.x-fla-tick, "1");
  assert.state(pass);
}


// @scope: recv
sub clock_continue_without_the_cdn_key_stays_cached {
  testing.inject_variable("req.is_ssl", true);
  set req.url = "/_tick";
  set req.http.x-fla-continue = "1";
  set req.http.x-fastly-key = "wrong";
  testing.call_subroutine("vcl_recv");
  assert.state(lookup);
}


// @scope: recv
sub clock_ignores_a_client_sent_pass_marker {
  testing.inject_variable("req.is_ssl", true);
  set req.url = "/_tick";
  set req.http.x-fla-tick-pass = "1";
  testing.call_subroutine("vcl_recv");
  assert.state(lookup);
}


// @scope: recv
sub flush_clock_normalizes_query_string_for_sleep_ttl_caching {
  testing.inject_variable("req.is_ssl", true);
  set req.url = "/_flush?b=7";
  testing.call_subroutine("vcl_recv");
  assert.equal(req.url, "/_flush");
  assert.equal(req.http.x-fla-tick, "1");
  assert.state(lookup);
}


// @scope: recv
sub flush_clock_rejects_other_methods {
  testing.inject_variable("req.is_ssl", true);
  set req.url = "/_flush";
  set req.method = "POST";
  testing.call_subroutine("vcl_recv");
  assert.error(405);
}


// @scope: fetch
sub flush_success_is_cached_for_the_one_second_bucket_with_zero_grace {
  set req.url = "/_flush?b=1";
  set req.http.x-fla-tick = "1";
  set beresp.status = 200;
  testing.call_subroutine("vcl_fetch");
  assert.true(beresp.cacheable);
  assert.equal(beresp.ttl, 1s);
  assert.equal(beresp.grace, 0s);
  assert.state(deliver);
}


// @scope: fetch
sub static_has_year_ttl_and_surrogate_key {
  set req.url = "/static/immutable/_next/static/chunks/abc123.js";
  set req.http.x-fla-static-fos = "1";
  set req.http.x-fla-static-class = "immutable";
  set req.http.x-fla-static-orig-path = "/_next/static/chunks/abc123.js";
  set beresp.status = 200;
  set beresp.http.Set-Cookie = "must-not-cache=1";
  testing.call_subroutine("vcl_fetch");
  assert.equal(beresp.ttl, 31536000s);
  assert.equal(beresp.http.Cache-Control, "public, max-age=31536000, immutable");
  assert.is_notset(beresp.http.Set-Cookie);
  assert.equal(beresp.http.Surrogate-Key, "fla-static fla-static-immutable fla-static-js");
}


// @scope: fetch
sub private_html_cannot_be_cached {
  set req.url = "/custom-role-view";
  set beresp.status = 200;
  set beresp.http.Content-Type = "text/html";
  set beresp.http.Cache-Control = "PrIvAtE, max-age=60";
  testing.call_subroutine("vcl_fetch");
  assert.false(beresp.cacheable);
  assert.state(pass);
}


// @scope: fetch
sub public_html_has_minute_ttl_and_surrogate_key {
  set req.url = "/sign-in";
  set beresp.status = 200;
  set beresp.http.Content-Type = "text/html; charset=utf-8";
  testing.call_subroutine("vcl_fetch");
  assert.equal(beresp.ttl, 3600s);
  assert.equal(beresp.http.Cache-Control, "public, max-age=60, stale-while-revalidate=300");
  assert.equal(beresp.http.Surrogate-Key, "fla-html");
}


// @scope: fetch
sub public_static_assets_are_cached_like_html {
  set req.url = "/usage.txt";
  set beresp.status = 200;
  set beresp.http.Content-Type = "text/x-component";
  set beresp.http.Cache-Control = "public, max-age=60";
  set beresp.http.Surrogate-Key = "fla-html";
  testing.call_subroutine("vcl_fetch");
  assert.true(beresp.cacheable);
  assert.equal(beresp.ttl, 3600s);
  assert.equal(beresp.http.Cache-Control, "public, max-age=60, stale-while-revalidate=300");
  assert.equal(beresp.http.Surrogate-Key, "fla-html");
  assert.state(deliver);
}


// @scope: fetch
sub public_static_not_found_page_is_cached {
  set req.url = "/no-such-page";
  set beresp.status = 404;
  set beresp.http.Content-Type = "text/html";
  set beresp.http.Cache-Control = "public, max-age=60";
  testing.call_subroutine("vcl_fetch");
  assert.true(beresp.cacheable);
  assert.equal(beresp.ttl, 3600s);
  assert.state(deliver);
}


// @scope: fetch
sub undeclared_non_html_responses_are_not_cached {
  set req.url = "/no-such-page";
  set beresp.status = 404;
  set beresp.http.Content-Type = "application/json";
  testing.call_subroutine("vcl_fetch");
  assert.false(beresp.cacheable);
  assert.state(pass);
}


// @scope: deliver
sub strips_internal_auth_failure_marker {
  set resp.http.x-fla-auth-fail = "1";
  testing.call_subroutine("vcl_deliver");
  assert.is_notset(resp.http.x-fla-auth-fail);
}


// @scope: error
sub boxed_auth_returns_retry_after {
  set obj.status = 618;
  testing.call_subroutine("vcl_error");
  assert.equal(obj.status, 429);
  assert.equal(obj.http.Retry-After, "900");
  assert.equal(obj.http.Cache-Control, "private, no-store");
}


// @scope: recv
sub data_api_has_no_blanket_rate_cap {
  testing.inject_variable("req.is_ssl", true);
  testing.inject_variable("client.ip", "192.0.2.55");
  declare local var.count INTEGER;
  set var.count = ratelimit.ratecounter_increment(auth_challenge_rc, "192.0.2.55", 1000);
  set req.url = "/api/log-extents";
  testing.call_subroutine("vcl_recv");
  assert.not_error();
  assert.state(pass);
}


// @scope: recv
sub thirty_challenges_are_allowed {
  testing.inject_variable("req.is_ssl", true);
  testing.inject_variable("client.ip", "192.0.2.55");
  declare local var.count INTEGER;
  set var.count = ratelimit.ratecounter_increment(auth_challenge_rc, "192.0.2.55", 29);
  set req.url = "/api/auth/login/options";
  testing.call_subroutine("vcl_recv");
  assert.not_error();
}


// @scope: recv
sub thirty_first_challenge_is_rejected {
  testing.inject_variable("req.is_ssl", true);
  testing.inject_variable("client.ip", "192.0.2.55");
  declare local var.count INTEGER;
  set var.count = ratelimit.ratecounter_increment(auth_challenge_rc, "192.0.2.55", 30);
  set req.url = "/api/auth/login/options";
  testing.call_subroutine("vcl_recv");
  assert.error(619);
}


// @scope: recv
sub trailing_slash_challenge_is_rate_limited {
  testing.inject_variable("req.is_ssl", true);
  testing.inject_variable("client.ip", "192.0.2.56");
  declare local var.count INTEGER;
  set var.count = ratelimit.ratecounter_increment(auth_challenge_rc, "192.0.2.56", 30);
  set req.url = "/api/auth/login/options/";
  testing.call_subroutine("vcl_recv");
  assert.error(619);

  set req.url = "/api/auth/register/options//";
  testing.call_subroutine("vcl_recv");
  assert.error(619);

  set req.url = "/auth/login/begin/";
  testing.call_subroutine("vcl_recv");
  assert.error(619);
}


// @scope: deliver
sub edge_hop_strips_marker_and_counts_failure() {
  set req.http.Fastly-Client-IP = "192.0.2.57";
  testing.inject_variable("fastly.ff.visits_this_service", "0");
  set resp.http.x-fla-auth-fail = "1";
  testing.call_subroutine("vcl_deliver");
  assert.is_notset(resp.http.x-fla-auth-fail);
  declare local var.count INTEGER;
  set var.count = ratelimit.ratecounter_increment(auth_fail_rc, "192.0.2.57", 0);
  assert.equal(var.count, 1);
}


// @scope: deliver
sub nine_failures_do_not_box_client {
  set req.http.Fastly-Client-IP = "192.0.2.55";
  declare local var.count INTEGER;
  set var.count = ratelimit.ratecounter_increment(auth_fail_rc, "192.0.2.55", 8);
  set resp.http.x-fla-auth-fail = "1";
  testing.call_subroutine("vcl_deliver");
  assert.false(ratelimit.penaltybox_has(auth_fail_pb, "192.0.2.55"));
}


// @scope: deliver
sub tenth_failure_boxes_client {
  set req.http.Fastly-Client-IP = "192.0.2.55";
  declare local var.count INTEGER;
  set var.count = ratelimit.ratecounter_increment(auth_fail_rc, "192.0.2.55", 9);
  set resp.http.x-fla-auth-fail = "1";
  testing.call_subroutine("vcl_deliver");
  assert.true(ratelimit.penaltybox_has(auth_fail_pb, "192.0.2.55"));
}


// @scope: deliver
sub successful_auth_does_not_increment_failure_counter {
  set req.http.Fastly-Client-IP = "192.0.2.55";
  declare local var.count INTEGER;
  set var.count = ratelimit.ratecounter_increment(auth_fail_rc, "192.0.2.55", 9);
  testing.call_subroutine("vcl_deliver");
  assert.false(ratelimit.penaltybox_has(auth_fail_pb, "192.0.2.55"));
}


// @scope: recv
sub absent_dictionary_key_fails_closed {
  testing.inject_variable("req.is_ssl", true);
  testing.table_set(fla_front_auth, "front_key", "");
  set req.http.x-fla-front-key = "attacker";
  testing.call_subroutine("vcl_recv");
  assert.error(620);
}


// @scope: recv
sub boxed_client_never_reaches_compute {
  testing.inject_variable("req.is_ssl", true);
  testing.inject_variable("client.ip", "192.0.2.55");
  ratelimit.penaltybox_add(auth_fail_pb, "192.0.2.55", 15m);
  set req.url = "/api/admin/users";
  testing.call_subroutine("vcl_recv");
  assert.error(618);
}


// @scope: fetch
sub cookie_setting_html_never_becomes_public {
  set req.url = "/sign-in";
  set beresp.status = 200;
  set beresp.http.Content-Type = "text/html";
  set beresp.http.Set-Cookie = "fla_session=private";
  testing.call_subroutine("vcl_fetch");
  assert.false(beresp.cacheable);
  assert.state(pass);
}


// @scope: fetch
sub tick_success_is_cached_for_the_one_second_bucket_with_zero_grace {
  set req.url = "/_tick?b=1";
  set req.http.x-fla-tick = "1";
  set beresp.status = 200;
  set beresp.http.Set-Cookie = "fla_session=unexpected";
  testing.call_subroutine("vcl_fetch");
  assert.true(beresp.cacheable);
  assert.equal(beresp.ttl, 1s);
  assert.equal(beresp.grace, 0s);
  assert.is_notset(beresp.http.Set-Cookie);
  assert.state(deliver);
}


// @scope: fetch
sub tick_honors_compute_sleep_ttl_and_strips_internal_and_security_headers {
  set req.url = "/_tick";
  set req.http.x-fla-tick = "1";
  set beresp.status = 200;
  set beresp.http.x-fla-tick-ttl = "47";
  set beresp.http.Vary = "Cookie";
  set beresp.http.content-security-policy = "default-src 'self'";
  set beresp.http.strict-transport-security = "max-age=31536000; includeSubDomains";
  set beresp.http.x-content-type-options = "nosniff";
  set beresp.http.referrer-policy = "same-origin";
  testing.call_subroutine("vcl_fetch");
  assert.true(beresp.cacheable);
  assert.equal(beresp.ttl, 47s);
  assert.equal(beresp.grace, 0s);
  assert.equal(beresp.http.Surrogate-Key, "fla-clock");
  // Falco 2.0.1 hardcodes fastly.ff.visits_this_service = 1 in vcl_fetch (shield hop),
  // where x-fla-tick-ttl is preserved for the edge POP; visits_this_service == 0 edge
  // stripping is verified in test_shield_safe_vcl_contracts_falco_cannot_inject.
  assert.equal(beresp.http.x-fla-tick-ttl, "47");
  assert.is_notset(beresp.http.Vary);
  assert.is_notset(beresp.http.content-security-policy);
  assert.is_notset(beresp.http.strict-transport-security);
  assert.is_notset(beresp.http.x-content-type-options);
  assert.is_notset(beresp.http.referrer-policy);
  assert.state(deliver);
}


// @scope: fetch
sub tick_subtracts_shield_age_from_edge_sleep_ttl {
  set req.url = "/_tick";
  set req.http.x-fla-tick = "1";
  set beresp.status = 200;
  set beresp.http.x-fla-tick-ttl = "47";
  set beresp.http.Age = "12";
  testing.call_subroutine("vcl_fetch");
  assert.true(beresp.cacheable);
  assert.equal(beresp.ttl, 35s);
  assert.equal(beresp.http.x-fla-tick-ttl, "47");
  assert.state(deliver);
}


// @scope: fetch
sub tick_clamps_nonpositive_sleep_ttl_to_one_second {
  set req.url = "/_tick";
  set req.http.x-fla-tick = "1";
  set beresp.status = 200;
  set beresp.http.x-fla-tick-ttl = "0";
  testing.call_subroutine("vcl_fetch");
  assert.true(beresp.cacheable);
  assert.equal(beresp.ttl, 1s);
  assert.equal(beresp.grace, 0s);
  assert.equal(beresp.http.x-fla-tick-ttl, "0");
  assert.state(deliver);
}


// @scope: fetch
sub tick_failures_are_collapsed_for_the_bucket {
  set req.url = "/_tick?b=1";
  set req.http.x-fla-tick = "1";
  set beresp.status = 500;
  testing.call_subroutine("vcl_fetch");
  assert.true(beresp.cacheable);
  assert.equal(beresp.ttl, 1s);
  assert.equal(beresp.grace, 0s);
}


// @scope: recv
sub static_export_txt_and_html_variants_pass_and_enforce_penalty_box {
  testing.inject_variable("req.is_ssl", true);
  set req.url = "/admin.txt";
  testing.call_subroutine("vcl_recv");
  assert.state(pass);
  testing.inject_variable("client.ip", "192.0.2.55");
  ratelimit.penaltybox_add(auth_fail_pb, "192.0.2.55", 15m);
  set req.url = "/setup.txt";
  testing.call_subroutine("vcl_recv");
  assert.error(618);
}


// @scope: fetch
sub static_export_protected_variants_are_never_cached {
  set req.url = "/setup.html";
  set beresp.status = 200;
  set beresp.http.Content-Type = "text/html";
  testing.call_subroutine("vcl_fetch");
  assert.false(beresp.cacheable);
  assert.state(pass);
}


// @scope: recv
sub duckdb_assets_drop_cookies_and_are_looked_up {
  testing.mock("fla_static_backend", "mock_fla_static_backend_ok");
  testing.inject_variable("req.is_ssl", true);
  set req.url = "/duckdb/1.33.1-dev57.0/duckdb-eh.wasm";
  set req.http.Cookie = "fla_session=private";
  testing.call_subroutine("vcl_recv");
  assert.is_notset(req.http.Cookie);
  assert.state(lookup);
}


// @scope: recv
sub accept_encoding_prefers_brotli_then_gzip_for_precompressed_assets {
  testing.mock("fla_static_backend", "mock_fla_static_backend_ok");
  testing.inject_variable("req.is_ssl", true);
  set req.url = "/_next/static/chunks/abc123.js";
  set req.http.Fastly-Orig-Accept-Encoding = "gzip, deflate, br, zstd";
  set req.http.Accept-Encoding = "gzip";
  testing.call_subroutine("vcl_recv");
  assert.equal(req.http.Accept-Encoding, "br, gzip");
  assert.equal(req.url, "/static/immutable/_next/static/chunks/abc123.js.br");
  assert.is_notset(req.http.x-fla-gzip);
  set req.http.Fastly-Orig-Accept-Encoding = "br";
  set req.url = "/_next/static/chunks/abc123.js";
  testing.call_subroutine("vcl_recv");
  assert.equal(req.http.Accept-Encoding, "br");
  assert.equal(req.url, "/static/immutable/_next/static/chunks/abc123.js.br");
  set req.http.Fastly-Orig-Accept-Encoding = "gzip, deflate";
  set req.url = "/_next/static/chunks/abc123.js";
  testing.call_subroutine("vcl_recv");
  assert.equal(req.http.Accept-Encoding, "gzip");
  assert.equal(req.url, "/static/immutable/_next/static/chunks/abc123.js.gz");
  set req.http.Fastly-Orig-Accept-Encoding = "deflate";
  set req.http.x-fla-gzip = "1";
  set req.url = "/_next/static/chunks/abc123.js";
  testing.call_subroutine("vcl_recv");
  assert.is_notset(req.http.Accept-Encoding);
  assert.is_notset(req.http.x-fla-gzip);
  assert.equal(req.url, "/static/immutable/_next/static/chunks/abc123.js");
}


// @scope: recv
sub fos_reads_keep_the_platform_accept_encoding {
  testing.inject_variable("req.is_ssl", true);
  set req.url = "/fos/AAAAAAAAAAAAAAAAAAAAAA/processed/request/a.parquet";
  set req.http.x-fastly-key = "test-cdn-key-not-a-live-secret";
  set req.http.Fastly-Orig-Accept-Encoding = "gzip, br";
  set req.http.Accept-Encoding = "gzip";
  testing.call_subroutine("vcl_recv");
  assert.equal(req.http.Accept-Encoding, "gzip");
}


// @scope: fetch
sub duckdb_versioned_core_is_immutable_for_a_year {
  set req.url = "/static/immutable/duckdb/1.33.1-dev57.0/duckdb-eh.wasm";
  set req.http.x-fla-static-fos = "1";
  set req.http.x-fla-static-class = "immutable";
  set req.http.x-fla-static-orig-path = "/duckdb/1.33.1-dev57.0/duckdb-eh.wasm";
  set beresp.status = 200;
  set beresp.http.Content-Type = "application/wasm";
  set beresp.http.Set-Cookie = "must-not-cache=1";
  testing.call_subroutine("vcl_fetch");
  assert.true(beresp.cacheable);
  assert.equal(beresp.ttl, 31536000s);
  assert.equal(beresp.http.Cache-Control, "public, max-age=31536000, immutable");
  assert.equal(beresp.http.Content-Type, "application/wasm");
  assert.is_notset(beresp.http.Set-Cookie);
  assert.equal(beresp.http.Surrogate-Key, "fla-static fla-static-immutable fla-static-wasm");
  assert.state(deliver);

  set req.url = "/static/immutable/duckdb/1.33.1-dev57.0/duckdb-browser-eh.worker.js";
  set req.http.x-fla-static-orig-path = "/duckdb/1.33.1-dev57.0/duckdb-browser-eh.worker.js";
  testing.call_subroutine("vcl_fetch");
  assert.equal(beresp.http.Cache-Control, "public, max-age=31536000, immutable");
}


// @scope: recv
sub duckdb_wasm_requests_prefer_brotli {
  testing.mock("fla_static_backend", "mock_fla_static_backend_ok");
  testing.inject_variable("req.is_ssl", true);
  set req.url = "/duckdb/1.33.1-dev57.0/duckdb-eh.wasm";
  set req.http.Fastly-Orig-Accept-Encoding = "gzip, deflate, br, zstd";
  set req.http.Accept-Encoding = "gzip";
  testing.call_subroutine("vcl_recv");
  assert.equal(req.http.Accept-Encoding, "br, gzip");
  assert.equal(req.url, "/static/immutable/duckdb/1.33.1-dev57.0/duckdb-eh.wasm.br");
}


// @scope: fetch
sub duckdb_versioned_extension_is_immutable_for_a_year {
  set req.url = "/static/immutable/duckdb/1.33.1-dev57.0/extensions/v1.5.4/wasm_eh/parquet.duckdb_extension.wasm";
  set req.http.x-fla-static-fos = "1";
  set req.http.x-fla-static-class = "immutable";
  set req.http.x-fla-static-orig-path = "/duckdb/1.33.1-dev57.0/extensions/v1.5.4/wasm_eh/parquet.duckdb_extension.wasm";
  set beresp.status = 200;
  set beresp.http.Set-Cookie = "must-not-cache=1";
  testing.call_subroutine("vcl_fetch");
  assert.true(beresp.cacheable);
  assert.equal(beresp.ttl, 31536000s);
  assert.equal(
    beresp.http.Cache-Control,
    "public, max-age=31536000, immutable"
  );
  assert.is_notset(beresp.http.Set-Cookie);
  assert.equal(beresp.http.Surrogate-Key, "fla-static fla-static-immutable fla-static-wasm");
  assert.state(deliver);
}


// @scope: fetch
sub geo_has_day_ttl_and_revalidates {
  set req.url = "/static/hash/0123456789abcdef/geo/world.topo.json";
  set req.http.x-fla-static-fos = "1";
  set req.http.x-fla-static-class = "mutable";
  set req.http.x-fla-static-orig-path = "/geo/world.topo.json";
  set beresp.status = 200;
  set beresp.http.Set-Cookie = "must-not-cache=1";
  testing.call_subroutine("vcl_fetch");
  assert.equal(beresp.ttl, 86400s);
  assert.equal(
    beresp.http.Cache-Control,
    "public, max-age=0, s-maxage=86400, must-revalidate"
  );
  assert.is_notset(beresp.http.Set-Cookie);
  assert.equal(beresp.http.Surrogate-Key, "fla-static fla-static-hash fla-static-geo");
}


// @scope: recv
sub geo_asn_names_strips_cookie_query_and_normalizes_encoding_for_lookup {
  testing.mock("fla_static_backend", "mock_fla_static_backend_ok");
  testing.inject_variable("req.is_ssl", true);
  testing.table_set(fla_static_hashes, "/geo/asn-names.tsv", "0123456789abcdef");
  set req.http.Cookie = "fla_session=user-session";
  set req.http.Fastly-Orig-Accept-Encoding = "gzip, deflate, br";
  set req.url = "/geo/asn-names.tsv?v=1";
  testing.call_subroutine("vcl_recv");
  assert.equal(req.url, "/static/hash/0123456789abcdef/geo/asn-names.tsv.br");
  assert.is_notset(req.http.Cookie);
  assert.equal(req.http.Accept-Encoding, "br, gzip");
  assert.state(lookup);
}


// @scope: fetch
sub geo_asn_names_from_compute_is_cached_in_vcl {
  set req.url = "/static/hash/0123456789abcdef/geo/asn-names.tsv.br";
  set req.http.x-fla-static-fos = "1";
  set req.http.x-fla-static-class = "mutable";
  set req.http.x-fla-static-orig-path = "/geo/asn-names.tsv";
  set req.http.x-fla-static-suffix = ".br";
  set beresp.status = 200;
  set beresp.http.Content-Type = "text/tab-separated-values; charset=utf-8";
  set beresp.http.Content-Encoding = "br";
  set beresp.http.Vary = "Accept-Encoding";
  set beresp.http.Set-Cookie = "must-not-cache=1";
  testing.call_subroutine("vcl_fetch");
  assert.true(beresp.cacheable);
  assert.equal(beresp.ttl, 86400s);
  assert.equal(
    beresp.http.Cache-Control,
    "public, max-age=0, s-maxage=86400, must-revalidate"
  );
  assert.equal(beresp.http.Vary, "Accept-Encoding");
  assert.is_notset(beresp.http.Set-Cookie);
  assert.equal(beresp.http.Surrogate-Key, "fla-static fla-static-hash fla-static-geo");
  assert.state(deliver);
}


// @scope: fetch
sub maplibre_worker_has_day_ttl_and_revalidates {
  set req.url = "/static/hash/0123456789abcdef/maplibre-gl-worker.mjs";
  set req.http.x-fla-static-fos = "1";
  set req.http.x-fla-static-class = "mutable";
  set req.http.x-fla-static-orig-path = "/maplibre-gl-worker.mjs";
  set beresp.status = 200;
  set beresp.http.Set-Cookie = "must-not-cache=1";
  testing.call_subroutine("vcl_fetch");
  assert.equal(beresp.ttl, 86400s);
  assert.equal(
    beresp.http.Cache-Control,
    "public, max-age=0, s-maxage=86400, must-revalidate"
  );
  assert.is_notset(beresp.http.Set-Cookie);
  assert.equal(beresp.http.Surrogate-Key, "fla-static fla-static-hash fla-static-js");
}


// @scope: fetch
sub large_json_api_responses_are_gzipped_but_still_passed {
  set req.url = "/api/dashboard/summary";
  set req.http.x-fla-gzip = "1";
  set beresp.status = 200;
  set beresp.http.Content-Type = "application/json";
  set beresp.http.x-compress-hint = "on";
  set beresp.http.Vary = "Cookie";
  testing.call_subroutine("vcl_fetch");
  assert.is_notset(beresp.http.x-compress-hint);
  assert.equal(beresp.http.Vary, "Cookie, Accept-Encoding");
  assert.true(beresp.gzip);
  assert.false(beresp.cacheable);
  assert.state(pass);
}


// @scope: fetch
sub unhinted_json_and_non_gzip_clients_are_not_compressed {
  set req.url = "/api/me";
  set req.http.x-fla-gzip = "1";
  set beresp.status = 200;
  set beresp.http.Content-Type = "application/json";
  testing.call_subroutine("vcl_fetch");
  assert.false(beresp.gzip);
  set beresp.http.x-compress-hint = "on";
  unset req.http.x-fla-gzip;
  testing.call_subroutine("vcl_fetch");
  assert.false(beresp.gzip);
}


// @scope: fetch
sub parquet_and_encoded_responses_are_never_compressed {
  set req.url = "/api/query/file";
  set req.http.x-fla-gzip = "1";
  set beresp.status = 200;
  set beresp.http.Content-Type = "application/vnd.apache.parquet";
  set beresp.http.x-compress-hint = "on";
  testing.call_subroutine("vcl_fetch");
  assert.false(beresp.gzip);
  set beresp.http.Content-Type = "application/json";
  set beresp.http.Content-Encoding = "gzip";
  set beresp.http.x-compress-hint = "on";
  testing.call_subroutine("vcl_fetch");
  assert.false(beresp.gzip);
}


// @scope: fetch
sub fos_parquet_is_never_compressed {
  set req.url = "/fos/AAAAAAAAAAAAAAAAAAAAAA/processed/request/a.parquet";
  set req.http.x-fla-fos-service = "AAAAAAAAAAAAAAAAAAAAAA";
  set req.http.x-fla-gzip = "1";
  set beresp.status = 200;
  set beresp.http.Content-Type = "application/octet-stream";
  set beresp.http.x-compress-hint = "on";
  testing.call_subroutine("vcl_fetch");
  assert.false(beresp.gzip);
}


// @scope: deliver
sub ipv6_same_64_subnet_shares_failure_counter_and_penalty_box {
  testing.inject_variable("fastly.ff.visits_this_service", "0");
  declare local var.i INTEGER;
  set req.http.Fastly-Client-IP = "2001:db8:abcd:1234::1";
  set resp.http.x-fla-auth-fail = "1";
  testing.call_subroutine("vcl_deliver");
  set var.i = ratelimit.ratecounter_increment(auth_fail_rc, "v6:536939960:2882343476", 8);
  assert.false(ratelimit.penaltybox_has(auth_fail_pb, "v6:536939960:2882343476"));

  set req.http.Fastly-Client-IP = "2001:0db8:abcd:1234:ffff:eeee:dddd:cccc";
  set resp.http.x-fla-auth-fail = "1";
  testing.call_subroutine("vcl_deliver");
  assert.true(ratelimit.penaltybox_has(auth_fail_pb, "v6:536939960:2882343476"));
  assert.false(ratelimit.penaltybox_has(auth_fail_pb, "v6:536939960:2882343477"));
}


// @scope: recv
sub penalty_box_blocks_fos_parquet_and_signin_before_rewrites_while_keeping_public_and_clock_safe {
  testing.inject_variable("req.is_ssl", true);
  ratelimit.penaltybox_add(auth_fail_pb, "v6:536939960:2882343476", 15m);
  testing.inject_variable("client.ip", "2001:0db8:abcd:1234:dead:beef:cafe:99");

  set req.url = "/sign-in";
  testing.call_subroutine("vcl_recv");
  assert.error(618);

  set req.url = "/sign-in.txt";
  testing.call_subroutine("vcl_recv");
  assert.error(618);

  set req.url = "/invite";
  testing.call_subroutine("vcl_recv");
  assert.error(618);

  set req.url = "/fos/AAAAAAAAAAAAAAAAAAAAAA/processed/request/a.parquet";
  set req.http.x-fastly-key = "test-cdn-key-not-a-live-secret";
  testing.call_subroutine("vcl_recv");
  assert.error(618);

  unset req.http.x-fastly-key;
  set req.http.Cookie = "fla_session=test-session";
  set req.url = "/fos/pq/fixture-scope/processed/request/a.parquet";
  testing.call_subroutine("vcl_recv");
  assert.error(618);

  set req.url = "/fixture-scope/processed/request/a.parquet";
  testing.call_subroutine("vcl_recv");
  assert.error(618);
  assert.equal(req.url, "/fixture-scope/processed/request/a.parquet");

  // Multi-slash paths (in falco `set req.url`, //// yields a multi-slash req.url/req.url.path)
  set req.url = "////fos/AAAAAAAAAAAAAAAAAAAAAA/processed/request/a.parquet";
  testing.call_subroutine("vcl_recv");
  assert.error(618);

  set req.url = "////api/file?key=processed%2Frequest%2Fa.parquet";
  testing.call_subroutine("vcl_recv");
  assert.error(618);

  set req.url = "////sign-in";
  testing.call_subroutine("vcl_recv");
  assert.error(618);

  set req.url = "////tenant/logs/processed/request/a.parquet";
  testing.call_subroutine("vcl_recv");
  assert.error(618);

  unset req.http.Cookie;
  set req.url = "/";
  testing.call_subroutine("vcl_recv");
  assert.not_error();

  set req.url = "/version";
  testing.call_subroutine("vcl_recv");
  assert.not_error();

  set req.url = "/_next/static/chunks/app.js";
  testing.mock("fla_static_backend", "mock_fla_static_backend_ok");
  testing.call_subroutine("vcl_recv");
  assert.not_error();

  set req.url = "/_tick";
  testing.call_subroutine("vcl_recv");
  assert.not_error();

  set req.url = "/_flush";
  testing.call_subroutine("vcl_recv");
  assert.not_error();

  testing.inject_variable("client.ip", "2001:db8:abcd:1235::1");
  set req.url = "/sign-in";
  testing.call_subroutine("vcl_recv");
  assert.not_error();
}


// @scope: recv
sub ipv6_same_64_subnet_shares_challenge_rate_limit {
  testing.inject_variable("req.is_ssl", true);
  declare local var.count INTEGER;
  set var.count = ratelimit.ratecounter_increment(auth_challenge_rc, "v6:536939960:2882343476", 30);
  testing.inject_variable("client.ip", "2001:0db8:abcd:1234:1111:2222:3333:4444");
  set req.url = "/api/auth/login/options";
  testing.call_subroutine("vcl_recv");
  assert.error(619);
}


// @scope: error
sub edge_auth_denials_emit_auth_fail_marker_and_clear_bad_cdn_cookies {
  set obj.status = 621;
  testing.call_subroutine("vcl_error");
  assert.equal(obj.status, 404);
  assert.equal(obj.http.x-fla-auth-fail, "1");

  unset obj.http.x-fla-auth-fail;
  set obj.status = 622;
  testing.call_subroutine("vcl_error");
  assert.equal(obj.status, 403);
  assert.equal(obj.http.x-fla-auth-fail, "1");

  unset obj.http.x-fla-auth-fail;
  set obj.status = 624;
  testing.call_subroutine("vcl_error");
  assert.equal(obj.status, 403);
  assert.equal(obj.http.x-fla-auth-fail, "1");

  unset obj.http.x-fla-auth-fail;
  set obj.status = 629;
  testing.call_subroutine("vcl_error");
  assert.equal(obj.status, 403);
  assert.equal(obj.http.x-fla-auth-fail, "1");
  assert.true(obj.http.Set-Cookie ~ "Max-Age=0");

  unset obj.http.x-fla-auth-fail;
  unset obj.http.Set-Cookie;
  set obj.status = 626;
  testing.call_subroutine("vcl_error");
  assert.equal(obj.status, 400);
  assert.is_notset(obj.http.x-fla-auth-fail);
}


// @scope: recv
sub strips_unauthenticated_clock_continue_on_tick_and_flush {
  // Unauthenticated HTTPS /_tick with spoofed x-fla-continue: 20
  testing.inject_variable("req.is_ssl", true);
  testing.inject_variable("fastly.ff.visits_this_service", 0);
  set req.url = "/_tick";
  set req.http.x-fla-continue = "20";
  testing.call_subroutine("vcl_recv");
  assert.is_notset(req.http.x-fla-continue);
  assert.is_notset(req.http.x-fla-tick-pass);
  assert.state(lookup);

  // Unauthenticated HTTPS /_flush with spoofed x-fla-continue: 20
  set req.url = "/_flush";
  set req.http.x-fla-continue = "20";
  testing.call_subroutine("vcl_recv");
  assert.is_notset(req.http.x-fla-continue);
  assert.is_notset(req.http.x-fla-tick-pass);
  assert.state(lookup);

  // Wrong x-fastly-key on /_tick and /_flush over HTTPS
  set req.url = "/_tick";
  set req.http.x-fla-continue = "20";
  set req.http.x-fastly-key = "wrong-cdn-key";
  testing.call_subroutine("vcl_recv");
  assert.is_notset(req.http.x-fla-continue);
  assert.is_notset(req.http.x-fla-tick-pass);
  assert.state(lookup);

  set req.url = "/_flush";
  set req.http.x-fla-continue = "20";
  set req.http.x-fastly-key = "wrong-cdn-key";
  testing.call_subroutine("vcl_recv");
  assert.is_notset(req.http.x-fla-continue);
  assert.is_notset(req.http.x-fla-tick-pass);
  assert.state(lookup);

  // Plain HTTP (!req.is_ssl) must NEVER honor x-fla-continue even with valid cdn_key
  testing.inject_variable("req.is_ssl", false);
  set req.url = "/_tick";
  set req.http.x-fla-continue = "20";
  set req.http.x-fastly-key = "test-cdn-key-not-a-live-secret";
  testing.call_subroutine("vcl_recv");
  assert.is_notset(req.http.x-fla-continue);
  assert.is_notset(req.http.x-fla-tick-pass);
  assert.state(lookup);

  set req.url = "/_flush";
  set req.http.x-fla-continue = "20";
  set req.http.x-fastly-key = "test-cdn-key-not-a-live-secret";
  testing.call_subroutine("vcl_recv");
  assert.is_notset(req.http.x-fla-continue);
  assert.is_notset(req.http.x-fla-tick-pass);
  assert.state(lookup);

  // Non-clock GET / must strip x-fla-continue even over HTTPS with valid cdn_key
  testing.inject_variable("req.is_ssl", true);
  set req.url = "/";
  set req.http.x-fla-continue = "20";
  set req.http.x-fastly-key = "test-cdn-key-not-a-live-secret";
  testing.call_subroutine("vcl_recv");
  assert.is_notset(req.http.x-fla-continue);
  assert.is_notset(req.http.x-fla-tick-pass);
  assert.state(lookup);
}


// @scope: recv
sub shield_hop_strips_unauth_continue_and_preserves_auth_continue {
  // Shield hop (visits_this_service == 1) without valid x-fastly-key must strip x-fla-continue & x-fla-tick-pass
  testing.inject_variable("req.is_ssl", true);
  testing.inject_variable("fastly.ff.visits_this_service", 1);
  set req.url = "/_tick";
  set req.http.x-fla-continue = "20";
  set req.http.x-fla-tick-pass = "1";
  unset req.http.x-fastly-key;
  testing.call_subroutine("vcl_recv");
  assert.is_notset(req.http.x-fla-continue);
  assert.is_notset(req.http.x-fla-tick-pass);
  assert.state(lookup);

  // Shield hop over plain HTTP must strip x-fla-continue even with valid x-fastly-key
  testing.inject_variable("req.is_ssl", false);
  set req.url = "/_flush";
  set req.http.x-fla-continue = "20";
  set req.http.x-fla-tick-pass = "1";
  set req.http.x-fastly-key = "test-cdn-key-not-a-live-secret";
  testing.call_subroutine("vcl_recv");
  assert.is_notset(req.http.x-fla-continue);
  assert.is_notset(req.http.x-fla-tick-pass);
  assert.state(lookup);

  // Authenticated HTTPS control at edge (visits_this_service == 0) preserves x-fla-continue & sets x-fla-tick-pass
  testing.inject_variable("req.is_ssl", true);
  testing.inject_variable("fastly.ff.visits_this_service", 0);
  set req.url = "/_tick";
  set req.http.x-fla-continue = "2";
  set req.http.x-fastly-key = "test-cdn-key-not-a-live-secret";
  testing.call_subroutine("vcl_recv");
  assert.equal(req.http.x-fla-continue, "2");
  assert.equal(req.http.x-fla-tick-pass, "1");
  assert.state(pass);

  // Authenticated HTTPS control at shield (visits_this_service == 1) on /_flush preserves x-fla-continue & x-fla-tick-pass
  testing.inject_variable("fastly.ff.visits_this_service", 1);
  set req.url = "/_flush";
  set req.http.x-fla-continue = "2";
  set req.http.x-fastly-key = "test-cdn-key-not-a-live-secret";
  testing.call_subroutine("vcl_recv");
  assert.equal(req.http.x-fla-continue, "2");
  assert.equal(req.http.x-fla-tick-pass, "1");
  assert.state(pass);
}


// @scope: deliver
sub edge_deliver_strips_internal_headers_and_surrogate_key {
  testing.inject_variable("fastly.ff.visits_this_service", 0);
  set resp.status = 200;
  set resp.http.Surrogate-Key = "fla-html svc-123";
  set resp.http.x-fla-auth-fail = "1";
  set resp.http.x-fla-fos-bucket = "fla-0123456789abcdef01234567";
  set resp.http.x-fla-fos-region = "us-east-1";
  set resp.http.x-fla-fos-service = "svc123";
  set resp.http.x-fla-tick-ttl = "10";
  set resp.http.x-fla-worker-key = "internal-key";
  set resp.http.x-fla-clock-secret = "internal-clock";
  set resp.http.x-fla-shell = "admin";
  set resp.http.x-fla-log-dropped = "3";
  set resp.http.x-compress-hint = "on";
  testing.call_subroutine("vcl_deliver");
  assert.is_notset(resp.http.Surrogate-Key);
  assert.is_notset(resp.http.x-fla-auth-fail);
  assert.is_notset(resp.http.x-fla-fos-bucket);
  assert.is_notset(resp.http.x-fla-fos-region);
  assert.is_notset(resp.http.x-fla-fos-service);
  assert.is_notset(resp.http.x-fla-tick-ttl);
  assert.is_notset(resp.http.x-fla-worker-key);
  assert.is_notset(resp.http.x-fla-clock-secret);
  assert.is_notset(resp.http.x-fla-shell);
  assert.is_notset(resp.http.x-fla-log-dropped);
  assert.is_notset(resp.http.x-compress-hint);
}


// @scope: deliver
sub idempotent_read_api_deliver_restarts_once_on_5xx_only {
  set req.method = "GET";
  unset req.http.x-fla-fos-service;
  set req.url = "/api/files?from=a&to=b&view=summary&fork=1";
  set resp.status = 503;
  testing.call_subroutine("vcl_deliver");
  assert.state(restart);

  set req.method = "HEAD";
  set req.url = "/api/sync-status";
  set resp.status = 502;
  testing.call_subroutine("vcl_deliver");
  assert.state(restart);

  set req.method = "GET";
  set req.url = "/api/files?from=a&to=b&view=summary&fork=1";
  set resp.status = 200;
  testing.call_subroutine("vcl_deliver");
  assert.state(deliver);

  set req.method = "POST";
  set req.url = "/api/files";
  set resp.status = 503;
  testing.call_subroutine("vcl_deliver");
  assert.state(deliver);

  set req.method = "GET";
  set req.url = "/api/admin/jobs/1/step";
  set resp.status = 503;
  testing.call_subroutine("vcl_deliver");
  assert.state(deliver);
}


// @scope: error
sub idempotent_read_api_error_restarts_once_on_5xx_excluding_620 {
  set req.method = "GET";
  unset req.http.x-fla-fos-service;
  set req.url = "/api/files?from=a&to=b&view=summary&fork=1";
  set obj.status = 503;
  testing.call_subroutine("vcl_error");
  assert.state(restart);

  set req.method = "POST";
  set obj.status = 503;
  testing.call_subroutine("vcl_error");
  assert.not_restart();

  set req.method = "GET";
  set req.url = "/api/admin/jobs/1/step";
  set obj.status = 503;
  testing.call_subroutine("vcl_error");
  assert.not_restart();

  set req.url = "/api/files";
  set obj.status = 620;
  testing.call_subroutine("vcl_error");
  assert.equal(obj.status, 503);
  assert.not_restart();
}


// @scope: error
sub clock_probe_error_restarts_once_on_503 {
  set req.method = "GET";
  unset req.http.x-fla-fos-service;
  set req.url = "/_tick";
  set req.http.x-fla-tick = "1";
  set obj.status = 503;
  testing.call_subroutine("vcl_error");
  assert.state(restart);

  set obj.status = 620;
  testing.call_subroutine("vcl_error");
  assert.equal(obj.status, 503);
  assert.not_restart();

  set req.method = "POST";
  set obj.status = 503;
  testing.call_subroutine("vcl_error");
  assert.not_restart();
}


// @scope: fetch
sub static_asset_non_200_responses_are_not_cached {
  set req.method = "GET";
  set req.http.x-fla-static-fos = "1";
  set req.http.x-fla-static-class = "immutable";
  set req.url = "/static/immutable/_next/static/chunks/main.js";
  set req.http.x-fla-static-orig-path = "/_next/static/chunks/main.js";
  set beresp.status = 404;
  set beresp.http.Cache-Control = "public, max-age=60";
  testing.call_subroutine("vcl_fetch");
  assert.false(beresp.cacheable);
  assert.equal(req.http.x-fla-static-status, "404");
  assert.error(630);

  set req.url = "/static/immutable/duckdb/1.33.1/duckdb-eh.wasm";
  set req.http.x-fla-static-orig-path = "/duckdb/1.33.1/duckdb-eh.wasm";
  set beresp.status = 403;
  set beresp.http.Cache-Control = "public, max-age=60";
  testing.call_subroutine("vcl_fetch");
  assert.false(beresp.cacheable);
  assert.equal(req.http.x-fla-static-status, "403");
  assert.error(630);
}


// @scope: fetch
sub static_and_html_stream_or_compress_safely {
  // Uncompressed HTML compresses when client supports gzip (and does not set do_stream)
  set req.url = "/sign-in";
  set req.http.x-fla-gzip = "1";
  set beresp.status = 200;
  set beresp.http.Content-Type = "text/html; charset=utf-8";
  set beresp.do_esi = false;
  set beresp.gzip = false;
  set beresp.brotli = false;
  set beresp.do_stream = false;
  testing.call_subroutine("vcl_fetch");
  assert.true(beresp.gzip);
  assert.false(beresp.do_stream);
  assert.equal(beresp.http.Vary, "Accept-Encoding");

  // Pre-compressed HTML streams instead of re-compressing
  set beresp.http.Content-Encoding = "br";
  set beresp.gzip = false;
  set beresp.do_stream = false;
  testing.call_subroutine("vcl_fetch");
  assert.false(beresp.gzip);
  assert.true(beresp.do_stream);
  unset beresp.http.Content-Encoding;

  // Binary WASM streams without compression
  set req.url = "/duckdb/1.33.1/duckdb-eh.wasm";
  set beresp.http.Content-Type = "application/wasm";
  set beresp.gzip = false;
  set beresp.do_stream = false;
  testing.call_subroutine("vcl_fetch");
  assert.false(beresp.gzip);
  assert.true(beresp.do_stream);

  // ESI disables streaming miss
  set beresp.do_esi = true;
  set beresp.do_stream = false;
  testing.call_subroutine("vcl_fetch");
  assert.false(beresp.do_stream);
  set beresp.do_esi = false;

  // Public cached 404 static export neither streams nor compresses
  set req.url = "/no-such-page";
  set beresp.status = 404;
  set beresp.http.Content-Type = "text/html";
  set beresp.http.Cache-Control = "public, max-age=60";
  set beresp.gzip = false;
  set beresp.do_stream = false;
  testing.call_subroutine("vcl_fetch");
  assert.false(beresp.gzip);
  assert.false(beresp.do_stream);
  assert.true(beresp.cacheable);
}


// @scope: recv
sub api_cache_strips_spoofed_headers_and_passes_unauth_or_bootstrap {
  testing.inject_variable("req.is_ssl", true);
  testing.fixed_time("2026-10-29 12:34:56");
  set req.http.x-fla-api-sid = "BBBBBBBBBBBBBBBBBBBBBB";
  set req.http.x-fla-api-role = "admin";
  set req.http.x-fla-api-cache = "status";
  set req.url = "/api/log-extents";
  testing.call_subroutine("vcl_recv");
  assert.is_notset(req.http.x-fla-api-sid);
  assert.is_notset(req.http.x-fla-api-role);
  assert.is_notset(req.http.x-fla-api-cache);
  assert.state(pass);

  set req.url = "/api/header-badge";
  set req.http.Cookie = "fla_session=s1; fla_cdn=forged";
  testing.call_subroutine("vcl_recv");
  assert.is_notset(req.http.x-fla-api-sid);
  assert.state(pass);

  set req.url = "/api/realtime/seed";
  set req.http.Cookie = "fla_session=s1; fla_cdn=forged";
  testing.call_subroutine("vcl_recv");
  assert.is_notset(req.http.x-fla-api-sid);
  assert.state(pass);

  declare local var.payload STRING;
  declare local var.sig STRING;
  set var.payload = "AAAAAAAAAAAAAAAAAAAAAA~analyst~1893456000~" + substr(digest.hash_sha256("s1"), 0, 16) + "~logs/";
  set var.sig = substr(digest.hmac_sha256("test-cdn-key-not-a-live-secret", "fla-cdn-v1~" + var.payload), 2, 64);
  set req.http.Cookie = "fla_session=s1; fla_cdn=" + var.payload + "~" + var.sig;
  set req.url = "/api/bootstrap";
  testing.call_subroutine("vcl_recv");
  assert.is_notset(req.http.x-fla-api-sid);
  assert.is_notset(req.http.x-fla-api-cache);
  assert.state(pass);

  set req.url = "/api/log-extents?fresh=true";
  testing.call_subroutine("vcl_recv");
  assert.is_notset(req.http.x-fla-api-cache);
  assert.state(pass);

  set req.url = "/api/log-extents";
  testing.call_subroutine("vcl_recv");
  assert.equal(req.http.x-fla-api-sid, "AAAAAAAAAAAAAAAAAAAAAA");
  assert.equal(req.http.x-fla-api-role, "analyst");
  assert.equal(req.http.x-fla-api-cache, "status");
  assert.state(lookup);

  set req.url = "/api/log-fields/catalog?v=abc123";
  testing.call_subroutine("vcl_recv");
  assert.equal(req.http.x-fla-api-cache, "catalog");
  assert.state(lookup);

  set req.url = "/api/realtime/seed";
  testing.call_subroutine("vcl_recv");
  assert.equal(req.http.x-fla-api-cache, "realtime");
  assert.state(lookup);

  set req.url = "/api/log-extents";
  set req.method = "POST";
  testing.call_subroutine("vcl_recv");
  assert.is_notset(req.http.x-fla-api-cache);
  assert.state(pass);
}


// @scope: hash
sub mock_api_cache_build_hash {
  set req.http.x-test-build-hash = "called";
}


// @scope: hash
sub api_cache_status_hashes_url_host_sid_and_build {
  testing.mock("fla_build_hash", "mock_api_cache_build_hash");
  set req.url = "/api/log-extents";
  set req.http.host = "fla.example";
  set req.http.Cookie = "fla_session=user-a";
  set req.http.x-fla-api-cache = "status";
  set req.http.x-fla-api-sid = "AAAAAAAAAAAAAAAAAAAAAA";
  testing.call_subroutine("vcl_hash");
  assert.equal(req.http.x-test-build-hash, "called");
  assert.equal(
    req.hash,
    digest.hash_sha256(
      digest.hash_sha256(
        digest.hash_sha256(digest.hash_sha256(req.url) req.http.host) "api-sid:"
      ) "AAAAAAAAAAAAAAAAAAAAAA"
    )
  );
}


// @scope: hash
sub api_cache_catalog_hashes_path_host_optional_v_and_build {
  testing.mock("fla_build_hash", "mock_api_cache_build_hash");
  set req.url = "/api/log-fields/catalog?service_id=ignored";
  set req.http.host = "fla.example";
  set req.http.Cookie = "fla_session=user-a";
  set req.http.x-fla-api-cache = "catalog";
  set req.http.x-fla-api-sid = "AAAAAAAAAAAAAAAAAAAAAA";
  testing.call_subroutine("vcl_hash");
  assert.equal(req.http.x-test-build-hash, "called");
  assert.equal(
    req.hash,
    digest.hash_sha256(digest.hash_sha256("/api/log-fields/catalog") req.http.host)
  );
}


// @scope: hash
sub api_cache_catalog_versioned_hashes_v_param {
  testing.mock("fla_build_hash", "mock_api_cache_build_hash");
  set req.url = "/api/log-fields/catalog?v=sha1";
  set req.http.host = "fla.example";
  set req.http.x-fla-api-cache = "catalog";
  set req.http.x-fla-api-sid = "AAAAAAAAAAAAAAAAAAAAAA";
  testing.call_subroutine("vcl_hash");
  assert.equal(req.http.x-test-build-hash, "called");
  assert.equal(
    req.hash,
    digest.hash_sha256(
      digest.hash_sha256(
        digest.hash_sha256(digest.hash_sha256("/api/log-fields/catalog") req.http.host) "v:"
      ) "sha1"
    )
  );
}


// @scope: hash
sub api_cache_realtime_hashes_url_host_and_sid_without_build {
  testing.mock("fla_build_hash", "mock_api_cache_build_hash");
  set req.url = "/api/realtime/seed";
  set req.http.host = "fla.example";
  set req.http.x-fla-api-cache = "realtime";
  set req.http.x-fla-api-sid = "AAAAAAAAAAAAAAAAAAAAAA";
  testing.call_subroutine("vcl_hash");
  assert.is_notset(req.http.x-test-build-hash);
  assert.equal(
    req.hash,
    digest.hash_sha256(
      digest.hash_sha256(
        digest.hash_sha256(digest.hash_sha256(req.url) req.http.host) "api-sid:"
      ) "AAAAAAAAAAAAAAAAAAAAAA"
    )
  );
}


// @scope: fetch
sub api_cache_honors_surrogate_control_and_strips_vary_cookie {
  set req.url = "/api/log-extents";
  set req.http.x-fla-api-sid = "AAAAAAAAAAAAAAAAAAAAAA";
  set req.http.x-fla-api-role = "analyst";
  set req.http.x-fla-api-cache = "status";
  set beresp.status = 200;
  set beresp.http.Content-Type = "application/json";
  set beresp.http.Cache-Control = "private, max-age=15";
  set beresp.http.Surrogate-Control = "max-age=30, stale-while-revalidate=15";
  set beresp.http.Surrogate-Key = "fla-status-AAAAAAAAAAAAAAAAAAAAAA";
  set beresp.http.Vary = "Cookie";
  testing.call_subroutine("vcl_fetch");
  assert.true(beresp.cacheable);
  assert.equal(beresp.ttl, 30s);
  assert.equal(beresp.stale_while_revalidate, 15s);
  assert.equal(beresp.http.Cache-Control, "private, max-age=15");
  assert.is_notset(beresp.http.Vary);
  assert.state(deliver);

  set beresp.http.Set-Cookie = "fla_cdn=rotate";
  testing.call_subroutine("vcl_fetch");
  assert.false(beresp.cacheable);
  assert.state(pass);
  unset beresp.http.Set-Cookie;

  set beresp.http.Cache-Control = "private, no-store";
  testing.call_subroutine("vcl_fetch");
  assert.false(beresp.cacheable);
  assert.state(pass);
}


// @scope: recv
sub fos_partial_objects_bypass_cache_and_segmented_caching {
  testing.inject_variable("req.is_ssl", true);
  testing.inject_variable("fastly.ff.visits_this_service", 0);
  set req.http.x-fastly-key = "test-cdn-key-not-a-live-secret";
  set req.url = "/fos/AAAAAAAAAAAAAAAAAAAAAA/processed/summary/request/year=2026/month=12/day=23/hour=00/partial%3Dsub-L4-s0-c204-n320729-h6bc6707d75e2f627-p1.parquet";
  set req.method = "GET";
  testing.call_subroutine("vcl_recv");
  assert.not_error();
  assert.state(pass);
  assert.false(req.enable_segmented_caching);
}

// @scope: fetch
sub fos_partial_objects_are_not_stored_on_fetch {
  set req.http.x-fla-fos-service = "AAAAAAAAAAAAAAAAAAAAAA";
  set req.http.x-fla-fos-bucket = "fos-bucket";
  set req.url = "/fos/AAAAAAAAAAAAAAAAAAAAAA/processed/summary/request/year=2026/month=12/day=23/hour=00/partial%3Dsub-L4-s0-c204-n320729-h6bc6707d75e2f627.parquet";
  set beresp.status = 200;
  set beresp.http.Content-Type = "application/octet-stream";
  unset beresp.http.Set-Cookie;
  unset beresp.http.Cache-Control;
  testing.call_subroutine("vcl_fetch");
  assert.false(beresp.cacheable);
  assert.state(pass);
}

// @scope: deliver
sub api_cache_deliver_strips_surrogate_and_internal_headers_keeping_private {
  testing.inject_variable("fastly.ff.visits_this_service", 0);
  set req.url = "/api/log-extents";
  set req.http.x-fla-api-cache = "status";
  set resp.status = 200;
  set resp.http.Cache-Control = "private, max-age=15";
  set resp.http.Surrogate-Key = "fla-status-AAAAAAAAAAAAAAAAAAAAAA";
  set resp.http.Surrogate-Control = "max-age=30, stale-while-revalidate=15";
  set resp.http.x-fla-api-sid = "AAAAAAAAAAAAAAAAAAAAAA";
  set resp.http.x-fla-api-role = "analyst";
  set resp.http.x-fla-api-cache = "status";
  testing.call_subroutine("vcl_deliver");
  assert.equal(resp.http.Cache-Control, "private, max-age=15");
  assert.is_notset(resp.http.Surrogate-Key);
  assert.is_notset(resp.http.Surrogate-Control);
  assert.is_notset(resp.http.x-fla-api-sid);
  assert.is_notset(resp.http.x-fla-api-role);
  assert.is_notset(resp.http.x-fla-api-cache);
  assert.is_notset(resp.http.Vary);
}


// @scope: recv
sub edge_keeps_swr_for_non_fos_requests {
  testing.inject_variable("req.is_ssl", true);
  testing.inject_variable("fastly.ff.visits_this_service", 0);
  unset req.http.x-fla-fos-service;
  set req.url = "/dashboard";
  set req.max_stale_while_revalidate = 120s;
  testing.call_subroutine("vcl_recv");
  assert.equal(req.max_stale_while_revalidate, 120s);
}


// @scope: recv
sub api_cache_expanded_routes_gate_admin_and_skip_cursors_and_fresh {
  testing.inject_variable("req.is_ssl", true);
  testing.fixed_time("2026-10-29 12:34:56");
  declare local var.shash STRING;
  declare local var.analyst_payload STRING;
  declare local var.analyst_sig STRING;
  declare local var.admin_payload STRING;
  declare local var.admin_sig STRING;
  declare local var.nopii_payload STRING;
  declare local var.nopii_sig STRING;
  set var.shash = substr(digest.hash_sha256("s1"), 0, 16);
  set var.analyst_payload = "AAAAAAAAAAAAAAAAAAAAAA~analyst~1893456000~" + var.shash + "~logs/";
  set var.analyst_sig = substr(digest.hmac_sha256("test-cdn-key-not-a-live-secret", "fla-cdn-v1~" + var.analyst_payload), 2, 64);
  set var.admin_payload = "AAAAAAAAAAAAAAAAAAAAAA~admin~1893456000~" + var.shash + "~logs/";
  set var.admin_sig = substr(digest.hmac_sha256("test-cdn-key-not-a-live-secret", "fla-cdn-v1~" + var.admin_payload), 2, 64);
  set var.nopii_payload = "AAAAAAAAAAAAAAAAAAAAAA~analyst-no-pii~1893456000~" + var.shash + "~logs/";
  set var.nopii_sig = substr(digest.hmac_sha256("test-cdn-key-not-a-live-secret", "fla-cdn-v1~" + var.nopii_payload), 2, 64);

  # Analyst gets lookup on shared/role-scoped non-admin routes.
  set req.http.Cookie = "fla_session=s1; fla_cdn=" + var.analyst_payload + "~" + var.analyst_sig;
  set req.url = "/api/bot-sources/classifier";
  testing.call_subroutine("vcl_recv");
  assert.equal(req.http.x-fla-api-cache, "classifier");
  assert.equal(req.http.x-fla-api-role, "analyst");
  assert.state(lookup);

  set req.url = "/api/bot-sources/classifier?fresh=1";
  testing.call_subroutine("vcl_recv");
  assert.is_notset(req.http.x-fla-api-cache);
  assert.state(pass);

  set req.url = "/api/services";
  testing.call_subroutine("vcl_recv");
  assert.equal(req.http.x-fla-api-cache, "config");
  assert.equal(req.http.x-fla-api-role, "analyst");
  assert.state(lookup);

  set req.url = "/api/services?fresh=true";
  testing.call_subroutine("vcl_recv");
  assert.is_notset(req.http.x-fla-api-cache);
  assert.state(pass);

  set req.url = "/api/views/AAAAAAAAAAAAAAAAAAAAAA";
  testing.call_subroutine("vcl_recv");
  assert.equal(req.http.x-fla-api-cache, "views");
  assert.equal(req.http.x-fla-api-role, "analyst");
  assert.state(lookup);

  set req.url = "/api/security/ngwaf-bots?from=1700000000&to=1700003600";
  testing.call_subroutine("vcl_recv");
  assert.equal(req.http.x-fla-api-cache, "ngwaf-bots");
  assert.state(lookup);

  # Analyst MUST pass on every admin-only route.
  set req.url = "/api/sync-status";
  testing.call_subroutine("vcl_recv");
  assert.is_notset(req.http.x-fla-api-cache);
  assert.state(pass);

  set req.url = "/api/cron-runs";
  testing.call_subroutine("vcl_recv");
  assert.is_notset(req.http.x-fla-api-cache);
  assert.state(pass);

  set req.url = "/api/admin/usage/compute-billing?from=1&to=2";
  testing.call_subroutine("vcl_recv");
  assert.is_notset(req.http.x-fla-api-cache);
  assert.state(pass);

  set req.url = "/api/admin/usage/logged-traffic";
  testing.call_subroutine("vcl_recv");
  assert.is_notset(req.http.x-fla-api-cache);
  assert.state(pass);

  set req.url = "/api/admin/usage/service-stats?from=1&to=2";
  testing.call_subroutine("vcl_recv");
  assert.is_notset(req.http.x-fla-api-cache);
  assert.state(pass);

  set req.url = "/api/files?dataset=ops:api_telemetry&from=2026-10-29T00:00:00Z&to=2026-10-29T01:00:00Z";
  testing.call_subroutine("vcl_recv");
  assert.is_notset(req.http.x-fla-api-cache);
  assert.state(pass);

  # AnalystNoPii stays pass even on /api/services and /api/views/{sid}.
  set req.http.Cookie = "fla_session=s1; fla_cdn=" + var.nopii_payload + "~" + var.nopii_sig;
  set req.url = "/api/services";
  testing.call_subroutine("vcl_recv");
  assert.is_notset(req.http.x-fla-api-cache);
  assert.state(pass);

  set req.url = "/api/views/AAAAAAAAAAAAAAAAAAAAAA";
  testing.call_subroutine("vcl_recv");
  assert.is_notset(req.http.x-fla-api-cache);
  assert.state(pass);

  # Admin gets lookup on admin-only routes and ops:* without cursor/since_generation/fork.
  set req.http.Cookie = "fla_session=s1; fla_cdn=" + var.admin_payload + "~" + var.admin_sig;
  set req.url = "/api/sync-status";
  testing.call_subroutine("vcl_recv");
  assert.equal(req.http.x-fla-api-cache, "admin-status");
  assert.equal(req.http.x-fla-api-role, "admin");
  assert.state(lookup);

  set req.url = "/api/sync-status?fresh=1";
  testing.call_subroutine("vcl_recv");
  assert.is_notset(req.http.x-fla-api-cache);
  assert.state(pass);

  set req.url = "/api/cron-runs";
  testing.call_subroutine("vcl_recv");
  assert.equal(req.http.x-fla-api-cache, "admin-status");
  assert.state(lookup);

  set req.url = "/api/admin/usage/compute-billing?from=1&to=2";
  testing.call_subroutine("vcl_recv");
  assert.equal(req.http.x-fla-api-cache, "admin-billing");
  assert.state(lookup);

  set req.url = "/api/admin/usage/logged-traffic";
  testing.call_subroutine("vcl_recv");
  assert.equal(req.http.x-fla-api-cache, "admin-traffic");
  assert.state(lookup);

  set req.url = "/api/admin/usage/service-stats?from=1&to=2";
  testing.call_subroutine("vcl_recv");
  assert.equal(req.http.x-fla-api-cache, "admin-stats");
  assert.state(lookup);

  set req.url = "/api/files?dataset=ops:api_telemetry&from=2026-10-29T00:00:00Z&to=2026-10-29T01:00:00Z";
  testing.call_subroutine("vcl_recv");
  assert.equal(req.http.x-fla-api-cache, "ops-files");
  assert.state(lookup);

  set req.url = "/api/files?dataset=ops%3Aapi_telemetry&from=2026-10-29T00:00:00Z&to=2026-10-29T01:00:00Z";
  testing.call_subroutine("vcl_recv");
  assert.equal(req.http.x-fla-api-cache, "ops-files");
  assert.state(lookup);

  # ops:* with cursor, since_generation, or fork and non-ops datasets MUST pass.
  set req.url = "/api/files?dataset=ops:api_telemetry&cursor=abc";
  testing.call_subroutine("vcl_recv");
  assert.is_notset(req.http.x-fla-api-cache);
  assert.state(pass);

  set req.url = "/api/files?dataset=ops:api_telemetry&since_generation=1";
  testing.call_subroutine("vcl_recv");
  assert.is_notset(req.http.x-fla-api-cache);
  assert.state(pass);

  set req.url = "/api/files?dataset=ops:api_telemetry&fork=1";
  testing.call_subroutine("vcl_recv");
  assert.is_notset(req.http.x-fla-api-cache);
  assert.state(pass);

  set req.url = "/api/files?dataset=request&from=2026-10-29T00:00:00Z&to=2026-10-29T01:00:00Z";
  testing.call_subroutine("vcl_recv");
  assert.is_notset(req.http.x-fla-api-cache);
  assert.state(pass);

  # Always-pass admin endpoints and mutations stay pass for admin.
  set req.url = "/api/admin/users";
  testing.call_subroutine("vcl_recv");
  assert.is_notset(req.http.x-fla-api-cache);
  assert.state(pass);

  set req.url = "/api/admin/invites";
  testing.call_subroutine("vcl_recv");
  assert.is_notset(req.http.x-fla-api-cache);
  assert.state(pass);

  set req.url = "/api/admin/audit-logs";
  testing.call_subroutine("vcl_recv");
  assert.is_notset(req.http.x-fla-api-cache);
  assert.state(pass);

  set req.url = "/api/admin/system-checks";
  testing.call_subroutine("vcl_recv");
  assert.is_notset(req.http.x-fla-api-cache);
  assert.state(pass);

  set req.url = "/api/admin/versions";
  testing.call_subroutine("vcl_recv");
  assert.is_notset(req.http.x-fla-api-cache);
  assert.state(pass);

  set req.url = "/api/admin/jobs/abc";
  testing.call_subroutine("vcl_recv");
  assert.is_notset(req.http.x-fla-api-cache);
  assert.state(pass);

  set req.url = "/api/ingest/events";
  testing.call_subroutine("vcl_recv");
  assert.is_notset(req.http.x-fla-api-cache);
  assert.state(pass);

  set req.url = "/api/health";
  testing.call_subroutine("vcl_recv");
  assert.is_notset(req.http.x-fla-api-cache);
  assert.state(pass);
}


// @scope: hash
sub api_cache_services_admin_hash_includes_role {
  testing.mock("fla_build_hash", "mock_api_cache_build_hash");
  set req.http.host = "fla.example";
  set req.http.x-fla-api-sid = "AAAAAAAAAAAAAAAAAAAAAA";
  set req.url = "/api/services";
  set req.http.x-fla-api-cache = "config";
  set req.http.x-fla-api-role = "admin";
  testing.call_subroutine("vcl_hash");
  assert.equal(req.http.x-test-build-hash, "called");
  assert.equal(
    req.hash,
    digest.hash_sha256(
      digest.hash_sha256(
        digest.hash_sha256(
          digest.hash_sha256(
            digest.hash_sha256(digest.hash_sha256(req.url) req.http.host) "api-sid:"
          ) "AAAAAAAAAAAAAAAAAAAAAA"
        ) "api-role:"
      ) "admin"
    )
  );
}


// @scope: hash
sub api_cache_services_analyst_hash_differs_from_admin {
  testing.mock("fla_build_hash", "mock_api_cache_build_hash");
  set req.http.host = "fla.example";
  set req.http.x-fla-api-sid = "AAAAAAAAAAAAAAAAAAAAAA";
  set req.url = "/api/services";
  set req.http.x-fla-api-cache = "config";
  set req.http.x-fla-api-role = "analyst";
  testing.call_subroutine("vcl_hash");
  assert.equal(req.http.x-test-build-hash, "called");
  assert.equal(
    req.hash,
    digest.hash_sha256(
      digest.hash_sha256(
        digest.hash_sha256(
          digest.hash_sha256(
            digest.hash_sha256(digest.hash_sha256(req.url) req.http.host) "api-sid:"
          ) "AAAAAAAAAAAAAAAAAAAAAA"
        ) "api-role:"
      ) "analyst"
    )
  );
}


// @scope: hash
sub api_cache_views_hash_includes_role {
  testing.mock("fla_build_hash", "mock_api_cache_build_hash");
  set req.http.host = "fla.example";
  set req.http.x-fla-api-sid = "AAAAAAAAAAAAAAAAAAAAAA";
  set req.url = "/api/views/AAAAAAAAAAAAAAAAAAAAAA";
  set req.http.x-fla-api-cache = "views";
  set req.http.x-fla-api-role = "admin";
  testing.call_subroutine("vcl_hash");
  assert.equal(req.http.x-test-build-hash, "called");
  assert.equal(
    req.hash,
    digest.hash_sha256(
      digest.hash_sha256(
        digest.hash_sha256(
          digest.hash_sha256(
            digest.hash_sha256(digest.hash_sha256(req.url) req.http.host) "api-sid:"
          ) "AAAAAAAAAAAAAAAAAAAAAA"
        ) "api-role:"
      ) "admin"
    )
  );
}


// @scope: hash
sub api_cache_classifier_hashes_path_host_and_build_only {
  testing.mock("fla_build_hash", "mock_api_cache_build_hash");
  set req.http.host = "fla.example";
  set req.http.Cookie = "fla_session=user-a";
  set req.http.x-fla-api-sid = "AAAAAAAAAAAAAAAAAAAAAA";
  set req.url = "/api/bot-sources/classifier?ignored=1";
  set req.http.x-fla-api-cache = "classifier";
  set req.http.x-fla-api-role = "analyst";
  testing.call_subroutine("vcl_hash");
  assert.equal(req.http.x-test-build-hash, "called");
  assert.equal(
    req.hash,
    digest.hash_sha256(digest.hash_sha256("/api/bot-sources/classifier") req.http.host)
  );
}


// @scope: fetch
sub api_cache_fetch_enforces_no_store_admin_role_and_ops_cursor {
  set req.http.x-fla-api-sid = "AAAAAAAAAAAAAAAAAAAAAA";
  set beresp.status = 200;
  set beresp.http.Content-Type = "application/json";

  # available: false / private, no-store is never cached even with HTTP 200.
  set req.url = "/api/admin/usage/compute-billing?from=1&to=2";
  set req.http.x-fla-api-cache = "admin-billing";
  set req.http.x-fla-api-role = "admin";
  set beresp.http.Cache-Control = "private, no-store";
  unset beresp.http.Surrogate-Control;
  testing.call_subroutine("vcl_fetch");
  assert.false(beresp.cacheable);
  assert.state(pass);

  # Valid admin billing caches for 120s.
  set beresp.http.Cache-Control = "private, max-age=120";
  set beresp.http.Surrogate-Control = "max-age=120";
  set beresp.http.Surrogate-Key = "fla-compute-billing";
  testing.call_subroutine("vcl_fetch");
  assert.true(beresp.cacheable);
  assert.equal(beresp.ttl, 120s);
  assert.equal(beresp.stale_while_revalidate, 0s);
  assert.state(deliver);

  # Spoofed/mismatched analyst role on admin route must pass in vcl_fetch.
  set req.http.x-fla-api-role = "analyst";
  testing.call_subroutine("vcl_fetch");
  assert.false(beresp.cacheable);
  assert.state(pass);

  # ops:* with cursor must pass in vcl_fetch even with Surrogate-Control.
  set req.http.x-fla-api-role = "admin";
  set req.http.x-fla-api-cache = "ops-files";
  set req.url = "/api/files?dataset=ops:api_telemetry&cursor=xyz";
  set beresp.http.Cache-Control = "private, max-age=60";
  set beresp.http.Surrogate-Control = "max-age=60";
  testing.call_subroutine("vcl_fetch");
  assert.false(beresp.cacheable);
  assert.state(pass);

  # ops:* without cursor caches when Compute emits Surrogate-Control.
  set req.url = "/api/files?dataset=ops:api_telemetry&from=2026-10-29T00:00:00Z&to=2026-10-29T01:00:00Z";
  testing.call_subroutine("vcl_fetch");
  assert.true(beresp.cacheable);
  assert.equal(beresp.ttl, 60s);
  assert.state(deliver);

  # First NGWAF bot request with Set-Cookie is skipped; subsequent request is cached.
  set req.http.x-fla-api-role = "analyst";
  set req.http.x-fla-api-cache = "ngwaf-bots";
  set req.url = "/api/security/ngwaf-bots?from=1700000000&to=1700003600";
  set beresp.http.Cache-Control = "private, max-age=300";
  set beresp.http.Surrogate-Control = "max-age=3600";
  set beresp.http.Set-Cookie = "fla_cdn=new";
  testing.call_subroutine("vcl_fetch");
  assert.false(beresp.cacheable);
  assert.state(pass);

  unset beresp.http.Set-Cookie;
  testing.call_subroutine("vcl_fetch");
  assert.true(beresp.cacheable);
  assert.equal(beresp.ttl, 3600s);
  assert.state(deliver);
}


// @scope: hash
sub api_cache_bootstrap_shared_hashes_path_host_sid_role_and_build {
  testing.mock("fla_build_hash", "mock_api_cache_build_hash");
  set req.http.host = "fla.example";
  set req.http.Cookie = "fla_session=user-a";
  set req.http.x-fla-api-sid = "AAAAAAAAAAAAAAAAAAAAAA";
  set req.url = "/api/bootstrap/shared?ignored=1";
  set req.http.x-fla-api-cache = "bootstrap-shared";
  set req.http.x-fla-api-role = "admin";
  testing.call_subroutine("vcl_hash");
  assert.equal(req.http.x-test-build-hash, "called");
  assert.equal(
    req.hash,
    digest.hash_sha256(
      digest.hash_sha256(
        digest.hash_sha256(
          digest.hash_sha256(
            digest.hash_sha256(digest.hash_sha256("/api/bootstrap/shared") req.http.host) "api-sid:"
          ) "AAAAAAAAAAAAAAAAAAAAAA"
        ) "api-role:"
      ) "admin"
    )
  );
}


// @scope: hash
sub api_cache_bootstrap_shared_analyst_hash_differs_from_admin {
  testing.mock("fla_build_hash", "mock_api_cache_build_hash");
  set req.http.host = "fla.example";
  set req.http.x-fla-api-sid = "AAAAAAAAAAAAAAAAAAAAAA";
  set req.url = "/api/bootstrap/shared";
  set req.http.x-fla-api-cache = "bootstrap-shared";
  set req.http.x-fla-api-role = "analyst";
  testing.call_subroutine("vcl_hash");
  assert.equal(req.http.x-test-build-hash, "called");
  assert.equal(
    req.hash,
    digest.hash_sha256(
      digest.hash_sha256(
        digest.hash_sha256(
          digest.hash_sha256(
            digest.hash_sha256(digest.hash_sha256("/api/bootstrap/shared") req.http.host) "api-sid:"
          ) "AAAAAAAAAAAAAAAAAAAAAA"
        ) "api-role:"
      ) "analyst"
    )
  );
}


// @scope: hash
sub api_cache_realtime_tick_hashes_url_host_and_sid_without_build {
  testing.mock("fla_build_hash", "mock_api_cache_build_hash");
  set req.url = "/api/realtime/tick?cursor=1700000100";
  set req.http.host = "fla.example";
  set req.http.x-fla-api-cache = "realtime-tick";
  set req.http.x-fla-api-sid = "AAAAAAAAAAAAAAAAAAAAAA";
  testing.call_subroutine("vcl_hash");
  assert.is_notset(req.http.x-test-build-hash);
  assert.equal(
    req.hash,
    digest.hash_sha256(
      digest.hash_sha256(
        digest.hash_sha256(digest.hash_sha256(req.url) req.http.host) "api-sid:"
      ) "AAAAAAAAAAAAAAAAAAAAAA"
    )
  );
}


// @scope: recv
sub api_cache_bootstrap_shared_and_realtime_tick_guards {
  testing.inject_variable("req.is_ssl", true);
  testing.fixed_time("2026-10-29 12:34:56");
  declare local var.shash STRING;
  declare local var.analyst_payload STRING;
  declare local var.analyst_sig STRING;
  declare local var.nopii_payload STRING;
  declare local var.nopii_sig STRING;
  set var.shash = substr(digest.hash_sha256("s1"), 0, 16);
  set var.analyst_payload = "AAAAAAAAAAAAAAAAAAAAAA~analyst~1893456000~" + var.shash + "~logs/";
  set var.analyst_sig = substr(digest.hmac_sha256("test-cdn-key-not-a-live-secret", "fla-cdn-v1~" + var.analyst_payload), 2, 64);
  set var.nopii_payload = "AAAAAAAAAAAAAAAAAAAAAA~analyst-no-pii~1893456000~" + var.shash + "~logs/";
  set var.nopii_sig = substr(digest.hmac_sha256("test-cdn-key-not-a-live-secret", "fla-cdn-v1~" + var.nopii_payload), 2, 64);

  # Spoofed internal headers are stripped and /api/bootstrap remains strictly pass.
  set req.http.Cookie = "fla_session=s1";
  set req.http.x-fla-api-sid = "BBBBBBBBBBBBBBBBBBBBBB";
  set req.http.x-fla-api-role = "admin";
  set req.http.x-fla-api-cache = "bootstrap-shared";
  set req.url = "/api/bootstrap/shared";
  testing.call_subroutine("vcl_recv");
  assert.is_notset(req.http.x-fla-api-sid);
  assert.is_notset(req.http.x-fla-api-role);
  assert.is_notset(req.http.x-fla-api-cache);
  assert.state(pass);

  # Analyst gets lookup on /api/bootstrap/shared and valid numeric realtime tick.
  set req.http.Cookie = "fla_session=s1; fla_cdn=" + var.analyst_payload + "~" + var.analyst_sig;
  set req.url = "/api/bootstrap/shared";
  testing.call_subroutine("vcl_recv");
  assert.equal(req.http.x-fla-api-cache, "bootstrap-shared");
  assert.equal(req.http.x-fla-api-role, "analyst");
  assert.equal(req.http.x-fla-api-sid, "AAAAAAAAAAAAAAAAAAAAAA");
  assert.state(lookup);

  set req.url = "/api/bootstrap/shared?fresh=1";
  testing.call_subroutine("vcl_recv");
  assert.is_notset(req.http.x-fla-api-cache);
  assert.state(pass);

  set req.url = "/api/bootstrap";
  testing.call_subroutine("vcl_recv");
  assert.is_notset(req.http.x-fla-api-cache);
  assert.state(pass);

  set req.url = "/api/realtime/tick?cursor=1700000100";
  testing.call_subroutine("vcl_recv");
  assert.equal(req.http.x-fla-api-cache, "realtime-tick");
  assert.equal(req.http.x-fla-api-sid, "AAAAAAAAAAAAAAAAAAAAAA");
  assert.state(lookup);

  set req.url = "/api/realtime/tick";
  testing.call_subroutine("vcl_recv");
  assert.is_notset(req.http.x-fla-api-cache);
  assert.state(pass);

  set req.url = "/api/realtime/tick?cursor=1700abc";
  testing.call_subroutine("vcl_recv");
  assert.is_notset(req.http.x-fla-api-cache);
  assert.state(pass);

  set req.url = "/api/realtime/tick?cursor=1&cursor=bad";
  testing.call_subroutine("vcl_recv");
  assert.is_notset(req.http.x-fla-api-cache);
  assert.state(pass);

  set req.url = "/api/realtime/tick?cursor=1700000100&fresh=true";
  testing.call_subroutine("vcl_recv");
  assert.is_notset(req.http.x-fla-api-cache);
  assert.state(pass);

  # AnalystNoPii stays pass on both routes.
  set req.http.Cookie = "fla_session=s1; fla_cdn=" + var.nopii_payload + "~" + var.nopii_sig;
  set req.url = "/api/bootstrap/shared";
  testing.call_subroutine("vcl_recv");
  assert.is_notset(req.http.x-fla-api-cache);
  assert.state(pass);

  set req.url = "/api/realtime/tick?cursor=1700000100";
  testing.call_subroutine("vcl_recv");
  assert.is_notset(req.http.x-fla-api-cache);
  assert.state(pass);
}


// @scope: fetch
sub api_cache_bootstrap_shared_and_realtime_tick_fetch {
  set req.http.x-fla-api-sid = "AAAAAAAAAAAAAAAAAAAAAA";
  set req.http.x-fla-api-role = "analyst";
  set beresp.status = 200;
  set beresp.http.Content-Type = "application/json";

  set req.url = "/api/bootstrap/shared";
  set req.http.x-fla-api-cache = "bootstrap-shared";
  set beresp.http.Cache-Control = "private, max-age=30";
  set beresp.http.Surrogate-Control = "max-age=300, stale-while-revalidate=60";
  set beresp.http.Surrogate-Key = "fla-bootstrap-AAAAAAAAAAAAAAAAAAAAAA";
  testing.call_subroutine("vcl_fetch");
  assert.true(beresp.cacheable);
  assert.equal(beresp.ttl, 300s);
  assert.equal(beresp.stale_while_revalidate, 60s);
  assert.state(deliver);

  set req.url = "/api/realtime/tick?cursor=1700000100";
  set req.http.x-fla-api-cache = "realtime-tick";
  set beresp.http.Cache-Control = "private, max-age=1";
  set beresp.http.Surrogate-Control = "max-age=1";
  set beresp.http.Surrogate-Key = "fla-rt-AAAAAAAAAAAAAAAAAAAAAA";
  testing.call_subroutine("vcl_fetch");
  assert.true(beresp.cacheable);
  assert.equal(beresp.ttl, 1s);
  assert.state(deliver);

  set req.url = "/api/realtime/tick?cursor=bad";
  testing.call_subroutine("vcl_fetch");
  assert.false(beresp.cacheable);
  assert.state(pass);
}


// @scope: recv
sub freetls_redirect_fires_on_global_ssl_sni {
  testing.inject_variable("req.is_ssl", true);
  testing.inject_variable("tls.client.servername", "fla-abc.global.ssl.fastly.net");
  set req.method = "GET";
  set req.url = "/dashboard?x=1";
  set req.http.Host = "fla-abc.global.ssl.fastly.net";
  testing.call_subroutine("vcl_recv");
  assert.error(809);
  assert.equal(req.http.X-Freetls-Location, "https://fla-abc.freetls.fastly.net/dashboard?x=1");

  set req.method = "POST";
  set req.url = "/api/auth/login/options";
  testing.call_subroutine("vcl_recv");
  assert.error(809);
  assert.equal(req.http.X-Freetls-Location, "https://fla-abc.freetls.fastly.net/api/auth/login/options");

  set req.method = "GET";
  set req.url = "///evil.example/path";
  testing.call_subroutine("vcl_recv");
  assert.error(809);
  assert.equal(req.http.X-Freetls-Location, "https://fla-abc.freetls.fastly.net/evil.example/path");

  set req.method = "GET";
  set req.url = "/\evil.example/path";
  testing.call_subroutine("vcl_recv");
  assert.error(809);
  assert.equal(req.http.X-Freetls-Location, "https://fla-abc.freetls.fastly.net/evil.example/path");
}


// @scope: error
sub freetls_redirect_uses_301_for_get_head_and_308_for_post {
  set obj.status = 809;
  set req.method = "GET";
  set req.http.X-Freetls-Location = "https://fla-abc.freetls.fastly.net/dashboard?x=1";
  testing.call_subroutine("vcl_error");
  assert.equal(obj.status, 301);
  assert.equal(obj.response, "Moved Permanently");
  assert.equal(obj.http.Location, "https://fla-abc.freetls.fastly.net/dashboard?x=1");
  assert.is_notset(req.http.X-Freetls-Location);
  assert.state(deliver);

  unset obj.http.Location;
  set obj.status = 809;
  set req.method = "HEAD";
  set req.http.X-Freetls-Location = "https://fla-abc.freetls.fastly.net/dashboard?x=1";
  testing.call_subroutine("vcl_error");
  assert.equal(obj.status, 301);
  assert.equal(obj.response, "Moved Permanently");
  assert.equal(obj.http.Location, "https://fla-abc.freetls.fastly.net/dashboard?x=1");
  assert.is_notset(req.http.X-Freetls-Location);
  assert.state(deliver);

  unset obj.http.Location;
  set obj.status = 809;
  set req.method = "POST";
  set req.http.X-Freetls-Location = "https://fla-abc.freetls.fastly.net/api/auth/login/options";
  testing.call_subroutine("vcl_error");
  assert.equal(obj.status, 308);
  assert.equal(obj.response, "Permanent Redirect");
  assert.equal(obj.http.Location, "https://fla-abc.freetls.fastly.net/api/auth/login/options");
  assert.is_notset(req.http.X-Freetls-Location);
  assert.state(deliver);
}


// @scope: recv
sub freetls_redirect_skips_freetls_sni_even_when_host_is_global_ssl {
  testing.inject_variable("req.is_ssl", true);
  testing.inject_variable("tls.client.servername", "fla-abc.freetls.fastly.net");
  set req.method = "GET";
  set req.url = "/dashboard?x=1";
  set req.http.Host = "fla-abc.global.ssl.fastly.net";
  set req.http.X-Freetls-Location = "https://evil.example/spoofed";
  testing.call_subroutine("vcl_recv");
  assert.not_error();
  assert.is_notset(req.http.X-Freetls-Location);
  assert.state(lookup);
}


// @scope: recv
sub freetls_redirect_exempts_internal_clock_paths {
  testing.inject_variable("req.is_ssl", true);
  testing.inject_variable("tls.client.servername", "fla-abc.global.ssl.fastly.net");
  set req.method = "GET";

  set req.url = "/_tick";
  testing.call_subroutine("vcl_recv");
  assert.not_error();
  assert.is_notset(req.http.X-Freetls-Location);
  assert.state(lookup);

  set req.url = "/_flush";
  testing.call_subroutine("vcl_recv");
  assert.not_error();
  assert.is_notset(req.http.X-Freetls-Location);
  assert.state(lookup);

  set req.url = "/_clock";
  testing.call_subroutine("vcl_recv");
  assert.not_error();
  assert.is_notset(req.http.X-Freetls-Location);
}
