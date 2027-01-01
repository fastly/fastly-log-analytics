#RATELIMIT_BEGIN
ratecounter auth_fail_rc {}

penaltybox auth_fail_pb {}

ratecounter auth_challenge_rc {}

#RATELIMIT_END

#EARLYHINTS_BEGIN
# Release deploys replace this block with per-route Link hints from the frozen static export.
sub fla_early_hints {
}

sub fla_hint_links {
}
#EARLYHINTS_END

#BUILDKEY_BEGIN
# Release deploys add the build SHA to the cache key so a new build never serves old HTML.
sub fla_build_hash {
}
#BUILDKEY_END

#STATIC_FOS_BEGIN
# Release deploys populate content-addressed rewrites, non-default encoding exceptions, and static FOS backend.
sub fla_static_fos_rewrite {
  set req.http.x-fla-static-hash = table.lookup(fla_static_hashes, req.http.x-fla-static-orig-path, "");
}

sub fla_static_backend {
}

table fla_static_variants {
}

table fla_static_hashes {
}
#STATIC_FOS_END

sub vcl_recv {
  if (!req.is_ssl && req.url.path !~ "^/_tick$|^/_flush$") {
    unset req.http.x-fla-fos-service;
    unset req.http.x-fla-static-fos;
    unset req.http.x-fla-static-bucket;
    unset req.http.x-fla-static-region;
    unset req.http.x-fla-static-hash;
    unset req.http.x-fla-static-class;
    unset req.http.x-fla-static-orig-path;
    unset req.http.x-fla-static-suffix;
    unset req.http.x-fla-static-rewritten;
    unset req.http.x-fla-static-backend;
    unset req.http.x-fla-static-status;
    unset req.http.x-fla-api-file;
    unset req.http.x-fla-api-sid;
    unset req.http.x-fla-api-role;
    unset req.http.x-fla-api-cache;
    error 801 "Force TLS";
  }
  if (req.restarts == 0 && fastly.ff.visits_this_service == 0) {
    h3.alt_svc();
    set req.http.Fastly-Client-IP = client.ip;
    if (req.url ~ "^//") {
      set req.url = regsub(req.url, "^/+", "/");
    }
    unset req.http.x-fla-front-key;
    unset req.http.x-fla-front-rl;
    unset req.http.x-fla-clock-secret;
    unset req.http.x-fla-worker-key;
    unset req.http.x-fla-tick;
    unset req.http.x-fla-tick-pass;
    unset req.http.x-fla-auth-fail;
    unset req.http.x-fla-api-file;
    unset req.http.x-fla-api-sid;
    unset req.http.x-fla-api-role;
    unset req.http.x-fla-api-cache;
    unset req.http.x-fla-fos-service;
    unset req.http.x-fla-fos-bucket;
    unset req.http.x-fla-fos-region;
    unset req.http.x-fla-static-fos;
    unset req.http.x-fla-static-bucket;
    unset req.http.x-fla-static-region;
    unset req.http.x-fla-static-hash;
    unset req.http.x-fla-static-class;
    unset req.http.x-fla-static-orig-path;
    unset req.http.x-fla-static-suffix;
    unset req.http.x-fla-static-rewritten;
    unset req.http.x-fla-static-backend;
    unset req.http.x-fla-static-status;
    unset req.http.x-fla-shell;
    unset req.http.X-Freetls-Location;
    if (
      req.url ~ "^/" &&
      req.url.path !~ "^/_(tick|flush|clock)$" &&
      tls.client.servername ~ "(?i)^([^.]+)\.global\.ssl\.fastly\.net$"
    ) {
      set req.http.X-Freetls-Location = "https://" re.group.1 ".freetls.fastly.net/" regsub(req.url, "^[/\\\\]+", "");
      error 809 "Redirect to freetls";
    }
    if (!req.is_ssl || (req.url.path != "/_tick" && req.url.path != "/_flush")) {
      unset req.http.x-fla-continue;
    }
    if (req.method == "POST" && req.url.path == "/api/telemetry/query" && !req.http.Origin && req.http.Host) {
      set req.http.Origin = "https://" + req.http.Host;
    }
    set req.http.x-fla-front-key = table.lookup(fla_front_auth, "front_key", "");
    if (req.http.x-fla-front-key == "") {
      error 620 "Front not configured";
    }
    set req.http.x-fla-front-rl = "1";
    #RATELIMIT_BEGIN
    declare local var.rl_ip IP;
    declare local var.rl_key STRING;
    set var.rl_ip = std.str2ip(req.http.Fastly-Client-IP, "0.0.0.0");
    if (addr.is_ipv6(var.rl_ip)) {
      set var.rl_key = "v6:" + addr.extract_bits(var.rl_ip, 96, 32) + ":" + addr.extract_bits(var.rl_ip, 64, 32);
    } else {
      set var.rl_key = req.http.Fastly-Client-IP;
    }
    if (
      #ROUTES_RATELIMIT_BEGIN
      req.url.path ~ "^/+(share-login|setup|sign-in|invite|auth|api)(\.(html|txt)|/|$)" ||
      #ROUTES_RATELIMIT_END
      req.url.path ~ "^/+fos(/|$)" ||
      req.url.path ~ "^/+(?:[A-Za-z0-9._-]+/)+processed/"
    ) {
      if (ratelimit.penaltybox_has(auth_fail_pb, var.rl_key)) {
        error 618 "Too Many Requests";
      }
    }
    if (req.url.path ~ "^/+(api/)?auth/.*(challenge|options|begin)/*$") {
      declare local var.challenges INTEGER;
      set var.challenges = ratelimit.ratecounter_increment(auth_challenge_rc, var.rl_key, 1);
      if (var.challenges > 30) {
        error 619 "Too Many Requests";
      }
    }
    #RATELIMIT_END
    if (
      req.url.path ~ "^/_next/static/" ||
      req.url.path ~ "^/duckdb/" ||
      req.url.path ~ "^/geo/" ||
      req.url.path ~ "^/maplibre-gl-" ||
      req.url.path ~ "^/(favicon\.ico|fastly\.svg)$"
    ) {
      if (req.method != "GET" && req.method != "HEAD") {
        error 405 "Method Not Allowed";
      }
      if (
        req.url.path ~ {"(%|\\|\.\.|//)"} ||
        req.url.path ~ "/\.(/|$)"
      ) {
        error 400 "Bad Request";
      }
      declare local var.static_bucket STRING;
      declare local var.static_region STRING;
      set var.static_bucket = table.lookup(fla_static_fos, "bucket", "");
      set var.static_region = table.lookup(fla_static_fos, "region", "");
      if (
        var.static_bucket !~ "^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$" ||
        #STATIC_FOS_REGIONS_BEGIN
        var.static_region !~ "^(us-east-1|us-west|us-central-1|eu-central-1|eu-south-1|eu-west-1|uk-east-1|jp-central-1|au-east-1)$" ||
        #STATIC_FOS_REGIONS_END
        table.lookup(fla_static_fos, "ak", "") == "" ||
        table.lookup(fla_static_fos, "sk", "") == ""
      ) {
        error 623 "Static assets not configured";
      }
      unset req.http.Cookie;
      unset req.http.Authorization;
      unset req.http.Fastly-Key;
      unset req.http.x-fla-front-key;
      unset req.http.x-fastly-key;
      set req.http.x-fla-static-fos = "1";
      set req.http.x-fla-static-bucket = var.static_bucket;
      set req.http.x-fla-static-region = var.static_region;
      set req.http.x-fla-static-orig-path = req.url.path;
      set req.url = req.url.path;
      if (
        (req.url.path ~ "^/_next/static/" && req.url.path !~ "^/_next/static/fla-static-build/") ||
        req.url.path ~ "^/duckdb/[^/]+/(?:duckdb-[^/]+|extensions/[^/]+/.+)$"
      ) {
        set req.http.x-fla-static-class = "immutable";
      } else {
        call fla_static_fos_rewrite;
        if (req.http.x-fla-static-hash !~ "^[a-f0-9]{16}$") {
          error 623 "Static assets not configured";
        }
        set req.http.x-fla-static-class = "mutable";
      }
    }
    if (!req.http.x-fla-static-fos) {
    # 103 hints only help h2/h3 top-level navigations while the browser waits on Compute.
    if (
      req.method == "GET" &&
      (fastly_info.is_h2 || fastly_info.is_h3) &&
      (req.http.Sec-Fetch-Dest == "document" || (!req.http.Sec-Fetch-Dest && req.http.Accept ~ "text/html")) &&
      req.url.path !~ "^/+(api|auth|fos|_tick|_flush|_next|duckdb|geo)(/|$)" &&
      req.url.path !~ "^/+maplibre-gl-" &&
      req.url.path !~ "^/+(favicon\.ico|fastly\.svg)$" &&
      req.url.ext != "parquet"
    ) {
      call fla_early_hints;
    }
    declare local var.cdn_cookie STRING;
    if (req.http.Cookie:__Host-fla_cdn && req.http.Cookie:__Host-fla_cdn != "") {
      set var.cdn_cookie = req.http.Cookie:__Host-fla_cdn;
    } else if (req.http.Cookie:fla_cdn && req.http.Cookie:fla_cdn != "") {
      set var.cdn_cookie = req.http.Cookie:fla_cdn;
    } else {
      set var.cdn_cookie = "";
    }
    # Non-throwing fla_cdn verification shared by admin shells and cacheable API reads.
    # Any failed check falls back to Compute, which owns auth denials and cookie clearing.
    declare local var.cdn_verified_sid STRING;
    declare local var.cdn_verified_role STRING;
    set var.cdn_verified_sid = "";
    set var.cdn_verified_role = "";
    declare local var.api_cache_kind STRING;
    set var.api_cache_kind = "";
    declare local var.api_admin_only BOOL;
    set var.api_admin_only = false;
    if (
      (req.method == "GET" || req.method == "HEAD") &&
      req.url.qs !~ "(?i)(^|&)fresh=(true|1)(&|$)"
    ) {
      if (req.url.path ~ "^/api/(log-fields/catalog|rum/versions)$") {
        set var.api_cache_kind = "catalog";
      } else if (req.url.path == "/api/bootstrap/shared") {
        set var.api_cache_kind = "bootstrap-shared";
      } else if (req.url.path == "/api/bot-sources/classifier") {
        set var.api_cache_kind = "classifier";
      } else if (req.url.path == "/api/services") {
        set var.api_cache_kind = "config";
      } else if (req.url.path ~ "^/api/views/[A-Za-z0-9]{22}$") {
        set var.api_cache_kind = "views";
      } else if (req.url.path ~ "^/api/(log-extents|header-badge)$") {
        set var.api_cache_kind = "status";
      } else if (req.url.path == "/api/realtime/seed") {
        set var.api_cache_kind = "realtime";
      } else if (
        req.url.path == "/api/realtime/tick" &&
        req.url.qs ~ "(^|&)cursor=[0-9]+(&|$)" &&
        req.url.qs !~ "(^|&)cursor=[^&]*[^0-9&]"
      ) {
        set var.api_cache_kind = "realtime-tick";
      } else if (req.url.path == "/api/security/ngwaf-bots") {
        set var.api_cache_kind = "ngwaf-bots";
      } else if (req.url.path ~ "^/api/(sync-status|cron-runs)$") {
        set var.api_cache_kind = "admin-status";
        set var.api_admin_only = true;
      } else if (req.url.path == "/api/admin/usage/compute-billing") {
        set var.api_cache_kind = "admin-billing";
        set var.api_admin_only = true;
      } else if (req.url.path == "/api/admin/usage/logged-traffic") {
        set var.api_cache_kind = "admin-traffic";
        set var.api_admin_only = true;
      } else if (req.url.path == "/api/admin/usage/service-stats") {
        set var.api_cache_kind = "admin-stats";
        set var.api_admin_only = true;
      } else if (
        req.url.path == "/api/files" &&
        req.url.qs ~ {"(?i)(^|&)dataset=ops(:|%3a)"} &&
        req.url.qs !~ "(?i)(^|&)(cursor|since_generation|fork)="
      ) {
        set var.api_cache_kind = "ops-files";
        set var.api_admin_only = true;
      }
    }
    declare local var.is_admin_shell BOOL;
    set var.is_admin_shell = false;
    if (
      (req.method == "GET" || req.method == "HEAD") &&
      #ROUTES_ADMIN_1_BEGIN
      req.url.path ~ "^/(logs|admin|provision|log-fields|services)(\.(html|txt)|/|$)" &&
      #ROUTES_ADMIN_1_END
      var.cdn_cookie != ""
    ) {
      set var.is_admin_shell = true;
    }
    if (
      (req.method == "GET" || req.method == "HEAD") &&
      (var.is_admin_shell || var.api_cache_kind != "") &&
      var.cdn_cookie != "" &&
      req.http.Cookie:fla_session &&
      var.cdn_cookie ~ "^(([A-Za-z0-9]{22})~(admin|analyst|analyst_masked|analyst-no-pii|no_pii)~([0-9]{10})~([0-9a-f]{16})(?:~([0-9]{1,20}))?~([A-Za-z0-9._/-]*))~([0-9a-f]{64})$"
    ) {
      declare local var.v_payload STRING;
      declare local var.v_sid STRING;
      declare local var.v_role STRING;
      declare local var.v_exp STRING;
      declare local var.v_shash STRING;
      declare local var.v_epoch STRING;
      declare local var.v_msg STRING;
      declare local var.v_sig STRING;
      declare local var.v_secret STRING;
      declare local var.v_auth_epoch STRING;
      set var.v_payload = re.group.1;
      set var.v_sid = re.group.2;
      set var.v_role = re.group.3;
      set var.v_exp = re.group.4;
      set var.v_shash = re.group.5;
      set var.v_epoch = if(re.group.6 && re.group.6 != "", re.group.6, "0");
      set var.v_msg = if(re.group.6 && re.group.6 != "", "fla-cdn-v2~" + var.v_payload, "fla-cdn-v1~" + var.v_payload);
      set var.v_sig = re.group.8;
      set var.v_secret = table.lookup(fla_front_auth, "cdn_key", "");
      set var.v_auth_epoch = table.lookup(fla_front_auth, "auth_epoch", "0");
      if (var.v_auth_epoch == "" || var.v_auth_epoch !~ "^[0-9]{1,20}$") {
        set var.v_auth_epoch = "0";
      }
      if (
        var.v_secret != "" &&
        digest.secure_is_equal(digest.hmac_sha256(var.v_secret, var.v_msg), "0x" + var.v_sig) &&
        var.v_shash == substr(digest.hash_sha256(req.http.Cookie:fla_session), 0, 16) &&
        var.v_epoch == var.v_auth_epoch &&
        std.atoi(var.v_exp) > std.atoi(strftime({"%s"}, now))
      ) {
        set var.cdn_verified_sid = var.v_sid;
        set var.cdn_verified_role = var.v_role;
      }
    }
    if (var.is_admin_shell && var.cdn_verified_role == "admin") {
      set req.http.x-fla-shell = "admin";
    }
    if (
      var.api_cache_kind != "" &&
      var.cdn_verified_sid != "" &&
      (
        var.cdn_verified_role == "admin" ||
        (!var.api_admin_only && var.cdn_verified_role == "analyst")
      )
    ) {
      set req.http.x-fla-api-sid = var.cdn_verified_sid;
      set req.http.x-fla-api-role = var.cdn_verified_role;
      set req.http.x-fla-api-cache = var.api_cache_kind;
    }
    declare local var.browser_file_key STRING;
    set var.browser_file_key = "";
    if ((req.method == "GET" || req.method == "HEAD") && (var.cdn_cookie != "" || req.http.Cookie:fla_session)) {
      if (req.url.path == "/api/file") {
        set var.browser_file_key = regsuball(subfield(req.url.qs, "key", "&"), "\+", "%20");
      } else if ((!req.http.x-fastly-key || req.http.x-fastly-key == "") && req.url.path ~ "^/fos/((?:[A-Za-z0-9._-]+/)*(?:processed/(?:request|rum|ops|summary|summary_bundle)/.+\.parquet|processed/bloom/.+\.bf))$") {
        set var.browser_file_key = re.group.1;
      } else if (req.url.path ~ "^/((?:[A-Za-z0-9._-]+/)+(?:processed/(?:request|rum|ops|summary|summary_bundle)/.+\.parquet|processed/bloom/.+\.bf))$") {
        set var.browser_file_key = re.group.1;
      }
    }
    if ((req.url.path == "/api/file" || var.browser_file_key != "") && (req.method == "GET" || req.method == "HEAD") && var.cdn_cookie != "") {
      declare local var.cdn_secret STRING;
      declare local var.auth_epoch STRING;
      set var.cdn_secret = table.lookup(fla_front_auth, "cdn_key", "");
      set var.auth_epoch = table.lookup(fla_front_auth, "auth_epoch", "0");
      if (var.auth_epoch == "" || var.auth_epoch !~ "^[0-9]{1,20}$") {
        set var.auth_epoch = "0";
      }
      if (var.cdn_secret != "") {
        if (var.cdn_cookie ~ "^(([A-Za-z0-9]{22})~(admin|analyst|analyst_masked|analyst-no-pii|no_pii)~([0-9]{10})~([0-9a-f]{16})(?:~([0-9]{1,20}))?~([A-Za-z0-9._/-]*))~([0-9a-f]{64})$") {
          declare local var.cdn_payload STRING;
          declare local var.cdn_msg STRING;
          declare local var.cdn_sid STRING;
          declare local var.cdn_role STRING;
          declare local var.cdn_exp STRING;
          declare local var.cdn_shash STRING;
          declare local var.cdn_epoch STRING;
          declare local var.cdn_scope STRING;
          declare local var.cdn_sig STRING;
          set var.cdn_payload = re.group.1;
          set var.cdn_sid = re.group.2;
          set var.cdn_role = re.group.3;
          set var.cdn_exp = re.group.4;
          set var.cdn_shash = re.group.5;
          set var.cdn_epoch = if(re.group.6 && re.group.6 != "", re.group.6, "0");
          set var.cdn_scope = re.group.7;
          set var.cdn_sig = re.group.8;
          set var.cdn_msg = if(re.group.6 && re.group.6 != "", "fla-cdn-v2~" + var.cdn_payload, "fla-cdn-v1~" + var.cdn_payload);
          if (!digest.secure_is_equal(digest.hmac_sha256(var.cdn_secret, var.cdn_msg), "0x" + var.cdn_sig)) {
            error 629 "Forbidden";
          }
          if (
            req.http.Cookie:fla_session &&
            var.cdn_shash == substr(digest.hash_sha256(req.http.Cookie:fla_session), 0, 16) &&
            var.cdn_epoch == var.auth_epoch &&
            std.atoi(var.cdn_exp) > std.atoi(strftime({"%s"}, now)) &&
            table.lookup(fla_fos_buckets, var.cdn_sid, "") != "" &&
            table.lookup(fla_fos_credentials, var.cdn_sid + ".ak", "") != "" &&
            table.lookup(fla_fos_credentials, var.cdn_sid + ".sk", "") != ""
          ) {
            if (var.cdn_role == "analyst_masked" || var.cdn_role == "analyst-no-pii" || var.cdn_role == "no_pii") {
              error 624 "Forbidden";
            }
            if (var.browser_file_key == "") {
              error 625 "Bad Request";
            }
            declare local var.file_key STRING;
            declare local var.rel_key STRING;
            declare local var.cdn_processed STRING;
            set var.file_key = urldecode(var.browser_file_key);
            set var.cdn_processed = var.cdn_scope + "processed/";
            # pq/ can be the configured scope itself, not the legacy URL alias.
            if (
              req.url.path ~ "^/fos/pq/" &&
              substr(var.file_key, 0, std.strlen(var.cdn_processed)) != var.cdn_processed
            ) {
              set var.file_key = substr(var.file_key, 3);
            }
            if (
              std.strlen(var.file_key) > 1024 ||
              std.strlen(var.file_key) <= std.strlen(var.cdn_scope) ||
              substr(var.file_key, 0, std.strlen(var.cdn_scope)) != var.cdn_scope
            ) {
              error 626 "Bad Request";
            }
            set var.rel_key = substr(var.file_key, std.strlen(var.cdn_scope));
            if (
              !(
                (var.rel_key ~ "^processed/(request|rum|ops|summary|summary_bundle)/" && var.file_key ~ "\.parquet$") ||
                (var.rel_key ~ "^processed/bloom/" && var.file_key ~ "\.bf$")
              ) ||
              var.file_key ~ "(\.\.|//|[^A-Za-z0-9._=/\-])"
            ) {
              error 626 "Bad Request";
            }
            if (var.rel_key ~ "^processed/ops/" && var.cdn_role != "admin") {
              error 624 "Forbidden";
            }
            set req.http.x-fla-api-file = "1";
            set req.http.x-fastly-key = var.cdn_secret;
            set req.url = "/fos/" + var.cdn_sid + "/" + var.file_key;
          }
        } else {
          error 629 "Forbidden";
        }
      }
    }
    if (!req.http.x-fla-api-file && req.url.path != "/api/file" && var.browser_file_key != "") {
      if (req.url.path ~ "^/fos/pq/") {
        set req.url = "/api/file?key=" + urlencode(urldecode(var.browser_file_key)) + "&pq_alias=1";
      } else {
        set req.url = "/api/file?key=" + urlencode(urldecode(var.browser_file_key));
      }
    }
    if (req.url.path ~ "^/+fos(/|$)") {
      declare local var.cdn_key STRING;
      declare local var.registry STRING;
      set var.cdn_key = table.lookup(fla_front_auth, "cdn_key", "");
      if (var.cdn_key == "" || !req.http.x-fastly-key || !digest.secure_is_equal(var.cdn_key, req.http.x-fastly-key)) {
        error 622 "Forbidden";
      }
      if (req.method != "GET" && req.method != "HEAD") {
        error 405 "Method Not Allowed";
      }
      if (req.url.path ~ "^/fos/([A-Za-z0-9]{22})(/.*)$") {
        set req.http.x-fla-fos-service = re.group.1;
      } else {
        error 621 "Not Found";
      }
      set var.registry = table.lookup(fla_fos_buckets, req.http.x-fla-fos-service, "");
      if (var.registry ~ "^([a-z0-9][a-z0-9-]{1,61}[a-z0-9])\|([a-z0-9-]+)$") {
        set req.http.x-fla-fos-bucket = re.group.1;
        set req.http.x-fla-fos-region = re.group.2;
      } else {
        error 621 "Not Found";
      }
      #FOS_REGIONS_BEGIN
      if (req.http.x-fla-fos-region !~ "^(us-east-1|us-west|us-central-1|eu-central-1|eu-south-1|eu-west-1|uk-east-1|jp-central-1|au-east-1)$") {
        error 621 "Not Found";
      }
      #FOS_REGIONS_END
      if (
        table.lookup(fla_fos_credentials, req.http.x-fla-fos-service ".ak", "") == "" ||
        table.lookup(fla_fos_credentials, req.http.x-fla-fos-service ".sk", "") == ""
      ) {
        error 621 "Not Found";
      }
      unset req.http.Cookie;
      unset req.http.Authorization;
      unset req.http.x-fastly-key;
      unset req.http.x-fla-front-key;
      unset req.http.x-fla-front-rl;
      set req.url = querystring.filter_except(req.url, "list-type" + querystring.filtersep() + "prefix" + querystring.filtersep() + "delimiter" + querystring.filtersep() + "continuation-token" + querystring.filtersep() + "start-after" + querystring.filtersep() + "max-keys" + querystring.filtersep() + "encoding-type" + querystring.filtersep() + "fetch-owner" + querystring.filtersep() + "marker" + querystring.filtersep() + "versionId" + querystring.filtersep() + "partNumber" + querystring.filtersep() + "response-content-type" + querystring.filtersep() + "response-content-disposition" + querystring.filtersep() + "response-cache-control");
      set req.url = querystring.sort(req.url);
    }
    }
  }

  if (fastly.ff.visits_this_service > 1) {
    set req.max_stale_while_revalidate = 0s;
  }
  if (req.http.x-fla-fos-service) {
    if (req.restarts == 0) {
      set req.enable_segmented_caching = true;
      set segmented_caching.block_size = 20971520;
    } else {
      set req.enable_segmented_caching = false;
    }
    if (req.url.path ~ "(?i)\.json$" || req.url.path ~ "^/fos/[A-Za-z0-9]{22}/?$" || req.url.path ~ {"(?i)/partial(=|%3d)"}) {
      set req.enable_segmented_caching = false;
    }
  }
  if (req.url.path == "/_tick" || req.url.path == "/_flush") {
    if (req.method != "GET") {
      error 405 "Method Not Allowed";
    }
    # Edge and shield cache across seconds for the sleep TTL Compute returns in x-fla-tick-ttl.
    set req.url = req.url.path;
    set req.http.x-fla-tick = "1";
    unset req.http.Cookie;
    # fla continues a turn that stopped with work left by calling its own clock with the CDN
    # key, which only it holds; that call skips the cache on every hop so the next turn starts now.
    unset req.http.x-fla-tick-pass;
    if (req.http.x-fla-continue) {
      declare local var.continue_key STRING;
      set var.continue_key = table.lookup(fla_front_auth, "cdn_key", "");
      if (req.is_ssl && var.continue_key != "" && req.http.x-fastly-key && digest.secure_is_equal(var.continue_key, req.http.x-fastly-key)) {
        set req.http.x-fla-tick-pass = "1";
      } else {
        unset req.http.x-fla-continue;
      }
    }
  }
#FASTLY recv
  if (req.http.x-fla-static-fos == "1") {
    if (fastly.ff.visits_this_service == 0 && !req.http.x-fla-static-rewritten) {
      declare local var.s_br STRING;
      declare local var.s_gzip STRING;
      set var.s_br = accept.encoding_lookup("br", "identity", req.http.Fastly-Orig-Accept-Encoding);
      set var.s_gzip = accept.encoding_lookup("gzip", "identity", req.http.Fastly-Orig-Accept-Encoding);
      if (var.s_br == "br" && var.s_gzip == "gzip") {
        set req.http.Accept-Encoding = "br, gzip";
      } else if (var.s_br == "br") {
        set req.http.Accept-Encoding = "br";
      } else if (var.s_gzip == "gzip") {
        set req.http.Accept-Encoding = "gzip";
      } else {
        unset req.http.Accept-Encoding;
      }
      unset req.http.x-fla-gzip;
      set req.http.x-fla-static-suffix = "";
      if (req.http.x-fla-static-orig-path ~ "(?i)\.(wasm|js|mjs|css|json|geojson|topojson|tsv|svg)$") {
        declare local var.s_avail STRING;
        set var.s_avail = table.lookup(fla_static_variants, req.http.x-fla-static-orig-path, "br,gz");
        if (var.s_br == "br" && var.s_avail ~ "(^|,)br(,|$)") {
          set req.http.x-fla-static-suffix = ".br";
        } else if (var.s_gzip == "gzip" && var.s_avail ~ "(^|,)gz(,|$)") {
          set req.http.x-fla-static-suffix = ".gz";
        }
      }
      if (req.http.x-fla-static-class == "immutable") {
        set req.url = "/static/immutable" req.http.x-fla-static-orig-path req.http.x-fla-static-suffix;
      } else {
        if (req.http.x-fla-static-hash !~ "^[a-f0-9]{16}$") {
          error 623 "Static assets not configured";
        }
        set req.url = "/static/hash/" req.http.x-fla-static-hash req.http.x-fla-static-orig-path req.http.x-fla-static-suffix;
      }
      set req.http.x-fla-static-rewritten = "1";
    }
    call fla_static_backend;
    if (req.http.x-fla-static-backend != "1") {
      error 623 "Static assets not configured";
    }
    return(lookup);
  }
  if (
    #ROUTES_UNAUTH_STATIC_BEGIN
    req.url.path ~ "^/(usage|how-it-works)(/|$)" ||
    #ROUTES_UNAUTH_STATIC_END
    req.url.path == "/"
  ) {
    set req.url = req.url.path;
  }
  if (!req.http.x-fla-fos-service) {
    # Fastly normalizes to gzip unless the service enables Brotli; Compute holds br variants.
    declare local var.br STRING;
    declare local var.gzip STRING;
    set var.br = accept.encoding_lookup("br", "identity", req.http.Fastly-Orig-Accept-Encoding);
    set var.gzip = accept.encoding_lookup("gzip", "identity", req.http.Fastly-Orig-Accept-Encoding);
    if (var.br == "br" && var.gzip == "gzip") {
      set req.http.Accept-Encoding = "br, gzip";
    } else if (var.br == "br") {
      set req.http.Accept-Encoding = "br";
    } else if (var.gzip == "gzip") {
      set req.http.Accept-Encoding = "gzip";
    } else {
      unset req.http.Accept-Encoding;
    }
    # The shield only sees the edge-normalized value, so carry the client's gzip support.
    if (fastly.ff.visits_this_service == 0) {
      if (var.gzip == "gzip") {
        set req.http.x-fla-gzip = "1";
      } else {
        unset req.http.x-fla-gzip;
      }
    }
  }
  if (req.http.x-fla-tick-pass == "1") {
    return(pass);
  }
  if (req.http.x-fla-fos-service) {
    # Most FOS keys are written once; listings, 5xx retries, and mutable partial= objects bypass cache.
    if (req.restarts > 0 || req.url.path ~ "^/fos/[A-Za-z0-9]{22}/?$" || req.url.path ~ {"(?i)/partial(=|%3d)"} || req.url.qs ~ "(^|&)(list-type|prefix|delimiter|continuation-token|start-after|marker|max-keys|encoding-type|fetch-owner)=") {
      return(pass);
    }
    return(lookup);
  }
  if (req.method != "GET" && req.method != "HEAD") {
    return(pass);
  }
  if (
    req.restarts == 0 &&
    req.http.x-fla-api-sid &&
    (req.http.x-fla-api-role == "admin" || req.http.x-fla-api-role == "analyst") &&
    req.http.x-fla-api-cache &&
    req.url.qs !~ "(?i)(^|&)fresh=(true|1)(&|$)" &&
    (
      (req.http.x-fla-api-cache == "catalog" && req.url.path ~ "^/api/(log-fields/catalog|rum/versions)$") ||
      (req.http.x-fla-api-cache == "bootstrap-shared" && req.url.path == "/api/bootstrap/shared") ||
      (req.http.x-fla-api-cache == "classifier" && req.url.path == "/api/bot-sources/classifier") ||
      (req.http.x-fla-api-cache == "config" && req.url.path == "/api/services") ||
      (req.http.x-fla-api-cache == "views" && req.url.path ~ "^/api/views/[A-Za-z0-9]{22}$") ||
      (req.http.x-fla-api-cache == "status" && req.url.path ~ "^/api/(log-extents|header-badge)$") ||
      (req.http.x-fla-api-cache == "realtime" && req.url.path == "/api/realtime/seed") ||
      (
        req.http.x-fla-api-cache == "realtime-tick" &&
        req.url.path == "/api/realtime/tick" &&
        req.url.qs ~ "(^|&)cursor=[0-9]+(&|$)" &&
        req.url.qs !~ "(^|&)cursor=[^&]*[^0-9&]"
      ) ||
      (req.http.x-fla-api-cache == "ngwaf-bots" && req.url.path == "/api/security/ngwaf-bots") ||
      (req.http.x-fla-api-role == "admin" && req.http.x-fla-api-cache == "admin-status" && req.url.path ~ "^/api/(sync-status|cron-runs)$") ||
      (req.http.x-fla-api-role == "admin" && req.http.x-fla-api-cache == "admin-billing" && req.url.path == "/api/admin/usage/compute-billing") ||
      (req.http.x-fla-api-role == "admin" && req.http.x-fla-api-cache == "admin-traffic" && req.url.path == "/api/admin/usage/logged-traffic") ||
      (req.http.x-fla-api-role == "admin" && req.http.x-fla-api-cache == "admin-stats" && req.url.path == "/api/admin/usage/service-stats") ||
      (
        req.http.x-fla-api-role == "admin" &&
        req.http.x-fla-api-cache == "ops-files" &&
        req.url.path == "/api/files" &&
        req.url.qs ~ {"(?i)(^|&)dataset=ops(:|%3a)"} &&
        req.url.qs !~ "(?i)(^|&)(cursor|since_generation|fork)="
      )
    )
  ) {
    return(lookup);
  }
  #ROUTES_BEGIN
  if (req.url.path ~ "^/(api|auth|share-login|setup)(\.(html|txt)|/|$)") {
    return(pass);
  }
  # Compute serves these static shells to everyone; the APIs enforce data access.
  if (req.url.path ~ "^/(dashboard|control-room|fastly-value|performance|origin|security|insights|network|streaming|rum|sessions|query|assets-shield|cache)(\.(html|txt)|/|$)") {
    set req.url = req.url.path;
    return(lookup);
  }
  if (req.url.path ~ "^/(logs|admin|provision|log-fields|services)(\.(html|txt)|/|$)") {
    if (req.http.x-fla-shell == "admin") {
      set req.url = req.url.path;
      return(lookup);
    }
    return(pass);
  }
  #ROUTES_END
  return(lookup);
}

sub vcl_hash {
#FASTLY hash
  if (req.http.x-fla-api-cache == "catalog" && req.http.x-fla-api-sid) {
    set req.hash += req.url.path;
    set req.hash += req.http.host;
    if (req.url.qs ~ "(^|&)v=") {
      set req.hash += "v:";
      set req.hash += subfield(req.url.qs, "v", "&");
    }
    call fla_build_hash;
    return(hash);
  }
  if (req.http.x-fla-api-cache == "classifier" && req.http.x-fla-api-sid) {
    set req.hash += req.url.path;
    set req.hash += req.http.host;
    call fla_build_hash;
    return(hash);
  }
  if (req.http.x-fla-api-cache == "bootstrap-shared" && req.http.x-fla-api-sid && req.http.x-fla-api-role) {
    set req.hash += req.url.path;
    set req.hash += req.http.host;
    set req.hash += "api-sid:";
    set req.hash += req.http.x-fla-api-sid;
    set req.hash += "api-role:";
    set req.hash += req.http.x-fla-api-role;
    call fla_build_hash;
    return(hash);
  }
  set req.hash += req.url;
  set req.hash += req.http.host;
  if (req.http.x-fla-fos-service) {
    set req.hash += req.http.x-fla-fos-bucket;
    set req.hash += req.http.x-fla-fos-region;
  } else if (req.http.x-fla-static-fos == "1") {
    set req.hash += req.http.x-fla-static-bucket;
    set req.hash += req.http.x-fla-static-region;
  } else if (
    req.http.x-fla-tick != "1" &&
    req.url.path !~ "^/(_next/static|duckdb|geo)/" &&
    req.url.path !~ "^/maplibre-gl-"
  ) {
    if (req.http.x-fla-shell) {
      set req.hash += "shell:";
      set req.hash += req.http.x-fla-shell;
    }
    if (req.http.x-fla-api-cache == "status" && req.http.x-fla-api-sid) {
      set req.hash += "api-sid:";
      set req.hash += req.http.x-fla-api-sid;
    } else if (
      (req.http.x-fla-api-cache == "realtime" || req.http.x-fla-api-cache == "realtime-tick") &&
      req.http.x-fla-api-sid
    ) {
      set req.hash += "api-sid:";
      set req.hash += req.http.x-fla-api-sid;
      return(hash);
    } else if (
      req.http.x-fla-api-sid &&
      req.http.x-fla-api-role &&
      (
        req.http.x-fla-api-cache == "config" ||
        req.http.x-fla-api-cache == "views" ||
        req.http.x-fla-api-cache == "ngwaf-bots" ||
        req.http.x-fla-api-cache == "admin-status" ||
        req.http.x-fla-api-cache == "admin-billing" ||
        req.http.x-fla-api-cache == "admin-traffic" ||
        req.http.x-fla-api-cache == "admin-stats" ||
        req.http.x-fla-api-cache == "ops-files"
      )
    ) {
      set req.hash += "api-sid:";
      set req.hash += req.http.x-fla-api-sid;
      set req.hash += "api-role:";
      set req.hash += req.http.x-fla-api-role;
    }
    call fla_build_hash;
  }
  return(hash);
}

sub vcl_hit {
#FASTLY hit
  return(deliver);
}

sub vcl_miss {
#FASTLY miss
  call fla_fos_sign;
  call fla_static_fos_sign;
  return(fetch);
}

sub vcl_pass {
#FASTLY pass
  call fla_fos_sign;
  call fla_static_fos_sign;
  return(pass);
}

sub vcl_fetch {
  if (req.http.x-fla-static-fos == "1") {
    unset beresp.http.x-amz-id-2;
    unset beresp.http.x-amz-request-id;
    unset beresp.http.x-amz-delete-marker;
    unset beresp.http.x-amz-version-id;
    unset beresp.http.Set-Cookie;
    set beresp.gzip = false;
    if (beresp.status != 200) {
      set beresp.cacheable = false;
      set req.http.x-fla-static-status = "" + beresp.status;
      error 630 "Static Asset Error";
    }
    if (req.http.x-fla-static-suffix == ".br" && !beresp.http.Content-Encoding) {
      set beresp.http.Content-Encoding = "br";
    } else if (req.http.x-fla-static-suffix == ".gz" && !beresp.http.Content-Encoding) {
      set beresp.http.Content-Encoding = "gzip";
    }
    if (!beresp.do_esi && !beresp.gzip && !beresp.brotli) {
      set beresp.do_stream = true;
    }
    if (req.http.x-fla-static-orig-path ~ "(?i)\.(wasm|js|mjs|css|json|geojson|topojson|tsv|svg)$") {
      if (!beresp.http.Vary) {
        set beresp.http.Vary = "Accept-Encoding";
      } else if (beresp.http.Vary !~ "(?i)\bAccept-Encoding\b") {
        set beresp.http.Vary = beresp.http.Vary ", Accept-Encoding";
      }
    }
    declare local var.sk_class STRING;
    declare local var.sk_type STRING;
    set var.sk_class = if(req.http.x-fla-static-class == "immutable", "fla-static-immutable", "fla-static-hash");
    if (req.http.x-fla-static-orig-path ~ "(?i)\.(js|mjs)$") {
      set var.sk_type = "fla-static-js";
    } else if (req.http.x-fla-static-orig-path ~ "(?i)\.css$") {
      set var.sk_type = "fla-static-css";
    } else if (req.http.x-fla-static-orig-path ~ "(?i)\.wasm$") {
      set var.sk_type = "fla-static-wasm";
    } else if (req.http.x-fla-static-orig-path ~ "(?i)^/geo/") {
      set var.sk_type = "fla-static-geo";
    } else if (req.http.x-fla-static-orig-path ~ "(?i)\.(woff2|woff)$") {
      set var.sk_type = "fla-static-font";
    } else if (req.http.x-fla-static-orig-path ~ "(?i)\.(svg|ico|png)$") {
      set var.sk_type = "fla-static-image";
    } else {
      set var.sk_type = "fla-static-other";
    }
    set beresp.http.Surrogate-Key = "fla-static " var.sk_class " " var.sk_type;
    set beresp.cacheable = true;
    if (req.http.x-fla-static-class == "immutable") {
      set beresp.ttl = 31536000s;
      set beresp.http.Cache-Control = "public, max-age=31536000, immutable";
    } else {
      set beresp.ttl = 86400s;
      set beresp.http.Cache-Control = "public, max-age=0, s-maxage=86400, must-revalidate";
    }
    return(deliver);
  }
  if (req.http.x-fla-fos-service) {
    unset beresp.http.x-amz-id-2;
    unset beresp.http.x-amz-request-id;
    unset beresp.http.x-amz-delete-marker;
    unset beresp.http.x-amz-version-id;
    if (req.http.x-fla-api-file == "1") {
      if (beresp.status == 404) {
        error 627 "Not Found";
      }
      if (beresp.status != 200 && beresp.status != 206 && beresp.status != 304 && beresp.status != 416 && beresp.status != 503 && beresp.status != 504) {
        error 628 "Bad Gateway";
      }
    }
    if (
      (beresp.status == 200 || beresp.status == 206) &&
      req.url.path ~ "(?i)\.(parquet|bf)$" &&
      beresp.http.Content-Type ~ "^(?i)(application|text)/xml(\s*;|$)"
    ) {
      if (req.http.x-fla-api-file == "1") {
        error 628 "Bad Gateway";
      }
      set beresp.cacheable = false;
      return(pass);
    }
    set beresp.gzip = false;
    if (
      beresp.status == 200 &&
      (req.restarts > 0 || req.url.path ~ "(?i)\.json$" || req.url.path ~ "^/fos/[A-Za-z0-9]{22}/?$") &&
      !beresp.http.Content-Encoding &&
      req.url.ext !~ "(?i)^(parquet|gz|zst|br|bf|zip|wasm|png|jpe?g|gif|webp|avif|mp4|m4s|ts|cmfv)$" &&
      beresp.http.Content-Type ~ "^(?i)(application/(json|xml)|text/(xml|plain|csv|tab-separated-values))(;|$)"
    ) {
      set beresp.gzip = true;
    }
    if (
      (beresp.status != 200 && beresp.status != 206) || beresp.http.Set-Cookie ||
      (beresp.http.Cache-Control ~ "(?i)(private|no-store)" && req.http.x-fla-api-file != "1") ||
      req.url.path ~ "^/fos/[A-Za-z0-9]{22}/?$" ||
      req.url.path ~ {"(?i)/partial(=|%3d)"} ||
      req.url.qs ~ "(^|&)(list-type|prefix|delimiter|continuation-token|start-after|marker|max-keys|encoding-type|fetch-owner)="
    ) {
      set beresp.cacheable = false;
      return(pass);
    }
    unset beresp.http.Vary;
    if (beresp.gzip) {
      set beresp.http.Vary = "Accept-Encoding";
    } else if (!beresp.do_esi && !beresp.brotli) {
      set beresp.do_stream = true;
    }
    set beresp.cacheable = true;
    declare local var.sid STRING;
    set var.sid = req.http.x-fla-fos-service;
    if (req.url.path ~ "^/fos/[A-Za-z0-9]{22}/(.+/)?processed/ops/([A-Za-z0-9_]+)/") {
      set beresp.http.Surrogate-Key = "fla-fos fla-fos-" var.sid " fla-fos-ops-" re.group.2;
      # Immutable ops Parquet; retention purges fla-fos-<sid> and delete-history purges fla-fos-ops-<kind>.
      set beresp.ttl = 2592000s;
    } else if (req.url.path ~ "^/fos/[A-Za-z0-9]{22}/(.+/)?processed/request/") {
      set beresp.http.Surrogate-Key = "fla-fos fla-fos-" var.sid " fla-fos-request";
      set beresp.ttl = 86400s;
    } else {
      set beresp.http.Surrogate-Key = "fla-fos fla-fos-" var.sid;
      # One day never exceeds the shortest configurable retention; the retention sweep also
      # purges fla-fos-<sid> after deleting, and nothing serves stale past that.
      set beresp.ttl = 86400s;
    }
    set beresp.stale_if_error = 0s;
    set beresp.stale_while_revalidate = 0s;
    return(deliver);
  }
  if (req.http.x-fla-tick == "1") {
    unset beresp.http.Set-Cookie;
    unset beresp.http.Vary;
    unset beresp.http.content-security-policy;
    unset beresp.http.strict-transport-security;
    unset beresp.http.x-content-type-options;
    unset beresp.http.referrer-policy;
    set beresp.grace = 0s;
    set beresp.stale_if_error = 0s;
    set beresp.stale_while_revalidate = 0s;
    set beresp.cacheable = true;
    set beresp.http.Surrogate-Key = "fla-clock";
    set beresp.ttl = 1s;
    if (beresp.status == 200 && beresp.http.x-fla-tick-ttl) {
      declare local var.ttl INTEGER;
      set var.ttl = std.atoi(beresp.http.x-fla-tick-ttl);
      if (beresp.http.Age) {
        set var.ttl -= std.atoi(beresp.http.Age);
      }
      if (var.ttl > 1) {
        set beresp.ttl *= var.ttl;
      }
    }
    if (fastly.ff.visits_this_service == 0) {
      unset beresp.http.x-fla-tick-ttl;
    }
    return(deliver);
  }
  # Compute marks unencoded JSON of at least 1 KiB; the first node to see it compresses.
  if (beresp.http.x-compress-hint == "on") {
    if (
      req.http.x-fla-gzip == "1" && !beresp.http.Content-Encoding &&
      beresp.http.Content-Type ~ "^application/json"
    ) {
      set beresp.gzip = true;
      if (beresp.http.Vary) {
        set beresp.http.Vary = beresp.http.Vary ", Accept-Encoding";
      } else {
        set beresp.http.Vary = "Accept-Encoding";
      }
    }
    unset beresp.http.x-compress-hint;
  }
  # Compute marks admin shells private for browsers; only edge-verified admins share this copy.
  if (
    req.http.x-fla-shell == "admin" &&
    #ROUTES_ADMIN_2_BEGIN
    req.url.path ~ "^/(logs|admin|provision|log-fields|services)(\.(html|txt)|/|$)" &&
    #ROUTES_ADMIN_2_END
    beresp.status == 200 &&
    !beresp.http.Set-Cookie &&
    beresp.http.Content-Type ~ "^text/(html|plain)"
  ) {
    set beresp.cacheable = true;
    set beresp.ttl = 3600s;
    set beresp.stale_while_revalidate = 300s;
    set beresp.stale_if_error = 3600s;
    set beresp.http.Vary = "Accept-Encoding";
    set beresp.http.Surrogate-Key = "fla-html";
    call fla_stream_or_compress;
    return(deliver);
  }
  # Verified API reads let Compute emit Surrogate-Control/Surrogate-Key while keeping Cache-Control private.
  if (
    req.http.x-fla-api-sid &&
    (req.http.x-fla-api-role == "admin" || req.http.x-fla-api-role == "analyst") &&
    req.http.x-fla-api-cache &&
    beresp.status == 200 &&
    !beresp.http.Set-Cookie &&
    beresp.http.Cache-Control !~ "(?i)no-store" &&
    beresp.http.Content-Type ~ "^application/json" &&
    req.url.qs !~ "(?i)(^|&)fresh=(true|1)(&|$)" &&
    (
      (req.http.x-fla-api-cache == "catalog" && req.url.path ~ "^/api/(log-fields/catalog|rum/versions)$") ||
      (req.http.x-fla-api-cache == "bootstrap-shared" && req.url.path == "/api/bootstrap/shared") ||
      (req.http.x-fla-api-cache == "classifier" && req.url.path == "/api/bot-sources/classifier") ||
      (req.http.x-fla-api-cache == "config" && req.url.path == "/api/services") ||
      (req.http.x-fla-api-cache == "views" && req.url.path ~ "^/api/views/[A-Za-z0-9]{22}$") ||
      (req.http.x-fla-api-cache == "status" && req.url.path ~ "^/api/(log-extents|header-badge)$") ||
      (req.http.x-fla-api-cache == "realtime" && req.url.path == "/api/realtime/seed") ||
      (
        req.http.x-fla-api-cache == "realtime-tick" &&
        req.url.path == "/api/realtime/tick" &&
        req.url.qs ~ "(^|&)cursor=[0-9]+(&|$)" &&
        req.url.qs !~ "(^|&)cursor=[^&]*[^0-9&]"
      ) ||
      (req.http.x-fla-api-cache == "ngwaf-bots" && req.url.path == "/api/security/ngwaf-bots") ||
      (req.http.x-fla-api-role == "admin" && req.http.x-fla-api-cache == "admin-status" && req.url.path ~ "^/api/(sync-status|cron-runs)$") ||
      (req.http.x-fla-api-role == "admin" && req.http.x-fla-api-cache == "admin-billing" && req.url.path == "/api/admin/usage/compute-billing") ||
      (req.http.x-fla-api-role == "admin" && req.http.x-fla-api-cache == "admin-traffic" && req.url.path == "/api/admin/usage/logged-traffic") ||
      (req.http.x-fla-api-role == "admin" && req.http.x-fla-api-cache == "admin-stats" && req.url.path == "/api/admin/usage/service-stats") ||
      (
        req.http.x-fla-api-role == "admin" &&
        req.http.x-fla-api-cache == "ops-files" &&
        req.url.path == "/api/files" &&
        req.url.qs ~ {"(?i)(^|&)dataset=ops(:|%3a)"} &&
        req.url.qs !~ "(?i)(^|&)(cursor|since_generation|fork)="
      )
    )
  ) {
    if (beresp.http.Surrogate-Control ~ "(?i)\bmax-age=([0-9]+)") {
      declare local var.api_ttl INTEGER;
      set var.api_ttl = std.atoi(re.group.1);
      if (beresp.http.Age) {
        set var.api_ttl -= std.atoi(beresp.http.Age);
      }
      if (var.api_ttl > 0) {
        set beresp.cacheable = true;
        set beresp.ttl = 1s;
        set beresp.ttl *= var.api_ttl;
        set beresp.stale_while_revalidate = 0s;
        if (beresp.http.Surrogate-Control ~ "(?i)\bstale-while-revalidate=([0-9]+)") {
          if (std.atoi(re.group.1) > 0) {
            set beresp.stale_while_revalidate = 1s;
            set beresp.stale_while_revalidate *= std.atoi(re.group.1);
          }
        }
        set beresp.stale_if_error = 0s;
        if (beresp.http.Surrogate-Control ~ "(?i)\bstale-if-error=([0-9]+)") {
          if (std.atoi(re.group.1) > 0) {
            set beresp.stale_if_error = 1s;
            set beresp.stale_if_error *= std.atoi(re.group.1);
          }
        }
        unset beresp.http.Vary;
        if (beresp.gzip) {
          set beresp.http.Vary = "Accept-Encoding";
        }
        return(deliver);
      }
    }
  }
  if (
    #ROUTES_FETCH_PASS_BEGIN
    req.url.path ~ "^/(api|auth|share-login|setup|logs|admin|provision|log-fields|services)(\.(html|txt)|/|$)" ||
    #ROUTES_FETCH_PASS_END
    beresp.http.Cache-Control ~ "(?i)(private|no-store)"
  ) {
    set beresp.cacheable = false;
    return(pass);
  }
  if (beresp.http.Set-Cookie) {
    set beresp.cacheable = false;
    return(pass);
  }
  if (beresp.status == 200 && beresp.http.Content-Type ~ "^text/html") {
    set beresp.cacheable = true;
    set beresp.ttl = 3600s;
    set beresp.stale_while_revalidate = 300s;
    set beresp.stale_if_error = 3600s;
    set beresp.http.Cache-Control = "public, max-age=60, stale-while-revalidate=300";
    set beresp.http.Surrogate-Key = "fla-html";
    call fla_stream_or_compress;
    return(deliver);
  }
  # Compute marks every shared static-export file (RSC .txt, icons, the 404 page) public.
  if ((beresp.status == 200 || beresp.status == 404) && beresp.http.Cache-Control ~ "(?i)\bpublic\b") {
    set beresp.cacheable = true;
    set beresp.ttl = 3600s;
    set beresp.stale_while_revalidate = 300s;
    set beresp.stale_if_error = 3600s;
    set beresp.http.Cache-Control = "public, max-age=60, stale-while-revalidate=300";
    if (!beresp.http.Surrogate-Key) {
      set beresp.http.Surrogate-Key = "fla-html";
    }
    call fla_stream_or_compress;
    return(deliver);
  }
#FASTLY fetch
  set beresp.cacheable = false;
  return(pass);
}

sub vcl_deliver {
#FASTLY deliver
  #RATELIMIT_BEGIN
  if (fastly.ff.visits_this_service == 0 && resp.http.x-fla-auth-fail == "1") {
    declare local var.rl_ip IP;
    declare local var.rl_key STRING;
    declare local var.failures INTEGER;
    set var.rl_ip = std.str2ip(req.http.Fastly-Client-IP, "0.0.0.0");
    if (addr.is_ipv6(var.rl_ip)) {
      set var.rl_key = "v6:" + addr.extract_bits(var.rl_ip, 96, 32) + ":" + addr.extract_bits(var.rl_ip, 64, 32);
    } else {
      set var.rl_key = req.http.Fastly-Client-IP;
    }
    set var.failures = ratelimit.ratecounter_increment(auth_fail_rc, var.rl_key, 1);
    if (var.failures >= 10) {
      ratelimit.penaltybox_add(auth_fail_pb, var.rl_key, 15m);
    }
  }
  #RATELIMIT_END
  if (fastly.ff.visits_this_service == 0) {
    unset resp.http.x-fla-auth-fail;
    unset resp.http.Surrogate-Key;
    unset resp.http.Surrogate-Control;
    unset resp.http.x-fla-api-sid;
    unset resp.http.x-fla-api-role;
    unset resp.http.x-fla-api-cache;
    unset resp.http.x-fla-fos-bucket;
    unset resp.http.x-fla-fos-region;
    unset resp.http.x-fla-fos-service;
    unset resp.http.x-fla-static-fos;
    unset resp.http.x-fla-static-bucket;
    unset resp.http.x-fla-static-region;
    unset resp.http.x-fla-static-hash;
    unset resp.http.x-fla-static-class;
    unset resp.http.x-fla-static-orig-path;
    unset resp.http.x-fla-static-suffix;
    unset resp.http.x-fla-static-rewritten;
    unset resp.http.x-fla-static-backend;
    unset resp.http.x-fla-static-status;
    unset resp.http.x-fla-tick-ttl;
    unset resp.http.x-fla-worker-key;
    unset resp.http.x-fla-clock-secret;
    unset resp.http.x-fla-shell;
    unset resp.http.x-fla-log-dropped;
    unset resp.http.x-compress-hint;
    if (req.http.x-fla-shell == "admin" && resp.status == 200 && resp.http.Content-Type ~ "^text/(html|plain)") {
      set resp.http.Vary = "Cookie";
    }
    # Same preloads as the 103, for clients that ignore Early Hints (Safari, HTTP/1.1).
    if (req.method == "GET" && resp.status == 200 && resp.http.Content-Type ~ "^text/html" && !req.http.x-fla-fos-service && !req.http.x-fla-static-fos) {
      call fla_hint_links;
    }
  }
  unset resp.http.x-fla-front-key;
  unset resp.http.x-fla-front-rl;
  if (req.http.x-fla-static-fos == "1") {
    unset resp.http.x-amz-id-2;
    unset resp.http.x-amz-request-id;
    unset resp.http.server;
    if (resp.status == 200) {
      if (req.http.x-fla-static-orig-path ~ "(?i)\.wasm$") {
        set resp.http.Content-Type = "application/wasm";
      } else if (req.http.x-fla-static-orig-path ~ "(?i)\.(js|mjs)$") {
        set resp.http.Content-Type = "application/javascript";
      } else if (req.http.x-fla-static-orig-path ~ "(?i)\.css$") {
        set resp.http.Content-Type = "text/css";
      } else if (req.http.x-fla-static-orig-path ~ "(?i)\.(json|map|geojson|topojson)$") {
        set resp.http.Content-Type = "application/json";
      } else if (req.http.x-fla-static-orig-path ~ "(?i)\.tsv$") {
        set resp.http.Content-Type = "text/tab-separated-values; charset=utf-8";
      } else if (req.http.x-fla-static-orig-path ~ "(?i)\.svg$") {
        set resp.http.Content-Type = "image/svg+xml";
      } else if (req.http.x-fla-static-orig-path ~ "(?i)\.ico$") {
        set resp.http.Content-Type = "image/x-icon";
      } else if (req.http.x-fla-static-orig-path ~ "(?i)\.woff2$") {
        set resp.http.Content-Type = "font/woff2";
      } else if (req.http.x-fla-static-orig-path ~ "(?i)\.woff$") {
        set resp.http.Content-Type = "font/woff";
      } else if (req.http.x-fla-static-orig-path ~ "(?i)\.png$") {
        set resp.http.Content-Type = "image/png";
      } else {
        set resp.http.Content-Type = "application/octet-stream";
      }
    }
    set resp.http.Strict-Transport-Security = "max-age=31536000; includeSubDomains";
    set resp.http.X-Content-Type-Options = "nosniff";
    set resp.http.Referrer-Policy = "same-origin";
    set resp.http.Content-Security-Policy = "default-src 'self'; script-src 'self' 'wasm-unsafe-eval'; style-src 'self' 'unsafe-inline'; img-src 'self' data: blob:; font-src 'self' data:; connect-src 'self'; worker-src 'self' blob:; frame-ancestors 'none'; base-uri 'self'; form-action 'self'; object-src 'none'";
  } else if (req.http.x-fla-fos-service) {
    if (
      fastly.ff.visits_this_service == 0 &&
      (req.method == "GET" || req.method == "HEAD") &&
      req.restarts < 1 &&
      resp.status >= 500 && resp.status < 600 &&
      resp.status != 503 && resp.status != 504
    ) {
      return(restart);
    }
    declare local var.shield_fos_cache STRING;
    set var.shield_fos_cache = resp.http.x-fla-fos-cache;
    set resp.http.x-fla-fos-cache = if(fastly_info.state ~ "^HIT" && fastly_info.state !~ "(SYNTH|PASS)", "HIT", "MISS");
    if (var.shield_fos_cache == "HIT") {
      set resp.http.x-fla-fos-cache = "HIT";
    }
    unset resp.http.x-amz-id-2;
    unset resp.http.x-amz-request-id;
    unset resp.http.server;
    if (req.http.x-fla-api-file == "1") {
      if (req.method == "HEAD" && req.http.Range == "bytes=0-" && resp.status == 200) {
        declare local var.len INTEGER;
        declare local var.last INTEGER;
        set var.len = std.atoi(resp.http.Content-Length);
        if (var.len > 0) {
          set var.last = var.len;
          set var.last -= 1;
          set resp.status = 206;
          set resp.response = "Partial Content";
          set resp.http.Accept-Ranges = "bytes";
          set resp.http.Content-Range = "bytes 0-" + var.last + "/" + var.len;
        }
      }
      if (resp.status == 200 || resp.status == 206) {
        set resp.http.Content-Type = if(req.url.path ~ "\.bf$", "application/octet-stream", "application/vnd.apache.parquet");
        set resp.http.Cache-Control = "private, max-age=31536000, immutable";
      }
      set resp.http.Vary = "Cookie";
      set resp.http.x-fla-cdn-cache = resp.http.x-fla-fos-cache;
      set resp.http.Strict-Transport-Security = "max-age=31536000; includeSubDomains";
      set resp.http.X-Content-Type-Options = "nosniff";
      set resp.http.Referrer-Policy = "same-origin";
    } else if (fastly.ff.visits_this_service == 0 && (resp.status == 200 || resp.status == 206)) {
      if (resp.http.x-fla-fos-cache == "HIT") {
        set resp.http.Cache-Control = "public, max-age=86400";
      } else {
        set resp.http.Cache-Control = "no-cache";
      }
    }
  } else if (
    (req.method == "GET" || req.method == "HEAD") &&
    req.restarts < 1 &&
    req.url.path ~ "^/api/(files|log-extents|sync-status|header-badge|services|log-fields/catalog|rum/versions)$" &&
    resp.status >= 500 && resp.status < 600
  ) {
    return(restart);
  }
  # Edge timing for the browser's PerformanceResourceTiming.serverTiming; appended after any
  # Compute phases. `cdn-cache` is the shield-aware FOS object outcome, `edge` this node's state.
  # A cached response (here or at the shield, so a non-zero Age) replaces the stored value:
  # its Compute phases timed an earlier request.
  if (fastly.ff.visits_this_service == 0) {
    declare local var.edge_timing STRING;
    set var.edge_timing = "edge;desc=" + fastly_info.state + ";dur=" + time.elapsed.msec;
    if (req.http.x-fla-fos-service && resp.http.x-fla-fos-cache) {
      set var.edge_timing = "cdn-cache;desc=" + resp.http.x-fla-fos-cache + ", " + var.edge_timing;
    }
    if (resp.http.Server-Timing && obj.hits == 0 && fastly_info.state !~ "^HIT"
        && std.atoi(resp.http.Age) == 0) {
      set resp.http.Server-Timing = resp.http.Server-Timing + ", " + var.edge_timing;
    } else {
      set resp.http.Server-Timing = var.edge_timing;
    }
  }
  return(deliver);
}

sub vcl_error {
  if (obj.status == 801) {
    unset req.http.x-fla-fos-service;
    unset req.http.x-fla-static-fos;
    unset req.http.x-fla-static-bucket;
    unset req.http.x-fla-static-region;
    unset req.http.x-fla-static-hash;
    unset req.http.x-fla-static-class;
    unset req.http.x-fla-static-orig-path;
    unset req.http.x-fla-static-suffix;
    unset req.http.x-fla-static-rewritten;
    unset req.http.x-fla-static-backend;
    unset req.http.x-fla-static-status;
    unset req.http.x-fla-api-file;
    unset req.http.x-fla-api-sid;
    unset req.http.x-fla-api-role;
    unset req.http.x-fla-api-cache;
    if (!req.http.Host || req.http.Host !~ "^[A-Za-z0-9.-]+(:[0-9]{1,5})?$" || req.url !~ "^/") {
      set obj.status = 400;
      set obj.response = "Bad Request";
      synthetic {""};
      return(deliver);
    }
    set obj.http.Location = "https://" req.http.Host "/" regsub(req.url, "^[/\\\\]+", "");
    set obj.status = 308;
    set obj.response = "Permanent Redirect";
    synthetic {""};
    return(deliver);
  }
  if (obj.status == 809) {
    if (req.method == "GET" || req.method == "HEAD") {
      set obj.status = 301;
      set obj.response = "Moved Permanently";
    } else {
      set obj.status = 308;
      set obj.response = "Permanent Redirect";
    }
    set obj.http.Location = req.http.X-Freetls-Location;
    unset req.http.X-Freetls-Location;
    synthetic {""};
    return(deliver);
  }
  if (
    fastly.ff.visits_this_service == 0 &&
    req.http.x-fla-fos-service &&
    (req.method == "GET" || req.method == "HEAD") &&
    req.restarts < 1 &&
    (obj.status == 628 || (obj.status >= 500 && obj.status < 600 && obj.status != 503 && obj.status != 504))
  ) {
    return(restart);
  }
  if (
    !req.http.x-fla-fos-service &&
    (req.method == "GET" || req.method == "HEAD") &&
    req.restarts < 1 &&
    (req.http.x-fla-tick == "1" || req.url.path ~ "^/api/(files|log-extents|sync-status|header-badge|services|log-fields/catalog|rum/versions)$") &&
    obj.status >= 500 && obj.status < 600 &&
    obj.status != 620
  ) {
    return(restart);
  }
  if (obj.status >= 624 && obj.status <= 629) {
    set obj.http.Content-Type = "application/json";
    set obj.http.Cache-Control = "private, no-store";
    set obj.http.Vary = "Cookie";
    set obj.http.Strict-Transport-Security = "max-age=31536000; includeSubDomains";
    set obj.http.X-Content-Type-Options = "nosniff";
    set obj.http.Referrer-Policy = "same-origin";
    if (obj.status == 624) {
      set obj.status = 403;
      set obj.response = "Forbidden";
      set obj.http.x-fla-auth-fail = "1";
      synthetic {"{"error":"forbidden","detail":"Insufficient role." }"};
    } else if (obj.status == 625) {
      set obj.status = 400;
      set obj.response = "Bad Request";
      synthetic {"{"error":"bad_request","detail":"key is required" }"};
    } else if (obj.status == 626) {
      set obj.status = 400;
      set obj.response = "Bad Request";
      synthetic {"{"error":"bad_request","detail":"key is outside this service's processed files" }"};
    } else if (obj.status == 627) {
      set obj.status = 404;
      set obj.response = "Not Found";
      synthetic {"{"error":"not_found","detail":"File not found" }"};
    } else if (obj.status == 628) {
      set obj.status = 502;
      set obj.response = "Bad Gateway";
      synthetic {"{"error":"bad_gateway","detail":"File read failed" }"};
    } else {
      set obj.status = 403;
      set obj.response = "Forbidden";
      set obj.http.x-fla-auth-fail = "1";
      set obj.http.Set-Cookie = "fla_cdn=; Max-Age=0; Path=/; HttpOnly; Secure; SameSite=Lax";
      add obj.http.Set-Cookie = "__Host-fla_cdn=; Max-Age=0; Path=/; HttpOnly; Secure; SameSite=Lax";
      synthetic {"{"error":"forbidden","detail":"Invalid CDN credential." }"};
    }
    return(deliver);
  }
  if (obj.status == 621 || obj.status == 622) {
    if (obj.status == 621) {
      set obj.status = 404;
      set obj.response = "Not Found";
    } else {
      set obj.status = 403;
      set obj.response = "Forbidden";
    }
    set obj.http.x-fla-auth-fail = "1";
    set obj.http.Cache-Control = "private, no-store";
    synthetic {"Storage request denied"};
    return(deliver);
  }
  if (obj.status == 618 || obj.status == 619) {
    if (obj.status == 618) {
      set obj.http.Retry-After = "900";
    } else {
      set obj.http.Retry-After = "60";
    }
    set obj.status = 429;
    set obj.response = "Too Many Requests";
    set obj.http.Cache-Control = "private, no-store";
    synthetic {"Too many authentication attempts"};
    return(deliver);
  }
  if (obj.status == 620) {
    set obj.status = 503;
    set obj.response = "Service Unavailable";
    set obj.http.Cache-Control = "private, no-store";
    synthetic {"Front not configured"};
    return(deliver);
  }
  if (obj.status == 623) {
    set obj.status = 503;
    set obj.response = "Service Unavailable";
    set obj.http.Cache-Control = "private, no-store";
    synthetic {"Static assets not configured"};
    return(deliver);
  }
  if (obj.status == 630) {
    declare local var.s_status INTEGER;
    set var.s_status = std.atoi(req.http.x-fla-static-status);
    unset req.http.x-fla-static-status;
    set obj.http.Content-Type = "text/plain; charset=utf-8";
    set obj.http.Cache-Control = "private, no-store";
    if (var.s_status == 404) {
      set obj.status = 404;
      set obj.response = "Not Found";
      synthetic {"Not found"};
    } else if (var.s_status == 403) {
      set obj.status = 403;
      set obj.response = "Forbidden";
      synthetic {"Forbidden"};
    } else if (var.s_status == 400 || var.s_status == 405 || var.s_status == 416) {
      set obj.status = var.s_status;
      set obj.response = "Bad Request";
      synthetic {"Static asset request failed"};
    } else if (var.s_status >= 500 && var.s_status < 600) {
      set obj.status = var.s_status;
      set obj.response = "Bad Gateway";
      synthetic {"Static asset unavailable"};
    } else if (var.s_status >= 300 && var.s_status < 500) {
      set obj.status = var.s_status;
      set obj.response = "Error";
      synthetic {"Static asset request failed"};
    } else {
      set obj.status = 502;
      set obj.response = "Bad Gateway";
      synthetic {"Static asset unavailable"};
    }
    return(deliver);
  }
#FASTLY error
}

sub vcl_log {
#FASTLY log
}

// @scope: fetch
// Compress uncompressed compressible assets when segmented caching is off; otherwise stream 200/206 misses.
// Streaming Miss is disabled by Fastly when on-the-fly compression or ESI is active.
sub fla_stream_or_compress {
  if (beresp.status == 200 || beresp.status == 206) {
    if (
      req.http.x-fla-gzip == "1" &&
      !beresp.http.Content-Encoding &&
      req.url.ext !~ "(?i)^(parquet|gz|zst|br|bf|zip|wasm|woff2?|png|jpe?g|gif|webp|avif|ico|mp4|m4s|ts|cmfv)$" &&
      beresp.http.Content-Type ~ "^(?i)(text/(html|css|plain|javascript|xml|csv|tab-separated-values)|application/(javascript|x-javascript|xml)|image/svg\+xml)(;|$)"
    ) {
      set beresp.gzip = true;
      if (beresp.http.Vary) {
        if (beresp.http.Vary !~ "(?i)\bAccept-Encoding\b") {
          set beresp.http.Vary = beresp.http.Vary ", Accept-Encoding";
        }
      } else {
        set beresp.http.Vary = "Accept-Encoding";
      }
    } else if (!beresp.do_esi && !beresp.gzip && !beresp.brotli) {
      set beresp.do_stream = true;
    }
  }
}

// @scope: miss, pass
sub fla_fos_strip_bereq {
  unset bereq.http.Accept;
  unset bereq.http.Accept-Language;
  unset bereq.http.User-Agent;
  unset bereq.http.Fastly-Client-IP;
  unset bereq.http.Cookie;
  unset bereq.http.Fastly-Key;
  unset bereq.http.x-fastly-key;
  unset bereq.http.x-fla-front-key;
  unset bereq.http.x-fla-front-rl;
  unset bereq.http.x-fla-api-file;
  unset bereq.http.x-fla-fos-service;
  unset bereq.http.x-fla-fos-bucket;
  unset bereq.http.x-fla-fos-region;
  unset bereq.http.x-fla-static-fos;
  unset bereq.http.x-fla-static-bucket;
  unset bereq.http.x-fla-static-region;
  unset bereq.http.x-fla-static-hash;
  unset bereq.http.x-fla-static-class;
  unset bereq.http.x-fla-static-orig-path;
  unset bereq.http.x-fla-static-suffix;
  unset bereq.http.x-fla-static-rewritten;
  unset bereq.http.x-fla-static-backend;
  unset bereq.http.x-fla-static-status;
}

// @scope: miss, pass
// Regional FOS backends (e.g. F_fos_us_east / us-east-1, eu-central-1) sign S3 requests
// at the shield hop; Cross-Origin-Opener-Policy: same-origin and Cross-Origin-Embedder-Policy:
// require-corp are preserved on cross-origin isolated responses.
sub fla_fos_sign {
  if (req.http.x-fla-fos-service &&!req.backend.is_shield) {
    declare local var.fosAccessKey STRING;
    declare local var.fosSecretKey STRING;
    declare local var.fosRegion STRING;
    declare local var.canonicalHeaders STRING;
    declare local var.signedHeaders STRING;
    declare local var.canonicalRequest STRING;
    declare local var.canonicalQuery STRING;
    declare local var.canonicalPath STRING;
    declare local var.stringToSign STRING;
    declare local var.dateStamp STRING;
    declare local var.signature STRING;
    declare local var.scope STRING;

    set var.fosAccessKey = table.lookup(fla_fos_credentials, req.http.x-fla-fos-service ".ak", "");
    set var.fosSecretKey = table.lookup(fla_fos_credentials, req.http.x-fla-fos-service ".sk", "");
    set var.fosRegion = req.http.x-fla-fos-region;
    set bereq.http.host = var.fosRegion ".object.fastlystorage.app";
    set bereq.url = "/" req.http.x-fla-fos-bucket regsub(bereq.url, "^/fos/[A-Za-z0-9]{22}", "");
    set bereq.http.x-amz-content-sha256 = digest.hash_sha256("");
    set bereq.http.x-amz-date = strftime({"%Y%m%dT%H%M00Z"}, now);
    set var.canonicalQuery = querystring.sort(bereq.url.qs);
    set var.canonicalPath = regsuball(urlencode(urldecode(bereq.url.path)), {"%2F"}, "/");
    set bereq.url = var.canonicalPath+if(bereq.url.qs != "", "?" + bereq.url.qs, "");
    set var.dateStamp = strftime({"%Y%m%d"}, now);
    set var.canonicalHeaders = "" "host:" bereq.http.host LF "x-amz-content-sha256:" bereq.http.x-amz-content-sha256 LF
                               "x-amz-date:" bereq.http.x-amz-date LF;
    set var.signedHeaders = "host;x-amz-content-sha256;x-amz-date";
    set var.canonicalRequest = "" req.method LF var.canonicalPath LF var.canonicalQuery LF var.canonicalHeaders LF
                               var.signedHeaders LF digest.hash_sha256("");
    set var.scope = var.dateStamp "/" var.fosRegion "/s3/aws4_request";
    set var.stringToSign = "" "AWS4-HMAC-SHA256" LF bereq.http.x-amz-date LF var.scope LF
                           regsub(digest.hash_sha256(var.canonicalRequest), "^0x", "");
    set var.signature = digest.awsv4_hmac(var.fosSecretKey, var.dateStamp, var.fosRegion, "s3", var.stringToSign);
    set bereq.http.Authorization = "AWS4-HMAC-SHA256 " "Credential=" var.fosAccessKey "/" var.scope ", "
                                   "SignedHeaders=" var.signedHeaders ", " "Signature=" regsub(var.signature, "^0x", "");
    call fla_fos_strip_bereq;
  }
}

// @scope: miss, pass
sub fla_static_fos_sign {
  if (req.http.x-fla-static-fos == "1" && !req.http.x-fla-fos-service && !req.backend.is_shield) {
    if (req.http.x-fla-static-backend != "1") {
      error 623 "Static assets not configured";
    }
    if (
      bereq.url.path !~ "^/static/(?:immutable|hash/[a-f0-9]{16})/(?:_next/static/[A-Za-z0-9._/@+\-\[\]]+|duckdb/[A-Za-z0-9._/@+\-]+|geo/[A-Za-z0-9._/@+\-]+|maplibre-gl-[A-Za-z0-9._\-]+|favicon\.ico|fastly\.svg)(?:\.(?:br|gz))?$" ||
      bereq.url.path ~ {"(%|\\|\.\.|//)"} ||
      bereq.url.path ~ "/\.(/|$)"
    ) {
      error 400 "Bad Request";
    }
    declare local var.sAccessKey STRING;
    declare local var.sSecretKey STRING;
    declare local var.sBucket STRING;
    declare local var.sRegion STRING;
    declare local var.sCanonicalHeaders STRING;
    declare local var.sSignedHeaders STRING;
    declare local var.sCanonicalRequest STRING;
    declare local var.sCanonicalPath STRING;
    declare local var.sStringToSign STRING;
    declare local var.sDateStamp STRING;
    declare local var.sSignature STRING;
    declare local var.sScope STRING;

    set var.sAccessKey = table.lookup(fla_static_fos, "ak", "");
    set var.sSecretKey = table.lookup(fla_static_fos, "sk", "");
    set var.sBucket = table.lookup(fla_static_fos, "bucket", "");
    set var.sRegion = table.lookup(fla_static_fos, "region", "");
    if (var.sAccessKey == "" || var.sSecretKey == "" || var.sBucket == "" || var.sRegion == "") {
      error 623 "Static assets not configured";
    }
    set bereq.http.host = var.sRegion ".object.fastlystorage.app";
    set bereq.url = "/" var.sBucket bereq.url.path;
    set bereq.http.x-amz-content-sha256 = digest.hash_sha256("");
    set bereq.http.x-amz-date = strftime({"%Y%m%dT%H%M00Z"}, now);
    set var.sCanonicalPath = regsuball(urlencode(urldecode(regsuball(bereq.url.path, {"\+"}, "%2B"))), {"%2F"}, "/");
    set bereq.url = var.sCanonicalPath;
    set var.sDateStamp = strftime({"%Y%m%d"}, now);
    set var.sCanonicalHeaders = "" "host:" bereq.http.host LF "x-amz-content-sha256:" bereq.http.x-amz-content-sha256 LF
                                "x-amz-date:" bereq.http.x-amz-date LF;
    set var.sSignedHeaders = "host;x-amz-content-sha256;x-amz-date";
    set var.sCanonicalRequest = "" req.method LF var.sCanonicalPath LF "" LF var.sCanonicalHeaders LF
                                var.sSignedHeaders LF digest.hash_sha256("");
    set var.sScope = var.sDateStamp "/" var.sRegion "/s3/aws4_request";
    set var.sStringToSign = "" "AWS4-HMAC-SHA256" LF bereq.http.x-amz-date LF var.sScope LF
                            regsub(digest.hash_sha256(var.sCanonicalRequest), "^0x", "");
    set var.sSignature = digest.awsv4_hmac(var.sSecretKey, var.sDateStamp, var.sRegion, "s3", var.sStringToSign);
    set bereq.http.Authorization = "AWS4-HMAC-SHA256 " "Credential=" var.sAccessKey "/" var.sScope ", "
                                   "SignedHeaders=" var.sSignedHeaders ", " "Signature=" regsub(var.sSignature, "^0x", "");
    header.filter_except(bereq, "host", "x-amz-content-sha256", "x-amz-date", "Authorization");
  }
}
