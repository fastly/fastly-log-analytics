from __future__ import annotations

import atexit
import http.cookiejar
import json
import logging
import os
import re
import threading
import time
import urllib.parse
from collections.abc import Callable, Iterator, Sequence
from datetime import UTC, datetime
from typing import Annotated, Any, Literal

import httpx
import tenacity
from pydantic import BaseModel, BeforeValidator, ConfigDict, Field, field_validator

from backend.core.catalog import _VCL_ID_BOUNDARY, _opt_int, validate_vcl_custom_condition
from backend.utils.date_utils import parse_iso_utc
from backend.utils.http import make_client
from backend.utils.runtime_modes import mock_mode_enabled

logger = logging.getLogger(__name__)


FASTLY_LOG_FIELDS = ("log", "log_records", "log_entries", "logging_requests")

SHIELD_MAP = {
    "us-east-1": "iad-va-us",  # Ashburn, VA
    "us-west": "bfi-wa-us",  # Seattle, WA (BFI)
    "us-central-1": "chi-il-us",  # Chicago, IL (CHI)
    "eu-central-1": "frankfurt-de",
    "eu-south-1": "mxp-milan-it",  # Milan, Italy
    "eu-west-1": "mxp-paris-fr",  # Paris, France
    "uk-east-1": "london-uk",
    "jp-central-1": "nrt-tokyo-jp",  # Tokyo, Japan (NRT)
    "au-east-1": "sydney-au",
}


def region_endpoint(region: str) -> str:
    return f"{region}.object.fastlystorage.app"


_RATELIMIT_OPT_IN_RE = re.compile(r"ratelimit_opt_in\s+true\b")

SIGV4_LOCAL_VARS: tuple[str, ...] = (
    "fosAccessKey",
    "fosSecretKey",
    "fosBucket",
    "fosRegion",
    "fosHost",
    "canonicalHeaders",
    "signedHeaders",
    "canonicalRequest",
    "canonicalQuery",
    "stringToSign",
    "dateStamp",
    "signature",
    "scope",
)


def vcl_has_rate_limiting(generated_vcl: str) -> bool:
    """Return True when generated VCL contains the Edge Rate Limiting opt-in pragma."""
    return bool(_RATELIMIT_OPT_IN_RE.search(generated_vcl))


def deconflict_vcl_local_vars(
    body: str,
    unmanaged_bodies: Sequence[str],
    var_names: Sequence[str] = SIGV4_LOCAL_VARS,
) -> tuple[str, tuple[str, ...]]:
    """Comment out duplicate ``STRING`` local-var declarations present in unmanaged snippets."""
    omitted: list[str] = []
    updated = body
    for var_name in var_names:
        declaration = f"declare local var.{var_name}"
        if any(declaration in other for other in unmanaged_bodies):
            omitted.append(var_name)
            updated = updated.replace(
                f"{declaration} STRING;",
                f"# {declaration} STRING; (omitted to prevent collision with unmanaged snippet)",
            )
    return updated, tuple(omitted)


def parse_period(s: str) -> int:
    """Parse '60', '1 minute', '5m', '5 minutes' → integer seconds."""
    s = s.strip().lower()
    m = re.fullmatch(r"(\d+)\s*(m(?:in(?:utes?)?)?)?", s)
    if m:
        val = int(m.group(1))
        return val * 60 if m.group(2) else val
    raise ValueError(f"Cannot parse period: {s!r}  (try '60' or '5 minutes')")


def render_vcl_sigv4_signing_block(
    *,
    condition: str,
    outer_indent: str = "",
    pre_bucket_lines: tuple[str, ...] = (),
    unset_client_ip: bool = False,
    header_comment: str = "# FOS SigV4 signing",
    detailed_comments: bool = False,
) -> str:
    """Render an AWS SigV4 signing VCL ``if (...) { ... }`` block for Fastly Object Storage."""
    body_indent = outer_indent + "    "
    extra_pre_bucket = ""
    if pre_bucket_lines:
        extra_pre_bucket = "\n\n" + "\n".join(f"{body_indent}{line}" if line else "" for line in pre_bucket_lines)
    client_ip_line = f"\n{body_indent}unset bereq.http.Fastly-Client-IP;" if unset_client_ip else ""
    date_comment_lines = (
        [
            f"{body_indent}# Round x-amz-date down to the minute. The SigV4",
            f"{body_indent}# signature is computed over this header — making it per-request",
            f"{body_indent}# invalidates Fastly's per-(URL, method) collapsed-forwarding /",
            f"{body_indent}# request coalescing: every concurrent request gets its own unique",
            f"{body_indent}# signed Authorization, so they all forward to FOS in parallel",
            f"{body_indent}# instead of riding on a single in-flight fetch. Pinning the seconds",
            f"{body_indent}# to ``00`` collapses all requests within a minute to the SAME",
            f"{body_indent}# signature, restoring coalescing and capping the per-minute origin",
            f"{body_indent}# spend regardless of incoming RPS. Still well inside AWS SigV4's",
            f"{body_indent}# 15-minute validity window. (VCL has no % or / arithmetic",
            f"{body_indent}# operators, so per-minute granularity via strftime format",
            f"{body_indent}# is the cleanest expression of the rounding.)",
        ]
        if detailed_comments
        else []
    )
    bucket_comment = (
        "# Only prepend bucket if not already present (handles direct S3-style paths from Boto3)"
        if detailed_comments
        else "# Prepend bucket if not already present"
    )
    bucket_inner_indent = "     " if detailed_comments else "    "
    qs_lines = (
        [
            f"{body_indent}# Keep query parameters for S3 API calls (ListObjectsV2, etc)",
            f"{body_indent}# BUT remove our auth 'key' parameter so it doesn't leak to FOS or mess with signing",
            f'{body_indent}set bereq.url = querystring.filter(bereq.url, "key");',
            "",
            f"{body_indent}# Sort for canonical request",
            f"{body_indent}set var.canonicalQuery = querystring.sort(bereq.url.qs);",
        ]
        if detailed_comments
        else [
            f"{body_indent}# Remove auth params and sort query string",
            f'{body_indent}set bereq.url = querystring.filter(bereq.url, "key");',
            f"{body_indent}set var.canonicalQuery = querystring.sort(bereq.url.qs);",
        ]
    )
    norm_comment = (
        "# Normalize path for signing (S3 expects encoded path)"
        if detailed_comments
        else "# Normalize path for signing"
    )
    lines = [
        f"{outer_indent}{header_comment}",
        f"{outer_indent}if ({condition}) {{",
        f"{body_indent}declare local var.fosAccessKey STRING;",
        f"{body_indent}declare local var.fosSecretKey STRING;",
        f"{body_indent}declare local var.fosBucket STRING;",
        f"{body_indent}declare local var.fosRegion STRING;",
        f"{body_indent}declare local var.fosHost STRING;",
        f"{body_indent}declare local var.canonicalHeaders STRING;",
        f"{body_indent}declare local var.signedHeaders STRING;",
        f"{body_indent}declare local var.canonicalRequest STRING;",
        f"{body_indent}declare local var.canonicalQuery STRING;",
        f"{body_indent}declare local var.stringToSign STRING;",
        f"{body_indent}declare local var.dateStamp STRING;",
        f"{body_indent}declare local var.signature STRING;",
        f"{body_indent}declare local var.scope STRING;",
        "",
        f'{body_indent}set var.fosAccessKey = table.lookup(fos_credentials, "access_key", "missing");',
        f'{body_indent}set var.fosSecretKey = table.lookup(fos_credentials, "secret_key", "missing");',
        f'{body_indent}set var.fosBucket = table.lookup(fos_credentials, "bucket", "missing");',
        f'{body_indent}set var.fosRegion = table.lookup(fos_credentials, "region", "missing");',
        f'{body_indent}set var.fosHost = var.fosRegion ".object.fastlystorage.app";',
        "",
        f'{body_indent}set bereq.http.x-amz-content-sha256 = digest.hash_sha256("");',
        *date_comment_lines,
        f'{body_indent}set bereq.http.x-amz-date = strftime({{"%Y%m%dT%H%M00Z"}}, now);',
        f"{body_indent}set bereq.http.host = var.fosHost;{extra_pre_bucket}",
        "",
        f"{body_indent}{bucket_comment}",
        f'{body_indent}if (regsub(bereq.url.path, "^/([^/]+)/.*$", "\\1") != var.fosBucket) {{',
        f'{body_indent}{bucket_inner_indent}set bereq.url = "/" var.fosBucket bereq.url;',
        f"{body_indent}}}",
        "",
        *qs_lines,
        "",
        f"{body_indent}{norm_comment}",
        f'{body_indent}set bereq.url = regsuball(urlencode(urldecode(bereq.url.path)), {{"%2F"}}, "/") + if(bereq.url.qs != "", "?" + bereq.url.qs, "");',
        "",
        f'{body_indent}set var.dateStamp = strftime({{"%Y%m%d"}}, now);',
        "",
        f'{body_indent}set var.canonicalHeaders = ""',
        f'{body_indent}    "host:" bereq.http.host LF',
        f'{body_indent}    "x-amz-content-sha256:" bereq.http.x-amz-content-sha256 LF',
        f'{body_indent}    "x-amz-date:" bereq.http.x-amz-date LF',
        f"{body_indent};",
        f'{body_indent}set var.signedHeaders = "host;x-amz-content-sha256;x-amz-date";',
        f'{body_indent}set var.canonicalRequest = ""',
        f"{body_indent}    req.method LF",
        f"{body_indent}    bereq.url.path LF",
        f"{body_indent}    var.canonicalQuery LF",
        f"{body_indent}    var.canonicalHeaders LF",
        f"{body_indent}    var.signedHeaders LF",
        f'{body_indent}    digest.hash_sha256("")',
        f"{body_indent};",
        "",
        f'{body_indent}set var.scope = var.dateStamp "/" var.fosRegion "/s3/aws4_request";',
        "",
        f'{body_indent}set var.stringToSign = ""',
        f'{body_indent}    "AWS4-HMAC-SHA256" LF',
        f"{body_indent}    bereq.http.x-amz-date LF",
        f"{body_indent}    var.scope LF",
        f'{body_indent}    regsub(digest.hash_sha256(var.canonicalRequest),"^0x", "")',
        f"{body_indent};",
        "",
        f"{body_indent}set var.signature = digest.awsv4_hmac(",
        f"{body_indent}    var.fosSecretKey,",
        f"{body_indent}    var.dateStamp,",
        f"{body_indent}    var.fosRegion,",
        f'{body_indent}    "s3",',
        f"{body_indent}    var.stringToSign",
        f"{body_indent});",
        "",
        f'{body_indent}set bereq.http.Authorization = "AWS4-HMAC-SHA256 "',
        f'{body_indent}    "Credential=" var.fosAccessKey "/" var.scope ", "',
        f'{body_indent}    "SignedHeaders=" var.signedHeaders ", "',
        f'{body_indent}    "Signature=" + regsub(var.signature,"^0x", "")',
        f"{body_indent};",
        f"{body_indent}unset bereq.http.Accept;",
        f"{body_indent}unset bereq.http.Accept-Language;",
        f"{body_indent}unset bereq.http.User-Agent;{client_ip_line}",
        f"{outer_indent}}}",
    ]
    return "\n".join(lines)


def load_vcl(rate_limiting: bool = True) -> str:
    sigv4_block = render_vcl_sigv4_signing_block(
        condition='(req.method == "GET" || req.method == "HEAD") && !req.backend.is_shield',
        outer_indent="    ",
        unset_client_ip=True,
        header_comment="# Fastly Object Storage signing https://www.fastly.com/documentation/guides/integrations/non-fastly-services/amazon-s3/",
        detailed_comments=True,
    )
    vcl = (
        """#RATELIMIT_BEGIN
ratecounter auth_fail_rc {}
penaltybox auth_fail_pb {}
#RATELIMIT_END

sub miss_pass {
    unset bereq.http.x-fastly-key;
    unset bereq.http.Cookie;
"""
        + sigv4_block
        + """
}

sub vcl_recv {
  # Authenticate, rate-limit, and take authority over the client IP on the
  # first Fastly POP to handle the request (the edge).
  if (req.restarts == 0 && fastly.ff.visits_this_service == 0) {
    set req.http.Fastly-Client-IP = client.ip;

#RATELIMIT_BEGIN
    declare local var.rl_key STRING;
    if (addr.is_ipv6(client.ip)) {
      set var.rl_key = "v6:" + addr.extract_bits(client.ip, 96, 32) + ":" + addr.extract_bits(client.ip, 64, 32);
    } else {
      set var.rl_key = "v4:" + client.ip;
    }
    if (ratelimit.penaltybox_has(auth_fail_pb, var.rl_key)) {
      unset req.http.x-fastly-key;
      error 429 "Too Many Requests";
    }
#RATELIMIT_END

    declare local var.expected STRING;
    set var.expected = table.lookup(cdn_auth, "secret_key", table.lookup(cdn_auth, "secret", ""));
    if (var.expected == "") {
      set var.expected = table.lookup(cdn_auth, "secret", "");
    }
    if (var.expected == "") {
      unset req.http.x-fastly-key;
      error 403 "Forbidden";
    }

    if (!req.http.x-fastly-key || !digest.secure_is_equal(var.expected, req.http.x-fastly-key)) {
#RATELIMIT_BEGIN
      declare local var.last_minute INTEGER;
      set var.last_minute = ratelimit.ratecounter_increment(auth_fail_rc, var.rl_key, 1);
      if (var.last_minute >= 10) {
        ratelimit.penaltybox_add(auth_fail_pb, var.rl_key, 15m);
      }
#RATELIMIT_END
      unset req.http.x-fastly-key;
      error 401 "Unauthorized";
    }

    unset req.http.x-fastly-key;
    if (req.method != "GET" && req.method != "HEAD") {
      error 405 "Method Not Allowed";
    }
  }

  unset req.http.x-fastly-key;
  unset req.http.Cookie;
  unset req.http.Authorization;
  if (req.method != "GET" && req.method != "HEAD") {
    error 405 "Method Not Allowed";
  }

  # Enable segmented caching for potentially large log or parquet files
  set req.enable_segmented_caching = true;
  set segmented_caching.block_size = 20971520; # 20 MB, the maximum
  # Compression is incompatible with Segmented Caching; disable it for small metadata JSON and listings.
  if (req.url.path ~ "(?i)\\.json$" || req.url.path ~ "^/?$" || req.url.qs ~ "(^|&)(list-type|prefix|delimiter|continuation-token|start-after|marker|max-keys|encoding-type|fetch-owner)=") {
    set req.enable_segmented_caching = false;
  }

  set req.url = querystring.filter_except(
    req.url,
    "list-type" + querystring.filtersep() +
    "prefix" + querystring.filtersep() +
    "delimiter" + querystring.filtersep() +
    "continuation-token" + querystring.filtersep() +
    "start-after" + querystring.filtersep() +
    "max-keys" + querystring.filtersep() +
    "encoding-type" + querystring.filtersep() +
    "fetch-owner" + querystring.filtersep() +
    "marker" + querystring.filtersep() +
    "versionId" + querystring.filtersep() +
    "partNumber" + querystring.filtersep() +
    "response-content-type" + querystring.filtersep() +
    "response-content-disposition" + querystring.filtersep() +
    "response-cache-control"
  );
  set req.url = querystring.sort(req.url);

  # Never cache admin_state.json or dr_state.json — they change on mutations/snapshots
  if (req.url.path ~ "/meta/(admin_state|dr_state)\\.json$") {
    return(pass);
  }

  # Race condition handling: disable SWR on shield nodes so only edge serves stale
  if (fastly.ff.visits_this_service > 1) {
    set req.max_stale_while_revalidate = 0s;
  }

#FASTLY recv
  return(lookup);
}
sub vcl_hash {
  # Security: hash on the full URL (path + query string), not just
  # req.url.path. Before this fix, two requests that differed only in
  # query parameters (e.g. ListObjectsV2 with different ?prefix= values,
  # or ?versionId= variants) shared a single cache entry — the second
  # caller would receive the first caller's object listing. The CDN
  # auth `key` querystring has already been stripped from req.url by
  # the querystring.filter_except in vcl_recv, AND remaining params are
  # sorted by querystring.sort, so the cache key (a) does NOT include
  # the secret and (b) is normalised across param-order variants.
  # Expect a one-time cache-hit-rate dip + origin egress spike on
  # rollout while prior entries are stranded; the canary monitors
  # those signals and auto-rolls back if they exceed v6 §6 thresholds.
  set req.hash += req.url;
  set req.hash += req.http.host;
#FASTLY hash
  return(hash);
}
sub vcl_hit {
#FASTLY hit
  return(deliver);
}
sub vcl_miss {
#FASTLY miss
    call miss_pass;
  return(fetch);
}
sub vcl_pass {
#FASTLY pass
    call miss_pass;
  return(pass);
}
sub vcl_fetch {
#FASTLY fetch

# Unset Fastly Object Storage headers https://www.fastly.com/documentation/guides/integrations/non-fastly-services/amazon-s3/
unset beresp.http.x-amz-id-2;
unset beresp.http.x-amz-request-id;
unset beresp.http.x-amz-delete-marker;
unset beresp.http.x-amz-version-id;

  # Unset headers that reduce cacheability for images processed using the Fastly image optimizer
  if (req.http.X-Fastly-Imageopto-Api) {
    unset beresp.http.Set-Cookie;
    unset beresp.http.Vary;
  }
  # Log the number of restarts for debugging purposes
  if (req.restarts > 0) {
    set beresp.http.Fastly-Restarts = req.restarts;
  }
  # Compress uncompressed compressible responses when segmented caching is off; otherwise stream 200/206 misses.
  # Fastly disables Streaming Miss when on-the-fly compression or ESI is active.
  if (beresp.status == 200 || beresp.status == 206) {
    if (
      (req.url.path ~ "(?i)\\.json$" || req.url.path ~ "^/?$" || req.url.qs ~ "(^|&)(list-type|prefix|delimiter|continuation-token|start-after|marker|max-keys|encoding-type|fetch-owner)=") &&
      !beresp.http.Content-Encoding &&
      beresp.http.Content-Type !~ "^(?i)text/event-stream" &&
      req.url !~ "stream" &&
      req.url.ext !~ "(?i)^(parquet|gz|zst|br|bf|zip|wasm|woff2?|png|jpe?g|gif|webp|avif|ico|mp4|m4s|ts|cmfv)$" &&
      beresp.http.Content-Type ~ "^(?i)(text/(html|css|plain|javascript|xml|csv|tab-separated-values)|application/(json|javascript|x-javascript|xml)|image/svg\\+xml)(;|$)"
    ) {
      set beresp.gzip = true;
      if (beresp.http.Vary) {
        if (beresp.http.Vary !~ "(?i)\\bAccept-Encoding\\b") {
          set beresp.http.Vary = beresp.http.Vary ", Accept-Encoding";
        }
      } else {
        set beresp.http.Vary = "Accept-Encoding";
      }
    } else if (!beresp.do_esi && !beresp.gzip && !beresp.brotli) {
      set beresp.do_stream = true;
    }
  }
  # If the response is setting a cookie, make sure it is not cached
  if (beresp.http.Set-Cookie) {
    return(pass);
  }
  # By default we set a TTL based on the `Cache-Control` header but we don't parse additional directives
  # like `private` and `no-store`. Private in particular should be respected at the edge:
  if (beresp.http.Cache-Control ~ "(?:private|no-store)") {
    return(pass);
  }
  # If no TTL has been provided in the response headers, set a default
  if (!beresp.http.Expires && beresp.http.Surrogate-Control !~ "max-age" && beresp.http.Cache-Control !~ "(?:s-maxage|max-age)") {
    set beresp.ttl = 3600s;
    # Apply a longer default TTL for images processed using Image Optimizer
    if (req.http.X-Fastly-Imageopto-Api) {
      set beresp.ttl = 2592000s; # 30 days
      set beresp.http.Cache-Control = "max-age=2592000, public";
    }
  }
  return(deliver);
}
sub vcl_error {
#FASTLY error
  if (obj.status == 401 || obj.status == 403 || obj.status == 405 || obj.status == 429) {
    set obj.ttl = 0s;
    set obj.http.Cache-Control = "no-store";
    set obj.http.Content-Type = "text/plain; charset=utf-8";
    if (obj.status == 405) {
      set obj.http.Allow = "GET, HEAD";
    }
    if (obj.status == 429) {
      set obj.http.Retry-After = "900";
    }
    synthetic obj.response;
    return(deliver);
  }
  return(deliver);
}
sub vcl_deliver {
#FASTLY deliver

  # Remove AWS headers returned from Fastly Object Storage https://www.fastly.com/documentation/solutions/examples/using-s3-compatible-buckets-as-private-origins/
  unset resp.http.x-amz-id-2;
  unset resp.http.x-amz-request-id;
  unset resp.http.server;

  return(deliver);
}
sub vcl_log {
#FASTLY log
}"""
    )
    if not rate_limiting:
        vcl = re.sub(r"#RATELIMIT_BEGIN\n.*?#RATELIMIT_END\n?", "", vcl, flags=re.DOTALL)
    return vcl


RUM_RECV_NAME = "RUM - Recv"
RUM_DELIVER_SET_COOKIE_NAME = "RUM - Set cookies"
RUM_DELIVER_TIMING_NAME = "RUM - Request timing"
RUM_ASSET_FETCH_NAME = "RUM - Asset fetch FOS"
RUM_SIGV4_SIGN_NAME = "RUM - Asset fetch SigV4 signing"
RUM_FARO_FETCH_NAME = "RUM - Faro SDK fetch caching"
RUM_SNIPPET_NAMES = frozenset(
    {
        RUM_RECV_NAME,
        RUM_DELIVER_SET_COOKIE_NAME,
        RUM_DELIVER_TIMING_NAME,
        RUM_ASSET_FETCH_NAME,
        RUM_SIGV4_SIGN_NAME,
        RUM_FARO_FETCH_NAME,
    }
)

_FARO_VERSION_RE = re.compile(r"^[0-9]+\.[0-9]+\.[0-9]+$")
_RUM_PATH_PREDICATE = re.compile(
    rf"(?<!\.){_VCL_ID_BOUNDARY}req\s*\.\s*url(?:\s*\.\s*path\b|(?!\s*\.))",
    re.IGNORECASE,
)


def validate_rum_custom_condition(condition: str | None) -> str | None:
    """Return an error message if ``condition`` can't work or is unsafe, else None."""
    base_err = validate_vcl_custom_condition(condition, field_name="rum_custom_condition")
    if base_err is not None:
        return base_err
    cond = (condition or "").strip()
    if not cond:
        return None
    if _RUM_PATH_PREDICATE.search(cond):
        return (
            "A condition on req.url / req.url.path cannot work here: it is AND-ed onto "
            'req.url.path == "/rum-beacon", so the path is always "/rum-beacon". Such a '
            "condition is either a no-op or silently disables all RUM logging. To exclude "
            "beacons by page URL, filter in the tracker — the page URL is in the beacon's "
            "POST body, which VCL cannot read."
        )
    return None


def _assert_faro_version_safe(version: str) -> str:
    """Raise ``ValueError`` unless ``version`` is a plain ``X.Y.Z`` string."""
    if not isinstance(version, str) or not _FARO_VERSION_RE.fullmatch(version):
        raise ValueError(f"faro_version must be a plain X.Y.Z version string; got {version!r}")
    return version


def generate_rum_vcl(
    logging_service_id: str,
    faro_version: str | None = None,
    *,
    timing_allow_origins: Any = None,
) -> dict[str, str]:
    """Generate Phase 1 RUM VCL snippets for the logging service."""
    if faro_version is not None:
        _assert_faro_version_safe(faro_version)
    timing = _generate_deliver_request_timing_vcl()
    if origins := validate_timing_allow_origins(timing_allow_origins):
        timing += _generate_deliver_timing_allow_origin_vcl(origins)
    return {
        RUM_RECV_NAME: _generate_recv_vcl(),
        RUM_DELIVER_SET_COOKIE_NAME: _generate_deliver_set_cookie_vcl(logging_service_id),
        RUM_DELIVER_TIMING_NAME: timing,
    }


def generate_rum_recv_parts() -> tuple[str, str]:
    """Return the beacon field extraction and response blocks separately."""
    return _generate_beacon_field_extraction_vcl(), _generate_beacon_response_vcl()


def _generate_recv_vcl() -> str:
    return (
        """# Edge-only (first hop, no restarts) block for RUM
if (req.restarts == 0 && fastly.ff.visits_this_service == 0) {
    unset req.http.X-FOS-Request;
    # Handle RUM beacon POST to /rum-beacon
    if (req.url.path == "/rum-beacon") {
"""
        + _generate_beacon_field_extraction_vcl()
        + """
"""
        + _generate_beacon_response_vcl()
        + """
    }
}"""
    )


def _generate_beacon_field_extraction_vcl() -> str:
    """Capture the beacon's request ID; the logged beacon URL carries everything else."""
    return """# Extract the RUM request ID; the beacon URL carries everything else.
set req.http.x-fos-edge-data:fastly_req_id = querystring.get(req.url, "req");
if (req.http.x-fos-edge-data:fastly_req_id == "") {
    set req.http.x-fos-edge-data:fastly_req_id = req.http.Fastly-Request-ID;
}
set req.url = querystring.filter(req.url, "service_id" + querystring.filtersep() + "req");"""


_RUM_LOG_EDGE_FIELD_IDS = ("city", "region", "country", "pop", "tls", "ttfb")
# The beacon's client network, read at the edge so client timings group by ASN without a join.
_RUM_LOG_ASN_VALUE = '%{if(client.as.number > 0, "" + client.as.number, "null")}V'


def generate_rum_log_format() -> str:
    """The lean RUM log format: the edge fields the RUM decoder reads and the beacon URL once.

    The tracker batches a page view into the beacon's query string, so the URL is logged up to
    8192 bytes. Byte-identical to the Cloud edition's ``generate_rum_log_format``.
    """
    from backend.core.catalog import LOG_FIELD_CATALOG

    catalog_vcl = {field["id"]: field["vcl"] for field in LOG_FIELD_CATALOG}
    parts = [
        catalog_vcl["ts_ms"],
        '"service_id":"%{req.service_id}V"',
        '"fastly_req_id":"%{json.escape(req.http.x-fos-edge-data:fastly_req_id)}V"',
        '"url":"%{json.escape(substr(req.url, 0, 8192))}V"',
        *(catalog_vcl[field_id] for field_id in _RUM_LOG_EDGE_FIELD_IDS),
        f'"asn":{_RUM_LOG_ASN_VALUE}',
    ]
    return "{" + ",".join(parts) + "}"


def _generate_beacon_response_vcl() -> str:
    return """# Mark beacon to skip S3 logging (already logged separately to metadata DB)
set req.http.x-skip-rum-logging = "1";

# Synthetic 204 response (no origin round-trip needed)
error 611 "No Content";"""


def _generate_asset_fetch_vcl(shield_pop: str = "iad-va-us", faro_version: str | None = None) -> str:
    """Fetch /js/rum.js (and optionally /js/faro-sdk.js) from FOS with SigV4 signing."""
    if shield_pop is not None and not isinstance(shield_pop, str):
        raise ValueError(f"shield_pop must be a string; got {type(shield_pop).__name__}")
    if shield_pop and not re.fullmatch(r"^[A-Za-z0-9_-]{1,64}$", shield_pop):
        raise ValueError(f"shield_pop must match ^[A-Za-z0-9_-]{{1,64}}$; got {shield_pop!r}")
    if shield_pop and shield_pop.lower() != "none":
        shield_var = f"ssl_shield_{shield_pop.replace('-', '_')}"
        backend_str = f"fastly.try_select_shield({shield_var}, F_fos_origin)"
    else:
        backend_str = "F_fos_origin"

    if faro_version is None:
        path_condition = 'req.url.path == "/js/rum.js"'
    else:
        _assert_faro_version_safe(faro_version)
        path_condition = '(req.url.path == "/js/rum.js" || req.url.path == "/js/faro-sdk.js")'

    return f"""# Fetch RUM tracker JS from FOS with SigV4 signing
if ({path_condition} && req.method == "GET") {{
    # Backend points to FOS endpoint (shared with logging)
    set req.backend = {backend_str};
    # Flag for SigV4 signing in miss/pass (req.backend.name not available there)
    set req.http.X-FOS-Request = "1";
    return(lookup);
}}"""


def _generate_sigv4_sign_vcl(faro_version: str | None = None) -> str:
    if faro_version is None:
        path_guard = 'req.url.path == "/js/rum.js"'
    else:
        _assert_faro_version_safe(faro_version)
        path_guard = '(req.url.path == "/js/rum.js" || req.url.path == "/js/faro-sdk.js")'
    body = render_vcl_sigv4_signing_block(
        condition=f'req.http.X-FOS-Request == "1" && req.backend == F_fos_origin && !req.backend.is_shield && {path_guard}',
        pre_bucket_lines=(
            "# If the user-facing path is /js/rum.js, point to the actual FOS object path",
            'if (bereq.url.path == "/js/rum.js") {',
            '    set bereq.url = "/rum/rum-tracker.js";',
            "}",
        ),
    )

    if faro_version is None:
        return body

    anchor = """    if (bereq.url.path == "/js/rum.js") {
        set bereq.url = "/rum/rum-tracker.js";
    }"""
    faro_rewrite = (
        anchor
        + f"""

    # If the user-facing path is /js/faro-sdk.js, point to the pinned Faro Web SDK object in FOS
    if (bereq.url.path == "/js/faro-sdk.js") {{
        set bereq.url = "/rum/faro-web-sdk-v{faro_version}.iife.js";
    }}"""
    )
    return body.replace(anchor, faro_rewrite, 1)


def _generate_faro_fetch_vcl() -> str:
    """Cache + purge policy for the self-hosted Faro Web SDK bundle (vcl_fetch)."""
    return """# Cache the self-hosted Faro Web SDK bundle at the edge; only a short
# browser TTL, since this stable path serves mutable (per-upgrade) content.
if (req.url.path == "/js/faro-sdk.js" && req.http.X-FOS-Request == "1") {
    if (beresp.status == 200) {
        set beresp.ttl = 604800s;
        set beresp.cacheable = true;
        set beresp.http.Surrogate-Key = "rum-faro-sdk rum-js";
        set beresp.http.Surrogate-Control = "max-age=604800";
        set beresp.http.Cache-Control = "public, max-age=300";
    } else {
        set beresp.ttl = 0s;
        set beresp.cacheable = false;
    }
}"""


def _generate_deliver_set_cookie_vcl(logging_service_id: str) -> str:
    """Set the rum_cid cookie in deliver stage (post-scoring if enabled)."""
    del logging_service_id
    return """# Set rum_cid cookie in deliver (after scoring, if enabled)
# rum_cid is derived from the edge session scorer's sid (if scoring is enabled).
# This snippet runs at deliver priority 101 (after the scoring deliver snippet),
# so it can read the sid that scoring set.
if (req.restarts == 1 && fastly.ff.visits_this_service == 0 && req.url.path != "/rum-beacon") {
    # Only set on the pass-2 deliver (after potential scorer restart), excluding beacons
    # Read rum_cid from the edge scorer's sid (set by scoring's deliver snippet)
    if (req.http.x-edge-score:sid) {
        add resp.http.Set-Cookie = "rum_cid=" + req.http.x-edge-score:sid + "; Path=/; SameSite=Lax; Secure";
    }
}"""


def _generate_deliver_request_timing_vcl() -> str:
    """Tell the browser which edge request it just made, for client time-to-last-byte."""
    return """# Hand the browser this request's ID so its timing beacon can be matched to this log line.
# Only an ID this POP generated is echoed, never a client-supplied header.
if (fastly.ff.visits_this_service == 0 && req.url.path != "/rum-beacon" && req.http.x-req-id ~ "^[A-Za-z0-9_-]{8}$") {
    add resp.http.Server-Timing = "rid;desc=" + req.http.x-req-id;
}"""


_TIMING_ORIGIN_RE = re.compile(r"^https://[A-Za-z0-9](?:[A-Za-z0-9.-]{0,251}[A-Za-z0-9])?(?::[0-9]{1,5})?$")


def validate_timing_allow_origins(origins: Any) -> list[str]:
    """Return the page origins allowed to read cross-host timing, or raise ``ValueError``.

    Each entry is one ``https://host[:port]`` origin. A wildcard is refused on purpose: it would
    let any site that embeds a file read that file's timing and transfer size.
    """
    if origins is None:
        return []
    if not isinstance(origins, (list, tuple)) or len(origins) > 20:
        raise ValueError("rum timing_allow_origins must be a list of at most 20 origins")
    for origin in origins:
        if not isinstance(origin, str) or ".." in origin or not _TIMING_ORIGIN_RE.fullmatch(origin):
            raise ValueError(f"rum timing_allow_origins entries must be https://host[:port] origins; got {origin!r}")
    return list(dict.fromkeys(origins))


def _generate_deliver_timing_allow_origin_vcl(origins: list[str]) -> str:
    """Let pages on the listed origins read timing for files this service serves on another host."""
    return f"""
# Without this the browser hides the request ID and transfer size of cross-host files.
if (fastly.ff.visits_this_service == 0 && req.url.path != "/rum-beacon" && !resp.http.Timing-Allow-Origin) {{
    set resp.http.Timing-Allow-Origin = "{", ".join(origins)}";
}}"""


def _generate_vcl_error_handler() -> str:
    """Error handler for synthetic 611 (RUM beacon 204 response)."""
    return """# vcl_error handler for RUM beacon synthetic 204 response
if (obj.status == 611) {
    set obj.status = 204;
    set obj.response = "No Content";
    set obj.http.Cache-Control = "no-cache, no-store, must-revalidate";
    set obj.http.Access-Control-Allow-Origin = "*";
    set obj.http.Access-Control-Allow-Methods = "POST, OPTIONS";
    set obj.http.Access-Control-Allow-Headers = "Content-Type";
    synthetic "";
    return (deliver);
}"""


def generate_rum_asset_fetch_vcl(shield_pop: str = "iad-va-us", faro_version: str | None = None) -> dict[str, str]:
    """Generate Phase 3 RUM asset fetch VCL snippets."""
    if faro_version is not None:
        _assert_faro_version_safe(faro_version)

    snippets = {
        RUM_ASSET_FETCH_NAME: _generate_asset_fetch_vcl(shield_pop, faro_version),
        RUM_SIGV4_SIGN_NAME: _generate_sigv4_sign_vcl(faro_version),
    }
    if faro_version is not None:
        snippets[RUM_FARO_FETCH_NAME] = _generate_faro_fetch_vcl()
    return snippets


def is_mock_mode() -> bool:
    """Single-source check the gated callers read on every request."""
    return mock_mode_enabled("FASTLY_MOCK_MODE") or mock_mode_enabled("FASTLY_API_MOCK")


def api_key_or_mock(key: str) -> str:
    """``key`` unchanged, or a placeholder in FASTLY_MOCK_MODE when it is empty."""
    return key or ("mock-api-key" if is_mock_mode() else key)


def _service_id_from_path(path: str) -> str:
    m = re.match(r"^/service/([^/]+)", path)
    return m.group(1) if m else "mock-svc-id"


def _version_from_path(path: str) -> int:
    m = re.search(r"/version/(\d+)", path)
    return int(m.group(1)) if m else 1


def mock_response(method: str, path: str, body: dict | None = None) -> Any:
    """Return a canned response for the given Fastly endpoint."""
    if path == "/tokens/self" and method == "GET":
        return {
            "id": "mock-token-id",
            "user_id": "mock-user",
            "scope": "global",
            "customer_id": "mock-customer",
            "services": [],
        }

    if path == "/current_user" and method == "GET":
        return {"id": "mock-user", "role": "superuser", "limit_services": False}

    if path == "/service" and method == "POST":
        return {"id": "mock-svc-id", "name": (body or {}).get("name", "mock"), "version": 1}

    if path == "/service" and method == "GET":
        return []

    if re.fullmatch(r"/service/[^/]+", path) and method in ("GET", "PUT", "DELETE"):
        return {
            "id": _service_id_from_path(path),
            "version": 1,
            "customer_id": "mock-customer",
        }

    if method == "GET" and re.search(r"^/service/[^/]+/version$", path):
        return [{"number": 1, "active": True}]

    if method == "GET" and re.search(r"^/service/[^/]+/version/active$", path):
        return {"number": 1, "active": True}

    if method == "GET" and "/version/" in path:
        if path.endswith(("/logging/fos", "/snippet", "/condition", "/domain", "/backend", "/vcl")):
            return []

    if "/version/" in path and "/activate" in path:
        return {"number": _version_from_path(path), "active": True}

    if "/version/" in path and "/validate" in path:
        return {"status": "ok", "errors": []}

    if "/version/" in path and path.endswith("/clone"):
        return {"number": _version_from_path(path) + 1}

    if "/domain" in path:
        return {"name": (body or {}).get("name", "mock.example"), "service_id": _service_id_from_path(path)}

    if "/backend" in path:
        return {"name": (body or {}).get("name", "fos_origin"), "address": "mock.example"}

    if "/snippet" in path:
        return {"id": "mock-snippet-id", "name": (body or {}).get("name", "mock_snippet")}

    if "/logging/" in path:
        return {"name": (body or {}).get("name", "mock-logger"), "version": _version_from_path(path)}

    if "/dictionary" in path:
        return {"id": "mock-dict-id", "name": (body or {}).get("name", "mock_dict")}

    if "/acl" in path:
        return {"id": "mock-acl-id", "name": (body or {}).get("name", "mock_acl")}

    if "/condition" in path:
        return {"name": (body or {}).get("name", "mock_condition"), "statement": (body or {}).get("statement", "")}

    if "/vcl" in path:
        return {"name": (body or {}).get("name", "main"), "content": (body or {}).get("content", "")}

    if re.search(r"/version(?:/\d+)?$", path) and method == "POST":
        return {"number": _version_from_path(path)}

    if "/object-storage/access-keys" in path:
        if method == "POST":
            return {
                "access_key": "AKIA_MOCK",
                "secret_key": "SECRET_MOCK",  # gitleaks:allow — canned mock secret, not real
                "description": (body or {}).get("description", "fos-log-analysis-mock"),
            }
        if method == "DELETE":
            return {}
        if method == "GET":
            return {"data": []}

    if "/object-storage/buckets" in path:
        if method == "POST":
            return {"data": {"id": "mock-bucket-id", "attributes": {"name": (body or {}).get("name", "mock-bucket")}}}
        if method == "GET":
            return {"data": []}

    if method == "GET" and path.startswith("/metrics/v2/platform/"):
        return {"data": [], "meta": {}}

    return {"ok": True}


API_BASE = "https://api.fastly.com"
RT_BASE = "https://rt.fastly.com"

_RETRYABLE_HTTP_CODES = (429, 500, 502, 503, 504)
RETRY_AFTER_CAP_S = 30.0
_HTTP_LIMITS = httpx.Limits(max_connections=32, max_keepalive_connections=16, keepalive_expiry=60.0)
_CLIENT_LOCK = threading.Lock()
_HTTP_CLIENT: httpx.Client | None = None
_HTTP_CLIENT_PID: int | None = None
_ATEXIT_REGISTERED = False


class _NoCookiesPolicy(http.cookiejar.DefaultCookiePolicy):
    def set_ok(self, cookie: Any, request: Any) -> bool:
        return False

    def return_ok(self, cookie: Any, request: Any) -> bool:
        return False


def _get_http_client() -> httpx.Client:
    global _HTTP_CLIENT, _HTTP_CLIENT_PID, _ATEXIT_REGISTERED
    pid = os.getpid()
    with _CLIENT_LOCK:
        if _HTTP_CLIENT is None or _HTTP_CLIENT.is_closed or _HTTP_CLIENT_PID != pid:
            if _HTTP_CLIENT is not None and not _HTTP_CLIENT.is_closed and _HTTP_CLIENT_PID == pid:
                _HTTP_CLIENT.close()
            _HTTP_CLIENT = make_client(
                timeout=30.0,
                follow_redirects=True,
                trust_env=True,
                verify=True,
                limits=_HTTP_LIMITS,
                # Keep requests stateless like urllib so cookies never cross tokens/tenants.
                cookies=http.cookiejar.CookieJar(policy=_NoCookiesPolicy()),
            )
            _HTTP_CLIENT_PID = pid
        if not _ATEXIT_REGISTERED:
            atexit.register(close_http_client)
            _ATEXIT_REGISTERED = True
        return _HTTP_CLIENT


def close_http_client() -> None:
    """Close and clear the shared Fastly API HTTP client."""
    global _HTTP_CLIENT, _HTTP_CLIENT_PID
    with _CLIENT_LOCK:
        client = _HTTP_CLIENT
        _HTTP_CLIENT = None
        _HTTP_CLIENT_PID = None
    if client is not None and not client.is_closed:
        client.close()


def _is_retryable_fastly_error(exc: BaseException) -> bool:
    if isinstance(exc, httpx.HTTPStatusError):
        return exc.response.status_code in _RETRYABLE_HTTP_CODES
    return isinstance(exc, (httpx.TransportError, ConnectionError, TimeoutError))


def parse_retry_after(value: str | None) -> float | None:
    """Parse a ``Retry-After`` header given as delay-seconds, clamped to ``[0, RETRY_AFTER_CAP_S]``."""
    if not value:
        return None
    try:
        seconds = float(value.strip())
    except ValueError:
        return None
    if seconds != seconds or seconds < 0:
        return None
    return min(seconds, RETRY_AFTER_CAP_S)


def _wait_strategy(method: str) -> Callable[[tenacity.RetryCallState], float]:
    """Default jittered backoff, except that GET retries honor a 429/503 ``Retry-After``."""
    default = tenacity.wait_exponential(multiplier=1, min=1, max=8) + tenacity.wait_random(min=0, max=2)

    def _wait(retry_state: tenacity.RetryCallState) -> float:
        if method.upper() == "GET" and retry_state.outcome is not None:
            exc = retry_state.outcome.exception()
            if isinstance(exc, httpx.HTTPStatusError) and exc.response.status_code in (429, 503):
                hinted = parse_retry_after(exc.response.headers.get("Retry-After"))
                if hinted is not None:
                    return hinted
        return default(retry_state)

    return _wait


def _request(method, path, *, data, headers, expect_empty, max_retries, timeout, base=API_BASE):
    try:
        from backend.utils.telemetry import tracked_call

        telemetry_context = tracked_call(method, path, service="Fastly API")
    except ImportError:
        telemetry_context = None

    def _do_call():
        url = base + path

        try:
            for attempt in tenacity.Retrying(
                retry=tenacity.retry_if_exception(_is_retryable_fastly_error),
                stop=tenacity.stop_after_attempt(max_retries + 1),
                wait=_wait_strategy(method),
                sleep=lambda s: time.sleep(s),
                reraise=True,
            ):
                with attempt:
                    client = _get_http_client()
                    resp = client.request(method, url, content=data, headers=headers, timeout=timeout)
                    resp.raise_for_status()
                    raw = resp.content.decode()
                    if expect_empty or not raw.strip():
                        return {}
                    return json.loads(raw)
        except httpx.HTTPStatusError as exc:
            body_text = exc.response.content.decode(errors="replace")
            raise RuntimeError(f"HTTP {exc.response.status_code} {method} {path}\n    {body_text}") from exc
        except (httpx.TransportError, ConnectionError, TimeoutError) as exc:
            raise RuntimeError(f"Network error on {method} {path}: {exc}") from exc

    if telemetry_context:
        with telemetry_context:
            return _do_call()
    return _do_call()


def is_fastly_auth_error(exc: BaseException) -> bool:
    """Return True when a Fastly client exception represents HTTP 401/403 auth failure."""
    msg = str(exc)
    return "HTTP 401 " in msg or "HTTP 403 " in msg


def fastly(method, path, body=None, *, token, expect_empty=False, max_retries=3, timeout=30):
    """Make a Fastly API request and return parsed JSON."""
    if is_mock_mode():
        return mock_response(method, path, body)

    data = json.dumps(body).encode() if body is not None else None
    hdrs = {"Fastly-Key": token, "Accept": "application/json"}
    if data:
        hdrs["Content-Type"] = "application/json"

    return _request(
        method,
        path,
        data=data,
        headers=hdrs,
        expect_empty=expect_empty,
        max_retries=max_retries,
        timeout=timeout,
    )


def purge_surrogate_key_quietly(logging_service_id: str, token: str, log: logging.Logger) -> None:
    """Fire-and-forget ``rum-faro-sdk`` surrogate-key purge after a Faro bundle (re)upload.

    Purges on ``logging_service_id``, not the CDN service fronting FOS: ``Surrogate-Key: rum-faro-sdk``
    is set only by the RUM fetch-cache snippet deployed to the instrumented logging service. A missing
    service id/token or a purge failure never surfaces; the upload it follows already succeeded.
    """
    if not logging_service_id or not token:
        return
    try:
        fastly("POST", f"/service/{logging_service_id}/purge/rum-faro-sdk", token=token, expect_empty=True)
    except Exception:
        log.warning("Faro surrogate-key purge failed for %s (non-fatal)", logging_service_id, exc_info=True)


def fastly_raw(
    method,
    path,
    data: bytes,
    *,
    content_type: str,
    token,
    expect_empty=False,
    max_retries=3,
    timeout=60,
):
    """Make a Fastly API request with a RAW bytes body (not JSON)."""
    if is_mock_mode():
        try:
            body = json.loads(data.decode()) if data else None
        except Exception:
            body = None
        return mock_response(method, path, body)

    hdrs = {"Fastly-Key": token, "Accept": "application/json", "Content-Type": content_type}

    return _request(
        method,
        path,
        data=data,
        headers=hdrs,
        expect_empty=expect_empty,
        max_retries=max_retries,
        timeout=timeout,
    )


def fastly_rt(path, *, token, max_retries=0, timeout=10):
    """GET from the real-time analytics host (``rt.fastly.com``) and return parsed JSON."""
    if is_mock_mode():
        return mock_response("GET", path, None)

    return _request(
        "GET",
        path,
        data=None,
        headers={"Fastly-Key": token, "Accept": "application/json"},
        expect_empty=False,
        max_retries=max_retries,
        timeout=timeout,
        base=RT_BASE,
    )


_PLATFORM_GRANULARITIES = {
    "minute": "minutely",
    "minutely": "minutely",
    "hour": "hourly",
    "hourly": "hourly",
    "day": "daily",
    "daily": "daily",
}
_RFC3339_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})$")
_PLATFORM_METRICS_MAX_PAGES = 1000


def fastly_platform_metrics(
    *,
    entity_id: str | None,
    granularity: str,
    from_epoch: int,
    to_epoch: int,
    metrics: tuple[str, ...] | list[str],
    token: str,
    group_by: Literal["region", "datacenter"] | None = None,
    max_retries: int = 3,
    timeout: float = 30,
) -> dict[str, Any]:
    """Fetch and normalize all pages from Fastly Platform Metrics."""
    try:
        platform_granularity = _PLATFORM_GRANULARITIES[granularity]
    except KeyError as exc:
        raise ValueError(f"Unsupported Platform Metrics granularity: {granularity}") from exc
    if not metrics:
        raise ValueError("Platform Metrics requires at least one metric")
    if to_epoch <= from_epoch:
        raise ValueError("Platform Metrics end must be after start")
    if group_by is not None and group_by not in ("region", "datacenter"):
        raise ValueError("Unsupported Platform Metrics group_by")

    if entity_id is None:
        endpoint = f"/metrics/v2/platform/aggregate/{platform_granularity}"
    else:
        endpoint = f"/metrics/v2/platform/entities/{urllib.parse.quote(entity_id, safe='')}/{platform_granularity}"

    from_time = datetime.fromtimestamp(from_epoch, tz=UTC)
    to_time = datetime.fromtimestamp(to_epoch, tz=UTC)
    bucket_seconds = {"minutely": 60, "hourly": 3600, "daily": 86400}[platform_granularity]
    first_bucket = from_epoch - from_epoch % bucket_seconds
    last_bucket = ((to_epoch - 1) // bucket_seconds) * bucket_seconds
    params = {
        "from": from_time.isoformat(timespec="seconds").replace("+00:00", "Z"),
        "to": to_time.isoformat(timespec="seconds").replace("+00:00", "Z"),
        "metric": ",".join(metrics),
        "limit": "10000",
    }
    if group_by is not None:
        params["group_by"] = group_by
    records: list[dict[str, Any]] = []
    identities: set[tuple[int, str | None]] = set()
    cursors: set[str] = set()
    cursor: str | None = None
    meta: dict[str, Any] = {}

    for _ in range(_PLATFORM_METRICS_MAX_PAGES):
        page_params = dict(params)
        if cursor is not None:
            page_params["cursor"] = cursor
        query = urllib.parse.urlencode(page_params, quote_via=urllib.parse.quote, safe=",")
        page = fastly(
            "GET",
            f"{endpoint}?{query}",
            token=token,
            max_retries=max_retries,
            timeout=timeout,
        )
        if not isinstance(page, dict):
            raise RuntimeError("Platform Metrics returned a malformed response")
        page_records = page.get("data")
        if not isinstance(page_records, list):
            raise RuntimeError("Platform Metrics returned malformed data")
        page_meta = page.get("meta")
        if page_meta is not None:
            if not isinstance(page_meta, dict):
                raise RuntimeError("Platform Metrics returned malformed metadata")
            meta.update(page_meta)

        for record in page_records:
            if not isinstance(record, dict):
                raise RuntimeError("Platform Metrics returned a malformed record")
            timestamp = record.get("timestamp")
            if not isinstance(timestamp, str) or not _RFC3339_RE.fullmatch(timestamp):
                raise RuntimeError("Platform Metrics returned a malformed timestamp")
            parsed = parse_iso_utc(timestamp)
            if parsed is None:
                raise RuntimeError("Platform Metrics returned a malformed timestamp")
            epoch = int(parsed.timestamp())
            if epoch < first_bucket or epoch > last_bucket:
                raise RuntimeError("Platform Metrics returned an out-of-window timestamp")
            group: str | None = None
            if group_by is not None:
                group_value = record.get(group_by)
                if not isinstance(group_value, str) or not group_value.strip():
                    raise RuntimeError(f"Platform Metrics returned a malformed {group_by} group")
                group = group_value
            identity = (epoch, group)
            if identity in identities:
                raise RuntimeError("Platform Metrics returned a duplicate timestamp and group")
            identities.add(identity)
            records.append({**record, "start_time": epoch})

        next_cursor = page.get("next_cursor")
        if next_cursor is None or next_cursor == "":
            break
        if not isinstance(next_cursor, str):
            raise RuntimeError("Platform Metrics returned a malformed cursor")
        if next_cursor in cursors:
            raise RuntimeError("Platform Metrics returned a repeated cursor")
        cursors.add(next_cursor)
        cursor = next_cursor
    else:
        raise RuntimeError("Platform Metrics pagination exceeded the page limit")

    return {"status": "success", "data": records, "meta": meta}


PageStyle = Literal["cursor", "page", "link"]


def _next_path_from_link(link: str) -> str | None:
    """Reduce a ``links.next`` value to an API path, or ``None`` if it points off-host."""
    if link.startswith("/"):
        return link
    parsed = urllib.parse.urlsplit(link)
    if f"{parsed.scheme}://{parsed.netloc}" != API_BASE:
        return None
    return parsed.path + (f"?{parsed.query}" if parsed.query else "")


def fastly_paginate(
    path: str,
    *,
    token: str,
    style: PageStyle = "cursor",
    items_key: str = "data",
    params: dict[str, Any] | None = None,
    cursor_param: str = "cursor",
    next_cursor_path: tuple[str, ...] = ("meta", "next_cursor"),
    page_param: str = "page",
    per_page_param: str = "per_page",
    per_page: int = 100,
    max_pages: int = 1000,
    page_delay: float = 0.0,
    timeout: float = 30,
) -> Iterator[dict]:
    """GET every page of a list endpoint, yielding each parsed page body (reads only)."""
    base_params = dict(params or {})
    sep = "&" if "?" in path else "?"
    seen: set[str] = set()
    cursor: str | None = None
    page_no = 1
    next_path: str | None = None

    for _ in range(max_pages):
        if style == "link" and next_path is not None:
            request_path = next_path
        else:
            q = dict(base_params)
            if style == "cursor" and cursor:
                q[cursor_param] = cursor
            elif style == "page":
                q[page_param] = page_no
                q[per_page_param] = per_page
            query = urllib.parse.urlencode(q, quote_via=urllib.parse.quote, safe="")
            request_path = path + (sep + query if query else "")

        page = fastly("GET", request_path, token=token, timeout=timeout)
        yield page

        if style == "cursor":
            node: Any = page
            for key in next_cursor_path:
                node = node.get(key) if isinstance(node, dict) else None
            if node is None or node == "":
                return
            if not isinstance(node, str):
                raise RuntimeError("Fastly pagination returned a malformed cursor")
            if node in seen:
                raise RuntimeError("Fastly pagination cursor repeated")
            seen.add(node)
            cursor = node
        elif style == "page":
            items = page.get(items_key) if isinstance(page, dict) else None
            if not items or len(items) < per_page:
                return
            page_no += 1
        else:
            link = (page.get("links") or {}).get("next") if isinstance(page, dict) else None
            if not link or not isinstance(link, str):
                return
            next_path = _next_path_from_link(link)
            if next_path is None:
                raise RuntimeError("Fastly pagination returned an off-host next link")
            if next_path in seen:
                raise RuntimeError("Fastly pagination next link repeated")
            seen.add(next_path)

        if page_delay:
            time.sleep(page_delay)
    else:
        raise RuntimeError(f"Fastly pagination truncated at max_pages={max_pages}")


def _count(value: Any) -> int:
    try:
        return int(value or 0)
    except (TypeError, ValueError):
        return 0


Count = Annotated[int, BeforeValidator(_count)]
OptInt = Annotated[int | None, BeforeValidator(_opt_int)]


class _Tolerant(BaseModel):
    model_config = ConfigDict(extra="allow")


class StatsRecord(_Tolerant):
    """One normalized Platform Metrics time bucket."""

    start_time: OptInt = None
    requests: Count = 0
    edge_requests: Count = 0
    object_storage_class_a_operations_count: Count = 0
    object_storage_class_b_operations_count: Count = 0
    object_storage: Any = None

    def fos_ops(self) -> tuple[int, int]:
        a = self.object_storage_class_a_operations_count
        b = self.object_storage_class_b_operations_count
        if a or b:
            return a, b
        sub = self.object_storage
        if isinstance(sub, dict):
            return _count(sub.get("class_a_operations_count")), _count(sub.get("class_b_operations_count"))
        return 0, 0


class StatsResponse(_Tolerant):
    data: list[StatsRecord] = Field(default_factory=list)

    @field_validator("data", mode="before")
    @classmethod
    def _null_data_is_empty(cls, v: Any) -> Any:
        return [] if v is None else v


class NgwafWorkspace(_Tolerant):
    id: str | None = None
    name: str | None = None
    attributes: dict[str, Any] | None = None

    def display_name(self) -> str | None:
        return self.name or (self.attributes or {}).get("name") or self.id


class NgwafWorkspacesResponse(_Tolerant):
    """``GET /ngwaf/v1/workspaces``: list under ``data`` (current) or ``workspaces`` (legacy)."""

    data: list[NgwafWorkspace] | None = None
    workspaces: list[NgwafWorkspace] | None = None

    def workspaces_list(self) -> list[dict[str, str | None]]:
        items = self.data if self.data is not None else (self.workspaces or [])
        return [{"id": w.id, "name": w.display_name()} for w in items]


def get_active_version(service_id: str, token: str) -> int | None:
    info = get_active_version_info(service_id, token)
    return info["number"] if info else None


def get_active_version_info(
    service_id: str, token: str, *, timeout: int | None = 8, max_retries: int | None = 1
) -> dict | None:
    """Return the active version's number + timestamps for a service."""
    extra_kwargs: dict[str, int] = {}
    if timeout is not None:
        extra_kwargs["timeout"] = timeout
    if max_retries is not None:
        extra_kwargs["max_retries"] = max_retries
    for path in (f"/service/{service_id}/version/active", f"/service/{service_id}/version"):
        try:
            res = fastly("GET", path, token=token, **extra_kwargs)
            candidates = [res] if isinstance(res, dict) else (res if isinstance(res, list) else [])
            for v in candidates:
                if isinstance(v, dict) and v.get("active"):
                    return {
                        "number": int(v["number"]),
                        "updated_at": v.get("updated_at"),
                        "created_at": v.get("created_at"),
                    }
        except RuntimeError:
            pass
    return None


def get_generated_vcl(
    service_id: str, version: int, token: str, *, timeout: int | None = 8, max_retries: int | None = 0
) -> str | None:
    """Return the fully-compiled (generated) VCL for a service version, or None."""
    extra_kwargs: dict[str, int] = {}
    if timeout is not None:
        extra_kwargs["timeout"] = timeout
    if max_retries is not None:
        extra_kwargs["max_retries"] = max_retries
    try:
        result = fastly("GET", f"/service/{service_id}/version/{version}/generated_vcl", token=token, **extra_kwargs)
    except RuntimeError:
        return None
    content = result.get("content") if isinstance(result, dict) else None
    return content or None


def find_service_by_name(name: str, token: str) -> dict | None:
    try:
        return next((s for s in fastly("GET", "/service", token=token) if s.get("name") == name), None)
    except RuntimeError:
        return None


def find_condition(name: str, service_id: str, version: int, token: str) -> dict | None:
    try:
        conditions = fastly("GET", f"/service/{service_id}/version/{version}/condition", token=token)
        return next((c for c in conditions if c.get("name") == name), None)
    except RuntimeError:
        return None


def ensure_condition(name: str, statement: str, type: str, service_id: str, version: int, token: str) -> dict:
    payload = {"name": name, "statement": statement, "type": type}
    existing = find_condition(name, service_id, version, token)
    if existing:
        if existing.get("statement") == statement and existing.get("type") == type:
            return existing
        encoded_name = urllib.parse.quote(name, safe="")
        return fastly("PUT", f"/service/{service_id}/version/{version}/condition/{encoded_name}", payload, token=token)
    return fastly("POST", f"/service/{service_id}/version/{version}/condition", payload, token=token)


def list_log_endpoints(service_id: str, version: int, token: str) -> dict[str, str]:
    """Map each native FOS logging endpoint name on a version to its endpoint type."""
    found: dict[str, str] = {}
    try:
        items = fastly("GET", f"/service/{service_id}/version/{version}/logging/fos", token=token)
    except RuntimeError:
        return found
    for item in items if isinstance(items, list) else []:
        found.setdefault(item["name"], "fos")
    return found


def get_log_endpoint(service_id: str, version: int, name: str, token: str) -> dict:
    """Read a native FOS logging endpoint by name."""
    encoded = urllib.parse.quote(name, safe="")
    return fastly("GET", f"/service/{service_id}/version/{version}/logging/fos/{encoded}", token=token)


def logging_endpoint_role_error(token: str) -> str | None:
    """Explain why ``token`` can't manage a logging endpoint, or return None when it can.

    Fastly requires Engineer with access to all services, or Superuser, to create
    a native FOS logging endpoint (Engineers can also create the CDN service and
    Object Storage keys); this mirrors the Cloud install's token check.
    """
    try:
        info = fastly("GET", "/tokens/self", token=token)
        if info.get("user_id"):
            user = fastly("GET", "/current_user", token=token)
            role = user.get("role") or ""
            if role == "superuser" or (role == "engineer" and user.get("limit_services") is False):
                return None
            if role == "engineer":
                return "Token belongs to an Engineer limited to some services; use an Engineer with all-services access, or Superuser."
        else:
            role = info.get("role") or ""
            if not role and info.get("id"):
                role = fastly("GET", f"/automation-tokens/{info['id']}", token=token).get("role") or ""
            if role in ("engineer", "superuser"):
                return None
    except RuntimeError as exc:
        return f"Could not verify the token's role with Fastly: {exc}"
    return f"Token role {role or 'unknown'!r} can't add the logging endpoint; use an Engineer with all-services access, or Superuser."


def list_vcl_snippets(service_id: str, version: int, token: str) -> list[str]:
    try:
        return [r["name"] for r in fastly("GET", f"/service/{service_id}/version/{version}/snippet", token=token)]
    except RuntimeError:
        return []


def ensure_vcl_snippet(
    name: str, type: str, content: str, priority: int, service_id: str, version: int, token: str
) -> dict:
    payload = {"name": name, "type": type, "content": content, "priority": priority, "dynamic": 0}
    try:
        for s in fastly("GET", f"/service/{service_id}/version/{version}/snippet", token=token):
            if s.get("name") == name:
                if s.get("type") == type and s.get("content") == content and int(s.get("priority", 100)) == priority:
                    return s
                encoded_name = urllib.parse.quote(name, safe="")
                return fastly(
                    "PUT", f"/service/{service_id}/version/{version}/snippet/{encoded_name}", payload, token=token
                )
    except RuntimeError:
        pass
    return fastly("POST", f"/service/{service_id}/version/{version}/snippet", payload, token=token)
