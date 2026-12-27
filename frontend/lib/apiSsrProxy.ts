import type { IncomingMessage } from "node:http";
import { timingSafeStringEqual } from "./networkTrust";
import { isLoopbackIpLiteral, isRawSocketUntrustedRequest } from "@/lib/rawSocketGuard";
import { DEBUG_RESPONSES_COOKIE } from "@/lib/utils";

const HOP_BY_HOP_HEADERS = new Set([
  "connection",
  "keep-alive",
  "proxy-authenticate",
  "proxy-authorization",
  "te",
  "trailers",
  "transfer-encoding",
  "upgrade",
]);
const STRIPPED_FORWARDED_HEADERS = new Set([
  "fastly-client-ip",
  "true-client-ip",
  "x-real-ip",
  "forwarded",
  "x-remote-analyst",
  "x-fla-frontend-proxy",
  "x-fla-raw-untrusted",
  "x-admin-gateway-token",
  "x-fla-admin-gateway",
  "x-forwarded-for",
  "x-proxied-by-caddy",
  "x-fla-public-gateway",
]);
const STRIPPED_PUBLIC_RESPONSE_HEADERS = new Set([
  "x-service-id",
  "x-fos-bucket",
  "x-fos-bucket-name",
  "x-upstream-host",
  "x-backend-host",
  "x-served-by",
  "x-edgecompute-host",
]);
const INTERNAL_HOST_LEAK_RE = /\.edgecompute\.app(?:[:/\s]|$)/i;
const IDEMPOTENT_METHODS = new Set(["GET", "HEAD", "OPTIONS"]);
const SSR_TIMEOUT_MS = 5000;
const UPSTREAM_HEADERS_TIMEOUT_MS = 90_000;

function sanitizeForwardedFor(raw: string | null): string | null {
  if (!raw) return null;
  const netMod = process.getBuiltinModule("node:net") as typeof import("node:net") | undefined;
  const checkIp = netMod?.isIP;
  const kept: string[] = [];
  for (const token of raw.split(",")) {
    const candidate = token.trim();
    if (!candidate) continue;
    if (checkIp ? checkIp(candidate) === 0 : !/^[0-9a-fA-F:.]+$/.test(candidate)) continue;
    if (isLoopbackIpLiteral(candidate)) continue;
    kept.push(candidate);
  }
  return kept.length > 0 ? kept.join(", ") : null;
}

let _ssrHttpAgent: import("node:http").Agent | undefined;
let _ssrHttpsAgent: import("node:https").Agent | undefined;

function getSsrTransport(protocol: string): {
  request: typeof import("node:http").request;
  agent: import("node:http").Agent;
} {
  if (protocol === "https:") {
    const mod = process.getBuiltinModule("node:https") as typeof import("node:https") | undefined;
    if (!mod?.request || !mod?.Agent) throw new Error("Node HTTPS module unavailable in browser runtime");
    if (!_ssrHttpsAgent) {
      _ssrHttpsAgent = new mod.Agent({ keepAlive: true, maxSockets: 32, keepAliveMsecs: 30_000 });
    }
    return {
      request: mod.request as unknown as typeof import("node:http").request,
      agent: _ssrHttpsAgent,
    };
  }
  const mod = process.getBuiltinModule("node:http") as typeof import("node:http") | undefined;
  if (!mod?.request || !mod?.Agent) throw new Error("Node HTTP module unavailable in browser runtime");
  if (!_ssrHttpAgent) {
    _ssrHttpAgent = new mod.Agent({ keepAlive: true, maxSockets: 32, keepAliveMsecs: 30_000 });
  }
  return { request: mod.request, agent: _ssrHttpAgent };
}

function getNodeRequestFn(protocol: string) {
  return getSsrTransport(protocol).request;
}

function apiProxyTarget(): string {
  return (process.env.API_PROXY_URL || "http://caddy:80").replace(/\/+$/, "");
}

function isBenignDisconnectError(err: unknown): boolean {
  if (!err || typeof err !== "object") return false;
  const code = (err as NodeJS.ErrnoException).code;
  const message = (err as Error).message || "";
  return (
    code === "ECONNRESET" ||
    code === "EPIPE" ||
    code === "ERR_STREAM_PREMATURE_CLOSE" ||
    code === "ABORT_ERR" ||
    message.includes("aborted") ||
    message.includes("socket hang up")
  );
}

function refusalToResponse(refusal: string): Response {
  const headers = { "Cache-Control": "private, no-store" };
  if (refusal === "invalid admin gateway credential") {
    return Response.json({ error: "admin_gateway_invalid", detail: refusal }, { status: 401, headers });
  }
  if (refusal === "cross-origin admin gateway request" || refusal === "cross-origin local admin request") {
    return Response.json({ error: "admin_origin_not_allowed", detail: refusal }, { status: 403, headers });
  }
  if (refusal === "authenticated admin gateway required") {
    return Response.json({ error: "admin_gateway_required", detail: refusal }, { status: 403, headers });
  }
  return Response.json({ error: "host_not_allowed", detail: refusal }, { status: 400, headers });
}

function buildUpstreamHeaders(
  request: Request,
  targetUrl: URL,
): { headers: Record<string, string>; isAdmin: boolean; refusal: string | null } {
  const reqUrl = new URL(request.url);
  const effectiveHost = request.headers.get("host") || reqUrl.host;
  const { admin, gatewayAuthenticated, refusal } = classifySsrRequest({
    get: (name: string) => (name.toLowerCase() === "host" ? effectiveHost : request.headers.get(name)),
  });
  if (refusal) {
    return { headers: {}, isAdmin: false, refusal };
  }
  const out: Record<string, string> = {};
  request.headers.forEach((value, key) => {
    const lower = key.toLowerCase();
    if (
      !HOP_BY_HOP_HEADERS.has(lower) &&
      !STRIPPED_FORWARDED_HEADERS.has(lower) &&
      lower !== "host" &&
      lower !== "content-length" &&
      lower !== "accept-encoding"
    ) {
      out[key] = value;
    }
  });
  const proxiedByCaddy =
    Boolean(request.headers.get("x-proxied-by-caddy")?.trim()) ||
    Boolean(request.headers.get("x-fla-public-gateway")?.trim());
  if (proxiedByCaddy || gatewayAuthenticated) {
    const sanitizedXff = sanitizeForwardedFor(request.headers.get("x-forwarded-for"));
    if (sanitizedXff) out["x-forwarded-for"] = sanitizedXff;
  }
  // Next strips Content-Encoding from route-handler responses, so a compressed upstream body would reach the browser undecoded.
  out["accept-encoding"] = "identity";
  if (gatewayAuthenticated) {
    out["x-admin-gateway-token"] = process.env.ADMIN_GATEWAY_SECRET || "";
    out["host"] = effectiveHost || targetUrl.host;
  } else if (!admin) {
    out["x-fla-frontend-proxy"] = "1";
    out["x-remote-analyst"] = "1";
    if (!out["origin"]) out["origin"] = reqUrl.origin;
    out["host"] = effectiveHost || targetUrl.host;
  } else {
    const method = (request.method || "GET").toUpperCase();
    const mutating = !IDEMPOTENT_METHODS.has(method);
    const fetchSite = (request.headers.get("sec-fetch-site") || "").trim().toLowerCase();
    const origin = request.headers.get("origin");
    const expectedOrigin = `${reqUrl.protocol}//${effectiveHost.toLowerCase()}`;
    const wrongOrigin = origin !== null && origin.toLowerCase() !== expectedOrigin;
    if (mutating && (fetchSite === "cross-site" || fetchSite === "same-site" || wrongOrigin)) {
      return { headers: {}, isAdmin: false, refusal: "cross-origin local admin request" };
    }
    out["host"] = targetUrl.host;
    // Rewrite verified same-origin browser headers to the upstream origin so the backend's local CSRF check accepts the proxied hop.
    delete out["sec-fetch-site"];
    if (origin !== null) {
      out["origin"] = targetUrl.origin;
    } else {
      delete out["origin"];
    }
  }
  out["connection"] = "close";
  return { headers: out, isAdmin: admin, refusal: null };
}

function sendUpstreamOnce(
  targetUrl: URL,
  method: string,
  headers: Record<string, string>,
  bodyBuffer: Buffer | undefined,
  signal: AbortSignal | undefined,
  isAdmin: boolean,
  timeoutMs: number,
): Promise<Response> {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) {
      resolve(new Response(null, { status: 499 }));
      return;
    }
    const lib = getNodeRequestFn(targetUrl.protocol);
    let settledHeaders = false;
    const upstreamReq = lib(
      {
        hostname: targetUrl.hostname,
        port: targetUrl.port || (targetUrl.protocol === "https:" ? 443 : 80),
        path: `${targetUrl.pathname}${targetUrl.search}`,
        method,
        headers,
        agent: false,
        timeout: timeoutMs,
      },
      (upstreamRes: IncomingMessage) => {
        settledHeaders = true;
        const status = upstreamRes.statusCode || 502;
        const resHeaders = new Headers();
        for (const [rawKey, rawVal] of Object.entries(upstreamRes.headers)) {
          if (rawVal === undefined) continue;
          const lower = rawKey.toLowerCase();
          if (HOP_BY_HOP_HEADERS.has(lower)) continue;
          if (!isAdmin && STRIPPED_PUBLIC_RESPONSE_HEADERS.has(lower)) continue;
          if (lower === "set-cookie") {
            for (const c of Array.isArray(rawVal) ? rawVal : [String(rawVal)]) resHeaders.append("set-cookie", c);
            continue;
          }
          const joined = Array.isArray(rawVal) ? rawVal.join(", ") : String(rawVal);
          if (!isAdmin && INTERNAL_HOST_LEAK_RE.test(joined)) continue;
          resHeaders.set(rawKey, joined);
        }
        if (method === "HEAD" || status === 204 || status === 205 || status === 304) {
          upstreamRes.resume();
          resolve(new Response(null, { status, statusText: upstreamRes.statusMessage, headers: resHeaders }));
          return;
        }
        let streamClosed = false;
        let responseComplete = false;
        const expectedLength = Number(upstreamRes.headers["content-length"]);
        let receivedLength = 0;
        const closeCleanly = (controller: ReadableStreamDefaultController<Uint8Array>) => {
          if (streamClosed) return;
          streamClosed = true;
          try {
            controller.close();
          } catch {
          }
        };
        const stream = new ReadableStream<Uint8Array>({
          start(controller) {
            upstreamRes.on("data", (chunk: Buffer) => {
              if (streamClosed) return;
              receivedLength += chunk.byteLength;
              try {
                controller.enqueue(new Uint8Array(chunk));
              } catch {
                streamClosed = true;
                upstreamReq.destroy();
              }
            });
            upstreamRes.on("end", () => {
              const lengthMatches =
                !Number.isFinite(expectedLength) || expectedLength < 0 || receivedLength === expectedLength;
              responseComplete = upstreamRes.complete && lengthMatches;
              if (responseComplete) closeCleanly(controller);
              else {
                streamClosed = true;
                try {
                  controller.error(new Error("Upstream response ended before the declared content length"));
                } catch {
                }
              }
            });
            upstreamRes.on("close", () => {
              const hasDeclaredLength = Number.isFinite(expectedLength) && expectedLength >= 0;
              if (hasDeclaredLength && !responseComplete) {
                streamClosed = true;
                try {
                  controller.error(new Error("Upstream response closed before completion"));
                } catch {
                }
                return;
              }
              closeCleanly(controller);
            });
            upstreamRes.on("error", (err) => {
              const declaredLengthIncomplete =
                Number.isFinite(expectedLength) &&
                expectedLength >= 0 &&
                receivedLength !== expectedLength;
              if ((isBenignDisconnectError(err) || signal?.aborted) && !declaredLengthIncomplete) {
                closeCleanly(controller);
                return;
              }
              if (!streamClosed) {
                streamClosed = true;
                try {
                  controller.error(err);
                } catch {
                }
              }
            });
          },
          cancel() {
            streamClosed = true;
            upstreamRes.destroy();
            upstreamReq.destroy();
          },
        });
        resolve(new Response(stream, { status, statusText: upstreamRes.statusMessage, headers: resHeaders }));
      },
    );
    const onAbort = () => {
      upstreamReq.destroy();
      if (!settledHeaders) {
        settledHeaders = true;
        resolve(new Response(null, { status: 499 }));
      }
    };
    signal?.addEventListener("abort", onAbort, { once: true });
    upstreamReq.on("timeout", () => {
      upstreamReq.destroy();
      signal?.removeEventListener("abort", onAbort);
      if (!settledHeaders) {
        settledHeaders = true;
        resolve(new Response(JSON.stringify({ error: "Upstream request timed out" }), {
          status: 504,
          headers: { "content-type": "application/json" }
        }));
      }
    });
    upstreamReq.on("close", () => signal?.removeEventListener("abort", onAbort));
    upstreamReq.on("error", (err) => {
      if (settledHeaders) return;
      settledHeaders = true;
      if (signal?.aborted) {
        resolve(new Response(null, { status: 499 }));
        return;
      }
      reject(err);
    });
    if (bodyBuffer && bodyBuffer.byteLength > 0) upstreamReq.write(bodyBuffer);
    upstreamReq.end();
  });
}

export async function proxyUpstreamRequest(request: Request, headersTimeoutMs: number = UPSTREAM_HEADERS_TIMEOUT_MS): Promise<Response> {
  const reqUrl = new URL(request.url);
  const targetUrl = new URL(`${apiProxyTarget()}${reqUrl.pathname}${reqUrl.search}`);
  const { headers, isAdmin, refusal } = buildUpstreamHeaders(request, targetUrl);
  if (refusal) {
    return refusalToResponse(refusal);
  }
  const method = (request.method || "GET").toUpperCase();
  let bodyBuffer: Buffer | undefined;
  if (method !== "GET" && method !== "HEAD") {
    const ab = await request.arrayBuffer();
    if (ab.byteLength > 0) {
      bodyBuffer = Buffer.from(ab);
      headers["content-length"] = String(bodyBuffer.byteLength);
    }
  }
  try {
    return await sendUpstreamOnce(targetUrl, method, headers, bodyBuffer, request.signal, isAdmin, headersTimeoutMs);
  } catch (firstErr) {
    const code = (firstErr as NodeJS.ErrnoException | undefined)?.code;
    if (IDEMPOTENT_METHODS.has(method) && !request.signal?.aborted && (code === "ECONNRESET" || code === "EPIPE")) {
      try {
        return await sendUpstreamOnce(targetUrl, method, headers, bodyBuffer, request.signal, isAdmin, headersTimeoutMs);
      } catch (retryErr) {
        if (isBenignDisconnectError(retryErr) && request.signal?.aborted) return new Response(null, { status: 499 });
        return Response.json(
          { detail: "Upstream service unavailable" },
          { status: 502, headers: { "Cache-Control": "private, no-store" } },
        );
      }
    }
    if (isBenignDisconnectError(firstErr) && request.signal?.aborted) return new Response(null, { status: 499 });
    return Response.json(
      { detail: "Upstream service unavailable" },
      { status: 502, headers: { "Cache-Control": "private, no-store" } },
    );
  }
}

function isLoopbackHost(host: string): boolean {
  const bare = host.startsWith("[") ? host.slice(1, host.indexOf("]")) : host.split(":", 1)[0];
  const lc = bare.toLowerCase();
  return lc === "localhost" || lc === "127.0.0.1" || lc === "::1";
}

function hasNonEmptyHeader(headerBag: Pick<Headers, "get">, name: string): boolean {
  const v = headerBag.get(name);
  return Boolean(v && v.trim() !== "");
}

function hasExternalForwardedFor(headerBag: Pick<Headers, "get">): boolean {
  const raw = headerBag.get("x-forwarded-for");
  if (!raw || raw.trim() === "") return false;
  const trimmed = raw.trim();
  // Next.js `next start` injects a single loopback x-forwarded-for (e.g. `127.0.0.1`
  // or `::1` or `::ffff:127.0.0.1`) on local loopback requests. Mirror the backend's
  // `is_request_remote()` rule: any multi-hop chain or non-loopback IP is external.
  return trimmed.includes(",") || !isLoopbackIpLiteral(trimmed);
}

export function classifySsrRequest(headerBag: Pick<Headers, "get">): {
  admin: boolean;
  gatewayAuthenticated: boolean;
  refusal: string | null;
} {
  const proxiedByCaddy =
    hasNonEmptyHeader(headerBag, "x-proxied-by-caddy") ||
    hasNonEmptyHeader(headerBag, "x-fla-public-gateway");
  const rawSocketUntrusted = isRawSocketUntrustedRequest(headerBag);
  const hasExternalProxyEvidence =
    proxiedByCaddy ||
    rawSocketUntrusted ||
    hasNonEmptyHeader(headerBag, "x-fla-frontend-proxy") ||
    hasNonEmptyHeader(headerBag, "x-remote-analyst") ||
    hasExternalForwardedFor(headerBag) ||
    hasNonEmptyHeader(headerBag, "fastly-client-ip") ||
    hasNonEmptyHeader(headerBag, "true-client-ip") ||
    hasNonEmptyHeader(headerBag, "x-real-ip") ||
    hasNonEmptyHeader(headerBag, "forwarded");
  const inboundHost = headerBag.get("host");
  const gatewayToken = headerBag.get("x-admin-gateway-token") ?? headerBag.get("x-fla-admin-gateway");
  const gatewaySecret = process.env.ADMIN_GATEWAY_SECRET || "";
  const gatewayAuthenticated =
    !proxiedByCaddy &&
    !rawSocketUntrusted &&
    !hasNonEmptyHeader(headerBag, "x-fla-frontend-proxy") &&
    !hasNonEmptyHeader(headerBag, "x-remote-analyst") &&
    gatewaySecret.length >= 32 &&
    timingSafeStringEqual(gatewayToken || "", gatewaySecret);
  let refusal: string | null = null;
  if (gatewayToken !== null && !gatewayAuthenticated) {
    refusal = "invalid admin gateway credential";
  } else if (gatewayAuthenticated && !inboundHost) {
    refusal = "admin gateway request without Host";
  } else if (
    gatewayAuthenticated &&
    (headerBag.get("sec-fetch-site") === "cross-site" ||
      (headerBag.get("origin") !== null &&
        headerBag.get("origin")?.toLowerCase() !== `https://${inboundHost?.toLowerCase()}`))
  ) {
    refusal = "cross-origin admin gateway request";
  } else if (!gatewayAuthenticated && hasExternalProxyEvidence) {
    return { admin: false, gatewayAuthenticated: false, refusal: null };
  } else if (process.env.ADMIN_GATEWAY_REQUIRED === "1" && !gatewayAuthenticated) {
    refusal = "authenticated admin gateway required";
  } else if (!gatewayAuthenticated && (!inboundHost || !isLoopbackHost(inboundHost))) {
    refusal = `no X-Proxied-By-Caddy marker and non-loopback/absent Host=${inboundHost ?? "<none>"}`;
  }
  return {
    admin: !refusal && (gatewayAuthenticated || !hasExternalProxyEvidence),
    gatewayAuthenticated: !refusal && gatewayAuthenticated,
    refusal,
  };
}

export interface SSRUpstreamResponse {
  statusCode: number;
  body: string;
}

export function parseSsrJson<T = unknown>(resp: SSRUpstreamResponse | null, logPrefix: string): T | null {
  if (!resp) return null;
  if (resp.statusCode < 200 || resp.statusCode >= 300) {
    console.warn(`[${logPrefix}] upstream returned ${resp.statusCode}; falling back to client fetch`);
    return null;
  }
  try {
    return JSON.parse(resp.body) as T;
  } catch {
    console.warn(`[${logPrefix}] malformed upstream body; falling back to client fetch`);
    return null;
  }
}

export interface SSRGetOpts {
  path: string;
  logPrefix: string;
  extraHeaders?: Record<string, string>;
  method?: "GET" | "POST";
  body?: unknown;
  timeoutMs?: number;
}

type SsrHeadersProvider = {
  cookies: () =>
    | Promise<{ toString(): string; get(name: string): { value: string } | undefined }>
    | { toString(): string; get(name: string): { value: string } | undefined };
  headers: () => Promise<Pick<Headers, "get">> | Pick<Headers, "get">;
};

let _ssrHeadersProvider: SsrHeadersProvider | null = null;
export function registerSsrHeaders(provider: SsrHeadersProvider): void {
  _ssrHeadersProvider = provider;
}

async function resolveSsrHeaders(): Promise<SsrHeadersProvider> {
  if (_ssrHeadersProvider) return _ssrHeadersProvider;
  const pkg = ["next", "headers"].join("/");
  return (await import(/* webpackIgnore: true */ pkg)) as SsrHeadersProvider;
}

// Load-test harness attribution tag; mirrors the backend validation in root_system.py.
const HARNESS_TAG_RE = /^[A-Za-z0-9_.-]{1,64}$/;

export async function ssrUpstreamGet({
  path,
  logPrefix,
  extraHeaders,
  method = "GET",
  body,
  timeoutMs = SSR_TIMEOUT_MS,
}: SSRGetOpts): Promise<SSRUpstreamResponse | null> {
  const base = process.env.API_PROXY_URL;
  if (!base) return null;
  try {
    const nh = await resolveSsrHeaders();
    const [cookieJar, headerBag] = await Promise.all([nh.cookies(), nh.headers()]);
    const cookieHeader = cookieJar.toString();
    const proxiedByCaddy =
      hasNonEmptyHeader(headerBag, "x-proxied-by-caddy") ||
      hasNonEmptyHeader(headerBag, "x-fla-public-gateway");
    const inboundHost = headerBag.get("host");
    const gatewaySecret = process.env.ADMIN_GATEWAY_SECRET || "";
    const { admin, gatewayAuthenticated, refusal } = classifySsrRequest(headerBag);
    if (refusal) {
      console.warn(`[${logPrefix}] refusal: ${refusal} — falling back to client fetch`);
      return null;
    }
    const debugResponsesRequested = cookieJar.get(DEBUG_RESPONSES_COOKIE)?.value === "1";
    const upstreamHeaders: Record<string, string> = { Accept: "application/json" };
    if (cookieHeader) upstreamHeaders.Cookie = cookieHeader;
    const ua = headerBag.get("user-agent");
    if (ua) upstreamHeaders["user-agent"] = ua;
    const platform = headerBag.get("sec-ch-ua-platform");
    if (platform) upstreamHeaders["sec-ch-ua-platform"] = platform;
    const harnessTag = headerBag.get("x-fla-harness");
    if (harnessTag && HARNESS_TAG_RE.test(harnessTag)) upstreamHeaders["X-FLA-Harness"] = harnessTag;
    if (extraHeaders) {
      const trustHeaders = new Set([
        "host",
        "x-remote-analyst",
        "x-admin-gateway-token",
        "x-fla-admin-gateway",
        "x-fla-frontend-proxy",
        "x-proxied-by-caddy",
        "x-fla-public-gateway",
        "x-forwarded-for",
        "fastly-client-ip",
        "true-client-ip",
        "x-real-ip",
        "forwarded",
      ]);
      for (const [key, value] of Object.entries(extraHeaders)) {
        if (!trustHeaders.has(key.toLowerCase())) upstreamHeaders[key] = value;
      }
    }
    if (proxiedByCaddy || gatewayAuthenticated) {
      const sanitizedXff = sanitizeForwardedFor(headerBag.get("x-forwarded-for"));
      if (sanitizedXff) upstreamHeaders["X-Forwarded-For"] = sanitizedXff;
    }
    if (gatewayAuthenticated) {
      upstreamHeaders["X-Admin-Gateway-Token"] = gatewaySecret;
      if (inboundHost) upstreamHeaders.Host = inboundHost;
    }
    if (proxiedByCaddy || !admin) {
      upstreamHeaders["X-Remote-Analyst"] = "1";
      upstreamHeaders["X-FLA-Frontend-Proxy"] = "1";
      if (inboundHost) upstreamHeaders.Host = inboundHost;
    }
    if (debugResponsesRequested && !proxiedByCaddy && admin) upstreamHeaders["x-debug-responses"] = "1";
    let serialisedBody: string | undefined;
    if (method === "POST" && body !== undefined) {
      serialisedBody = JSON.stringify(body);
      upstreamHeaders["Content-Type"] = "application/json";
      upstreamHeaders["Content-Length"] = String(Buffer.byteLength(serialisedBody));
    }
    try {
      return await rawRequest(`${base}${path}`, upstreamHeaders, timeoutMs, method, serialisedBody);
    } catch (firstErr) {
      const code = (firstErr as NodeJS.ErrnoException | undefined)?.code;
      if (code === "ECONNRESET" || code === "EPIPE") {
        return await rawRequest(`${base}${path}`, upstreamHeaders, timeoutMs, method, serialisedBody);
      }
      throw firstErr;
    }
  } catch (err) {
    console.warn(`[${logPrefix}] fetch failed; falling back to client fetch:`, err);
    return null;
  }
}

function rawRequest(
  urlStr: string,
  reqHeaders: Record<string, string>,
  timeoutMs: number,
  method: "GET" | "POST" = "GET",
  body?: string,
): Promise<SSRUpstreamResponse> {
  return new Promise((resolve, reject) => {
    const url = new URL(urlStr);
    const { request, agent } = getSsrTransport(url.protocol);
    const req = request(
      {
        hostname: url.hostname,
        port: url.port || (url.protocol === "https:" ? 443 : 80),
        path: `${url.pathname}${url.search}`,
        method,
        headers: reqHeaders,
        timeout: timeoutMs,
        agent,
      },
      (res) => {
        const chunks: Buffer[] = [];
        res.on("data", (c: Buffer) => chunks.push(c));
        res.on("end", () => resolve({ statusCode: res.statusCode ?? 0, body: Buffer.concat(chunks).toString("utf8") }));
      },
    );
    req.on("error", reject);
    req.on("timeout", () => req.destroy(new Error(`SSR upstream timeout after ${timeoutMs}ms`)));
    if (method === "POST" && body !== undefined) req.write(body);
    req.end();
  });
}
