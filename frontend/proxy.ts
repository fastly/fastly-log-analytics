import { NextResponse, NextRequest } from 'next/server'
import {
  hasExternalForwardedFor,
  hasNonEmptyHeader,
  isGatewayAuthenticatedRequest,
  isPublicRequest,
  timingSafeStringEqual,
} from './lib/networkTrust'
import { ACTIVE_SERVICE_COOKIE } from './lib/utils'

// Two responsibilities live here:
//
//  1. Admin/analyst path gating: an analyst hitting /admin (or any
//     other admin-only route) gets a 307 back to '/'. The Caddy-injected
//     X-Proxied-By-Caddy header is the trust signal — present means the
//     request came through the public Caddy path (analyst), absent means
//     the SSH-tunnel admin path that bypasses Caddy. This closes the
//     prior Host-header spoof where an attacker sent `Host: localhost`
//     and was misclassified as local-admin: the Host header is sender-
//     controlled; X-Proxied-By-Caddy is set by the trust boundary
//     itself. The 307 (not just a backend 403) keeps the URL coherent
//     so screen readers don't announce the blocked page title before a
//     JS redirect runs.
//
//  2. Per-request nonce CSP: drops 'unsafe-inline' from script-src so
//     an injected <script> can't execute even if some upstream
//     sanitiser regresses. Next.js's App Router automatically threads
//     the nonce we set on the ``x-nonce`` request header into its
//     hydration / RSC bootstrap scripts, so callers don't need to touch
//     <Script> nodes themselves. 'strict-dynamic' lets the nonced
//     runtime load further chunks (which carry no nonce attribute);
//     'unsafe-inline' stays as a fallback for browsers that don't
//     understand nonces — modern browsers honouring CSP3 ignore it in
//     the presence of a nonce.

const ANALYST_BLOCKED_PREFIXES = ['/admin', '/alerts', '/usage', '/high-scale', '/logs']
const FRONTEND_PROXY_HEADER = 'x-fla-frontend-proxy'
const RAW_SOCKET_UNTRUSTED_HEADER = 'x-fla-raw-untrusted'
const RAW_SOCKET_SECRET_SYM = Symbol.for('fla.rawSocketProxySecret')
const ANALYST_SESSION_COOKIE = 'analyst_session_id'
const SERVICE_ID_RE = /^[A-Za-z0-9_-]{1,64}$/
const PLAUSIBLE_SESSION_RE = /^[A-Za-z0-9_-]{16,128}$/
function readCookieValue(request: NextRequest, name: string): string | null {
  if (request.cookies?.get) {
    const entry = request.cookies.get(name)
    if (entry !== undefined) return entry.value
  }
  const rawCookie = request.headers.get('cookie')
  if (!rawCookie) return null
  for (const part of rawCookie.split(';')) {
    const eq = part.indexOf('=')
    if (eq === -1) continue
    const k = part.slice(0, eq).trim()
    if (k === name) return part.slice(eq + 1).trim()
  }
  return null
}

function isRawSocketUntrustedRequest(headers: Headers): boolean {
  const secret = (globalThis as Record<symbol, unknown>)[RAW_SOCKET_SECRET_SYM]
  if (typeof secret !== 'string' || secret.length < 32) return false
  const val = headers.get(RAW_SOCKET_UNTRUSTED_HEADER)
  return Boolean(val && timingSafeStringEqual(val.trim(), secret))
}

function requestHost(request: NextRequest): string {
  return request.nextUrl?.host || (request.url ? new URL(request.url).host : '')
}

// Same-origin /api/*, /js/* proxying for the production/
// standalone build (dev mode fetches the backend directly cross-origin,
// see getApiBase() and this file's CSP connect-src comment below, so this
// path is never hit there). Used to live as next.config.ts's `rewrites()`,
// which is called once at `next build` and its destination frozen into
// .next/routes-manifest.json -- the standalone server reads that static
// manifest at runtime rather than re-invoking rewrites(), so it can't see
// a backend hostname only known at `helm install` time (Kubernetes).
// Confirmed live: the manifest had the hardcoded 'http://caddy:80'
// fallback baked in even though the container's actual runtime
// API_PROXY_URL was correct. Proxy functions run fresh per request in the
// Node.js runtime, so moving it here reads the real env on every call.
const API_PROXY_PREFIXES = ['/api/', '/js/']

function decodePercentSafely(input: string): string {
  let current = input
  for (let pass = 0; pass < 3; pass++) {
    const decoded = current.replace(/%[0-9a-fA-F]{2}/g, (match) => {
      const code = Number.parseInt(match.slice(1), 16)
      return String.fromCharCode(code)
    })
    if (decoded === current) break
    current = decoded
  }
  return current
}

function normalizePathnameForGating(raw: string): string {
  const decoded = decodePercentSafely(raw).replace(/\\/g, '/')
  const segments: string[] = []
  for (const seg of decoded.split('/')) {
    if (!seg || seg === '.') continue
    if (seg === '..') {
      segments.pop()
    } else {
      segments.push(seg)
    }
  }
  return `/${segments.join('/')}`.toLowerCase()
}

function isBlockedPagePath(normalizedPath: string): boolean {
  return ANALYST_BLOCKED_PREFIXES.some(
    p => normalizedPath === p || normalizedPath.startsWith(`${p}/`),
  )
}

function isBlockedDataPath(normalizedPath: string): boolean {
  return (
    normalizedPath.startsWith('/_next/data/') &&
    ANALYST_BLOCKED_PREFIXES.some(
      p => normalizedPath.endsWith(`${p}.json`) || normalizedPath.includes(`${p}/`),
    )
  )
}

// Skip CSP rebuild on static-asset paths — they don't render HTML and
// a stray Content-Security-Policy header on every chunk download is
// just wire noise. The matcher below also excludes them; the
// early-return here is belt-and-braces.
const STATIC_PATH_RE = /^\/(_next\/static|_next\/image|favicon\.ico|geo\/|public\/|maplibre-gl-worker\.mjs|maplibre-gl-shared\.mjs)/

// Dev-only CSP escape hatches:
//   1. WebSocket: Turbopack (and webpack-mode) HMR connects to the dev
//      server via ws://. Per CSP spec 'self' covers same-origin XHR but
//      Chromium will reject ws:// even to the same host:port. Allow
//      ws:/wss: in dev.
//   2. 'unsafe-eval': Turbopack's HMR runtime executes module patches
//      via eval. Prod has no HMR so this isn't needed.
//   3. Backend origin: in dev the frontend runs on its own port
//      (3000/3002) and the backend on 18002, so /api/* fetches are
//      cross-origin and 'self' refuses them. In prod they share the
//      Caddy-fronted origin. NEXT_PUBLIC_BACKEND_PORT mirrors the
//      env var lib/api.ts reads for the same routing.
const IS_DEV = process.env.NODE_ENV !== 'production'
const DEV_BACKEND_ORIGIN = (() => {
  if (!IS_DEV) return ''
  const port = process.env.NEXT_PUBLIC_BACKEND_PORT || '8000'
  return `http://127.0.0.1:${port} http://localhost:${port}`
})()

function buildCsp(nonce: string): string {
  const scriptSrc = IS_DEV
    ? `script-src 'self' 'nonce-${nonce}' 'strict-dynamic' 'unsafe-inline' 'unsafe-eval' 'wasm-unsafe-eval' blob:`
    : `script-src 'self' 'nonce-${nonce}' 'strict-dynamic' 'unsafe-inline' 'wasm-unsafe-eval' blob:`
  // Same-origin everywhere in prod: lib/api.ts:getApiBase() returns ""
  // for the browser path so admin SSH-tunnel and public deploys both
  // route via Caddy. Dev keeps its escape hatch for ws:// HMR and the
  // cross-origin backend port.
  const connectSrc = IS_DEV
    ? `connect-src 'self' ws: wss: ${DEV_BACKEND_ORIGIN}`
    : `connect-src 'self'`
  return [
    `default-src 'self'`,
    scriptSrc,
    `worker-src 'self' blob:`,
    `style-src 'self' 'unsafe-inline'`,
    `img-src 'self' data: blob:`,
    `font-src 'self' data:`,
    connectSrc,
    `frame-ancestors 'none'`,
    `base-uri 'self'`,
    `form-action 'self'`,
    `object-src 'none'`,
  ].join('; ')
}

export function proxy(request: NextRequest) {
  const { pathname } = request.nextUrl

  // No-op 204 fallback when /rum-beacon reaches the Next.js server directly
  // (e.g., via K8s nginx ingress on analyst share domains), matching
  // backend/routers/rum/ receive_rum_beacon_fallback().
  if (pathname === '/rum-beacon') {
    return new NextResponse(null, { status: 204 })
  }

  const rawSocketUntrusted = isRawSocketUntrustedRequest(request.headers)
  const gatewayAuthenticated = isGatewayAuthenticatedRequest(request.headers, {
    fallbackHost: requestHost(request),
    rawSocketUntrusted,
  })
  const stampWireForwardedProxy =
    !gatewayAuthenticated &&
    (rawSocketUntrusted ||
      hasNonEmptyHeader(request.headers, FRONTEND_PROXY_HEADER) ||
      hasExternalForwardedFor(request.headers))

  let rawPathname = pathname
  if (request.url) {
    try {
      rawPathname = new URL(request.url).pathname
    } catch {
      rawPathname = pathname
    }
  }
  const normalizedPathname = normalizePathnameForGating(pathname)
  const normalizedRawPathname = normalizePathnameForGating(rawPathname)

  // Bypass CSP/gating entirely -- those exist for HTML page renders, not
  // proxied API responses. Route Handlers under app/api/[...path]/route.ts
  // and app/js/[...path]/route.ts proxy to API_PROXY_URL with agent:false
  // and graceful SSE/disconnect handling (avoiding Next's internal httpxy
  // rewrite proxy which logs unhandled ECONNRESET on socket close).
  // Only bypass when BOTH normalized paths remain inside /api/ or /js/ so
  // traversal sequences like /api/%2e%2e/admin cannot slip past admin gating.
  const isApiProxyPath =
    API_PROXY_PREFIXES.some(p => normalizedPathname.startsWith(p)) &&
    API_PROXY_PREFIXES.some(p => normalizedRawPathname.startsWith(p))
  if (isApiProxyPath) {
    if (
      stampWireForwardedProxy ||
      request.headers.has(RAW_SOCKET_UNTRUSTED_HEADER) ||
      request.headers.has(FRONTEND_PROXY_HEADER)
    ) {
      const requestHeaders = new Headers(request.headers)
      requestHeaders.delete(RAW_SOCKET_UNTRUSTED_HEADER)
      requestHeaders.delete(FRONTEND_PROXY_HEADER)
      if (stampWireForwardedProxy) {
        requestHeaders.set(FRONTEND_PROXY_HEADER, '1')
      }
      return NextResponse.next({ request: { headers: requestHeaders } })
    }
    return NextResponse.next()
  }

  const contentType = request.headers.get('content-type') || ''
  const isServerAction = request.headers.has('next-action') || (request.method === 'POST' && contentType.toLowerCase().includes('multipart/form-data'))
  const isDataRequest =
    isBlockedDataPath(normalizedPathname) ||
    isBlockedDataPath(normalizedRawPathname)

  const isGatedPath =
    isBlockedPagePath(normalizedPathname) ||
    isBlockedPagePath(normalizedRawPathname) ||
    isServerAction ||
    isDataRequest

  if (isGatedPath) {
    if (
      isPublicRequest(request.headers, {
        fallbackHost: requestHost(request),
        rawSocketUntrusted,
      })
    ) {
      if (isServerAction || isDataRequest) {
        // Empty 403 body — no CSP needed.
        return new NextResponse(null, { status: 403 })
      }
      const url = request.nextUrl.clone()
      url.pathname = '/'
      return NextResponse.redirect(url, 307)
    }
  }

  // CSP applies to every page render — gated or not, admin or analyst.
  // Static assets are skipped (no scripts to nonce on a font / chunk
  // download).
  if (STATIC_PATH_RE.test(pathname)) {
    if (request.headers.has(RAW_SOCKET_UNTRUSTED_HEADER)) {
      const requestHeaders = new Headers(request.headers)
      requestHeaders.delete(RAW_SOCKET_UNTRUSTED_HEADER)
      return NextResponse.next({ request: { headers: requestHeaders } })
    }
    return NextResponse.next()
  }

  const nonceBytes = new Uint8Array(16)
  crypto.getRandomValues(nonceBytes)
  const nonce = btoa(String.fromCharCode(...nonceBytes))
  const requestHeaders = new Headers(request.headers)
  requestHeaders.delete(RAW_SOCKET_UNTRUSTED_HEADER)
  requestHeaders.delete(FRONTEND_PROXY_HEADER)
  requestHeaders.set('x-nonce', nonce)
  if (stampWireForwardedProxy) {
    requestHeaders.set(FRONTEND_PROXY_HEADER, '1')
  }

  const rawServiceParam = request.nextUrl?.searchParams?.get('service') || (request.url ? new URL(request.url).searchParams.get('service') : null)
  const rawServiceCookie = readCookieValue(request, ACTIVE_SERVICE_COOKIE)
  const serviceParam = rawServiceParam && SERVICE_ID_RE.test(rawServiceParam) ? rawServiceParam : null
  const serviceCookie = rawServiceCookie && SERVICE_ID_RE.test(rawServiceCookie) ? rawServiceCookie : null
  const serviceId = serviceParam || serviceCookie

  if (serviceId) {
    requestHeaders.set('x-service-id', serviceId)
  }

  const response = NextResponse.next({ request: { headers: requestHeaders } })

  if (serviceParam && serviceParam !== serviceCookie && response.cookies) {
    response.cookies.set(ACTIVE_SERVICE_COOKIE, serviceParam, {
      path: '/',
      maxAge: 31536000,
      sameSite: 'lax',
      secure: !IS_DEV,
    })
  }

  const analystSessionVal = readCookieValue(request, ANALYST_SESSION_COOKIE)
  if (analystSessionVal !== null && !PLAUSIBLE_SESSION_RE.test(analystSessionVal) && response.cookies) {
    response.cookies.set(ANALYST_SESSION_COOKIE, '', {
      path: '/',
      maxAge: 0,
      httpOnly: true,
      sameSite: 'strict',
      secure: !IS_DEV,
    })
  }

  response.headers.set('Content-Security-Policy', buildCsp(nonce))
  return response
}

// Broadened matcher: every page route gets the nonce CSP, while the
// admin-gating short-circuit only fires inside the proxy function for
// the gated prefixes / server actions / data requests. Static assets
// are excluded via negative-lookahead so the proxy isn't invoked for
// every chunk download. The explicit server-action matcher catches the
// `next-action` header on any path (Server Actions don't carry a
// distinguishing URL prefix).
export const config = {
  matcher: [
    {
      source: '/((?!_next/static|_next/image|favicon\\.ico|geo/|public/|maplibre-gl-worker\\.mjs|maplibre-gl-shared\\.mjs).*)',
    },
    {
      source: '/:path*',
      has: [{ type: 'header', key: 'next-action' }],
    },
  ],
}
