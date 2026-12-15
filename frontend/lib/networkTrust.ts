const STRICT_LOOPBACK_IPV4_RE = /^127(?:\.(?:25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)){3}$/
const EXPANDED_IPV6_LOOPBACK_RE = /^(?:0{1,4}:){7}0{0,3}1$/
const MAPPED_IPV6_PREFIX_RE = /^(?:::ffff:|(?:0{1,4}:){5}ffff:)/
const MAPPED_HEX_LOOPBACK_RE = /^7f[0-9a-f]{2}:[0-9a-f]{1,4}$/

let cachedLoopbackBlockList: import('node:net').BlockList | null | undefined

function getLoopbackBlockList(): import('node:net').BlockList | null {
  if (cachedLoopbackBlockList !== undefined) return cachedLoopbackBlockList
  const netMod =
    typeof process !== 'undefined' && typeof process.getBuiltinModule === 'function'
      ? (process.getBuiltinModule('node:net') as typeof import('node:net') | undefined)
      : undefined
  if (!netMod?.BlockList) {
    cachedLoopbackBlockList = null
    return null
  }
  const bl = new netMod.BlockList()
  bl.addSubnet('127.0.0.0', 8, 'ipv4')
  bl.addSubnet('::1', 128, 'ipv6')
  bl.addSubnet('::ffff:127.0.0.0', 104, 'ipv6')
  cachedLoopbackBlockList = bl
  return bl
}

export function isLoopbackIpLiteral(ip: string): boolean {
  const candidate = ip.trim()
  if (!candidate) return false
  const netMod =
    typeof process !== 'undefined' && typeof process.getBuiltinModule === 'function'
      ? (process.getBuiltinModule('node:net') as typeof import('node:net') | undefined)
      : undefined
  const bl = getLoopbackBlockList()
  if (netMod?.isIP && bl) {
    const ver = netMod.isIP(candidate)
    if (ver === 4) return bl.check(candidate, 'ipv4')
    if (ver === 6) return bl.check(candidate, 'ipv6')
    return false
  }
  const lc = candidate.toLowerCase()
  if (STRICT_LOOPBACK_IPV4_RE.test(lc)) return true
  if (lc === '::1' || EXPANDED_IPV6_LOOPBACK_RE.test(lc)) return true
  if (MAPPED_IPV6_PREFIX_RE.test(lc)) {
    const tail = lc.replace(MAPPED_IPV6_PREFIX_RE, '')
    return STRICT_LOOPBACK_IPV4_RE.test(tail) || MAPPED_HEX_LOOPBACK_RE.test(tail)
  }
  return false
}

export function timingSafeStringEqual(a: string, b: string): boolean {
  const enc = new TextEncoder()
  const ba = enc.encode(a)
  const bb = enc.encode(b)
  if (ba.byteLength !== bb.byteLength) return false
  let diff = 0
  for (let i = 0; i < ba.byteLength; i++) diff |= ba[i] ^ bb[i]
  return diff === 0
}

const PUBLIC_MARKER_HEADERS = [
  'x-proxied-by-caddy',
  'x-fla-public-gateway',
  'x-fla-frontend-proxy',
  'x-remote-analyst',
]

type HeaderBag = Pick<Headers, 'get'>
type RequestTrustOptions = { fallbackHost?: string; rawSocketUntrusted?: boolean }

export function hasNonEmptyHeader(headers: HeaderBag, name: string): boolean {
  const val = headers.get(name)
  return Boolean(val && val.trim() !== '')
}

function isLoopbackHost(host: string): boolean {
  const bare = host.startsWith('[') ? host.slice(1, host.indexOf(']')) : host.split(':', 1)[0]
  const lc = bare.toLowerCase()
  return lc === 'localhost' || lc === '127.0.0.1' || lc === '::1'
}

function hasPublicMarker(headers: HeaderBag): boolean {
  return PUBLIC_MARKER_HEADERS.some((name) => hasNonEmptyHeader(headers, name))
}

export function isGatewayAuthenticatedRequest(
  headers: HeaderBag,
  { fallbackHost = '', rawSocketUntrusted = false }: RequestTrustOptions = {},
): boolean {
  if (rawSocketUntrusted) return false
  if (hasPublicMarker(headers)) return false

  const effectiveHost = headers.get('host') || fallbackHost
  const gatewayToken = headers.get('x-admin-gateway-token') ?? headers.get('x-fla-admin-gateway')
  const gatewaySecret = process.env.ADMIN_GATEWAY_SECRET || ''
  const crossOrigin =
    headers.get('sec-fetch-site') === 'cross-site' ||
    (headers.get('origin') !== null &&
      headers.get('origin')?.toLowerCase() !== `https://${effectiveHost.toLowerCase()}`)
  return (
    Boolean(effectiveHost) &&
    !crossOrigin &&
    gatewaySecret.length >= 32 &&
    timingSafeStringEqual(gatewayToken || '', gatewaySecret)
  )
}

export function hasExternalForwardedFor(headers: HeaderBag): boolean {
  const raw = headers.get('x-forwarded-for')
  if (!raw || raw.trim() === '') return false
  const trimmed = raw.trim()
  // Next.js `next start` injects a single loopback x-forwarded-for (e.g. `127.0.0.1`,
  // `::1`, or `::ffff:127.0.0.1`) on local loopback requests. Mirror `apiSsrProxy.ts`
  // and `backend/utils/remote_access.py`: any multi-hop chain or non-loopback IP is external.
  return trimmed.includes(',') || !isLoopbackIpLiteral(trimmed)
}

/**
 * Whether a request is on the public/analyst side rather than the local or gateway-authenticated
 * admin side. The proxy's admin gating and server-rendered admin-only UI share this one rule.
 */
export function isPublicRequest(headers: HeaderBag, options: RequestTrustOptions = {}): boolean {
  if (isGatewayAuthenticatedRequest(headers, options)) return false

  const effectiveHost = headers.get('host') || options.fallbackHost || ''
  const gatewayToken = headers.get('x-admin-gateway-token') ?? headers.get('x-fla-admin-gateway')

  const hasExternalProxyHeaders =
    hasExternalForwardedFor(headers) ||
    hasNonEmptyHeader(headers, 'fastly-client-ip') ||
    hasNonEmptyHeader(headers, 'true-client-ip') ||
    hasNonEmptyHeader(headers, 'x-real-ip') ||
    hasNonEmptyHeader(headers, 'forwarded')

  return (
    Boolean(options.rawSocketUntrusted) ||
    hasPublicMarker(headers) ||
    hasExternalProxyHeaders ||
    gatewayToken !== null ||
    process.env.ADMIN_GATEWAY_REQUIRED === '1' ||
    !effectiveHost ||
    !isLoopbackHost(effectiveHost)
  )
}
