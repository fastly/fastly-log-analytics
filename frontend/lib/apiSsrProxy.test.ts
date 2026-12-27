import type { IncomingMessage, ServerResponse } from 'node:http'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { classifySsrRequest, proxyUpstreamRequest, registerSsrHeaders, ssrUpstreamGet } from './apiSsrProxy'

async function withUpstreamServer(handler: (req: IncomingMessage, res: ServerResponse) => void) {
  const http = await import('node:http')
  const server = http.createServer(handler)
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve))
  const port = (server.address() as { port: number }).port
  process.env.API_PROXY_URL = `http://127.0.0.1:${port}`
  return { port, close: () => new Promise<void>((resolve) => server.close(() => resolve())) }
}

describe('apiSsrProxy trust-boundary header sanitization', () => {
  afterEach(() => {
    delete process.env.API_PROXY_URL
    delete process.env.ADMIN_GATEWAY_SECRET
    delete process.env.ADMIN_GATEWAY_REQUIRED
  })

  it('classifySsrRequest recognizes X-FLA-Public-Gateway and X-FLA-Admin-Gateway and blocks spoofed tokens behind Caddy', () => {
    const secret = 's'.repeat(40)
    process.env.ADMIN_GATEWAY_SECRET = secret
    process.env.ADMIN_GATEWAY_REQUIRED = '1'

    const validAlt = classifySsrRequest(
      new Headers({ host: 'admin.example.com', 'x-fla-admin-gateway': secret }),
    )
    expect(validAlt).toEqual({ admin: true, gatewayAuthenticated: true, refusal: null })

    const spoofBehindPubGw = classifySsrRequest(
      new Headers({
        host: 'share.example.com',
        'x-fla-public-gateway': 'true',
        'x-admin-gateway-token': secret,
      }),
    )
    expect(spoofBehindPubGw.admin).toBe(false)
    expect(spoofBehindPubGw.gatewayAuthenticated).toBe(false)
  })

  it('proxyUpstreamRequest strips spoofed XFF and Fastly-Client-IP headers and injects x-fla-frontend-proxy on public requests', async () => {
    let seenHeaders: IncomingMessage['headers'] = {}
    const server = await withUpstreamServer((req, res) => {
      seenHeaders = req.headers
      res.writeHead(200, { 'Content-Type': 'application/json' })
      res.end('{"ok":true}')
    })

    try {
      process.env.ADMIN_GATEWAY_REQUIRED = '1'
      const req = new Request('https://share.example.com/api/bootstrap', {
        headers: {
          host: 'share.example.com',
          'x-fla-public-gateway': 'true',
          'x-forwarded-for': '127.0.0.1, 198.51.100.42',
          'fastly-client-ip': '127.0.0.1',
          'true-client-ip': '127.0.0.1',
        },
      })
      const res = await proxyUpstreamRequest(req)
      expect(res.status).toBe(200)
      expect(seenHeaders['x-fla-frontend-proxy']).toBe('1')
      expect(seenHeaders['x-remote-analyst']).toBe('1')
      expect(seenHeaders['fastly-client-ip']).toBeUndefined()
      expect(seenHeaders['true-client-ip']).toBeUndefined()
      expect(seenHeaders['x-forwarded-for']).toBe('198.51.100.42')
      expect(seenHeaders.host).toBe('share.example.com')
    } finally {
      await server.close()
    }
  })

  it('supplies the public request origin when browser beacons omit Origin', async () => {
    let seenHeaders: IncomingMessage['headers'] = {}
    const server = await withUpstreamServer((req, res) => {
      seenHeaders = req.headers
      res.writeHead(204)
      res.end()
    })

    try {
      process.env.ADMIN_GATEWAY_REQUIRED = '1'
      const req = new Request('https://share.example.com/api/telemetry/query', {
        method: 'POST',
        headers: {
          host: 'share.example.com',
          'content-type': 'application/json',
          'x-fla-public-gateway': 'true',
        },
        body: '{}',
      })
      const res = await proxyUpstreamRequest(req)
      expect(res.status).toBe(204)
      expect(seenHeaders.origin).toBe('https://share.example.com')
    } finally {
      await server.close()
    }
  })

  it('ssrUpstreamGet treats X-FLA-Public-Gateway as remote analyst and strips internal trust extraHeaders', async () => {
    let seenHeaders: IncomingMessage['headers'] = {}
    const server = await withUpstreamServer((req, res) => {
      seenHeaders = req.headers
      res.writeHead(200, { 'Content-Type': 'application/json' })
      res.end('{"boot":1}')
    })

    try {
      process.env.ADMIN_GATEWAY_REQUIRED = '1'
      registerSsrHeaders({
        cookies: () => ({ toString: () => '', get: () => undefined }),
        headers: () =>
          new Headers({
            host: 'share.example.com',
            'x-fla-public-gateway': 'true',
            'user-agent': 'AnalystSSR/1.0',
          }),
      })
      const resp = await ssrUpstreamGet({
        path: '/api/bootstrap',
        logPrefix: 'test',
        extraHeaders: {
          'x-fla-admin-gateway': 'injected',
          'x-fla-frontend-proxy': '0',
          'x-service-id': 'svc-1',
        },
      })
      expect(resp?.statusCode).toBe(200)
      expect(seenHeaders['x-remote-analyst']).toBe('1')
      expect(seenHeaders['x-fla-frontend-proxy']).toBe('1')
      expect(seenHeaders['x-fla-admin-gateway']).toBeUndefined()
      expect(seenHeaders['x-service-id']).toBe('svc-1')
    } finally {
      await server.close()
    }
  })

  it('rejects Host: localhost spoofing when external proxy headers are present and strips non-canonical IPv6 loopback XFF hops', async () => {
    expect(classifySsrRequest(new Headers({ host: 'localhost:3000' }))).toEqual({
      admin: true,
      gatewayAuthenticated: false,
      refusal: null,
    })
    for (const spoofHeaders of [
      { host: 'localhost', 'x-forwarded-for': '203.0.113.9' },
      { host: '127.0.0.1:3000', 'fastly-client-ip': '203.0.113.9' },
      { host: 'localhost', 'x-fla-public-gateway': '1' },
      { host: 'localhost', 'x-fla-frontend-proxy': '1' },
    ] as Record<string, string>[]) {
      const res = classifySsrRequest(new Headers(spoofHeaders))
      expect(res.admin).toBe(false)
      expect(res.gatewayAuthenticated).toBe(false)
    }

    let seenHeaders: IncomingMessage['headers'] = {}
    const server = await withUpstreamServer((req, res) => {
      seenHeaders = req.headers
      res.writeHead(200, { 'Content-Type': 'application/json' })
      res.end('{"ok":true}')
    })

    try {
      const proxiedReq = new Request('https://share.example.com/api/bootstrap', {
        headers: {
          host: 'share.example.com',
          'x-fla-public-gateway': '1',
          'x-forwarded-for': '0:0:0:0:0:0:0:0001, ::ffff:7f00:1, ::ffff:127.0.0.2, 198.51.100.42',
        },
      })
      await proxyUpstreamRequest(proxiedReq)
      expect(seenHeaders['x-forwarded-for']).toBe('198.51.100.42')

      const directReq = new Request('http://localhost:3000/api/bootstrap', {
        headers: {
          host: 'localhost:3000',
          'x-forwarded-for': '198.51.100.99',
        },
      })
      await proxyUpstreamRequest(directReq)
      expect(seenHeaders['x-forwarded-for']).toBeUndefined()
    } finally {
      await server.close()
    }
  })

  it('preserves mTLS admin-gateway auth when Caddy appends X-Forwarded-For, refuses co-occurring public markers, and forwards sanitized XFF in ssrUpstreamGet', async () => {
    const secret = 'g'.repeat(40)
    process.env.ADMIN_GATEWAY_SECRET = secret
    process.env.ADMIN_GATEWAY_REQUIRED = '1'

    // 1. Valid mTLS admin-gateway request carrying Caddy's X-Forwarded-For stays admin
    expect(
      classifySsrRequest(
        new Headers({
          host: 'admin.internal.example.com',
          'x-admin-gateway-token': secret,
          'x-forwarded-for': '10.20.30.40',
        }),
      ),
    ).toEqual({ admin: true, gatewayAuthenticated: true, refusal: null })

    for (const marker of [
      'x-proxied-by-caddy',
      'x-fla-public-gateway',
      'x-fla-frontend-proxy',
      'x-remote-analyst',
    ]) {
      const spoofed = classifySsrRequest(
        new Headers({
          host: 'admin.internal.example.com',
          'x-admin-gateway-token': secret,
          [marker]: '1',
        }),
      )
      expect(spoofed.admin).toBe(false)
      expect(spoofed.gatewayAuthenticated).toBe(false)
      expect(spoofed.refusal).toBe('invalid admin gateway credential')
    }

    let seenHeaders: IncomingMessage['headers'] = {}
    const server = await withUpstreamServer((req, res) => {
      seenHeaders = req.headers
      res.writeHead(200, { 'Content-Type': 'application/json' })
      res.end('{"ok":true}')
    })

    try {
      const mtlsReq = new Request('https://admin.internal.example.com/api/bootstrap', {
        headers: {
          host: 'admin.internal.example.com',
          'x-admin-gateway-token': secret,
          'x-forwarded-for': '10.20.30.40',
        },
      })
      const mtlsRes = await proxyUpstreamRequest(mtlsReq)
      expect(mtlsRes.status).toBe(200)
      expect(seenHeaders['x-admin-gateway-token']).toBe(secret)
      expect(seenHeaders['x-forwarded-for']).toBe('10.20.30.40')
      expect(seenHeaders['x-remote-analyst']).toBeUndefined()
      expect(seenHeaders['x-fla-frontend-proxy']).toBeUndefined()

      // 4. ssrUpstreamGet behind Caddy forwards sanitized X-Forwarded-For
      registerSsrHeaders({
        cookies: () => ({ toString: () => 'analyst_session_id=abcdefghijklmnop1234', get: () => undefined }),
        headers: () =>
          new Headers({
            host: 'share.example.com',
            'x-proxied-by-caddy': '1',
            'x-forwarded-for': '127.0.0.1, 203.0.113.50',
            'user-agent': 'AnalystSSR/1.0',
          }),
      })
      seenHeaders = {}
      const ssrRes = await ssrUpstreamGet({ path: '/api/bootstrap', logPrefix: 'ssr-test' })
      expect(ssrRes?.statusCode).toBe(200)
      expect(seenHeaders['x-forwarded-for']).toBe('203.0.113.50')

      delete process.env.ADMIN_GATEWAY_REQUIRED
      registerSsrHeaders({
        cookies: () => ({ toString: () => '', get: () => undefined }),
        headers: () => new Headers({ host: 'localhost:3000' }),
      })
      seenHeaders = {}
      const localRes = await ssrUpstreamGet({ path: '/api/bootstrap', logPrefix: 'ssr-local' })
      expect(localRes?.statusCode).toBe(200)
      expect(seenHeaders['x-forwarded-for']).toBeUndefined()
    } finally {
      await server.close()
    }
  })

  it('classifySsrRequest allows Next.js single loopback x-forwarded-for on loopback host while rejecting multi-hop or external x-forwarded-for', () => {
    delete process.env.ADMIN_GATEWAY_REQUIRED
    for (const xff of ['127.0.0.1', '::1', '::ffff:127.0.0.1']) {
      expect(classifySsrRequest(new Headers({ host: '127.0.0.1:13004', 'x-forwarded-for': xff }))).toEqual({
        admin: true,
        gatewayAuthenticated: false,
        refusal: null,
      })
    }
    for (const xff of [
      '203.0.113.5',
      '127.0.0.1, 203.0.113.5',
      '127.0.0.1, ::1',
      '203.0.113.5:54321',
      '[2001:db8::1]',
      'unknown',
      '127.evil.example',
      '127.0.0.1:8080',
      '0001',
    ]) {
      expect(classifySsrRequest(new Headers({ host: '127.0.0.1:13004', 'x-forwarded-for': xff }))).toEqual({
        admin: false,
        gatewayAuthenticated: false,
        refusal: null,
      })
    }
  })

  it('strips internal service_id, fos_bucket, and .edgecompute.app headers from public proxied responses', async () => {
    const server = await withUpstreamServer((_req, res) => {
      res.writeHead(200, {
        'Content-Type': 'application/json',
        'X-Service-Id': 'svc-internal-123',
        'X-FOS-Bucket': 'fos-svc-internal-123-logs',
        'X-Upstream-Host': 'secret-app.edgecompute.app',
        'X-Custom-Edge': 'https://backend.edgecompute.app/v1',
        'X-Safe-Header': 'keep-me',
      })
      res.end('{"ok":true}')
    })

    try {
      const publicReq = new Request('https://share.example.com/api/bootstrap', {
        headers: {
          host: 'share.example.com',
          'x-fla-public-gateway': 'true',
        },
      })
      const publicRes = await proxyUpstreamRequest(publicReq)
      expect(publicRes.status).toBe(200)
      expect(publicRes.headers.get('x-service-id')).toBeNull()
      expect(publicRes.headers.get('x-fos-bucket')).toBeNull()
      expect(publicRes.headers.get('x-upstream-host')).toBeNull()
      expect(publicRes.headers.get('x-custom-edge')).toBeNull()
      expect(publicRes.headers.get('x-safe-header')).toBe('keep-me')
    } finally {
      await server.close()
    }
  })

  it('ssrUpstreamGet reuses keep-alive connections across requests and retries once on ECONNRESET', async () => {
    const http = await import('node:http')
    let connectionCount = 0
    let requestCount = 0
    const seenConnectionHeaders: Array<string | undefined> = []

    const server = http.createServer((req, res) => {
      requestCount += 1
      seenConnectionHeaders.push(req.headers.connection)
      if (requestCount === 3) {
        req.socket.destroy()
        return
      }
      res.writeHead(200, { 'Content-Type': 'application/json' })
      res.end(JSON.stringify({ req: requestCount }))
    })
    server.on('connection', () => {
      connectionCount += 1
    })

    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve))
    const port = (server.address() as { port: number }).port
    process.env.API_PROXY_URL = `http://127.0.0.1:${port}`

    registerSsrHeaders({
      cookies: () => ({ toString: () => '', get: () => undefined }),
      headers: () => new Headers({ host: 'localhost:3000' }),
    })

    try {
      const r1 = await ssrUpstreamGet({ path: '/api/bootstrap', logPrefix: 'ka-1' })
      const r2 = await ssrUpstreamGet({ path: '/api/bootstrap', logPrefix: 'ka-2' })
      expect(r1?.statusCode).toBe(200)
      expect(r2?.statusCode).toBe(200)
      expect(seenConnectionHeaders).toEqual(['keep-alive', 'keep-alive'])
      expect(connectionCount).toBe(1)

      // Request #3 destroys the socket mid-flight (ECONNRESET); retry opens a new socket and succeeds on #4.
      const r3 = await ssrUpstreamGet({ path: '/api/bootstrap', logPrefix: 'ka-retry' })
      expect(r3?.statusCode).toBe(200)
      expect(JSON.parse(r3!.body)).toEqual({ req: 4 })
      expect(requestCount).toBe(4)
      expect(connectionCount).toBe(2)
    } finally {
      server.closeAllConnections?.()
      await new Promise<void>((resolve) => server.close(() => resolve()))
    }
  })

  it('proxyUpstreamRequest returns 504 on upstream header timeout', async () => {
    const { port, close } = await withUpstreamServer(async (req, res) => {
      await new Promise(resolve => setTimeout(resolve, 50));
      res.end();
    });
    try {
      const res = await proxyUpstreamRequest(new Request(`http://127.0.0.1:${port}/`), 10);
      expect(res.status).toBe(504);
      const body = await res.json();
      expect(body).toEqual({ error: 'Upstream request timed out' });
    } finally {
      await close();
    }
  });

  it('proxyUpstreamRequest enforces classifySsrRequest refusals before reading request bodies or contacting upstream', async () => {
    const secret = 's'.repeat(40)
    let upstreamHitCount = 0
    const server = await withUpstreamServer((_req, res) => {
      upstreamHitCount += 1
      res.writeHead(200, { 'Content-Type': 'application/json' })
      res.end('{"ok":true}')
    })

    try {
      const cases: Array<{
        label: string
        url: string
        headers: Record<string, string>
        envRequired?: string
        envSecret?: string
        expectedStatus: number
        expectedError: string
        expectedDetail?: string
      }> = [
        {
          label: 'forged x-admin-gateway-token on localhost',
          url: 'http://localhost:3000/api/bootstrap',
          headers: { host: 'localhost:3000', 'x-admin-gateway-token': 'forged' },
          envSecret: secret,
          expectedStatus: 401,
          expectedError: 'admin_gateway_invalid',
          expectedDetail: 'invalid admin gateway credential',
        },
        {
          label: 'forged x-admin-gateway-token behind x-fla-public-gateway',
          url: 'https://share.example.com/api/bootstrap',
          headers: {
            host: 'share.example.com',
            'x-fla-public-gateway': 'true',
            'x-admin-gateway-token': 'forged-secret',
          },
          envRequired: '1',
          envSecret: secret,
          expectedStatus: 401,
          expectedError: 'admin_gateway_invalid',
          expectedDetail: 'invalid admin gateway credential',
        },
        {
          label: 'forged x-fla-admin-gateway behind x-fla-public-gateway',
          url: 'https://share.example.com/api/bootstrap',
          headers: {
            host: 'share.example.com',
            'x-fla-public-gateway': 'true',
            'x-fla-admin-gateway': 'forged-secret-2',
          },
          envRequired: '1',
          envSecret: secret,
          expectedStatus: 401,
          expectedError: 'admin_gateway_invalid',
          expectedDetail: 'invalid admin gateway credential',
        },
        {
          label: 'valid gateway token with cross-site sec-fetch-site',
          url: 'https://admin.example.com/api/bootstrap',
          headers: {
            host: 'admin.example.com',
            'x-admin-gateway-token': secret,
            'sec-fetch-site': 'cross-site',
          },
          envRequired: '1',
          envSecret: secret,
          expectedStatus: 403,
          expectedError: 'admin_origin_not_allowed',
          expectedDetail: 'cross-origin admin gateway request',
        },
        {
          label: 'valid gateway token with mismatched origin',
          url: 'https://admin.example.com/api/bootstrap',
          headers: {
            host: 'admin.example.com',
            'x-admin-gateway-token': secret,
            origin: 'https://evil.example.com',
          },
          envRequired: '1',
          envSecret: secret,
          expectedStatus: 403,
          expectedError: 'admin_origin_not_allowed',
          expectedDetail: 'cross-origin admin gateway request',
        },
        {
          label: 'unauthenticated localhost when ADMIN_GATEWAY_REQUIRED=1',
          url: 'http://localhost:3000/api/bootstrap',
          headers: { host: 'localhost:3000' },
          envRequired: '1',
          envSecret: secret,
          expectedStatus: 403,
          expectedError: 'admin_gateway_required',
          expectedDetail: 'authenticated admin gateway required',
        },
        {
          label: 'unproxied non-loopback Host without proxy markers',
          url: 'https://unproxied.example.com/api/bootstrap',
          headers: { host: 'unproxied.example.com' },
          expectedStatus: 400,
          expectedError: 'host_not_allowed',
          expectedDetail: 'no X-Proxied-By-Caddy marker and non-loopback/absent Host=unproxied.example.com',
        },
      ]

      process.env.ADMIN_GATEWAY_SECRET = secret
      process.env.ADMIN_GATEWAY_REQUIRED = '1'
      expect(classifySsrRequest(new Headers({ 'x-admin-gateway-token': secret }))).toEqual({
        admin: false,
        gatewayAuthenticated: false,
        refusal: 'admin gateway request without Host',
      })

      for (const tc of cases) {
        if (tc.envRequired === undefined) delete process.env.ADMIN_GATEWAY_REQUIRED
        else process.env.ADMIN_GATEWAY_REQUIRED = tc.envRequired
        if (tc.envSecret === undefined) delete process.env.ADMIN_GATEWAY_SECRET
        else process.env.ADMIN_GATEWAY_SECRET = tc.envSecret

        const res = await proxyUpstreamRequest(new Request(tc.url, { headers: tc.headers }))
        expect(res.status, tc.label).toBe(tc.expectedStatus)
        expect(res.headers.get('cache-control'), tc.label).toBe('private, no-store')
        const body = (await res.json()) as { error?: string; detail?: string }
        expect(body.error, tc.label).toBe(tc.expectedError)
        if (tc.expectedDetail !== undefined) {
          expect(body.detail, tc.label).toBe(tc.expectedDetail)
        }
      }

      process.env.ADMIN_GATEWAY_SECRET = secret
      const postReq = new Request('http://localhost:3000/api/settings', {
        method: 'POST',
        headers: { host: 'localhost:3000', 'x-admin-gateway-token': 'forged' },
        body: JSON.stringify({ huge: 'payload' }),
      })
      const arrayBufferSpy = vi.spyOn(postReq, 'arrayBuffer')
      const postRes = await proxyUpstreamRequest(postReq)
      expect(arrayBufferSpy).not.toHaveBeenCalled()
      expect(postReq.bodyUsed).toBe(false)
      expect(postRes.status).toBe(401)
      expect(postRes.headers.get('cache-control')).toBe('private, no-store')
      expect(await postRes.json()).toEqual({
        error: 'admin_gateway_invalid',
        detail: 'invalid admin gateway credential',
      })
      expect(upstreamHitCount).toBe(0)
    } finally {
      await server.close()
    }

    // 502 upstream-unavailable fallback responses carry private, no-store cache headers
    const closedRes = await proxyUpstreamRequest(
      new Request('http://localhost:3000/api/bootstrap', {
        headers: { host: 'localhost:3000' },
      }),
    )
    expect(closedRes.status).toBe(502)
    expect(closedRes.headers.get('cache-control')).toBe('private, no-store')
  })

  it('validates local-mode admin Origin/Sec-Fetch-Site at proxy boundary and rewrites verified origin to upstream host', async () => {
    let seenHeaders: IncomingMessage['headers'] = {}
    let upstreamHitCount = 0
    const server = await withUpstreamServer((req, res) => {
      upstreamHitCount += 1
      seenHeaders = req.headers
      res.writeHead(200, { 'Content-Type': 'application/json' })
      res.end('{"ok":true}')
    })

    try {
      const okPost = await proxyUpstreamRequest(
        new Request('http://localhost:3000/api/settings', {
          method: 'POST',
          headers: {
            host: 'localhost:3000',
            origin: 'http://localhost:3000',
            'sec-fetch-site': 'same-origin',
            'content-type': 'application/json',
          },
          body: JSON.stringify({ theme: 'dark' }),
        }),
      )
      expect(okPost.status).toBe(200)
      expect(seenHeaders.host).toBe(`127.0.0.1:${server.port}`)
      expect(seenHeaders.origin).toBe(`http://127.0.0.1:${server.port}`)
      expect(seenHeaders['sec-fetch-site']).toBeUndefined()

      // Non-browser CLI/curl POST without Origin or Sec-Fetch-Site passes cleanly
      const cliPost = await proxyUpstreamRequest(
        new Request('http://localhost:3000/api/settings', {
          method: 'POST',
          headers: { host: 'localhost:3000', 'content-type': 'application/json' },
          body: JSON.stringify({ cli: true }),
        }),
      )
      expect(cliPost.status).toBe(200)
      expect(seenHeaders.origin).toBeUndefined()

      // Cross-site GET remains allowed in local mode
      const crossSiteGet = await proxyUpstreamRequest(
        new Request('http://localhost:3000/api/bootstrap', {
          headers: { host: 'localhost:3000', 'sec-fetch-site': 'cross-site' },
        }),
      )
      expect(crossSiteGet.status).toBe(200)

      const hitsBeforeRejects = upstreamHitCount
      const badHeaderCases: Array<Record<string, string>> = [
        { host: 'localhost:3000', origin: 'https://evil.example' },
        { host: 'localhost:3000', origin: 'null' },
        { host: 'localhost:3000', origin: 'http://localhost:3000', 'sec-fetch-site': 'cross-site' },
        { host: 'localhost:3000', origin: 'http://localhost:3000', 'sec-fetch-site': 'same-site' },
      ]
      for (const badHeaders of badHeaderCases) {
        const res = await proxyUpstreamRequest(
          new Request('http://localhost:3000/api/settings', {
            method: 'POST',
            headers: badHeaders,
            body: JSON.stringify({ evil: true }),
          }),
        )
        expect(res.status).toBe(403)
        expect(await res.json()).toEqual({
          error: 'admin_origin_not_allowed',
          detail: 'cross-origin local admin request',
        })
      }
      expect(upstreamHitCount).toBe(hitsBeforeRejects)
    } finally {
      await server.close()
    }
  })
})
