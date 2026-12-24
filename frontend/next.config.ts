import type { NextConfig } from "next";
import path from "node:path";

const isStaticExport = process.env.STATIC_EXPORT === '1'

const nextConfig: NextConfig = {
  turbopack: {
    root: path.join(__dirname, '..'),
  },
  experimental: {
    inlineCss: !isStaticExport,
    optimizePackageImports: ['lucide-react', '@tanstack/react-query', '@tanstack/react-table'],
  },
  output: isStaticExport ? 'export' : 'standalone',
  trailingSlash: false,
  ...(isStaticExport ? { generateBuildId: async () => 'fla-static-build', images: { unoptimized: true } } : {}),
  // Allow Playwright E2E runs to point `next dev` at a separate
  // dist tree so its lockfile doesn't collide with the main `next dev`
  // on port 13002. NEXT_DIST_DIR is only set by the Playwright config;
  // in every other context the default `.next/` is used.
  ...(process.env.NEXT_DIST_DIR ? { distDir: process.env.NEXT_DIST_DIR } : {}),
  ...(!isStaticExport && {
    // Same-origin /api/* and /js/* proxying runs in Route Handlers (app/api/[...path]
    // and app/js/[...path] via lib/apiSsrProxy.ts) and /rum-beacon in proxy.ts, because
    // `rewrites()` freezes its destination at `next build` time instead of reading runtime API_PROXY_URL.
    async headers() {
      // ADR-023: Override Next.js default s-maxage=31536000 with `private, no-cache` on non-static HTML to prevent CDN auth-shell poisoning while keeping Router Cache.
      return [
        {
          // /geo/* are static reference datasets (world.topo.json, cbsa.geojson,
          // asn-names.tsv); 24h public caching avoids re-downloading map payloads
          // across route navigations without requiring content-hashed filenames.
          source: '/geo/:path*',
          headers: [
            { key: 'Cache-Control', value: 'public, max-age=86400, immutable' },
          ],
        },
        {
          source: '/((?!_next/static|_next/image|favicon.ico|geo/).*)',
          headers: [
            { key: 'Cache-Control', value: 'private, no-cache, must-revalidate' },
          ],
        },
      ]
    },
  }),
};

export default nextConfig;
