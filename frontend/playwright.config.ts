/**
 * Playwright end-to-end test configuration.
 *
 * `e2e/global-setup.ts` spawns the FastAPI backend on `127.0.0.1:18004` with
 * `FASTLY_MOCK_MODE=1`, and `webServer` starts Next.js on `127.0.0.1:13004`
 * wired via `NEXT_PUBLIC_API_URL` and `API_PROXY_URL` (`cloud-acceptance` uses
 * `e2e/cloud/native-servers.mjs`). Parallelism and retries are controlled by
 * `PLAYWRIGHT_WORKERS` (default 2, or 1 for cloud) and `PLAYWRIGHT_RETRIES` (default 0).
 */
import { defineConfig, devices } from '@playwright/test'
import { join } from 'node:path'

const BACKEND_PORT = 18004
const FRONTEND_PORT = 13004

export const E2E_BACKEND_PORT = BACKEND_PORT
export const E2E_FRONTEND_PORT = FRONTEND_PORT

const isCI = !!process.env.CI
const IS_CLOUD_NATIVE = process.env.FLP_E2E_NATIVE === '1'

export default defineConfig({
  testDir: './e2e',
  // These contracts require the Rust Cloud runtime + HTTPS proxy, not the
  // Standard Next.js/FastAPI fixture.
  ...(IS_CLOUD_NATIVE
    ? { testMatch: '**/cloud/**/*.spec.ts' }
    : { testIgnore: '**/cloud/**' }),
  timeout: 90_000,
  expect: { timeout: 10_000 },
  fullyParallel: false,
  forbidOnly: isCI,
  // Retries are opt-in so CI surfaces backend failures instead of masking them
  // or doubling suite time. The E2E workflow sets workers=1 because every
  // browser worker shares one contract backend instance.
  retries: process.env.PLAYWRIGHT_RETRIES ? parseInt(process.env.PLAYWRIGHT_RETRIES, 10) : 0,
  workers: process.env.PLAYWRIGHT_WORKERS
    ? parseInt(process.env.PLAYWRIGHT_WORKERS, 10)
    : IS_CLOUD_NATIVE
      ? 1
      : 2,
  reporter: isCI ? [['list'], ['html', { open: 'never' }]] : 'list',
  use: {
    baseURL: IS_CLOUD_NATIVE ? 'https://localhost:8443' : `http://127.0.0.1:${FRONTEND_PORT}`,
    ignoreHTTPSErrors: true,
    ...(IS_CLOUD_NATIVE
      ? { launchOptions: { args: ['--allow-insecure-localhost'] } }
      : {}),
    trace: 'retain-on-failure',
    screenshot: 'only-on-failure',
    video: 'retain-on-failure',
  },
  // NEXT_DIST_DIR points next dev at a separate build tree so its
  // lockfile doesn't collide with the dev shell running out of `.next/`
  // on port 13002 (next dev refuses to start a second instance against
  // the same lock dir).
  webServer: IS_CLOUD_NATIVE
    ? {
        command: 'node e2e/cloud/native-servers.mjs',
        url: 'https://localhost:8443/share-login',
        ignoreHTTPSErrors: true,
        reuseExistingServer: !isCI,
        timeout: 240_000,
        cwd: join(__dirname),
      }
    : {
        command: `npm run build && npx next start -H 127.0.0.1 -p ${FRONTEND_PORT}`,
        env: {
          NEXT_DIST_DIR: '.next-e2e',
          // NEXT_PUBLIC_API_URL pins the openapi-fetch base to the
          // frontend's OWN origin so client-side API calls go through
          // Next.js's `/api/*` rewrite proxy → backend instead of the
          // admin-SSH-tunnel branch in `lib/api.getApiBase()` (which
          // would hit the backend directly on 18004 and trip CORS
          // preflight from the 13004 origin — every page that depends
          // on /api/services then renders empty).
          NEXT_PUBLIC_API_URL: `http://127.0.0.1:${FRONTEND_PORT}`,
          // Route-handler /api/* and /js/* proxies (lib/apiSsrProxy.ts) and SSR
          // prefetches (lib/ssr/upstream.ts) read API_PROXY_URL at runtime.
          API_PROXY_URL: `http://127.0.0.1:${BACKEND_PORT}`,
        },
        url: `http://127.0.0.1:${FRONTEND_PORT}`,
        reuseExistingServer: !isCI,
        timeout: 180_000,
        cwd: join(__dirname),
      },
  globalSetup: IS_CLOUD_NATIVE ? undefined : require.resolve('./e2e/global-setup'),
  globalTeardown: IS_CLOUD_NATIVE
    ? require.resolve('./e2e/cloud/csp-teardown')
    : require.resolve('./e2e/global-teardown'),

  projects:
    process.env.PROJECTS === 'all'
      ? [
          { name: 'chromium', use: { ...devices['Desktop Chrome'] } },
          { name: 'firefox', use: { ...devices['Desktop Firefox'] } },
          { name: 'webkit', use: { ...devices['Desktop Safari'] } },
        ]
      : process.env.PROJECTS
      ? [
          { name: 'chromium', use: { ...devices['Desktop Chrome'] } },
          { name: 'firefox', use: { ...devices['Desktop Firefox'] } },
          { name: 'webkit', use: { ...devices['Desktop Safari'] } },
        ].filter((p) => process.env.PROJECTS!.split(',').includes(p.name))
      : [{ name: 'chromium', use: { ...devices['Desktop Chrome'] } }],
})
