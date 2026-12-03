import type { Metadata } from "next";
import { Suspense } from "react";
import { Inter } from "next/font/google";
import { cookies, headers } from "next/headers";
import { QueryClient, dehydrate } from "@tanstack/react-query";
import type { DehydratedState } from "@tanstack/react-query";
import "./globals.css";
import QueryProvider, { ReloadLoopGuard, StoreHydrator, WebVitalsReporter } from "@/components/QueryProvider";
import { ThemeProvider } from "next-themes";
import { AppLayout } from "@/components/AppLayout";
import { ServerFooter } from "@/components/ServerFooter";
import { SIDEBAR_COLLAPSED_COOKIE } from "@/lib/utils";
import { isPublicRequest } from "@/lib/networkTrust";
import { ErrorBoundaryWithRouteReset } from "@/components/AnalyticsCard";
import { queryKeys, seedBootstrapDependentCaches } from "@/lib/api";
import { fetchBootstrapServerSide } from '@/lib/ssr/upstream';
import { shouldLoadRumScript } from "@/lib/ssr/upstream";

const inter = Inter({ subsets: ["latin"], display: "swap", preload: false });

export const metadata: Metadata = {
  title: "Fastly Log Analytics",
  description: "Modern log analytics, powered by Fastly Object Storage",
};

// force-dynamic is REQUIRED for the per-request SSR fetch of
// /api/bootstrap below. Without it Next.js would statically generate
// the layout at build time (when the backend isn't reachable) and
// the dehydrated state would be permanently empty. Earlier comments
// here documented the removal of force-dynamic for the modulepreload
// optimization — that trade-off is reversed now that the layout has
// real per-request work to do.
export const dynamic = "force-dynamic";

export default async function RootLayout({
  children,
}: Readonly<{
  children: React.ReactNode;
}>) {

  // Read the sidebar-collapsed cookie server-side so SSR paints the
  // correct width on first render. Without this, the client useState
  // initializer (which reads the cookie in the browser) would flip the
  // sidebar from expanded → collapsed during hydration, producing a
  // visible flash on every page load for users with a collapsed pref.
  const isStaticExport = process.env.STATIC_EXPORT === "1";
  const initialSidebarCollapsed = isStaticExport
    ? false
    : (await cookies()).get(SIDEBAR_COLLAPSED_COOKIE)?.value === "1";

  // Per-request CSP nonce, set by proxy.ts. Next.js auto-applies it to
  // its own injected <script>/<link> tags; we have to pass it manually to
  // next-themes (its theme-bootstrap inline script doesn't read the
  // header) so the strict script-src nonce policy doesn't drop it.
  const requestHeaders = isStaticExport ? new Headers() : await headers();
  const nonce = requestHeaders.get("x-nonce") ?? undefined;

  // ADR-023: Per-request SSR bootstrap fetch forwards X-Remote-Analyst on Caddy-proxied requests (lib/ssr/upstream.ts) and degrades to null on failure.
  const bootstrap = await fetchBootstrapServerSide();
  let dehydratedState: DehydratedState | null = null;
  const ssrShell = {
    activeServiceId: bootstrap?.active_service_id ?? null,
    isRumEnabled: false,
    isCmcdEnabled: false,
  };

  if (bootstrap) {
    const client = new QueryClient();
    client.setQueryData(queryKeys.bootstrap(), bootstrap);
    // Mirror the dependent-cache seeds from useBootstrap.queryFn via shared
    // seedBootstrapDependentCaches so hooks gated on the bootstrap status flip
    // find their slice in cache too.
    seedBootstrapDependentCaches(client, bootstrap);
    if (ssrShell.activeServiceId) {
      const activeSvc = bootstrap.services?.find(
        (service) => service.service_id === ssrShell.activeServiceId,
      );
      ssrShell.isRumEnabled = activeSvc?.rum_enabled === true;
      ssrShell.isCmcdEnabled = activeSvc?.cmcd_enabled === true;
    }
    dehydratedState = dehydrate(client);
  }
  const loadRumScript = shouldLoadRumScript({
    host: requestHeaders.get("host"),
    proxiedByCaddy: isPublicRequest(requestHeaders),
    rumEnabled: ssrShell.isRumEnabled,
  });

  return (
    <html lang="en" suppressHydrationWarning>
      <head>
        {/* RUM collector script only when the active service has RUM
            enabled — an unconditional emit makes every page load proxy
            /js/rum.js to the backend, which fails (ECONNRESET log spam)
            or 404s on services without RUM. */}
        {loadRumScript && <script src="/js/rum.js" nonce={nonce} async />}
      </head>
      <body className={`${inter.className} antialiased`} suppressHydrationWarning>
        {/* Skip-to-content link: first focusable element, visually hidden
            until keyboard-focused. Without it, keyboard users have to tab
            through the entire sidebar nav on every page load before
            reaching the page body. */}
        <a
          href="#main"
          className="sr-only focus:not-sr-only focus:fixed focus:top-2 focus:left-2 focus:z-50 focus:rounded focus:bg-background focus:px-3 focus:py-2 focus:text-sm focus:font-medium focus:shadow focus:ring-2 focus:ring-primary"
        >
          Skip to main content
        </a>
        <ThemeProvider
          attribute="class"
          defaultTheme="system"
          enableSystem
          disableTransitionOnChange
          nonce={nonce}
        >
          {/* Reload-loop breaker: if the SAME path hard-loads too many times in
              a short window (a stale-tab post-deploy reload loop), render a
              recovery prompt instead of the app subtree below — not mounting the
              app is what stops the loop from re-arming. Wraps QueryProvider so a
              tripped state also halts the WebVitals POSTs that flooded RUM. */}
          <ReloadLoopGuard>
          <QueryProvider dehydratedState={dehydratedState}>
            {/* Rehydrate the persisted Zustand stores (service / timezone /
                debug) AFTER mount. They use persist({ skipHydration:true })
                so the first client render matches the server's default
                state — without this the synchronous localStorage read at
                module load diverges from SSR and throws React #418 across
                the sidebar nav + services table. */}
            <StoreHydrator />
            {/* WebVitalsReporter renders nothing; it just registers the
                useReportWebVitals callback that POSTs LCP/INP/CLS/FCP/
                TTFB to /api/web-vitals as they fire. Mounting inside
                QueryProvider keeps it under the same React tree as the
                rest of the app so the existing fetch wrapper / origin
                handling Just Works. */}
            <WebVitalsReporter />
            <AppLayout
              initialCollapsed={initialSidebarCollapsed}
              ssrActiveServiceId={ssrShell.activeServiceId}
              ssrIsRumEnabled={ssrShell.isRumEnabled}
              ssrIsCmcdEnabled={ssrShell.isCmcdEnabled}
              serverFooter={
                <Suspense fallback={<div aria-hidden="true" className="mt-12 h-[50px]" />}>
                  <ServerFooter />
                </Suspense>
              }
            >
              <ErrorBoundaryWithRouteReset>{children}</ErrorBoundaryWithRouteReset>
            </AppLayout>
          </QueryProvider>
          </ReloadLoopGuard>
        </ThemeProvider>
      </body>
    </html>
  );
}
