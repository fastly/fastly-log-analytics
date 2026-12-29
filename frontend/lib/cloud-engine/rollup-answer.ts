import { assetsFromRollup, type AssetsRollupBody } from "./assets-rollup";
import type { CmcdQueryParams } from "./cmcd";
import { cmcdFromRollup } from "./cmcd-rollup";
import type { Manifest } from "./dashboard/manifest";
import type { PrefetchedRollupManifest, RollupResult } from "./dashboard/rollup-query";
import type { InsightsRequest } from "./insights";
import { insightsBaselineFromRollup, insightsBaselineRollup, insightsFromRollup, type InsightsRollupRequest } from "./insights-rollup";
import type { NetworkQueryParams } from "./network";
import { networkFromRollup } from "./network-rollup";
import { originFromRollup, type OriginRollupBody } from "./origin-rollup";
import { performanceFromRollup, type PerformanceRollupBody } from "./performance-rollup";
import type { RumQueryParams } from "./rum";
import { queryRumWireFromRollup } from "./rum-rollup";
import { securityFromRollup, type SecurityRollupBody } from "./security-rollup";
import { valueFromRollup, type ValueRollupBody } from "./value-rollup";

export type RollupAnswerSource = Parameters<typeof networkFromRollup>[2];

export type RollupAnswerOptions = {
  rawManifest?: Manifest;
  rollupManifest?: PrefetchedRollupManifest;
  onRawManifest?: (entry: { from: string; to: string; manifest: Manifest }) => void;
};

type Answer = (
  path: string,
  params: Record<string, unknown>,
  source: RollupAnswerSource,
  signal?: AbortSignal,
  options?: RollupAnswerOptions,
) => Promise<unknown>;

const network: Answer = (path, params, source, signal, options) =>
  networkFromRollup(path, params as NetworkQueryParams, source, signal, undefined, options);
const performance: Answer = (path, params, source, signal, options) =>
  performanceFromRollup(path, params as PerformanceRollupBody, source, signal, undefined, options);

const security: Answer = (path, params, source, signal, options) =>
  securityFromRollup(path, params as SecurityRollupBody, source, signal, undefined, options);

const ANSWERS: Record<string, Answer> = {
  "/api/network-health": network,
  "/api/network-quality": network,
  "/api/network/bundle": network,
  "/api/origin/aggregates": (path, params, source, signal, options) =>
    originFromRollup(path, params as OriginRollupBody, source, signal, undefined, options),
  "/api/performance": performance,
  "/api/performance/aggregates": performance,
  "/api/security/aggregates": security,
  "/api/security/bundle": security,
  "/api/security/threat-intel": security,
  "/api/assets/aggregates": (path, params, source, signal, options) =>
    assetsFromRollup(path, params as AssetsRollupBody, source, signal, undefined, options),
  "/api/cmcd/aggregates": (_path, params, source, signal) =>
    cmcdFromRollup(params as CmcdQueryParams, source, signal),
  "/api/rum/analytics": (_path, params, source, signal, options) =>
    queryRumWireFromRollup(source, { ...(params as RumQueryParams), signal }, options),
  "/api/value/summary": (path, params, source, signal, options) =>
    valueFromRollup(path, params as ValueRollupBody, source, signal, undefined, options),
  // The adapter passes only unfiltered baselines; the window is read raw on the page.
  "/api/insights": async (_path, body, source, signal, options): Promise<RollupResult | null> => {
    const result = await insightsBaselineFromRollup(body as InsightsRequest, [], source, signal, undefined, options);
    return result && insightsBaselineRollup(result);
  },
  "/api/insights/rollup": (_path, body, source, signal, options) =>
    insightsFromRollup(
      body as InsightsRollupRequest,
      [],
      source,
      signal,
      undefined,
      options?.onRawManifest ? { onRawManifest: options.onRawManifest } : undefined,
    ),
};

/**
 * Answers one Cloud read from v3 summaries, or null when the raw scan must: the
 * response body for /network, /origin, /performance, /security, /assets and
 * /fastly-value, or the /insights baseline cut by `insightsBaselineRollup`.
 * Every answer is plain data that structured cloning keeps unchanged, so the
 * dashboard engine worker runs this off the page's main thread and the page
 * falls back to it in-thread.
 */
export function answerFromRollup(
  path: string,
  params: Record<string, unknown>,
  source: RollupAnswerSource,
  signal?: AbortSignal,
  options?: RollupAnswerOptions,
): Promise<unknown> {
  const answer = ANSWERS[path];
  return answer ? answer(path, params, source, signal, options) : Promise.resolve(null);
}
