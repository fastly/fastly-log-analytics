const NOT_HUMAN = [
  "bot", "crawler", "spider", "slurp", "archiver", "scraper", "externalagent", "extended", "headless",
];

function agentStem(uaL: string): string {
  const match = /([a-z0-9]+)-(?:user|externalfetcher)/.exec(uaL);
  return match ? match[1] : "";
}

function refererStem(refL: string): string {
  const match = /https?:\/\/(?:www\.)?([^/.:;\s]+)/.exec(refL);
  return match ? match[1] : "";
}

/** Matches summary.rs `ref_stem` / `buildSecurityBotEfficiencySql` `ref_extracted`. */
export function refStem(
  ip: string,
  ua: string,
  referer: string,
  lower: (s: string) => string,
): string | null {
  if (!ip) return null;
  const uaL = lower(ua);
  const fetcher = uaL.includes("-user") || uaL.includes("-externalfetcher");
  if ((!fetcher && (referer === "" || referer === "-")) || NOT_HUMAN.some((w) => uaL.includes(w))) {
    return null;
  }
  const stem = (fetcher ? agentStem(uaL) : "") || refererStem(lower(referer));
  return stem || null;
}
