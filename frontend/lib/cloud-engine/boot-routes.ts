export {
  CLOUD_RAW_SCAN_PREFIXES,
  CLOUD_ROLLUP_WORKER_PREFIXES,
} from "../generated/routes.generated";

export const matchesCloudRoute = (pathname: string, prefixes: readonly string[]) =>
  prefixes.some((prefix) => pathname === prefix || pathname.startsWith(`${prefix}/`));
