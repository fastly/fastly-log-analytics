const SECONDS = {
  "1 second": 1,
  "1 minute": 60,
  "5 minutes": 300,
  "1 hour": 3600,
  "1 day": 86400,
} as const;

/** Chart bucket intervals the UI and Cloud engine send; a subset of backend `CHART_INTERVAL_SECONDS`. */
export const CHART_INTERVAL_SECONDS: typeof SECONDS & Readonly<Record<string, number>> = SECONDS;
