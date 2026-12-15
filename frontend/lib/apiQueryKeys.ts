import type { FiltersPayload } from "@/types/api";
import { withCustomLogFields, type LogFieldsCatalogLike } from "./apiLogFields";

export const queryKeys = {
  bootstrap: () => ["bootstrap"] as const,

  shareBanner: () => ["share-banner"] as const,

  services: () => ["services"] as const,

  systemJobs: () => ["system-jobs"] as const,

  views: (serviceId: string | null | undefined) => ["views", serviceId] as const,

  presets: (serviceId: string | null | undefined) => ["query", "presets", serviceId] as const,

  logExtents: (serviceId: string | null | undefined) => ["log-extents", serviceId] as const,
  logExtentsAll: () => ["log-extents"] as const,

  scoringLabels: (serviceId: string | null | undefined) => ["scoring-labels", serviceId] as const,
  scoringLabelsAll: () => ["scoring-labels"] as const,

  rumStatus: (serviceId: string | null | undefined) => ["rum-status", serviceId] as const,
  rumStatusAll: () => ["rum-status"] as const,
  rumVersions: (serviceId: string | null | undefined) => ["rum-versions", serviceId] as const,
  scoringStatusAll: () => ["scoring-status"] as const,

  serviceLogFields: (serviceId: string | null | undefined) => ["services", serviceId, "fields"] as const,
  serviceLoggingSettings: (serviceId: string | null | undefined) =>
    ["services", serviceId, "logging-settings"] as const,
  cmcdAll: () => ["cmcd"] as const,

  scoring: {
    cloudOperationalLogging: () => ["cloud-operational-logging"] as const,
    analyticsComposite: (serviceId: string | null | undefined) =>
      ["scoring-analytics-composite", serviceId] as const,
    configComposite: (serviceId: string | null | undefined) =>
      ["scoring-config-composite", serviceId] as const,
    health: (serviceId: string | null | undefined, sinceHours: number) =>
      ["scoring-health", serviceId, sinceHours] as const,
    topFlagged: (serviceId: string | null | undefined, sinceHours: number) =>
      ["scoring-top-flagged", serviceId, sinceHours] as const,
    topFlaggedFor: (serviceId: string | null | undefined) => ["scoring-top-flagged", serviceId] as const,
    scoreDistribution: (serviceId: string | null | undefined, sinceHours: number) =>
      ["scoring-score-dist", serviceId, sinceHours] as const,
    latencyTimeseries: (serviceId: string | null | undefined, sinceHours: number) =>
      ["scoring-latency-timeseries", serviceId, sinceHours] as const,
    compliance: (serviceId: string | null | undefined, sinceHours: number) =>
      ["scoring-compliance", serviceId, sinceHours] as const,
    evaluation: (serviceId: string | null | undefined) => ["scoring-evaluation", serviceId] as const,
    curves: (serviceId: string | null | undefined) => ["scoring-curves", serviceId] as const,
    evaluationPerReason: (serviceId: string | null | undefined) =>
      ["scoring-evaluation-per-reason", serviceId] as const,
    perReasonAuc: (serviceId: string | null | undefined) => ["scoring-per-reason-auc", serviceId] as const,
    thresholdPreview: (serviceId: string | null | undefined, threshold: number, sinceHours: number) =>
      ["scoring-threshold-preview", serviceId, threshold, sinceHours] as const,
    thresholdPreviewFor: (serviceId: string | null | undefined) =>
      ["scoring-threshold-preview", serviceId] as const,
    thresholdCommitted: (serviceId: string | null | undefined) =>
      ["scoring-threshold-committed", serviceId] as const,
    enforceThreshold: (serviceId: string | null | undefined) =>
      ["scoring-enforce-threshold", serviceId] as const,
    enforceStatusCode: (serviceId: string | null | undefined) =>
      ["scoring-enforce-status-code", serviceId] as const,
    l2Enforce: (serviceId: string | null | undefined) => ["scoring-l2-enforce", serviceId] as const,
    excludeRegex: (serviceId: string | null | undefined) => ["scoring-exclude-regex", serviceId] as const,
    matrixVersions: (serviceId: string | null | undefined) => ["scoring-matrix-versions", serviceId] as const,
    audit: (serviceId: string | null | undefined, limit: number) => ["scoring-audit", serviceId, limit] as const,
    auditFor: (serviceId: string | null | undefined) => ["scoring-audit", serviceId] as const,
    sessionEvents: (serviceId: string | null | undefined, sessionId: string) =>
      ["scoring-session-events", serviceId, sessionId] as const,
    status: (serviceId: string | null | undefined) => ["scoring-status", serviceId] as const,
    byPrefix: (prefix: string, serviceId: string | null | undefined) => [prefix, serviceId] as const,
  },

  syncStatus: (serviceId: string | null | undefined) => ["sync-status", serviceId] as const,
  syncStatusAll: () => ["sync-status"] as const,

  lastSync: (serviceId: string | null | undefined) => ["last-sync", serviceId] as const,
  lastSyncAll: () => ["last-sync"] as const,

  logFieldsCatalog: (serviceId?: string) =>
    serviceId ? (["log-fields-catalog", serviceId] as const) : (["log-fields-catalog"] as const),
  customFields: (serviceId: string | null | undefined) => ["custom-fields", serviceId] as const,
  servicesCatalog: () => ["services", "catalog"] as const,
  provisionServices: (token: string, cloudMode: boolean) =>
    ["provision-services", token, cloudMode] as const,

  loggingSettingsLegacy: (serviceId: string | null | undefined) =>
    ["loggingSettings", serviceId] as const,
  alerts: (serviceId: string | null | undefined) => ["alerts", serviceId ?? null] as const,
  alertsAll: () => ["alerts"] as const,
  alertPreview: (params: unknown) => ["alert-preview", params] as const,

  realtimeSeed: (serviceId: string | null | undefined) => ["realtime-seed", serviceId] as const,
  botSources: () => ["bot-sources"] as const,
  controlRoomCorrelate: (serviceId: string | null | undefined, dimension: string, limit: number) =>
    ["control-room", "correlate", serviceId, dimension, limit] as const,

  rumLiveEvents: (
    serviceId: string | null | undefined,
    rangeKey: string,
    anchor: unknown,
    filterPayload: unknown,
  ) => ["rum-live-events", serviceId, rangeKey, anchor, filterPayload] as const,
  rumResourceTimings: (
    serviceId: string | null | undefined,
    rangeKey: string,
    anchor: unknown,
    filterPayload: unknown,
  ) => ["rum-resource-timings", serviceId, rangeKey, anchor, filterPayload] as const,
  rumRequestLog: (
    serviceId: string | null | undefined,
    reqId: string | null | undefined,
    time: string | null | undefined,
  ) => ["rum-request-log", serviceId, reqId, time] as const,

  shareAuthConfig: () => ["share-auth-config"] as const,
  shareInviteClaim: (inviteToken: string | null) => ["share-invite-claim", inviteToken] as const,
  cloudSetupStatus: () => ["cloud-setup-status"] as const,
  debugRecentPostgres: () => ["debug", "recent-postgres"] as const,

  sessions: {
    list: (serviceId: string | null | undefined, ...args: unknown[]) =>
      ["sessions", "list", serviceId, ...args] as const,
    listFor: (serviceId: string | null | undefined) => ["sessions", "list", serviceId] as const,
    detail: (
      serviceId: string | null | undefined,
      idOrIp: unknown,
      ja4?: unknown,
      sessionStart?: unknown,
    ) =>
      ja4 !== undefined || sessionStart !== undefined
        ? (["sessions", "detail", serviceId, idOrIp, ja4, sessionStart] as const)
        : (["sessions", "detail", serviceId, idOrIp] as const),
    detailPage: (serviceId: string | null | undefined, token: string | null | undefined) =>
      ["sessions", "detail", serviceId, token] as const,
    streamDetail: (serviceId: string | null | undefined, token: string | null | undefined) =>
      ["sessions", "detail", serviceId, token] as const,
  },

  insights: {
    forService: (serviceId: string | null | undefined) => ["insights", serviceId] as const,
    availability: (serviceId: string | null | undefined) =>
      ["insights", "availability", serviceId] as const,
    window: (
      serviceId: string | null | undefined,
      windowHours: string,
      baselineHours: string,
      ...extras: unknown[]
    ) => ["insights", serviceId, windowHours, baselineHours, ...extras] as const,
    cacheCollapseDetail: (
      serviceId: string | null | undefined,
      url: string | null,
      windowHours: string,
      baselineHours: string,
    ) => ["insights", "cache-collapse-detail", serviceId, url, windowHours, baselineHours] as const,
  },

  network: {
    quality: (
      serviceId: string | null | undefined,
      startTime: string | null,
      endTime: string | null,
      filterPayload: unknown,
      regionCountry: string,
    ): unknown[] => ["network", "quality", serviceId, startTime, endTime, filterPayload, regionCountry],
    transport: (
      serviceId: string | null | undefined,
      startTime: string | null | undefined,
      endTime: string | null | undefined,
      filterPayload: unknown,
    ): unknown[] => ["network", "bundle", "transport", serviceId, startTime, endTime, filterPayload],
  },

  security: {
    threatIntel: (
      serviceId: string | null | undefined,
      startTime: string | null | undefined,
      endTime: string | null | undefined,
      filterPayload?: unknown,
    ): unknown[] =>
      filterPayload && typeof filterPayload === "object" && Object.keys(filterPayload).length > 0
        ? ["security", "threat-intel", serviceId, startTime, endTime, filterPayload]
        : ["security", "threat-intel", serviceId, startTime, endTime],
  },

  highScaleRequestFacts: (
    serviceId: string | null | undefined,
    startTime: string | null | undefined,
    endTime: string | null | undefined,
    pageSize: number,
    cursor: string | null,
    filterKey: string,
  ) =>
    filterKey === "||||"
      ? (["high-scale", "request-facts", serviceId, startTime, endTime, pageSize, cursor] as const)
      : ([
          "high-scale",
          "request-facts",
          serviceId,
          startTime,
          endTime,
          pageSize,
          cursor,
          filterKey,
        ] as const),

  usage: {
    all: () => ["usage"] as const,
    prefillFull: (serviceId: string | null | undefined) =>
      ["usage", "prefill-full", serviceId] as const,
    prefillRates: (serviceId: string | null | undefined) =>
      ["usage", "prefill-rates", serviceId] as const,
    storage: (
      serviceId: string | null | undefined,
      startTime: string | null | undefined,
      endTime: string | null | undefined,
    ) => ["usage", "storage", serviceId, startTime, endTime] as const,
    operations: (
      serviceId: string | null | undefined,
      startTime: string | null | undefined,
      endTime: string | null | undefined,
      activityBy: string,
    ) => ["usage", "operations", serviceId, startTime, endTime, activityBy] as const,
    bandwidth: (
      serviceId: string | null | undefined,
      startTime: string | null | undefined,
      endTime: string | null | undefined,
      activityBy: string,
    ) => ["usage", "bandwidth", serviceId, startTime, endTime, activityBy] as const,
    logActivity: (
      serviceId: string | null | undefined,
      startTime: string | null | undefined,
      endTime: string | null | undefined,
      activityBy: string,
    ) => ["usage", "log-activity", serviceId, startTime, endTime, activityBy] as const,
    rumBreakdown: (
      serviceId: string | null | undefined,
      startTime: string | null | undefined,
      endTime: string | null | undefined,
    ) => ["usage", "rum-breakdown", serviceId, startTime, endTime] as const,
    compute: (
      serviceId: string | null | undefined,
      startTime: string | null | undefined,
      endTime: string | null | undefined,
    ) => ["usage", "compute", serviceId, startTime, endTime] as const,
  },

  admin: {
    shareStatus: () => ["admin", "share", "status"] as const,
    shareLive: () => ["admin", "share", "live"] as const,
    ingestStatus: () => ["admin", "ingest-status"] as const,
    ingestLedger: (statusFilter: string, serviceId: string | null | undefined, offset: number) =>
      ["admin", "ingest-ledger", statusFilter, serviceId ?? null, offset] as const,
    healthSnapshot: () => ["admin", "health-snapshot"] as const,
    metadataStorage: () => ["admin", "metadata-storage"] as const,
    debugSettings: () => ["admin", "debug-settings"] as const,
    status: () => ["admin", "status"] as const,

    overviewAll: () => ["admin", "overview"] as const,
    overviewQueriesSummary: () => ["admin", "overview", "queries-summary"] as const,
    overviewLogAccounting: (serviceId: string | null | undefined) =>
      ["admin", "overview", "log-accounting", serviceId] as const,
    overviewSlowQueriesCount: (serviceId: string | null | undefined) =>
      ["admin", "overview", "slow-queries-count", serviceId] as const,

    queryMonitorConfig: () => ["admin", "query-monitor", "config"] as const,
    queryMonitorSnapshot: (includeCompleted: boolean) =>
      ["admin", "query-monitor", "snapshot", includeCompleted] as const,
    queryMonitorSnapshotAll: () => ["admin", "query-monitor", "snapshot"] as const,
    queryMonitorSlowHistory: (mode: string, thresholdMs: number) =>
      ["admin", "query-monitor", "slow-history", mode, thresholdMs] as const,
    queryMonitorDetail: (queryId: number | null) => ["admin", "query-monitor", "detail", queryId] as const,

    quarantineSummary: (serviceId: string | null | undefined) =>
      ["admin", "quarantine", "summary", serviceId] as const,
    quarantineList: (serviceId: string | null | undefined, errorCategory: string, offset: number) =>
      ["admin", "quarantine", "list", serviceId, errorCategory, offset] as const,
    quarantineAll: () => ["admin", "quarantine"] as const,

    cronLogs: (serviceId: string | null | undefined, taskFilter: string, statusFilter: string) =>
      ["admin", "cron-logs", serviceId, taskFilter, statusFilter] as const,
    cronLogsFor: (serviceId: string | null | undefined) => ["admin", "cron-logs", serviceId] as const,
    cronLogsAll: () => ["admin", "cron-logs"] as const,
    cronLogsRecent: (serviceId: string | null | undefined) => ["admin", "cron-logs-recent", serviceId] as const,
    cronLogsRecentAll: () => ["admin", "cron-logs-recent"] as const,
    cronSchedule: (serviceId: string | null | undefined) => ["admin", "cron-schedule", serviceId] as const,

    auditLogs: (serviceId: string | null | undefined, eventFilter: string) =>
      ["admin", "audit-logs", serviceId, eventFilter] as const,
    auditLogsFor: (serviceId: string | null | undefined) => ["admin", "audit-logs", serviceId] as const,
    ingestedFiles: (serviceId: string | null | undefined) => ["admin", "ingested-files", serviceId] as const,
    schema: (serviceId: string | null | undefined) => ["admin", "schema", serviceId] as const,
    schemaAll: () => ["admin", "schema"] as const,

    storage: (serviceId: string | null | undefined) => ["admin", "storage", serviceId] as const,
    storageAll: () => ["admin", "storage"] as const,
    storageTree: (serviceId: string | null | undefined) => ["admin", "storage-tree", serviceId] as const,
    rawTree: (serviceId: string | null | undefined) => ["admin", "raw-tree", serviceId] as const,
    fileTree: (type: "storage" | "raw", serviceId: string | null | undefined, prefix: string) =>
      ["admin", type === "storage" ? "storage-tree" : "raw-tree", serviceId, prefix] as const,
    fileTreeFor: (type: "storage" | "raw", serviceId: string | null | undefined) =>
      ["admin", type === "storage" ? "storage-tree" : "raw-tree", serviceId] as const,
    clickhouseStatus: (serviceId: string | null | undefined) =>
      ["admin", "clickhouse", "status", serviceId] as const,
    popLocations: () => ["pop-locations"] as const,
    usageLoggingSettings: () => ["usage-logging-settings"] as const,
    usageLogAll: () => ["usage-log"] as const,
    usageLog: (
      kind: string,
      serviceId: string | null | undefined,
      preset: number | string,
      usageType: string,
      processFilter: string,
      operationFilter: string,
    ) => ["usage-log", kind, serviceId, preset, usageType, processFilter, operationFilter] as const,
    logAccounting: (hours: number, by: string) => ["log-accounting", hours, by] as const,
    shareAuditLogs: (filters: unknown) => ["share-audit-logs", filters] as const,
  },

  filtered: (
    domain: string,
    endpoint: string,
    serviceId: string | null,
    startTime: string,
    endTime: string,
    filters: FiltersPayload,
    ...extras: unknown[]
  ) => [domain, endpoint, serviceId, startTime, endTime, filters, ...extras] as const,
};

export interface BootstrapCacheSeedSource {
  runtime_mode?: unknown;
  active_service_id?: string | null;
  views?: unknown;
  log_fields_catalog?: LogFieldsCatalogLike;
  sync_status?: unknown;
  log_extents?: unknown;
  schema?: unknown;
  table_name?: unknown;
  auxiliary_tables?: unknown;
  cron_runs_first_page?: unknown;
  last_sync?: unknown;
  scoring_labels?: unknown;
  services?: unknown;
  share_banner?: {
    sharing_active?: boolean | null;
    public_url?: string | null;
  } | null;
}

/**
 * Log field settings change only when a user saves them, so everything derived from them
 * (bootstrap's `active_log_field_ids` included) is refreshed on that save and not otherwise.
 */
export function invalidateLogFieldQueries(
  queryClient: { invalidateQueries: (filters: { queryKey: readonly unknown[] }) => unknown },
  serviceId: string,
): void {
  for (const queryKey of [
    queryKeys.bootstrap(),
    queryKeys.services(),
    queryKeys.customFields(serviceId),
    queryKeys.logFieldsCatalog(serviceId),
  ]) {
    void queryClient.invalidateQueries({ queryKey })
  }
}

export function seedBootstrapDependentCaches(
  queryClient: { setQueryData: (queryKey: readonly unknown[], updater: unknown) => unknown },
  data: BootstrapCacheSeedSource | null | undefined,
): void {
  if (!data) return;
  if (data.active_service_id) {
    const sid = data.active_service_id;
    if (Array.isArray(data.views)) {
      queryClient.setQueryData(queryKeys.views(sid), data.views);
    }
    if (data.log_fields_catalog) {
      // Native Cloud bootstrap embeds only built-ins; this cache stays fresh until the next settings change.
      const service = data.runtime_mode === "cloud" && Array.isArray(data.services)
        ? data.services.find(item => item.service_id === sid)
        : undefined;
      const customFields = service?.log_fields?.custom_fields;
      const catalog = Array.isArray(customFields) && customFields.length
        ? withCustomLogFields(data.log_fields_catalog, customFields)
        : data.log_fields_catalog;
      queryClient.setQueryData(queryKeys.logFieldsCatalog(sid), catalog);
    }
    // Cloud's bootstrap carries neither; a seeded null would count as fresh and stop the header fetching.
    if (data.sync_status !== undefined) {
      queryClient.setQueryData(queryKeys.syncStatus(sid), data.sync_status);
    }
    if (data.log_extents) {
      queryClient.setQueryData(queryKeys.logExtents(sid), data.log_extents);
    }
    const seededSchemaList = data.schema;
    const seededTableName = data.table_name;
    const seededAuxTables = data.auxiliary_tables;
    if (
      (data.runtime_mode !== "high_scale" || seededAuxTables !== undefined) &&
      Array.isArray(seededSchemaList) &&
      seededSchemaList.length > 0 &&
      typeof seededTableName === "string"
    ) {
      queryClient.setQueryData(queryKeys.admin.schema(sid), {
        schema: seededSchemaList,
        table_name: seededTableName,
        ...(seededAuxTables !== undefined ? { auxiliary_tables: seededAuxTables } : {}),
      });
    }
    if (data.cron_runs_first_page) {
      queryClient.setQueryData(queryKeys.admin.cronLogsRecent(sid), data.cron_runs_first_page);
    }
    if (data.last_sync !== undefined) {
      queryClient.setQueryData(queryKeys.lastSync(sid), data.last_sync);
    }
    if (data.scoring_labels) {
      queryClient.setQueryData(queryKeys.scoringLabels(sid), data.scoring_labels);
    }
  }
  if (Array.isArray(data.services)) {
    queryClient.setQueryData(queryKeys.services(), {
      services: data.services,
      _section_timings: [],
    });
  }
  const shareBanner = data.share_banner;
  if (shareBanner && typeof shareBanner === "object") {
    queryClient.setQueryData(queryKeys.shareBanner(), {
      sharing_active: !!shareBanner.sharing_active,
      public_url: typeof shareBanner.public_url === "string" ? shareBanner.public_url : null,
    });
  }
}
