'use client'

import React from 'react'
import {
  Activity,
  AlertTriangle,
  Bot,
  Clock,
  Cpu,
  Database,
  DollarSign,
  FileWarning,
  Globe,
  KeyRound,
  Layers,
  Lock,
  RotateCcw,
  Server,
  Settings,
  Shield,
  TrendingUp,
  Wifi,
  Zap,
} from 'lucide-react'
import { HelpSection } from '@/components/ui/confirm-dialog'

export const AdminOverviewCardHelp = ({ title }: { title: string }) => {
  const map: Record<string, { icon: typeof Activity; color: string; intro: string; label: string; body: string }> = {
    'Live Queries': {
      icon: Activity,
      color: 'text-blue-500',
      intro: 'Count of currently executing queries across ClickHouse and DuckDB-backed analytics engines.',
      label: 'When to Drill In',
      body: 'Spikes or stuck counts suggest heavy ad-hoc SQL or unindexed scans; click through to cancel runaway queries.',
    },
    'Ingest Gap': {
      icon: Database,
      color: 'text-amber-500',
      intro: 'Trailing 24-hour mismatch percentage between Fastly authoritative traffic counters and ingested rows.',
      label: 'Sustained Loss',
      body: 'Zero or near-zero gap means complete delivery; sustained loss highlights dropped log batches or FOS delivery interruptions.',
    },
    'Notable Slow Queries': {
      icon: Clock,
      color: 'text-amber-500',
      intro: 'Number of analytical queries exceeding 1,000 ms in the past 24 hours.',
      label: 'Performance Triage',
      body: 'Open Live Queries to review SQL shapes and durations when recurring slow queries degrade dashboard responsiveness.',
    },
    'Ingest Ledger': {
      icon: Layers,
      color: 'text-blue-500',
      intro: 'High-Scale worker ledger state summarizing discovered, claimed, committed, quarantined, and dead-letter artifacts.',
      label: 'Healthy Pipeline',
      body: 'Dead letters or quarantined files indicate repeated parse/schema failures and require inspection in Queue & Workers.',
    },
  }
  const cfg = map[title] ?? {
    icon: Activity,
    color: 'text-blue-500',
    intro: `Operational overview summary for ${title}.`,
    label: 'Drill-Down',
    body: 'Click the card to open the full operational console for detailed inspection.',
  }
  return <HelpSection intro={cfg.intro} items={[{ icon: cfg.icon, color: cfg.color, label: cfg.label, body: cfg.body }]} />
}

export const AdminServicesTableHelp = () => (
  <HelpSection
    intro="Configured Fastly services managed by this workspace, including storage mode, log cadence, RUM/NGWAF bindings, and lifecycle actions."
    items={[
      { icon: Server, color: 'text-blue-500', label: 'Provisioning & Recovery', body: 'Add a new Fastly service or restore/recover an existing configuration and its persisted metadata directly from Fastly Object Storage.' },
      { icon: Settings, color: 'text-emerald-500', label: 'Per-Service Actions', body: 'Use row action menus to configure cron intervals, log fields, API credentials, RUM snippets, or delete stored service data.' },
    ]}
  />
)

export const SystemHealthHelp = ({ isCloud }: { isCloud: boolean }) => (
  <HelpSection
    intro={
      isCloud
        ? 'Real-time Fastly Compute edge clock cadence, execution latency/vCPU ceilings, and in-browser query engine readiness.'
        : 'Real-time host vitals (1m/5m/15m CPU load, memory, data/root disks), ClickHouse disk pressure, cron liveness, and config backups.'
    }
    items={
      isCloud
        ? [
            { icon: Clock, color: 'text-blue-500', label: 'Edge Clock (/_tick)', body: 'Monitors the serverless ingestion tick probe; WAITING clears once the first tick lands, while DEGRADED flags missed ticks or ceiling hits.' },
            { icon: Zap, color: 'text-amber-500', label: 'Compute Ceilings', body: 'Track peak tick vCPU against the 1,000 ms budget and backend subrequests against the 32-call ceiling.' },
          ]
        : [
            { icon: Cpu, color: 'text-blue-500', label: 'Host Resource Thresholds', body: 'Load above vCPU count, memory/disk above 75% (amber) or 90% (red), and emergency ClickHouse disk modes warrant immediate cleanup or scaling.' },
            { icon: Shield, color: 'text-emerald-500', label: 'Scheduler & Config Backup', body: 'Confirms background cron ticks and off-VM configuration snapshots are staying fresh.' },
          ]
    }
  />
)

export const IngestQuarantineHelp = () => (
  <HelpSection
    intro="Malformed or unparseable log records isolated by the ingestion pipeline so broken payloads do not stall healthy log processing."
    items={[
      { icon: FileWarning, color: 'text-amber-500', label: 'Inspect & Purge', body: 'Expand Details to review failure categories, affected objects, or raw sample evidence before purging cleared quarantine items.' },
    ]}
  />
)

export const PricingRetentionHelp = () => (
  <HelpSection
    intro="Workspace-wide Fastly Class A/B, Compute, and CDN egress rate overrides used for all cost estimation cards and accounting views."
    items={[
      { icon: DollarSign, color: 'text-emerald-500', label: 'Negotiated Contract Rates', body: 'Leave blank to use Fastly published list rates, or enter contracted pricing; overrides apply immediately across historical Usage views.' },
    ]}
  />
)

export const GlobalSettingsHelp = () => (
  <HelpSection
    intro="Global workspace switches for diagnostic telemetry, FOS/CDN operation audit logging, POP coordinate refreshes, and bot intelligence registries."
    items={[
      { icon: Settings, color: 'text-blue-500', label: 'FOS / CDN Usage Logging', body: 'Enable to record individual Class A/B storage operations and CDN downloads into the Admin Usage Log with configurable retention.' },
    ]}
  />
)

export const BotSourcesHelp = () => (
  <HelpSection
    intro="External verified-bot registries (Google, Bing, OpenAI, etc.) and asynchronous reverse-DNS (FCrDNS) verification queue state."
    items={[
      { icon: Bot, color: 'text-blue-500', label: 'Registry Refresh & rDNS Cache', body: 'Refresh individual bot IP lists on demand or monitor pending FCrDNS verification lookups.' },
    ]}
  />
)

export const OperationalTrendHelp = ({ title }: { title: string }) => (
  <HelpSection
    intro={`60-second sampled historical metric for ${title}, retained for 30 days in PostgreSQL metric snapshots.`}
    items={[
      { icon: TrendingUp, color: 'text-blue-500', label: 'Correlation Across Windows', body: 'Switch between 1h, 6h, 24h, and 7d windows to distinguish transient traffic bursts from sustained resource growth or ingest lag.' },
    ]}
  />
)

export const ClickHouseVitalsHelp = () => (
  <HelpSection
    intro="Cluster-wide ClickHouse schema status paired with PostgreSQL publication manifest counts (published, pending, claimed, failed, expired)."
    items={[
      { icon: Activity, color: 'text-blue-500', label: 'Pending Age & Failed Batches', body: 'Growing Oldest Pending Age or non-zero failed counts signal ClickHouse backpressure or blocked artifact publication.' },
    ]}
  />
)

export const ClickHouseGenerationHelp = () => (
  <HelpSection
    intro="Currently active ClickHouse publication generation and covered dataset window for the selected service."
    items={[
      { icon: Layers, color: 'text-emerald-500', label: 'Replay Prefill', body: 'Use Use in Replay to populate the bounded replay panel with the active generation before running a rebuild or catch-up resume.' },
    ]}
  />
)

export const ClickHouseReplayHelp = () => (
  <HelpSection
    intro="Bounded administrative control to preview or execute re-ingestion of 1–100 sealed FOS artifacts into ClickHouse."
    items={[
      { icon: RotateCcw, color: 'text-amber-500', label: 'Dry-Run First', body: 'Rebuild targets a full dataset_id while Resume catches up unpublished batches for a generation. Always preview with dry-run first.' },
    ]}
  />
)

export const LiveQueriesPanelHelp = () => (
  <HelpSection
    intro="Real-time view of currently running queries and recently promoted completed queries across ClickHouse and DuckDB."
    items={[
      { icon: Activity, color: 'text-blue-500', label: 'Cancelling Runaway Workloads', body: 'Pause live polling to inspect SQL text safely, click a row for attribution details, or kill stuck queries hitting cluster memory/CPU.' },
    ]}
  />
)

export const SlowQueriesPanelHelp = () => (
  <HelpSection
    intro="Queries exceeding the slow latency threshold, ranked slowest-first across recent in-memory samples or persisted PostgreSQL/ClickHouse history."
    items={[
      { icon: Clock, color: 'text-amber-500', label: 'Historical Window Selector', body: 'Toggle between Recent and 1h/6h/24h persisted history modes to spot recurring dashboard widgets or ad-hoc SQL regressions.' },
    ]}
  />
)

export const RecentlyCompletedQueriesHelp = () => (
  <HelpSection
    intro="Trailing buffer of completed queries grouped by logical run ID so multi-query dashboard loads can be inspected together."
    items={[
      { icon: Layers, color: 'text-blue-500', label: 'Run Grouping', body: 'Expand grouped runs to trace total wall time, row counts, and execution order for a single page render.' },
    ]}
  />
)

export const ShareControlHelp = () => (
  <HelpSection
    intro="Master switch and origin URL binding controlling external share access, IP lockout caps, and emergency kill-switch termination."
    items={[
      { icon: Wifi, color: 'text-emerald-500', label: 'Sever All Access', body: 'Enabling Sharing opens access to invited analysts; Sever All Access immediately invalidates all active share tokens and sessions.' },
    ]}
  />
)

export const ShareInvitesHelp = () => (
  <HelpSection
    intro="Per-recipient share invitations with scoped service access, expiration timestamps, passkey/password credentials, and QR/link sharing."
    items={[
      { icon: KeyRound, color: 'text-blue-500', label: 'Credential Hygiene', body: 'Each invitation restricts which services an external viewer sees; deleting an invitation immediately boots any active session.' },
    ]}
  />
)

export const ShareSessionsHelp = () => (
  <HelpSection
    intro="Currently authenticated external share sessions showing analyst identity, sign-in method, client IP, failed attempts/lockouts, and last activity."
    items={[
      { icon: Lock, color: 'text-amber-500', label: 'Session Revocation', body: 'Use Boot to forcibly terminate an individual analyst session without disrupting other active share guests.' },
    ]}
  />
)

export const ShareAuditFilterHelp = () => (
  <HelpSection
    intro="Filter historical share security and access events by event type, recipient email substring, or ISO-8601 UTC time bounds."
    items={[
      { icon: Shield, color: 'text-blue-500', label: 'Security Triage', body: 'Filter failed logins or lockout events during an incident before inspecting chronological rows below.' },
    ]}
  />
)

export const ShareAuditEventsHelp = () => (
  <HelpSection
    intro="Chronological audit trail of share lifecycle actions, logins, failed attempts, lockouts, and manual session boots."
    items={[
      { icon: Activity, color: 'text-emerald-500', label: 'Compliance & Forensics', body: 'Retains client IP and exact event timestamp for verifying who accessed shared service views.' },
    ]}
  />
)

export const UsageLogKpiHelp = ({ title }: { title: string }) => {
  const map: Record<string, { icon: typeof Zap; color: string; intro: string; label: string; body: string }> = {
    'FOS Class A Ops': {
      icon: Zap,
      color: 'text-blue-500',
      intro: 'Write/mutating and listing operations against Fastly Object Storage (PUT, LIST, DELETE) for the active filter window.',
      label: 'Cost Driver',
      body: 'High LIST or frequent small-object PUT counts increase Class A billing; batching and manifest compaction reduce overhead.',
    },
    'FOS Class B Ops': {
      icon: Database,
      color: 'text-emerald-500',
      intro: 'Read/GET operations fetching Parquet data, manifests, or metadata objects from Fastly Object Storage.',
      label: 'Cache Offload',
      body: 'CDN caching and browser OPFS persistence prevent repeated Class B reads on dashboard refreshes.',
    },
    'CDN Egress': {
      icon: Globe,
      color: 'text-purple-500',
      intro: 'Total bytes and request count transferred through the Fastly CDN tier for analytics assets and cached Parquet chunks.',
      label: 'Bandwidth Tracking',
      body: 'Pair request volume with byte egress to distinguish heavy Parquet range reads from high-frequency API polling.',
    },
    'Est. Total Cost': {
      icon: DollarSign,
      color: 'text-amber-500',
      intro: 'Estimated combined spend across FOS Class A ops, FOS Class B ops, and CDN egress using workspace rate overrides.',
      label: 'Attribution',
      body: 'Inspect the ledger table below by operation and process to pinpoint which job or user action drove cost.',
    },
  }
  const cfg = map[title] ?? {
    icon: DollarSign,
    color: 'text-blue-500',
    intro: `Summary metric for ${title}.`,
    label: 'Interpretation',
    body: 'Correlate with filters below to attribute operations by type and background process.',
  }
  return <HelpSection intro={cfg.intro} items={[{ icon: cfg.icon, color: cfg.color, label: cfg.label, body: cfg.body }]} />
}

export const IngestAccountingHelp = () => (
  <HelpSection
    intro="Reconciles Fastly authoritative Platform Metrics request counts against locally ingested rows over time to expose delivery gaps."
    items={[
      { icon: AlertTriangle, color: 'text-amber-500', label: 'Interpreting Gaps', body: 'Expected 1:1 parity means zero gap; persistent positive gaps highlight dropped log deliveries, buffer overflows, or stalled catch-up jobs.' },
    ]}
  />
)

export const UsageLogTableHelp = () => (
  <HelpSection
    intro="Operation-level ledger recording each Fastly Object Storage Class A/B call or CDN download, attributed to function and process."
    items={[
      { icon: Database, color: 'text-blue-500', label: 'Attribution Filters', body: 'Slice by date preset, tier (Class A/B/CDN), operation verb, or background process to optimize costly access patterns.' },
    ]}
  />
)
