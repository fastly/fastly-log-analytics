'use client'

import React from 'react'
import {
  Activity,
  Calculator,
  Cpu,
  Database,
  DollarSign,
  Globe,
  HardDrive,
  Radio,
  Zap,
} from 'lucide-react'
import { HelpSection } from '@/components/ui/confirm-dialog'

export const StorageImpactHelp = () => (
  <HelpSection
    intro="Measures total billed object storage consumption across your log archives and operational telemetry in GB-hours during the selected window."
    items={[
      {
        icon: HardDrive,
        color: 'text-emerald-500',
        label: 'What It Includes',
        body: 'Combines live Parquet and raw objects currently sitting in Fastly Object Storage with deleted objects still inside FOS minimum-billed-days retention windows.',
      },
      {
        icon: Activity,
        color: 'text-blue-500',
        label: 'How to Interpret',
        body: 'Rising GB-hours despite steady daily log volume usually means retention windows were extended or compaction/deletion sweeps fell behind.',
      },
    ]}
  />
)

export const ClassAOpsHelp = () => (
  <HelpSection
    intro="Tracks mutating and listing requests sent to Fastly Object Storage (PUT objects, multipart uploads, bucket LIST calls, and DELETE/DELETE_OBJECTS sweeps)."
    items={[
      {
        icon: Zap,
        color: 'text-amber-500',
        label: 'Cost Driver',
        body: 'Class A operations are billed per 1,000 requests and are typically 10x more expensive per call than Class B reads. Frequent small log flushes or short compaction intervals increase Class A volume.',
      },
      {
        icon: Database,
        color: 'text-blue-500',
        label: 'How to Act',
        body: 'Raise the Fastly logging period slightly or let compaction batch smaller windows together if Class A writes dominate your storage bill.',
      },
    ]}
  />
)

export const ClassBOpsHelp = () => (
  <HelpSection
    intro="Tracks read and head requests issued against Fastly Object Storage when workers ingest logs or when the UI scans archived Parquet files."
    items={[
      {
        icon: Database,
        color: 'text-blue-500',
        label: 'What Drives Reads',
        body: 'Workers read raw logs once during ingest; in Cloud edition, analytics queries read summary bundles and Parquet column ranges via CDN-cached fetches.',
      },
      {
        icon: Activity,
        color: 'text-emerald-500',
        label: 'How to Interpret',
        body: 'Spikes in Class B ops compared to Class A usually indicate un-compacted history scans or repeated cache-miss queries over long date ranges.',
      },
    ]}
  />
)

export const EstimatedIncurredCostHelp = () => (
  <HelpSection
    intro="Estimates available Fastly usage costs for the selected window, including Object Storage, CDN delivery, and Compute where measured. It is not an invoice or a complete infrastructure cost."
    items={[
      {
        icon: DollarSign,
        color: 'text-emerald-500',
        label: 'Formula & Coverage',
        body: 'Uses your configured Admin Settings rates and available usage data. Missing measurements, account-wide allowances, contract terms, and hosting costs can change the bill.',
      },
      {
        icon: Calculator,
        color: 'text-blue-500',
        label: 'How to Act',
        body: 'Compare the breakdown rows (storage, operations, egress, Compute) to identify your primary cost driver before tuning retention or logging intervals.',
      },
    ]}
  />
)

export const CdnBandwidthHelp = () => (
  <HelpSection
    intro="Shows CDN egress bytes delivered by the caching tier fronting Object Storage or dashboard traffic over time."
    items={[
      {
        icon: Globe,
        color: 'text-blue-500',
        label: 'What It Measures',
        body: 'Bytes transferred from Fastly edge caches (or directly from origin) broken down per time bucket using your selected interval resolution.',
      },
      {
        icon: Activity,
        color: 'text-amber-500',
        label: 'How to Interpret',
        body: 'Unexpected egress spikes often correlate with large browser-side SQL exports, repeated cold cache clears, or wide date-range scans.',
      },
    ]}
  />
)

export const EstimatedCostChartHelp = () => (
  <HelpSection
    intro="Shows measured Object Storage operations and front CDN egress. The incurred cost card also includes other charges, such as Compute bandwidth."
    items={[
      {
        icon: DollarSign,
        color: 'text-emerald-500',
        label: 'Series Breakdown',
        body: 'The chart applies the CDN allowance once for the selected period, then divides the egress cost among hours or days in proportion to bytes delivered.',
      },
      {
        icon: Activity,
        color: 'text-blue-500',
        label: 'How to Interpret',
        body: 'Look for step-function increases after enabling extra log fields (like full User-Agent or custom fields) or lowering cron/compaction intervals.',
      },
    ]}
  />
)

export const LogActivityHelp = () => (
  <HelpSection
    intro="Compares ingested and processed log rows in the analytics store against upstream Fastly emission counts when available."
    items={[
      {
        icon: Activity,
        color: 'text-blue-500',
        label: 'Processed Volume',
        body: 'Counts ingested log rows, not internal API requests or housekeeping jobs. The Fastly series appears only when emission counts are available.',
      },
      {
        icon: Zap,
        color: 'text-amber-500',
        label: 'How to Interpret',
        body: 'Persistent gaps between Fastly-emitted volume and processed rows suggest ingest lag, quarantined malformed batches, or sampling.',
      },
    ]}
  />
)

export const ComputeRequestsHelp = ({ scorer = false }: { scorer?: boolean }) => (
  <HelpSection
    intro={
      scorer
        ? 'Tracks requests your service preflights to the session-scoring Compute service, as Fastly bills them.'
        : 'Tracks Fastly Compute worker invocations powering Cloud ingestion clocks, compactions, and control-plane endpoints.'
    }
    items={[
      {
        icon: Cpu,
        color: 'text-blue-500',
        label: 'Execution Sources',
        body: scorer
          ? 'One Compute request per request your VCL routes through the scorer before it reaches your origin.'
          : 'Includes periodic cron dispatcher ticks, ingest fan-out workers, summary bundle builders, and Compute API requests.',
      },
      {
        icon: Activity,
        color: 'text-emerald-500',
        label: 'How to Interpret',
        body: scorer
          ? 'Requests follow your scored traffic, so they rise and fall with edge traffic on the scored service.'
          : 'Request spikes track bursty raw log arrivals or manual admin triggers like storage reconciliation and replay.',
      },
    ]}
  />
)

export const ComputeVcpuHelp = ({ scorer = false }: { scorer?: boolean }) => (
  <HelpSection
    intro="Measures cumulative vCPU time consumed across Compute invocations, plotted alongside billed vCPU thresholds."
    items={[
      {
        icon: Cpu,
        color: 'text-amber-500',
        label: 'Billed vs Active CPU',
        body: 'Accounts for per-request free CPU allowances and rounding increments defined in Admin Settings so you can spot CPU-heavy workloads.',
      },
      {
        icon: Activity,
        color: 'text-blue-500',
        label: 'How to Act',
        body: scorer
          ? 'Sustained vCPU growth per request usually comes from a larger scoring matrix or longer sessions.'
          : 'Sustained vCPU growth per request usually comes from parsing wider log formats or frequent small-file compactions.',
      },
    ]}
  />
)

export const RumOperationsHelp = () => (
  <HelpSection
    intro="Summarizes Real User Monitoring beacon volume and its associated Fastly Object Storage Class A write cost."
    items={[
      {
        icon: Radio,
        color: 'text-emerald-500',
        label: 'Billing Impact',
        body: 'Each RUM flush writes a batch of beacons to FOS. Higher beacon sampling rates or verbose resource-timing collection increase flush frequency.',
      },
      {
        icon: Activity,
        color: 'text-blue-500',
        label: 'How to Interpret',
        body: 'Use the daily average and rate-per-1k breakdown to weigh RUM visibility against storage and Class A write overhead.',
      },
    ]}
  />
)

export const CostEstimatorHelp = () => (
  <HelpSection
    intro="Interactive projection calculator pre-filled with your current traffic rate, byte-per-row footprint, and configured pricing tier."
    items={[
      {
        icon: Calculator,
        color: 'text-blue-500',
        label: 'What-If Modeling',
        body: 'Change requests per day, bytes per log line, retention or the logging period to see how they affect monthly costs. Edits stay in this calculator.',
      },
      {
        icon: DollarSign,
        color: 'text-emerald-500',
        label: 'How to Interpret',
        body: 'The scorer estimate uses the last seven days, not the chart dates. Cloud applies free Compute and KV allowances to the app and worker first. High-Scale assumes the full allowances are available to the scorer. A partial total excludes missing measurements.',
      },
    ]}
  />
)
