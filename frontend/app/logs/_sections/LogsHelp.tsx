'use client'

import React from 'react'
import { Activity, Archive, Clock, Database, FileCode, HardDrive, History } from 'lucide-react'
import { HelpSection } from '@/components/ui/confirm-dialog'

export const RecentCronActivityHelp = () => (
  <HelpSection
    intro="Execution history for automated background workers and manually triggered ingestion or maintenance runs."
    items={[
      { icon: Clock, color: 'text-blue-500', label: 'Statuses & Timing', body: 'Shows start time, trigger source (clock, manual, API), duration, files listed/converted, and any partial or hard error count.' },
      { icon: Activity, color: 'text-emerald-500', label: 'How to Act', body: 'Expand or inspect failed runs to spot FOS permission errors, corrupt raw logs, or ClickHouse/compaction bottlenecks.' },
    ]}
  />
)

export const ServiceHistoryHelp = () => (
  <HelpSection
    intro="Audit trail of provisioning, Fastly VCL/logging activations, retention changes, and cron configuration updates on this service."
    items={[
      { icon: History, color: 'text-blue-500', label: 'Operator Accountability', body: 'Tracks configuration changes chronologically so you can correlate sudden log format shifts or ingestion pauses with recent edits.' },
    ]}
  />
)

export const LogIngestionHistoryHelp = () => (
  <HelpSection
    intro="Ledger of raw log objects discovered in Fastly Object Storage and converted into columnar analytics storage."
    items={[
      { icon: HardDrive, color: 'text-emerald-500', label: 'Pipeline Progress', body: 'Each row tracks raw file name, size, rows extracted, ingest timestamp, and batch outcome.' },
      { icon: Activity, color: 'text-amber-500', label: 'How to Interpret', body: 'Zero-row or failed batches may point to empty Fastly intervals or schema mismatches (check Quarantine under Admin if rows repeat).' },
    ]}
  />
)

export const SchemaStatisticsHelp = ({ cloudMode }: { cloudMode: boolean }) => (
  <HelpSection
    intro={
      cloudMode
        ? 'Displays detected Parquet column names, SQL data types, and sample cardinality/storage hints across ingested request archives.'
        : 'Displays ClickHouse table columns, SQL types, and sampled statistics for the active service.'
    }
    items={[
      { icon: FileCode, color: 'text-blue-500', label: 'How to Use It', body: 'Confirm custom fields and Fastly log groups are landing with expected names and types before writing custom SQL in Query.' },
    ]}
  />
)

export const ArchiveParquetLayoutHelp = () => (
  <HelpSection
    intro="Object-storage directory view of compacted Parquet files and hour/day summary bundles stored in your Fastly Object Storage bucket."
    items={[
      { icon: Archive, color: 'text-blue-500', label: 'Partitioning', body: 'Archives are partitioned by year/month/day/hour so range queries read only the time slices requested.' },
    ]}
  />
)

export const AvailableLogsHelp = () => (
  <HelpSection
    intro="Raw compressed log objects (.zst / .gz) delivered by Fastly Real-Time Logging waiting for ingestion and archival."
    items={[
      { icon: HardDrive, color: 'text-amber-500', label: 'How to Interpret', body: 'Files normally clear within seconds to minutes as workers ingest and compact them. Growing backlogs here mirror ingest lag.' },
    ]}
  />
)

export const OperationalMetadataStorageHelp = ({ cloudMode }: { cloudMode: boolean }) => (
  <HelpSection
    intro={
      cloudMode
        ? 'Lists retention lifetimes per Cloud operational Parquet log kind stored natively in Fastly Object Storage.'
        : 'Reports PostgreSQL metadata table sizes, row counts, and retention windows, plus manual cleanup controls.'
    }
    items={[
      { icon: Database, color: 'text-blue-500', label: 'Why Retention Matters', body: 'Keeping operational history bounded prevents unbounded metadata growth while preserving recent audit and usage accounting.' },
    ]}
  />
)
