'use client'

import React from 'react'
import { Database, HardDrive, Layers, Table2 } from 'lucide-react'
import { HelpSection } from '@/components/ui/confirm-dialog'

export const CachedDataHelp = () => (
  <HelpSection
    intro="Combined footprint of the OPFS Parquet store and Cache Storage buckets below. This is a summary, not a third storage layer; in-memory caches are not included."
    items={[
      { icon: HardDrive, color: 'text-blue-500', label: 'Zero Server Impact', body: 'These are local speed-up copies in your browser. Clearing them never modifies server-side Fastly Object Storage.' },
    ]}
  />
)

export const OriginQuotaHelp = () => (
  <HelpSection
    intro="The browser's estimated storage usage and quota for this entire site origin, plus its persistence status. It can include origin storage beyond the cache stores listed below."
    items={[
      { icon: Database, color: 'text-emerald-500', label: 'Persistent vs. Best-Effort', body: 'Best-effort storage may be evicted automatically by the browser under disk pressure; Persistent requests durable retention.' },
    ]}
  />
)

export const OpfsStoreHelp = () => (
  <HelpSection
    intro="Origin Private File System (OPFS) stores selected Parquet files and query rollups as local files. The query engine checks these files for selective reads and falls back to HTTP range reads when a file is not available."
    items={[
      { icon: Database, color: 'text-blue-500', label: 'When OPFS Is Unavailable', body: 'Private browsing modes or older browsers may restrict OPFS; queries can continue with streamed or selective HTTP reads.' },
    ]}
  />
)

export const CacheStorageHelp = () => (
  <HelpSection
    intro="Named browser Cache API buckets hold full Parquet responses, manifest snapshots, cache metadata, filtered results, rollups, and operational telemetry."
    items={[
      { icon: Layers, color: 'text-blue-500', label: 'Reclaiming Space', body: 'Use Refresh to re-measure or Clear Browser Cache in the header to drop all local Cache Storage and OPFS entries.' },
    ]}
  />
)

export const StorageBreakdownHelp = () => (
  <HelpSection
    intro="Per-store inventory breaking down each OPFS directory and Cache Storage bucket by identifier, entry count, and byte footprint."
    items={[
      { icon: Table2, color: 'text-emerald-500', label: 'Troubleshooting Quota Warnings', body: 'If a write warning banner appears above, use this table to see which cache store grew largest before clearing.' },
    ]}
  />
)
