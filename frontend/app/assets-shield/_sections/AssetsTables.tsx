'use client'

import React from 'react'
import dynamic from 'next/dynamic'
import Link from 'next/link'
import { AlertTriangle, HelpCircle, Loader2 } from 'lucide-react'
import type { ColumnDef } from '@/lib/table'
import type { DataTable as DataTableType } from '@/components/DataTable'
import { formatBytes, formatCount } from '@/lib/utils'
import type { components } from '@/types/api.generated'
import { asFilterSpecs, type FiltersPayload } from '@/types/api'
import type { AssetHelpContent } from './AssetsSummaryAndHelp'

const DataTable = dynamic(
  () => import('@/components/DataTable').then((m) => m.DataTable),
  { ssr: false, loading: () => <LoadingBlock message="Loading table..." /> },
) as typeof DataTableType

export type AssetsAggregates = components['schemas']['AssetsAggregatesResponse']
export type LargeUncompressedRow = components['schemas']['LargeUncompressedAssetRow']
export type LowTtlRow = components['schemas']['LowTtlAssetRow']

export interface AssetsTableProps<T> {
  rows: T[]
  isLoading: boolean
  isDeferred?: boolean
  urlHrefPrefix: string
  filters?: FiltersPayload
}

function assetUrlHref(prefix: string, url: string, filters?: FiltersPayload): string {
  if (!url.includes('*') && (!filters || Object.keys(filters).length === 0)) {
    return `${prefix}&filter_url=${encodeURIComponent(url)}`
  }
  // The clicked row already satisfies the positive URL filters. Adding another positive would OR them.
  const exclusions = asFilterSpecs(filters?.url).filter(s => s.mode === 'exclude' || s.mode === '!~')
  const exact = url.includes('*')
    ? { mode: '~', values: [`^${url.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')}$`] }
    : { mode: 'include', values: [url] }
  const payload = { ...filters, url: exclusions.length ? [...exclusions, exact] : exact }
  return `${prefix}&filters=${encodeURIComponent(JSON.stringify(payload))}`
}

export function UrlCell({ url, href }: { url: string; href: string }) {
  return (
    <span className="font-mono text-xs" title={url}>
      <Link
        href={href}
        target="_blank"
        rel="noopener noreferrer"
        className="text-primary hover:underline transition-colors font-medium cursor-pointer"
      >
        {url}
      </Link>
    </span>
  )
}

export function LoadingBlock({ message }: { message: string }) {
  return (
    <div className="flex flex-1 items-center justify-center py-8 text-center text-muted-foreground text-xs">
      <div className="flex items-center justify-center gap-2">
        <Loader2 className="h-4 w-4 animate-spin text-primary" />
        <span>{message}</span>
      </div>
    </div>
  )
}

function DeferredBlock({ message }: { message: string }) {
  return (
    <div className="flex flex-1 items-center justify-center py-8 text-center text-muted-foreground text-xs">
      <span>{message}</span>
    </div>
  )
}

export function LargeUncompressedTable({ rows, isLoading, isDeferred = false, urlHrefPrefix, filters }: AssetsTableProps<LargeUncompressedRow>) {
  const columns = React.useMemo<ColumnDef<LargeUncompressedRow>[]>(
    () => [
      {
        id: 'url',
        header: 'Static Asset URL',
        accessorFn: (r) => r.url,
        size: 320,
        cell: ({ row }) => <UrlCell url={row.original.url} href={assetUrlHref(urlHrefPrefix, row.original.url, filters)} />,
      },
      {
        id: 'requests',
        header: 'Requests',
        accessorFn: (r) => r.requests,
        size: 110,
        cell: ({ row }) => (
          <span className="block text-right text-sm font-medium">{formatCount(row.original.requests)}</span>
        ),
      },
      {
        id: 'avg_bytes',
        header: 'Avg Size',
        accessorFn: (r) => r.avg_bytes ?? -1,
        size: 110,
        cell: ({ row }) => (
          <span className="block text-right text-sm text-muted-foreground">
            {row.original.avg_bytes != null ? formatBytes(row.original.avg_bytes) : '—'}
          </span>
        ),
      },
      {
        id: 'total_bytes',
        header: 'Bandwidth',
        accessorFn: (r) => r.total_bytes ?? -1,
        size: 120,
        cell: ({ row }) => (
          <span className="block text-right text-sm font-bold text-rose-500">
            {row.original.total_bytes != null ? formatBytes(row.original.total_bytes) : '—'}
          </span>
        ),
      },
    ],
    [urlHrefPrefix, filters],
  )

  if (isLoading) return <LoadingBlock message="Scanning uncompressed static assets..." />
  if (isDeferred && rows.length === 0) return <DeferredBlock message="Scroll to scan uncompressed static assets." />
  return (
    <DataTable
      columns={columns}
      data={rows}
      enableColumnReorder={false}
      tableContainerClassName="max-h-[260px]"
      hideToolbar
      showPagination={false}
      tableCaption="Large uncompressed static assets"
      emptyMessage="No uncompressed static assets detected! Nice work."
    />
  )
}

export function LowTtlTable({ rows, isLoading, isDeferred = false, urlHrefPrefix, filters }: AssetsTableProps<LowTtlRow>) {
  const columns = React.useMemo<ColumnDef<LowTtlRow>[]>(
    () => [
      {
        id: 'url',
        header: 'Static Asset URL',
        accessorFn: (r) => r.url,
        size: 320,
        cell: ({ row }) => <UrlCell url={row.original.url} href={assetUrlHref(urlHrefPrefix, row.original.url, filters)} />,
      },
      {
        id: 'asset_type',
        header: 'Type',
        accessorFn: (r) => r.asset_type,
        size: 110,
        cell: ({ row }) => (
          <span className="text-xs font-medium px-2 py-0.5 bg-muted rounded-full">{row.original.asset_type}</span>
        ),
      },
      {
        id: 'requests',
        header: 'Cache Misses',
        accessorFn: (r) => r.requests,
        size: 120,
        cell: ({ row }) => (
          <span className="block text-right text-sm font-bold text-amber-500">
            {formatCount(row.original.requests)}
          </span>
        ),
      },
      {
        id: 'avg_ttl',
        header: 'Avg TTL',
        accessorFn: (r) => r.avg_ttl ?? -1,
        size: 100,
        cell: ({ row }) => (
          <span className="block text-right text-sm text-muted-foreground">
            {row.original.avg_ttl != null ? `${row.original.avg_ttl.toFixed(1)}s` : '—'}
          </span>
        ),
      },
    ],
    [urlHrefPrefix, filters],
  )

  if (isLoading) return <LoadingBlock message="Detecting low cache-TTL hotspots..." />
  if (isDeferred && rows.length === 0) return <DeferredBlock message="Scroll to detect low cache-TTL hotspots." />
  return (
    <DataTable
      columns={columns}
      data={rows}
      enableColumnReorder={false}
      tableContainerClassName="max-h-[260px]"
      hideToolbar
      showPagination={false}
      tableCaption="Low cache-TTL static assets"
      emptyMessage="No cache miss hot spots detected."
    />
  )
}

export function AssetsHotspotsSection({
  largeUncompressed,
  lowTtl,
  encodingUnavailable = false,
  ttlUnavailable = false,
  error = null,
  isLoading,
  isDeferred = false,
  urlFilterHrefPrefix,
  filters,
  onSelectHelp,
}: {
  largeUncompressed: LargeUncompressedRow[]
  lowTtl: LowTtlRow[]
  encodingUnavailable?: boolean
  ttlUnavailable?: boolean
  error?: string | null
  isLoading: boolean
  isDeferred?: boolean
  urlFilterHrefPrefix: string
  filters: FiltersPayload
  onSelectHelp: (help: AssetHelpContent) => void
}) {
  return (
    <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
      <div
        data-testid="assets-uncompressed-card"
        className="bg-card text-card-foreground border border-border rounded-xl p-6 shadow-sm overflow-hidden flex flex-col min-h-[420px] [contain-intrinsic-size:420px]"
      >
        <h3 className="font-bold text-lg mb-2 flex items-center gap-2 text-rose-500">
          <AlertTriangle className="h-5 w-5" />
          Large Uncompressed Assets
          <button
            onClick={() => onSelectHelp({
              title: 'Large Uncompressed Assets',
              calculated: 'JavaScript, CSS, HTML, SVG and JSON files averaging at least 10 KiB without gzip, Brotli, deflate or zstd encoding.',
              means: 'Lists specific raw files that are being delivered completely uncompressed, consuming massive excess CDN egress bandwidth and dragging down user load speed performance.',
              action: 'Verify your Fastly Gzip/Brotli rules are active for this content-type. If the file is extremely large, check if your origin server is stripping or missing Accept-Encoding headers, or check if the asset has a Cache-Control header preventing compression.',
            })}
            className="text-muted-foreground hover:text-primary transition-colors focus:outline-none p-0.5 rounded hover:bg-muted"
            title="Click for calculation details"
          >
            <HelpCircle className="h-4 w-4" />
          </button>
        </h3>
        <p className="text-xs text-muted-foreground mb-4">
          Compressible assets served without gzip, Brotli, deflate or zstd encoding.
        </p>
        {encodingUnavailable
          ? <DeferredBlock message="Scan unavailable. The selected range is missing resp_header_content_encoding." />
          : error
            ? <div role="alert" className="flex flex-1 items-center justify-center py-8 text-center text-muted-foreground text-xs">{error}</div>
            : <LargeUncompressedTable rows={largeUncompressed} isLoading={isLoading} isDeferred={isDeferred} urlHrefPrefix={urlFilterHrefPrefix} filters={filters} />}
      </div>

      <div
        data-testid="assets-low-ttl-card"
        className="bg-card text-card-foreground border border-border rounded-xl p-6 shadow-sm overflow-hidden flex flex-col min-h-[420px] [contain-intrinsic-size:420px]"
      >
        <h3 className="font-bold text-lg mb-2 flex items-center gap-2 text-amber-500">
          <AlertTriangle className="h-5 w-5" />
          Low Cache-TTL Hotspots
          <button
            onClick={() => onSelectHelp({
              title: 'Low Cache-TTL Hotspots',
              calculated: 'Calculated by isolating static assets that suffer recurring Cache MISSes within the select window, indicating that the cache time-to-live is extremely low or set to 0.',
              means: 'Indicates specific files that the CDN is forced to evict from local cache memory constantly, triggering repeated, costly roundtrips all the way to your origin database.',
              action: "Add or increase the public max-age and s-maxage values inside your origin's Cache-Control header (e.g. public, max-age=31536000, immutable). Alternatively, define a custom Fastly cache header override rule in your VCL configuration.",
            })}
            className="text-muted-foreground hover:text-primary transition-colors focus:outline-none p-0.5 rounded hover:bg-muted"
            title="Click for calculation details"
          >
            <HelpCircle className="h-4 w-4" />
          </button>
        </h3>
        <p className="text-xs text-muted-foreground mb-4">
          Static resources receiving repeated Cache MISSes, potentially due to low/zero TTL configurations.
        </p>
        {ttlUnavailable
          ? <DeferredBlock message="Scan unavailable. The selected range is missing ttl." />
          : error
            ? <div role="alert" className="flex flex-1 items-center justify-center py-8 text-center text-muted-foreground text-xs">{error}</div>
            : <LowTtlTable rows={lowTtl} isLoading={isLoading} isDeferred={isDeferred} urlHrefPrefix={urlFilterHrefPrefix} filters={filters} />}
      </div>
    </div>
  )
}
