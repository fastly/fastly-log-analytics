import { adminFetch, extractApiError } from '@/lib/api'
import type { components } from '@/types/api.generated'

export type CasebookRecord = components['schemas']['Casebook']
export type CasebookCreatePayload = components['schemas']['CasebookCreate']
export type CasebookUpdatePayload = components['schemas']['CasebookUpdate']
export type CasebookStatus = CasebookRecord['status']
export type CasebookConfidence = CasebookRecord['confidence']

export type HypothesisStatus = 'open' | 'supported' | 'refuted'

export interface HypothesisItem {
  id: string
  claim: string
  status: HypothesisStatus
  evidence: string
}

export interface UnknownItem {
  id: string
  text: string
  resolved: boolean
}

export type PinnedEvidenceKind = 'chart' | 'insight' | 'bubbleup' | 'pattern' | 'query' | 'request'

export interface PinnedEvidenceRecord {
  id: string
  kind: PinnedEvidenceKind
  title: string
  subtitle?: string
  summary?: string
  href?: string
  pinnedAt?: string
  meta?: Record<string, unknown>
}

export type CasebookEvidenceField = 'pinned_charts' | 'bubbleup_diffs' | 'patterns' | 'sample_req_ids'

const VALID_HYPOTHESIS_STATUSES = new Set<HypothesisStatus>(['open', 'supported', 'refuted'])
const VALID_EVIDENCE_KINDS = new Set<PinnedEvidenceKind>([
  'chart',
  'insight',
  'bubbleup',
  'pattern',
  'query',
  'request',
])

export function makeItemId(prefix = 'item'): string {
  if (typeof crypto !== 'undefined' && typeof crypto.randomUUID === 'function') {
    return `${prefix}-${crypto.randomUUID()}`
  }
  return `${prefix}-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`
}

function normalizeHypothesisStatus(val: unknown): HypothesisStatus {
  if (typeof val === 'string' && VALID_HYPOTHESIS_STATUSES.has(val as HypothesisStatus)) {
    return val as HypothesisStatus
  }
  return 'open'
}

function normalizeEvidenceKind(val: unknown, fallback: PinnedEvidenceKind): PinnedEvidenceKind {
  if (typeof val === 'string' && VALID_EVIDENCE_KINDS.has(val as PinnedEvidenceKind)) {
    return val as PinnedEvidenceKind
  }
  return fallback
}

function splitLegacyLines(raw: string): string[] {
  return raw
    .split(/\r?\n/)
    .map((line) => line.trim())
    .filter(Boolean)
}

function tryParseJson(raw: string): { ok: true; value: unknown } | { ok: false } {
  try {
    return { ok: true, value: JSON.parse(raw) }
  } catch {
    return { ok: false }
  }
}

export function parseHypotheses(raw: string | null | undefined): HypothesisItem[] {
  const trimmed = typeof raw === 'string' ? raw.trim() : ''
  if (!trimmed) return []

  const parsed = tryParseJson(trimmed)
  if (!parsed.ok) {
    return splitLegacyLines(trimmed).map((line, idx) => ({
      id: `hyp-legacy-${idx}`,
      claim: line,
      status: 'open',
      evidence: '',
    }))
  }

  const items = Array.isArray(parsed.value) ? parsed.value : [parsed.value]
  const out: HypothesisItem[] = []
  items.forEach((entry, idx) => {
    if (typeof entry === 'string') {
      const claim = entry.trim()
      if (claim) {
        out.push({ id: `hyp-${idx}`, claim, status: 'open', evidence: '' })
      }
      return
    }
    if (entry && typeof entry === 'object') {
      const rec = entry as Record<string, unknown>
      const claimRaw = rec.claim ?? rec.text ?? rec.title ?? rec.hypothesis
      const claim = typeof claimRaw === 'string' ? claimRaw.trim() : JSON.stringify(rec)
      if (!claim) return
      out.push({
        id: typeof rec.id === 'string' && rec.id ? rec.id : `hyp-${idx}`,
        claim,
        status: normalizeHypothesisStatus(rec.status),
        evidence: typeof rec.evidence === 'string' ? rec.evidence : '',
      })
    }
  })
  return out
}

export function parseUnknowns(raw: string | null | undefined): UnknownItem[] {
  const trimmed = typeof raw === 'string' ? raw.trim() : ''
  if (!trimmed) return []

  const parsed = tryParseJson(trimmed)
  if (!parsed.ok) {
    return splitLegacyLines(trimmed).map((line, idx) => ({
      id: `unk-legacy-${idx}`,
      text: line,
      resolved: false,
    }))
  }

  const items = Array.isArray(parsed.value) ? parsed.value : [parsed.value]
  const out: UnknownItem[] = []
  items.forEach((entry, idx) => {
    if (typeof entry === 'string') {
      const text = entry.trim()
      if (text) {
        out.push({ id: `unk-${idx}`, text, resolved: false })
      }
      return
    }
    if (entry && typeof entry === 'object') {
      const rec = entry as Record<string, unknown>
      const textRaw = rec.text ?? rec.question ?? rec.title ?? rec.unknown
      const text = typeof textRaw === 'string' ? textRaw.trim() : JSON.stringify(rec)
      if (!text) return
      out.push({
        id: typeof rec.id === 'string' && rec.id ? rec.id : `unk-${idx}`,
        text,
        resolved: Boolean(rec.resolved),
      })
    }
  })
  return out
}

export function parsePinnedEvidence(
  raw: string | null | undefined,
  defaultKind: PinnedEvidenceKind = 'chart',
): PinnedEvidenceRecord[] {
  const trimmed = typeof raw === 'string' ? raw.trim() : ''
  if (!trimmed) return []

  const parsed = tryParseJson(trimmed)
  if (!parsed.ok) {
    return splitLegacyLines(trimmed).map((line, idx) => ({
      id: `ev-legacy-${defaultKind}-${idx}`,
      kind: defaultKind,
      title: line,
    }))
  }

  const items = Array.isArray(parsed.value) ? parsed.value : [parsed.value]
  const out: PinnedEvidenceRecord[] = []
  items.forEach((entry, idx) => {
    if (typeof entry === 'string' || typeof entry === 'number') {
      const title = String(entry).trim()
      if (title) {
        out.push({
          id: `ev-${defaultKind}-${idx}`,
          kind: defaultKind,
          title,
        })
      }
      return
    }
    if (entry && typeof entry === 'object') {
      const rec = entry as Record<string, unknown>
      const titleCandidate =
        rec.title ?? rec.label ?? rec.name ?? rec.dimension ?? rec.req_id ?? rec.sql ?? rec.pattern
      const title =
        typeof titleCandidate === 'string' && titleCandidate.trim()
          ? titleCandidate.trim()
          : `Pinned ${defaultKind} #${idx + 1}`
      const subtitleRaw = rec.subtitle ?? rec.category ?? rec.severity ?? rec.dataset
      const summaryRaw = rec.summary ?? rec.description ?? (titleCandidate !== rec.sql ? rec.sql : undefined)
      const hrefRaw = rec.href ?? rec.investigate_url ?? rec.url
      const safeHref =
        typeof hrefRaw === 'string' && hrefRaw.startsWith('/') && !hrefRaw.startsWith('//') ? hrefRaw : undefined
      const pinnedAtRaw = rec.pinnedAt ?? rec.pinned_at
      const metaRaw = rec.meta

      out.push({
        id: typeof rec.id === 'string' && rec.id ? rec.id : `ev-${defaultKind}-${idx}`,
        kind: normalizeEvidenceKind(rec.kind, defaultKind),
        title,
        subtitle: typeof subtitleRaw === 'string' && subtitleRaw ? subtitleRaw : undefined,
        summary: typeof summaryRaw === 'string' && summaryRaw ? summaryRaw : undefined,
        href: safeHref,
        pinnedAt: typeof pinnedAtRaw === 'string' && pinnedAtRaw ? pinnedAtRaw : undefined,
        meta:
          metaRaw && typeof metaRaw === 'object' && !Array.isArray(metaRaw)
            ? (metaRaw as Record<string, unknown>)
            : undefined,
      })
    }
  })
  return out
}

export function serializeHypotheses(items: HypothesisItem[]): string {
  return JSON.stringify(items)
}

export function serializeUnknowns(items: UnknownItem[]): string {
  return JSON.stringify(items)
}

export function serializePinnedEvidence(items: PinnedEvidenceRecord[]): string {
  return JSON.stringify(items)
}

export function evidenceFieldForKind(kind: PinnedEvidenceKind): CasebookEvidenceField {
  switch (kind) {
    case 'bubbleup':
      return 'bubbleup_diffs'
    case 'pattern':
      return 'patterns'
    case 'request':
      return 'sample_req_ids'
    case 'chart':
    case 'insight':
    case 'query':
      return 'pinned_charts'
  }
}

export function buildEmptyCasebookPayload(
  serviceId: string,
  overrides: Partial<CasebookCreatePayload> = {},
): CasebookCreatePayload {
  return {
    service_id: serviceId,
    title: '',
    summary: '',
    status: 'open',
    pinned_charts: '[]',
    bubbleup_diffs: '[]',
    patterns: '[]',
    sample_req_ids: '[]',
    hypotheses: '[]',
    unknowns: '[]',
    confidence: 'medium',
    coverage: '',
    limitation: '',
    ...overrides,
  }
}

export function mergePinnedEvidenceIntoCasebook(
  existing: CasebookRecord,
  evidence: PinnedEvidenceRecord,
  metadata?: {
    confidence?: CasebookConfidence
    coverage?: string
    limitation?: string
  },
): CasebookUpdatePayload {
  const field = evidenceFieldForKind(evidence.kind)
  const defaultKind: PinnedEvidenceKind =
    field === 'bubbleup_diffs'
      ? 'bubbleup'
      : field === 'patterns'
        ? 'pattern'
        : field === 'sample_req_ids'
          ? 'request'
          : 'chart'
  const current = parsePinnedEvidence(existing[field], defaultKind)
  const stamped: PinnedEvidenceRecord = {
    ...evidence,
    id: evidence.id || makeItemId('ev'),
    pinnedAt: evidence.pinnedAt ?? new Date().toISOString(),
  }
  const next = [...current, stamped]

  const patch: CasebookUpdatePayload = {
    [field]: serializePinnedEvidence(next),
  }
  if (metadata?.confidence) patch.confidence = metadata.confidence
  if (metadata?.coverage !== undefined) patch.coverage = metadata.coverage
  if (metadata?.limitation !== undefined) patch.limitation = metadata.limitation
  return patch
}

function serviceQuery(serviceId?: string | null): string {
  return serviceId ? `?service_id=${encodeURIComponent(serviceId)}` : ''
}

function buildHeaders(serviceId?: string | null, withJson = false): Record<string, string> {
  const headers: Record<string, string> = {}
  if (withJson) headers['Content-Type'] = 'application/json'
  if (serviceId) headers['x-service-id'] = serviceId
  return headers
}

async function throwIfNotOk(res: Response, fallback: string): Promise<void> {
  if (res.ok) return
  let body: unknown = null
  try {
    const text = await res.text()
    if (text) {
      try {
        body = JSON.parse(text)
      } catch {
        body = text
      }
    }
  } catch {
    /* ignore */
  }
  const msg = body ? extractApiError(body) : fallback
  throw new Error(msg && msg !== 'Unknown error' ? msg : fallback)
}

export async function listCasebooks(
  serviceId?: string | null,
  signal?: AbortSignal,
): Promise<CasebookRecord[]> {
  const res = await adminFetch(`/api/casebooks${serviceQuery(serviceId)}`, {
    method: 'GET',
    headers: buildHeaders(serviceId),
    signal,
  })
  await throwIfNotOk(res, `Failed to load casebooks (${res.status})`)
  const data = (await res.json()) as unknown
  if (!Array.isArray(data)) return []
  return [...(data as CasebookRecord[])].sort(
    (a, b) =>
      (b.updated_at ?? 0) - (a.updated_at ?? 0) ||
      (b.created_at ?? 0) - (a.created_at ?? 0) ||
      b.id.localeCompare(a.id),
  )
}

export async function getCasebook(
  id: string,
  serviceId?: string | null,
  signal?: AbortSignal,
): Promise<CasebookRecord> {
  const res = await adminFetch(`/api/casebooks/${encodeURIComponent(id)}${serviceQuery(serviceId)}`, {
    method: 'GET',
    headers: buildHeaders(serviceId),
    signal,
  })
  await throwIfNotOk(res, `Failed to load casebook (${res.status})`)
  return (await res.json()) as CasebookRecord
}

export async function createCasebook(
  payload: CasebookCreatePayload,
  serviceId?: string | null,
): Promise<CasebookRecord> {
  const resolvedServiceId = serviceId ?? payload.service_id
  const res = await adminFetch(`/api/casebooks${serviceQuery(resolvedServiceId)}`, {
    method: 'POST',
    headers: buildHeaders(resolvedServiceId, true),
    body: JSON.stringify(payload),
  })
  await throwIfNotOk(res, `Failed to create casebook (${res.status})`)
  return (await res.json()) as CasebookRecord
}

export async function updateCasebook(
  id: string,
  payload: CasebookUpdatePayload,
  serviceId?: string | null,
): Promise<CasebookRecord> {
  const res = await adminFetch(`/api/casebooks/${encodeURIComponent(id)}${serviceQuery(serviceId)}`, {
    method: 'PATCH',
    headers: buildHeaders(serviceId, true),
    body: JSON.stringify(payload),
  })
  await throwIfNotOk(res, `Failed to update casebook (${res.status})`)
  return (await res.json()) as CasebookRecord
}

export async function deleteCasebook(
  id: string,
  serviceId?: string | null,
): Promise<{ ok: boolean }> {
  const res = await adminFetch(`/api/casebooks/${encodeURIComponent(id)}${serviceQuery(serviceId)}`, {
    method: 'DELETE',
    headers: buildHeaders(serviceId, true),
    body: '{}',
  })
  await throwIfNotOk(res, `Failed to delete casebook (${res.status})`)
  return (await res.json()) as { ok: boolean }
}
