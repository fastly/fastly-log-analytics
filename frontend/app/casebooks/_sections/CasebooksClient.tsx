'use client'

import React, { useMemo, useState } from 'react'
import Link from 'next/link'
import { useRouter, useSearchParams } from 'next/navigation'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import {
  ArrowLeft,
  CheckCircle2,
  ClipboardList,
  ExternalLink,
  HelpCircle,
  Pencil,
  PinOff,
  Plus,
  ShieldAlert,
  Trash2,
} from 'lucide-react'

import { NoServiceSelected } from '@/components/ReportLayout'
import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '@/components/ui/card'
import { ConfirmDialog, PageHeader } from '@/components/ui/confirm-dialog'
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog'
import { Input } from '@/components/ui/input'
import { Label } from '@/components/ui/label'
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from '@/components/ui/select'
import { Skeleton } from '@/components/ui/skeleton'
import { Textarea } from '@/components/ui/textarea'
import { useBootstrapResolved, useEffectiveServiceId, useIsAnalyst } from '@/hooks/useBootstrap'
import { useDateFormat } from '@/hooks/useSSE'
import { queryKeys } from '@/lib/api'
import {
  buildEmptyCasebookPayload,
  createCasebook,
  deleteCasebook,
  listCasebooks,
  makeItemId,
  parseHypotheses,
  parsePinnedEvidence,
  parseUnknowns,
  serializeHypotheses,
  serializePinnedEvidence,
  serializeUnknowns,
  updateCasebook,
  type CasebookConfidence,
  type CasebookEvidenceField,
  type CasebookRecord,
  type CasebookStatus,
  type CasebookUpdatePayload,
  type HypothesisItem,
  type HypothesisStatus,
  type PinnedEvidenceKind,
  type PinnedEvidenceRecord,
  type UnknownItem,
} from '@/lib/casebooks'
import { buildServiceHref, cn, keyByOccurrence, showToast } from '@/lib/utils'

const STATUS_FILTERS: Array<{ value: 'all' | CasebookStatus; label: string }> = [
  { value: 'all', label: 'All' },
  { value: 'open', label: 'Open' },
  { value: 'mitigated', label: 'Mitigated' },
  { value: 'resolved', label: 'Resolved' },
]

const STATUS_BADGE_CLASS: Record<CasebookStatus, string> = {
  open: 'border-amber-500/40 bg-amber-500/10 text-amber-700 dark:text-amber-300',
  mitigated: 'border-sky-500/40 bg-sky-500/10 text-sky-700 dark:text-sky-300',
  resolved: 'border-emerald-500/40 bg-emerald-500/10 text-emerald-700 dark:text-emerald-300',
}

const CONFIDENCE_BADGE_CLASS: Record<CasebookConfidence, string> = {
  high: 'border-emerald-500/40 bg-emerald-500/10 text-emerald-700 dark:text-emerald-300',
  medium: 'border-amber-500/40 bg-amber-500/10 text-amber-700 dark:text-amber-300',
  low: 'border-slate-500/40 bg-slate-500/10 text-slate-700 dark:text-slate-300',
}

const HYPOTHESIS_BADGE_CLASS: Record<HypothesisStatus, string> = {
  open: 'border-amber-500/40 bg-amber-500/10 text-amber-700 dark:text-amber-300',
  supported: 'border-emerald-500/40 bg-emerald-500/10 text-emerald-700 dark:text-emerald-300',
  refuted: 'border-rose-500/40 bg-rose-500/10 text-rose-700 dark:text-rose-300',
}

const EVIDENCE_KIND_LABELS: Record<PinnedEvidenceKind, string> = {
  chart: 'Chart',
  insight: 'Insight',
  bubbleup: 'BubbleUp',
  pattern: 'Pattern',
  query: 'SQL Query',
  request: 'Request',
}

interface CasebookFormState {
  title: string
  summary: string
  status: CasebookStatus
  confidence: CasebookConfidence
  coverage: string
  limitation: string
}

const EMPTY_FORM: CasebookFormState = {
  title: '',
  summary: '',
  status: 'open',
  confidence: 'medium',
  coverage: '',
  limitation: '',
}

function formFromCasebook(cb: CasebookRecord): CasebookFormState {
  return {
    title: cb.title,
    summary: cb.summary,
    status: cb.status,
    confidence: cb.confidence,
    coverage: cb.coverage,
    limitation: cb.limitation,
  }
}

interface TaggedEvidence {
  field: CasebookEvidenceField
  index: number
  record: PinnedEvidenceRecord
}

function collectPinnedEvidence(cb: CasebookRecord): TaggedEvidence[] {
  const groups: Array<{ field: CasebookEvidenceField; defaultKind: PinnedEvidenceKind }> = [
    { field: 'pinned_charts', defaultKind: 'chart' },
    { field: 'bubbleup_diffs', defaultKind: 'bubbleup' },
    { field: 'patterns', defaultKind: 'pattern' },
    { field: 'sample_req_ids', defaultKind: 'request' },
  ]
  const out: TaggedEvidence[] = []
  for (const { field, defaultKind } of groups) {
    const parsed = parsePinnedEvidence(cb[field], defaultKind)
    parsed.forEach((record, index) => {
      out.push({ field, index, record })
    })
  }
  return out
}

function CasebookFormBody({
  mode,
  initial,
  isPending,
  onCancel,
  onSubmit,
}: {
  mode: 'create' | 'edit'
  initial: CasebookFormState
  isPending: boolean
  onCancel: () => void
  onSubmit: (form: CasebookFormState) => void
}) {
  const [form, setForm] = useState<CasebookFormState>(initial)

  const handleSubmit = (e: React.FormEvent) => {
    e.preventDefault()
    if (!form.title.trim()) return
    onSubmit({
      ...form,
      title: form.title.trim(),
      summary: form.summary.trim(),
      coverage: form.coverage.trim(),
      limitation: form.limitation.trim(),
    })
  }

  return (
    <form onSubmit={handleSubmit} className="space-y-4 py-2">
      <div className="space-y-1.5">
        <Label htmlFor="cb-title">Title</Label>
        <Input
          id="cb-title"
          value={form.title}
          onChange={(e) => setForm((f) => ({ ...f, title: e.target.value }))}
          placeholder="e.g. Elevated 503s on /checkout"
          required
        />
      </div>
      <div className="space-y-1.5">
        <Label htmlFor="cb-summary">Summary</Label>
        <Textarea
          id="cb-summary"
          value={form.summary}
          onChange={(e) => setForm((f) => ({ ...f, summary: e.target.value }))}
          placeholder="What happened, impact scope, and current working assessment..."
          rows={3}
        />
      </div>
      <div className="grid grid-cols-1 sm:grid-cols-2 gap-3">
        <div className="space-y-1.5">
          <Label htmlFor="cb-status">Status</Label>
          <Select
            value={form.status}
            onValueChange={(v) => {
              if (v === 'open' || v === 'mitigated' || v === 'resolved') {
                setForm((f) => ({ ...f, status: v }))
              }
            }}
          >
            <SelectTrigger id="cb-status" aria-label="Casebook status">
              <SelectValue />
            </SelectTrigger>
            <SelectContent>
              <SelectItem value="open">Open</SelectItem>
              <SelectItem value="mitigated">Mitigated</SelectItem>
              <SelectItem value="resolved">Resolved</SelectItem>
            </SelectContent>
          </Select>
        </div>
        <div className="space-y-1.5">
          <Label htmlFor="cb-confidence">Confidence</Label>
          <Select
            value={form.confidence}
            onValueChange={(v) => {
              if (v === 'high' || v === 'medium' || v === 'low') {
                setForm((f) => ({ ...f, confidence: v }))
              }
            }}
          >
            <SelectTrigger id="cb-confidence" aria-label="Casebook confidence">
              <SelectValue />
            </SelectTrigger>
            <SelectContent>
              <SelectItem value="high">High</SelectItem>
              <SelectItem value="medium">Medium</SelectItem>
              <SelectItem value="low">Low</SelectItem>
            </SelectContent>
          </Select>
        </div>
      </div>
      <div className="space-y-1.5">
        <Label htmlFor="cb-coverage">Coverage</Label>
        <Input
          id="cb-coverage"
          value={form.coverage}
          onChange={(e) => setForm((f) => ({ ...f, coverage: e.target.value }))}
          placeholder="e.g. 24h edge logs across all POPs"
        />
      </div>
      <div className="space-y-1.5">
        <Label htmlFor="cb-limitation">Limitation</Label>
        <Input
          id="cb-limitation"
          value={form.limitation}
          onChange={(e) => setForm((f) => ({ ...f, limitation: e.target.value }))}
          placeholder="e.g. Sampled 10% or missing origin RTT field"
        />
      </div>
      <DialogFooter className="-mx-6 -mb-6 mt-4">
        <Button type="button" variant="outline" onClick={onCancel} disabled={isPending}>
          Cancel
        </Button>
        <Button type="submit" disabled={isPending || !form.title.trim()} data-testid="casebook-form-submit">
          {isPending ? 'Saving…' : mode === 'create' ? 'Create Casebook' : 'Save Changes'}
        </Button>
      </DialogFooter>
    </form>
  )
}

function CasebookFormDialog({
  open,
  onOpenChange,
  mode,
  initial,
  isPending,
  onSubmit,
}: {
  open: boolean
  onOpenChange: (open: boolean) => void
  mode: 'create' | 'edit'
  initial: CasebookFormState
  isPending: boolean
  onSubmit: (form: CasebookFormState) => void
}) {
  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="sm:max-w-lg max-h-[90vh] overflow-y-auto">
        <DialogHeader>
          <DialogTitle>{mode === 'create' ? 'New Incident Casebook' : 'Edit Casebook Metadata'}</DialogTitle>
          <DialogDescription>
            {mode === 'create'
              ? 'Capture an incident summary, current status, confidence level, and analytical coverage.'
              : 'Update investigation metadata, confidence, or coverage notes.'}
          </DialogDescription>
        </DialogHeader>
        {open && (
          <CasebookFormBody
            mode={mode}
            initial={initial}
            isPending={isPending}
            onCancel={() => onOpenChange(false)}
            onSubmit={onSubmit}
          />
        )}
      </DialogContent>
    </Dialog>
  )
}

function CasebookDetailPanel({
  casebook,
  serviceId,
  backHref,
  isAnalyst,
  onUpdate,
  onDelete,
  isUpdating,
  isDeleting,
}: {
  casebook: CasebookRecord
  serviceId: string
  backHref: string
  isAnalyst: boolean
  onUpdate: (patch: CasebookUpdatePayload) => Promise<void>
  onDelete: () => Promise<void>
  isUpdating: boolean
  isDeleting: boolean
}) {
  const { relative, full } = useDateFormat()
  const [editOpen, setEditOpen] = useState(false)
  const [confirmDeleteOpen, setConfirmDeleteOpen] = useState(false)

  const [newClaim, setNewClaim] = useState('')
  const [newEvidence, setNewEvidence] = useState('')
  const [newHypStatus, setNewHypStatus] = useState<HypothesisStatus>('open')
  const [newUnknown, setNewUnknown] = useState('')

  const hypotheses = useMemo(() => parseHypotheses(casebook.hypotheses), [casebook.hypotheses])
  const unknowns = useMemo(() => parseUnknowns(casebook.unknowns), [casebook.unknowns])
  const evidenceItems = useMemo(() => collectPinnedEvidence(casebook), [casebook])

  const handleSaveMetadata = async (form: CasebookFormState) => {
    await onUpdate(form)
    setEditOpen(false)
  }

  const handleAddHypothesis = async (e: React.FormEvent) => {
    e.preventDefault()
    if (!newClaim.trim()) return
    const next: HypothesisItem[] = [
      ...hypotheses,
      {
        id: makeItemId('hyp'),
        claim: newClaim.trim(),
        status: newHypStatus,
        evidence: newEvidence.trim(),
      },
    ]
    await onUpdate({ hypotheses: serializeHypotheses(next) })
    setNewClaim('')
    setNewEvidence('')
    setNewHypStatus('open')
  }

  const handleHypothesisStatus = async (index: number, status: HypothesisStatus) => {
    const next = hypotheses.map((item, idx) => (idx === index ? { ...item, status } : item))
    await onUpdate({ hypotheses: serializeHypotheses(next) })
  }

  const handleDeleteHypothesis = async (index: number) => {
    const next = hypotheses.filter((_, idx) => idx !== index)
    await onUpdate({ hypotheses: serializeHypotheses(next) })
  }

  const handleAddUnknown = async (e: React.FormEvent) => {
    e.preventDefault()
    if (!newUnknown.trim()) return
    const next: UnknownItem[] = [
      ...unknowns,
      { id: makeItemId('unk'), text: newUnknown.trim(), resolved: false },
    ]
    await onUpdate({ unknowns: serializeUnknowns(next) })
    setNewUnknown('')
  }

  const handleToggleUnknown = async (index: number) => {
    const next = unknowns.map((item, idx) =>
      idx === index ? { ...item, resolved: !item.resolved } : item,
    )
    await onUpdate({ unknowns: serializeUnknowns(next) })
  }

  const handleDeleteUnknown = async (index: number) => {
    const next = unknowns.filter((_, idx) => idx !== index)
    await onUpdate({ unknowns: serializeUnknowns(next) })
  }

  const handleUnpinEvidence = async (field: CasebookEvidenceField, index: number) => {
    const defaultKind: PinnedEvidenceKind =
      field === 'bubbleup_diffs'
        ? 'bubbleup'
        : field === 'patterns'
          ? 'pattern'
          : field === 'sample_req_ids'
            ? 'request'
            : 'chart'
    const current = parsePinnedEvidence(casebook[field], defaultKind)
    const next = current.filter((_, idx) => idx !== index)
    await onUpdate({ [field]: serializePinnedEvidence(next) })
  }

  const updatedIso = casebook.updated_at ? new Date(casebook.updated_at * 1000).toISOString() : null

  return (
    <div className="space-y-6" data-testid="casebook-detail-panel">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <Link
          href={backHref}
          className="inline-flex items-center gap-1.5 text-sm text-muted-foreground hover:text-foreground transition-colors"
        >
          <ArrowLeft className="h-4 w-4" aria-hidden="true" />
          Back to Casebooks
        </Link>
        {!isAnalyst && (
          <div className="flex items-center gap-2">
            <Button
              variant="outline"
              size="sm"
              onClick={() => setEditOpen(true)}
              disabled={isUpdating || isDeleting}
              data-testid="casebook-edit-btn"
            >
              <Pencil className="h-3.5 w-3.5 mr-1.5" aria-hidden="true" />
              Edit Metadata
            </Button>
            <Button
              variant="destructive"
              size="sm"
              onClick={() => setConfirmDeleteOpen(true)}
              disabled={isUpdating || isDeleting}
              data-testid="casebook-delete-btn"
            >
              <Trash2 className="h-3.5 w-3.5 mr-1.5" aria-hidden="true" />
              Delete Casebook
            </Button>
          </div>
        )}
      </div>

      <Card>
        <CardHeader>
          <div className="flex flex-wrap items-start justify-between gap-3">
            <div className="space-y-1.5">
              <CardTitle className="text-xl">{casebook.title}</CardTitle>
              {casebook.summary && (
                <CardDescription className="text-sm text-foreground/85 whitespace-pre-wrap">
                  {casebook.summary}
                </CardDescription>
              )}
            </div>
            <div className="flex flex-wrap items-center gap-2">
              <Badge variant="outline" className={cn('capitalize', STATUS_BADGE_CLASS[casebook.status])}>
                {casebook.status}
              </Badge>
              <Badge variant="outline" className={cn('capitalize', CONFIDENCE_BADGE_CLASS[casebook.confidence])}>
                {casebook.confidence} confidence
              </Badge>
            </div>
          </div>
        </CardHeader>
        <CardContent className="space-y-3 text-xs">
          <div className="grid grid-cols-1 md:grid-cols-2 gap-3">
            <div className="rounded-md border bg-muted/30 p-3">
              <div className="font-semibold text-muted-foreground uppercase tracking-wider text-[10px] mb-1">
                Coverage
              </div>
              <div className="text-foreground">
                {casebook.coverage || <span className="text-muted-foreground italic">Not specified</span>}
              </div>
            </div>
            <div className="rounded-md border bg-muted/30 p-3">
              <div className="font-semibold text-muted-foreground uppercase tracking-wider text-[10px] mb-1">
                Limitation
              </div>
              <div className="text-foreground">
                {casebook.limitation || <span className="text-muted-foreground italic">None recorded</span>}
              </div>
            </div>
          </div>
          {updatedIso && (
            <div className="text-muted-foreground flex flex-wrap gap-4 pt-1">
              <span>Created by {casebook.created_by || 'admin'}</span>
              <span title={full(updatedIso)} suppressHydrationWarning>
                Updated {relative(updatedIso)}
              </span>
            </div>
          )}
        </CardContent>
      </Card>

      {/* Pinned Evidence */}
      <Card>
        <CardHeader className="pb-3">
          <CardTitle className="text-base">Pinned Evidence ({evidenceItems.length})</CardTitle>
          <CardDescription className="text-xs">
            Insights, BubbleUp differentials, patterns, charts, and SQL queries attached to this investigation.
          </CardDescription>
        </CardHeader>
        <CardContent>
          {evidenceItems.length === 0 ? (
            <p className="text-sm text-muted-foreground py-4 text-center border border-dashed rounded-md">
              No evidence pinned yet. Pin findings from Insights, BubbleUp, or Query Explorer.
            </p>
          ) : (
            <div className="grid grid-cols-1 md:grid-cols-2 gap-3">
              {evidenceItems.map(({ field, index, record }) => {
                const openHref = record.href ? buildServiceHref(record.href, serviceId) : null
                return (
                  <div
                    key={`${field}-${record.id}-${index}`}
                    data-testid="pinned-evidence-card"
                    className="rounded-md border bg-card p-3 flex flex-col justify-between gap-2"
                  >
                    <div className="space-y-1.5 min-w-0">
                      <div className="flex items-center justify-between gap-2">
                        <Badge variant="secondary" className="text-[10px] uppercase tracking-wider">
                          {EVIDENCE_KIND_LABELS[record.kind] ?? record.kind}
                        </Badge>
                        <div className="flex items-center gap-1">
                          {openHref && (
                            <Link
                              href={openHref}
                              className="inline-flex items-center gap-1 text-xs font-medium text-primary hover:underline px-1.5 py-0.5"
                            >
                              Open
                              <ExternalLink className="h-3 w-3" aria-hidden="true" />
                            </Link>
                          )}
                          {!isAnalyst && (
                            <Button
                              variant="ghost"
                              size="sm"
                              className="h-6 px-2 text-xs text-muted-foreground hover:text-destructive"
                              onClick={() => void handleUnpinEvidence(field, index)}
                              disabled={isUpdating}
                              aria-label={`Unpin ${record.title}`}
                            >
                              <PinOff className="h-3 w-3 mr-1" aria-hidden="true" />
                              Unpin
                            </Button>
                          )}
                        </div>
                      </div>
                      <div className="font-medium text-sm break-words">{record.title}</div>
                      {record.subtitle && (
                        <div className="text-xs text-muted-foreground break-words">{record.subtitle}</div>
                      )}
                      {record.summary && (
                        <div className="text-xs text-foreground/80 whitespace-pre-wrap break-words bg-muted/40 rounded p-2 font-mono">
                          {record.summary}
                        </div>
                      )}
                    </div>
                  </div>
                )
              })}
            </div>
          )}
        </CardContent>
      </Card>

      <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
        {/* Hypotheses */}
        <Card>
          <CardHeader className="pb-3">
            <CardTitle className="text-base">Hypotheses ({hypotheses.length})</CardTitle>
            <CardDescription className="text-xs">
              Working explanations tracked as open, supported, or refuted.
            </CardDescription>
          </CardHeader>
          <CardContent className="space-y-4">
            {hypotheses.length === 0 ? (
              <p className="text-sm text-muted-foreground py-3 text-center border border-dashed rounded-md">
                No hypotheses recorded yet.
              </p>
            ) : (
              <ul className="space-y-2.5">
                {keyByOccurrence(hypotheses, (h) => h.id).map(({ key, item: hyp }, index) => (
                  <li key={key} className="rounded-md border p-3 space-y-2">
                    <div className="flex items-start justify-between gap-2">
                      <span className="text-sm font-medium break-words">{hyp.claim}</span>
                      <Badge variant="outline" className={cn('capitalize shrink-0', HYPOTHESIS_BADGE_CLASS[hyp.status])}>
                        {hyp.status}
                      </Badge>
                    </div>
                    {hyp.evidence && (
                      <p className="text-xs text-muted-foreground whitespace-pre-wrap break-words">
                        Evidence: {hyp.evidence}
                      </p>
                    )}
                    {!isAnalyst && (
                      <div className="flex flex-wrap items-center justify-between gap-2 pt-1 border-t">
                        <div className="flex items-center gap-1">
                          {(['open', 'supported', 'refuted'] as const).map((status) => (
                            <Button
                              key={status}
                              type="button"
                              size="sm"
                              variant={hyp.status === status ? 'secondary' : 'ghost'}
                              className="h-6 px-2 text-xs capitalize"
                              disabled={isUpdating || hyp.status === status}
                              onClick={() => void handleHypothesisStatus(index, status)}
                            >
                              {status}
                            </Button>
                          ))}
                        </div>
                        <Button
                          type="button"
                          size="sm"
                          variant="ghost"
                          className="h-6 px-2 text-xs text-muted-foreground hover:text-destructive"
                          disabled={isUpdating}
                          onClick={() => void handleDeleteHypothesis(index)}
                          aria-label={`Remove hypothesis ${hyp.claim}`}
                        >
                          Remove
                        </Button>
                      </div>
                    )}
                  </li>
                ))}
              </ul>
            )}

            {!isAnalyst && (
              <form onSubmit={handleAddHypothesis} className="space-y-2 border-t pt-3">
                <Label htmlFor="new-hypothesis-claim" className="text-xs">
                  Add hypothesis
                </Label>
                <Input
                  id="new-hypothesis-claim"
                  value={newClaim}
                  onChange={(e) => setNewClaim(e.target.value)}
                  placeholder="Hypothesis claim..."
                />
                <div className="flex flex-col sm:flex-row gap-2">
                  <Input
                    aria-label="Hypothesis evidence"
                    value={newEvidence}
                    onChange={(e) => setNewEvidence(e.target.value)}
                    placeholder="Supporting evidence (optional)"
                    className="flex-1"
                  />
                  <Select
                    value={newHypStatus}
                    onValueChange={(v) => {
                      if (v === 'open' || v === 'supported' || v === 'refuted') setNewHypStatus(v)
                    }}
                  >
                    <SelectTrigger className="w-[130px]" aria-label="New hypothesis status">
                      <SelectValue />
                    </SelectTrigger>
                    <SelectContent>
                      <SelectItem value="open">Open</SelectItem>
                      <SelectItem value="supported">Supported</SelectItem>
                      <SelectItem value="refuted">Refuted</SelectItem>
                    </SelectContent>
                  </Select>
                  <Button type="submit" size="sm" disabled={isUpdating || !newClaim.trim()}>
                    <Plus className="h-3.5 w-3.5 mr-1" aria-hidden="true" />
                    Add
                  </Button>
                </div>
              </form>
            )}
          </CardContent>
        </Card>

        {/* Open Unknowns */}
        <Card>
          <CardHeader className="pb-3">
            <CardTitle className="text-base">Open Unknowns ({unknowns.length})</CardTitle>
            <CardDescription className="text-xs">
              Unanswered questions, data gaps, and follow-ups needed to close the investigation.
            </CardDescription>
          </CardHeader>
          <CardContent className="space-y-4">
            {unknowns.length === 0 ? (
              <p className="text-sm text-muted-foreground py-3 text-center border border-dashed rounded-md">
                No open unknowns recorded yet.
              </p>
            ) : (
              <ul className="space-y-2">
                {keyByOccurrence(unknowns, (u) => u.id).map(({ key, item: unk }, index) => (
                  <li
                    key={key}
                    className="flex items-start justify-between gap-2 rounded-md border p-2.5 text-sm"
                  >
                    <div className="flex items-start gap-2 min-w-0">
                      {unk.resolved ? (
                        <CheckCircle2 className="h-4 w-4 text-emerald-600 shrink-0 mt-0.5" aria-hidden="true" />
                      ) : (
                        <HelpCircle className="h-4 w-4 text-amber-600 shrink-0 mt-0.5" aria-hidden="true" />
                      )}
                      <span className={cn('break-words', unk.resolved && 'line-through text-muted-foreground')}>
                        {unk.text}
                      </span>
                    </div>
                    {!isAnalyst && (
                      <div className="flex items-center gap-1 shrink-0">
                        <Button
                          type="button"
                          size="sm"
                          variant="ghost"
                          className="h-6 px-2 text-xs"
                          disabled={isUpdating}
                          onClick={() => void handleToggleUnknown(index)}
                        >
                          {unk.resolved ? 'Reopen' : 'Resolve'}
                        </Button>
                        <Button
                          type="button"
                          size="sm"
                          variant="ghost"
                          className="h-6 px-2 text-xs text-muted-foreground hover:text-destructive"
                          disabled={isUpdating}
                          onClick={() => void handleDeleteUnknown(index)}
                          aria-label={`Remove unknown ${unk.text}`}
                        >
                          Remove
                        </Button>
                      </div>
                    )}
                  </li>
                ))}
              </ul>
            )}

            {!isAnalyst && (
              <form onSubmit={handleAddUnknown} className="space-y-2 border-t pt-3">
                <Label htmlFor="new-unknown-text" className="text-xs">
                  Add open unknown
                </Label>
                <div className="flex gap-2">
                  <Input
                    id="new-unknown-text"
                    value={newUnknown}
                    onChange={(e) => setNewUnknown(e.target.value)}
                    placeholder="What still needs to be verified?"
                  />
                  <Button type="submit" size="sm" disabled={isUpdating || !newUnknown.trim()}>
                    <Plus className="h-3.5 w-3.5 mr-1" aria-hidden="true" />
                    Add
                  </Button>
                </div>
              </form>
            )}
          </CardContent>
        </Card>
      </div>

      {!isAnalyst && (
        <>
          <CasebookFormDialog
            open={editOpen}
            onOpenChange={setEditOpen}
            mode="edit"
            initial={formFromCasebook(casebook)}
            isPending={isUpdating}
            onSubmit={(form) => {
              void handleSaveMetadata(form)
            }}
          />
          <ConfirmDialog
            open={confirmDeleteOpen}
            onOpenChange={setConfirmDeleteOpen}
            title="Delete casebook?"
            description={`This permanently removes "${casebook.title}" and all pinned evidence. This action cannot be undone.`}
            confirmLabel="Delete Casebook"
            isDangerous
            isPending={isDeleting}
            onConfirm={() => {
              void onDelete()
            }}
          />
        </>
      )}
    </div>
  )
}

export function CasebooksClient() {
  const router = useRouter()
  const searchParams = useSearchParams()
  const queryClient = useQueryClient()
  const { relative, full } = useDateFormat()

  const effectiveServiceId = useEffectiveServiceId()
  const bootstrapResolved = useBootstrapResolved()
  const isAnalyst = useIsAnalyst()

  const urlServiceParam = searchParams.get('service') ?? searchParams.get('service_id')
  const serviceId = effectiveServiceId ?? urlServiceParam ?? null
  const selectedId = searchParams.get('id')

  const [statusFilter, setStatusFilter] = useState<'all' | CasebookStatus>('all')
  const [createOpen, setCreateOpen] = useState(false)

  const casebooksQuery = useQuery({
    queryKey: queryKeys.casebooks(serviceId),
    queryFn: ({ signal }) => listCasebooks(serviceId, signal),
    enabled: Boolean(serviceId),
    staleTime: 30_000,
  })

  const createMutation = useMutation({
    mutationFn: (form: CasebookFormState) => {
      if (!serviceId) throw new Error('No active service selected')
      return createCasebook(buildEmptyCasebookPayload(serviceId, form), serviceId)
    },
    onSuccess: async () => {
      await queryClient.invalidateQueries({ queryKey: queryKeys.casebooks(serviceId) })
      setCreateOpen(false)
      showToast('Casebook created', 'success')
    },
    onError: (err) => {
      showToast(err instanceof Error ? err.message : 'Failed to create casebook', 'error')
    },
  })

  const updateMutation = useMutation({
    mutationFn: ({ id, patch }: { id: string; patch: CasebookUpdatePayload }) =>
      updateCasebook(id, patch, serviceId),
    onSuccess: async () => {
      await queryClient.invalidateQueries({ queryKey: queryKeys.casebooks(serviceId) })
      showToast('Casebook updated', 'success')
    },
    onError: (err) => {
      showToast(err instanceof Error ? err.message : 'Failed to update casebook', 'error')
    },
  })

  const deleteMutation = useMutation({
    mutationFn: (id: string) => deleteCasebook(id, serviceId),
    onSuccess: async () => {
      await queryClient.invalidateQueries({ queryKey: queryKeys.casebooks(serviceId) })
      showToast('Casebook deleted', 'success')
      const backHref = serviceId ? `/casebooks?service=${encodeURIComponent(serviceId)}` : '/casebooks'
      router.push(backHref)
    },
    onError: (err) => {
      showToast(err instanceof Error ? err.message : 'Failed to delete casebook', 'error')
    },
  })

  const casebooks = useMemo(() => casebooksQuery.data ?? [], [casebooksQuery.data])

  const filteredCasebooks = useMemo(() => {
    if (statusFilter === 'all') return casebooks
    return casebooks.filter((cb) => cb.status === statusFilter)
  }, [casebooks, statusFilter])

  const statusCounts = useMemo(() => {
    const counts: Record<'all' | CasebookStatus, number> = {
      all: casebooks.length,
      open: 0,
      mitigated: 0,
      resolved: 0,
    }
    for (const cb of casebooks) {
      if (cb.status in counts) counts[cb.status] += 1
    }
    return counts
  }, [casebooks])

  if (!serviceId && bootstrapResolved) {
    return (
      <NoServiceSelected
        icon={ClipboardList}
        message="Please select a service from the header to view incident casebooks."
      />
    )
  }

  if (!serviceId || casebooksQuery.isLoading) {
    return (
      <div className="space-y-6 min-h-[820px] [contain-intrinsic-size:auto_820px]" data-testid="casebooks-loading">
        <PageHeader
          title="Casebooks"
          description="Track incident investigations, hypotheses, pinned evidence, and open unknowns."
          icon={ClipboardList}
        />
        <div className="space-y-3">
          <Skeleton className="h-28 w-full rounded-lg" />
          <Skeleton className="h-28 w-full rounded-lg" />
        </div>
      </div>
    )
  }

  const backHref = serviceId ? `/casebooks?service=${encodeURIComponent(serviceId)}` : '/casebooks'

  if (selectedId) {
    const activeCasebook = casebooks.find((cb) => cb.id === selectedId)
    return (
      <div className="space-y-6 min-h-[820px] [contain-intrinsic-size:auto_820px]" data-testid="casebooks-page-root">
        <PageHeader
          title="Casebooks"
          description="Track incident investigations, hypotheses, pinned evidence, and open unknowns."
          icon={ClipboardList}
        />
        {casebooksQuery.error ? (
          <Alert variant="destructive">
            <ShieldAlert className="h-4 w-4" />
            <AlertTitle>Failed to load casebook</AlertTitle>
            <AlertDescription>
              {casebooksQuery.error instanceof Error ? casebooksQuery.error.message : 'Unable to fetch casebooks.'}
            </AlertDescription>
          </Alert>
        ) : !activeCasebook ? (
          <Card>
            <CardContent className="py-10 text-center space-y-3">
              <p className="text-sm text-muted-foreground">Casebook not found.</p>
              <Link href={backHref} className="inline-flex items-center gap-1.5 text-sm text-primary hover:underline">
                <ArrowLeft className="h-4 w-4" aria-hidden="true" />
                Back to Casebooks
              </Link>
            </CardContent>
          </Card>
        ) : (
          <CasebookDetailPanel
            casebook={activeCasebook}
            serviceId={serviceId}
            backHref={backHref}
            isAnalyst={isAnalyst}
            onUpdate={async (patch) => {
              try {
                await updateMutation.mutateAsync({ id: activeCasebook.id, patch })
              } catch {
                // useMutation onError handler displays toast feedback
              }
            }}
            onDelete={async () => {
              try {
                await deleteMutation.mutateAsync(activeCasebook.id)
              } catch {
                // useMutation onError handler displays toast feedback
              }
            }}
            isUpdating={updateMutation.isPending}
            isDeleting={deleteMutation.isPending}
          />
        )}
      </div>
    )
  }

  return (
    <div className="space-y-6 min-h-[820px] [contain-intrinsic-size:auto_820px]" data-testid="casebooks-page-root">
      <PageHeader
        title="Casebooks"
        description="Track incident investigations, hypotheses, pinned evidence, and open unknowns."
        icon={ClipboardList}
      >
        {!isAnalyst && (
          <Button onClick={() => setCreateOpen(true)} data-testid="new-casebook-btn">
            <Plus className="h-4 w-4 mr-1.5" aria-hidden="true" />
            New Casebook
          </Button>
        )}
      </PageHeader>

      <div className="flex flex-wrap items-center gap-2" role="group" aria-label="Filter casebooks by status">
        {STATUS_FILTERS.map((f) => (
          <Button
            key={f.value}
            type="button"
            size="sm"
            variant={statusFilter === f.value ? 'default' : 'outline'}
            onClick={() => setStatusFilter(f.value)}
            data-testid={`casebooks-filter-${f.value}`}
          >
            {f.label} ({statusCounts[f.value]})
          </Button>
        ))}
      </div>

      {casebooksQuery.error ? (
        <Alert variant="destructive">
          <ShieldAlert className="h-4 w-4" />
          <AlertTitle>Error loading casebooks</AlertTitle>
          <AlertDescription>
            {casebooksQuery.error instanceof Error ? casebooksQuery.error.message : 'Failed to load casebooks.'}
          </AlertDescription>
        </Alert>
      ) : filteredCasebooks.length === 0 ? (
        <Card className="border-dashed bg-muted/10">
          <CardContent className="py-12 text-center space-y-2">
            <p className="text-sm font-medium text-muted-foreground">
              {casebooks.length === 0
                ? 'No incident casebooks recorded yet.'
                : `No ${statusFilter} casebooks for this service.`}
            </p>
            <p className="text-xs text-muted-foreground">
              {isAnalyst
                ? 'Casebooks created by administrators for this service will appear here.'
                : 'Create a casebook or pin findings from Insights, BubbleUp, or Query Explorer.'}
            </p>
          </CardContent>
        </Card>
      ) : (
        <div className="grid grid-cols-1 gap-4">
          {filteredCasebooks.map((cb) => {
            const detailHref = serviceId
              ? `/casebooks?id=${encodeURIComponent(cb.id)}&service=${encodeURIComponent(serviceId)}`
              : `/casebooks?id=${encodeURIComponent(cb.id)}`
            const evidenceCount = collectPinnedEvidence(cb).length
            const hypCount = parseHypotheses(cb.hypotheses).length
            const unknownCount = parseUnknowns(cb.unknowns).filter((u) => !u.resolved).length
            const updatedIso = cb.updated_at ? new Date(cb.updated_at * 1000).toISOString() : null

            return (
              <Card key={cb.id} className="hover:border-primary/40 transition-colors" data-testid="casebook-list-card">
                <CardHeader className="pb-2">
                  <div className="flex flex-wrap items-start justify-between gap-2">
                    <div className="space-y-1 min-w-0">
                      <CardTitle className="text-base">
                        <Link href={detailHref} className="hover:underline text-primary">
                          {cb.title}
                        </Link>
                      </CardTitle>
                      {cb.summary && (
                        <CardDescription className="text-sm line-clamp-2">{cb.summary}</CardDescription>
                      )}
                    </div>
                    <div className="flex flex-wrap items-center gap-2 shrink-0">
                      <Badge variant="outline" className={cn('capitalize', STATUS_BADGE_CLASS[cb.status])}>
                        {cb.status}
                      </Badge>
                      <Badge variant="outline" className={cn('capitalize', CONFIDENCE_BADGE_CLASS[cb.confidence])}>
                        {cb.confidence} confidence
                      </Badge>
                    </div>
                  </div>
                </CardHeader>
                <CardContent className="pt-0 text-xs text-muted-foreground flex flex-wrap items-center gap-x-4 gap-y-1">
                  <span>{evidenceCount} pinned</span>
                  <span>{hypCount} hypotheses</span>
                  <span>{unknownCount} open unknowns</span>
                  {updatedIso && (
                    <span title={full(updatedIso)} suppressHydrationWarning>
                      Updated {relative(updatedIso)}
                    </span>
                  )}
                </CardContent>
              </Card>
            )
          })}
        </div>
      )}

      {!isAnalyst && (
        <CasebookFormDialog
          open={createOpen}
          onOpenChange={setCreateOpen}
          mode="create"
          initial={EMPTY_FORM}
          isPending={createMutation.isPending}
          onSubmit={(form) => {
            void createMutation.mutateAsync(form)
          }}
        />
      )}
    </div>
  )
}

export default CasebooksClient
