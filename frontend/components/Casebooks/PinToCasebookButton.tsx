'use client'

import React, { useContext, useMemo, useState } from 'react'
import { QueryClientContext, useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { BookmarkPlus } from 'lucide-react'

import { Button } from '@/components/ui/button'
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
import { Textarea } from '@/components/ui/textarea'
import { useEffectiveServiceId, useIsAnalyst } from '@/hooks/useBootstrap'
import { queryKeys } from '@/lib/api'
import {
  buildEmptyCasebookPayload,
  createCasebook,
  evidenceFieldForKind,
  listCasebooks,
  makeItemId,
  mergePinnedEvidenceIntoCasebook,
  serializePinnedEvidence,
  updateCasebook,
  type CasebookConfidence,
  type CasebookRecord,
  type PinnedEvidenceRecord,
} from '@/lib/casebooks'
import { cn, showToast } from '@/lib/utils'

export interface PinToCasebookButtonProps {
  evidence: Omit<PinnedEvidenceRecord, 'id'> & { id?: string }
  defaultConfidence?: CasebookConfidence
  defaultCoverage?: string
  defaultLimitation?: string
  label?: string
  size?: 'sm' | 'xs' | 'icon' | 'default'
  variant?: 'outline' | 'ghost' | 'secondary' | 'default'
  className?: string
}

function PinToCasebookButtonInner({
  evidence,
  defaultConfidence = 'medium',
  defaultCoverage = '',
  defaultLimitation = '',
  label = 'Pin',
  size = 'sm',
  variant = 'outline',
  className,
}: PinToCasebookButtonProps) {
  const queryClient = useQueryClient()
  const serviceId = useEffectiveServiceId() ?? null

  const [open, setOpen] = useState(false)
  const [targetModeOverride, setTargetModeOverride] = useState<'existing' | 'new' | null>(null)
  const [selectedCasebookId, setSelectedCasebookId] = useState<string>('')
  const [newTitle, setNewTitle] = useState<string>(evidence.title)
  const [newSummary, setNewSummary] = useState<string>(evidence.summary ?? '')
  const [confidenceOverride, setConfidenceOverride] = useState<CasebookConfidence | null>(null)
  const [coverageOverride, setCoverageOverride] = useState<string | null>(null)
  const [limitationOverride, setLimitationOverride] = useState<string | null>(null)

  // Fetch existing casebooks ONLY when the dialog is open (zero passive-load queries).
  const casebooksQuery = useQuery({
    queryKey: queryKeys.casebooks(serviceId),
    queryFn: ({ signal }) => listCasebooks(serviceId, signal),
    enabled: open && Boolean(serviceId),
    staleTime: 30_000,
  })

  const casebooks = useMemo(() => casebooksQuery.data ?? [], [casebooksQuery.data])

  const effectiveMode: 'existing' | 'new' =
    casebooks.length === 0 ? 'new' : (targetModeOverride ?? 'existing')

  const effectiveCasebookId =
    selectedCasebookId && casebooks.some((c) => c.id === selectedCasebookId)
      ? selectedCasebookId
      : (casebooks[0]?.id ?? '')

  const selectedCasebook: CasebookRecord | undefined = useMemo(
    () => casebooks.find((c) => c.id === effectiveCasebookId),
    [casebooks, effectiveCasebookId],
  )

  const confidence: CasebookConfidence =
    confidenceOverride ??
    (effectiveMode === 'existing' && selectedCasebook ? selectedCasebook.confidence : defaultConfidence)

  const coverage: string =
    coverageOverride ??
    (effectiveMode === 'existing' && selectedCasebook
      ? (!selectedCasebook.coverage || selectedCasebook.coverage === 'None'
          ? defaultCoverage
          : selectedCasebook.coverage)
      : defaultCoverage)

  const limitation: string =
    limitationOverride ??
    (effectiveMode === 'existing' && selectedCasebook
      ? (!selectedCasebook.limitation || selectedCasebook.limitation === 'None'
          ? defaultLimitation
          : selectedCasebook.limitation)
      : defaultLimitation)

  const handleOpen = () => {
    setTargetModeOverride(null)
    setNewTitle(evidence.title)
    setNewSummary(evidence.summary ?? '')
    setConfidenceOverride(null)
    setCoverageOverride(null)
    setLimitationOverride(null)
    setOpen(true)
  }

  const pinMutation = useMutation({
    mutationFn: async () => {
      if (!serviceId) throw new Error('Select a service before pinning to a casebook')
      const stamped: PinnedEvidenceRecord = {
        ...evidence,
        id: evidence.id ?? makeItemId('ev'),
        pinnedAt: evidence.pinnedAt ?? new Date().toISOString(),
      }
      if (effectiveMode === 'new' || !selectedCasebook) {
        const field = evidenceFieldForKind(stamped.kind)
        const payload = buildEmptyCasebookPayload(serviceId, {
          title: newTitle.trim() || evidence.title,
          summary: newSummary.trim(),
          confidence,
          coverage: coverage.trim(),
          limitation: limitation.trim(),
          [field]: serializePinnedEvidence([stamped]),
        })
        return createCasebook(payload, serviceId)
      }
      const patch = mergePinnedEvidenceIntoCasebook(selectedCasebook, stamped, {
        confidence,
        coverage: coverage.trim(),
        limitation: limitation.trim(),
      })
      return updateCasebook(selectedCasebook.id, patch, serviceId)
    },
    onSuccess: async (saved) => {
      await queryClient.invalidateQueries({ queryKey: queryKeys.casebooks(serviceId) })
      setOpen(false)
      showToast(`Pinned to "${saved.title}"`, 'success')
    },
    onError: (err) => {
      showToast(err instanceof Error ? err.message : 'Failed to pin evidence', 'error')
    },
  })

  if (!serviceId) return null

  const canSubmit =
    !pinMutation.isPending &&
    (effectiveMode === 'new' ? Boolean(newTitle.trim()) : Boolean(selectedCasebook))

  return (
    <>
      <Button
        type="button"
        variant={variant}
        size={size === 'xs' ? 'sm' : size}
        onClick={handleOpen}
        aria-label="Pin to Casebook"
        title="Pin to Casebook"
        data-testid="pin-to-casebook-btn"
        className={cn(size === 'xs' && 'h-6 px-2 text-xs', className)}
      >
        <BookmarkPlus className={cn('h-3.5 w-3.5', label && size !== 'icon' && 'mr-1')} aria-hidden="true" />
        {size !== 'icon' && label}
      </Button>

      <Dialog open={open} onOpenChange={setOpen}>
        <DialogContent className="sm:max-w-md max-h-[90vh] overflow-y-auto">
          <DialogHeader>
            <DialogTitle>Pin Evidence to Casebook</DialogTitle>
            <DialogDescription>
              Attach <span className="font-medium text-foreground">{evidence.title}</span> to an existing
              casebook or start a new investigation.
            </DialogDescription>
          </DialogHeader>

          <div className="space-y-4 py-2">
            <div className="flex gap-2" role="group" aria-label="Casebook destination">
              <Button
                type="button"
                size="sm"
                variant={effectiveMode === 'existing' ? 'default' : 'outline'}
                onClick={() => setTargetModeOverride('existing')}
                disabled={casebooks.length === 0}
              >
                Existing Casebook ({casebooks.length})
              </Button>
              <Button
                type="button"
                size="sm"
                variant={effectiveMode === 'new' ? 'default' : 'outline'}
                onClick={() => setTargetModeOverride('new')}
                data-testid="pin-mode-new-btn"
              >
                New Casebook
              </Button>
            </div>

            {casebooksQuery.isLoading ? (
              <p className="text-xs text-muted-foreground">Loading casebooks…</p>
            ) : effectiveMode === 'existing' && casebooks.length > 0 ? (
              <div className="space-y-1.5">
                <Label htmlFor="pin-target-casebook">Casebook</Label>
                <Select
                  value={effectiveCasebookId}
                  onValueChange={(v) => {
                    if (!v) return
                    setSelectedCasebookId(v)
                    setConfidenceOverride(null)
                    setCoverageOverride(null)
                    setLimitationOverride(null)
                  }}
                >
                  <SelectTrigger id="pin-target-casebook" aria-label="Target casebook">
                    <SelectValue placeholder="Select a casebook" />
                  </SelectTrigger>
                  <SelectContent>
                    {casebooks.map((cb) => (
                      <SelectItem key={cb.id} value={cb.id}>
                        {cb.title} ({cb.status})
                      </SelectItem>
                    ))}
                  </SelectContent>
                </Select>
              </div>
            ) : (
              <div className="space-y-3">
                <div className="space-y-1.5">
                  <Label htmlFor="pin-new-title">New casebook title</Label>
                  <Input
                    id="pin-new-title"
                    value={newTitle}
                    onChange={(e) => setNewTitle(e.target.value)}
                    placeholder="Incident title..."
                  />
                </div>
                <div className="space-y-1.5">
                  <Label htmlFor="pin-new-summary">Summary</Label>
                  <Textarea
                    id="pin-new-summary"
                    value={newSummary}
                    onChange={(e) => setNewSummary(e.target.value)}
                    placeholder="Brief context..."
                    rows={2}
                  />
                </div>
              </div>
            )}

            <div className="space-y-1.5">
              <Label htmlFor="pin-confidence">Confidence</Label>
              <Select
                value={confidence}
                onValueChange={(v) => {
                  if (v === 'high' || v === 'medium' || v === 'low') setConfidenceOverride(v)
                }}
              >
                <SelectTrigger id="pin-confidence" aria-label="Confidence">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  <SelectItem value="high">High</SelectItem>
                  <SelectItem value="medium">Medium</SelectItem>
                  <SelectItem value="low">Low</SelectItem>
                </SelectContent>
              </Select>
            </div>

            <div className="space-y-1.5">
              <Label htmlFor="pin-coverage">Coverage</Label>
              <Input
                id="pin-coverage"
                value={coverage}
                onChange={(e) => setCoverageOverride(e.target.value)}
                placeholder="e.g. 1h window vs 24h baseline"
              />
            </div>

            <div className="space-y-1.5">
              <Label htmlFor="pin-limitation">Limitation</Label>
              <Input
                id="pin-limitation"
                value={limitation}
                onChange={(e) => setLimitationOverride(e.target.value)}
                placeholder="Any sampling, rollup, or scope caveats"
              />
            </div>
          </div>

          <DialogFooter className="-mx-6 -mb-6 mt-2">
            <Button type="button" variant="outline" onClick={() => setOpen(false)} disabled={pinMutation.isPending}>
              Cancel
            </Button>
            <Button
              type="button"
              disabled={!canSubmit}
              onClick={() => void pinMutation.mutateAsync()}
              data-testid="pin-confirm-btn"
            >
              {pinMutation.isPending ? 'Pinning…' : 'Pin Evidence'}
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </>
  )
}

export function PinToCasebookButton(props: PinToCasebookButtonProps) {
  const queryClient = useContext(QueryClientContext)
  const isAnalyst = useIsAnalyst()
  if (!queryClient || isAnalyst) return null
  return <PinToCasebookButtonInner {...props} />
}
