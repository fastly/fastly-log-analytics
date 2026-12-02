"use client"

import * as React from "react"
import { z } from "zod"
import { flexRender, useTable } from "@tanstack/react-table"
import { basicTableFeatures, type BasicColumnDef } from "@/lib/table"
import { QRCodeCanvas } from "qrcode.react"
import { Check, Copy, Eye, EyeOff, KeyRound, Loader2, Pencil, Plus, QrCode, Trash2 } from "lucide-react"

import { Badge } from "@/components/ui/badge"
import { Button } from "@/components/ui/button"
import { Checkbox } from "@/components/ui/checkbox"
import { CardHelpButton } from "@/components/ui/confirm-dialog"
import { ShareInvitesHelp } from "../_sections/AdminHelp"
import { Popover, PopoverContent, PopoverTrigger } from "@/components/ui/popover"
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table"
import { useAutoFlash, useCopyToClipboard } from "@/hooks/useSSE"
import { useCapabilities } from "@/hooks/useBootstrap"
import { client, extractApiError, unwrapClient } from "@/lib/api"
import { isCloudMode } from "@/lib/cloud-engine/mode"
import { formatDeterministicUTC } from "@/lib/utils"
import { CreateInviteDialog } from "./CreateInviteDialog"
import { SortableHead } from "./SharingControlPanel"
import {
  useShareMutation,
  useTableSort,
  type Invite,
  type ShareStatus,
  type SortAccessors,
} from "./types"

// ── InvitationsPanel (Path B live share invitations) ──────────────────────

export interface InvitationsPanelProps {
  status: ShareStatus | null
  onRefresh: () => Promise<void> | void
  onError: (msg: string) => void
  onViewAuditLogs?: (email: string) => void
}

const PasscodeDraftSchema = z.string().min(1)

export function buildShareCard(
  invite: Invite,
  publicUrl: string | null,
  allServices: Array<{ service_id: string; name?: string }> = [],
  authMode?: 'share_passcode_oauth' | 'passkey',
): string {
  const url = publicUrl || '(sharing not active)'
  const nameById = new Map(allServices.map((s) => [s.service_id, s.name || '']))
  const formatted = (invite.service_ids || []).map((id: string) => {
    const name = nameById.get(id)
    return name ? `${name} (${id})` : id
  })
  const services = formatted.length ? formatted.join(', ') : 'all assigned services'
  const isPasskey = (invite.auth_method as string | undefined) === 'passkey' || authMode === 'passkey'
  const credLines =
    isPasskey
      ? `Sign-in:      Passkey (WebAuthn)\n              Register or sign in with your passkey at the link above.`
      : invite.auth_method === 'oauth'
        ? `Sign-in:      ${invite.oauth_provider ? `${invite.oauth_provider} (SSO)` : 'SSO'}\n              Sign in at the link with the account for ${invite.email}.`
        : `Passcode:     (delivered separately — never paste here)`
  return `==================================================
FASTLY LOG ANALYSIS - SHARE DASHBOARD INVITATION
==================================================
You have been invited to view the analyst dashboard.

Access Link:  ${url}/share-login
Login Email:  ${invite.email}
${credLines}
Authorized Services: ${services}
Valid Until:  ${invite.expires_at ? new Date(invite.expires_at).toUTCString() : 'Unlimited'}

Note: You will be required to review and agree to the Terms of Access upon signing in before accessing the dashboard.
==================================================`
}

export function InvitationsPanel({ status, onRefresh, onError, onViewAuditLogs }: InvitationsPanelProps) {
  const capabilities = useCapabilities()
  const isPasskeyMode = capabilities.auth_mode === 'passkey' || isCloudMode()
  const [createOpen, setCreateOpen] = React.useState(false)
  const { busy, run } = useShareMutation(onError, onRefresh)
  const [lastCopiedInviteId, setLastCopiedInviteId] = React.useState<string | null>(null)
  const { copied, copy } = useCopyToClipboard(1500)
  const [qrInviteId, setQrInviteId] = React.useState<string | null>(null)
  const [editingServicesFor, setEditingServicesFor] = React.useState<string | null>(null)
  const [editingServicesDraft, setEditingServicesDraft] = React.useState<string[]>([])
  const [editingMaskIps, setEditingMaskIps] = React.useState(false)
  const [editingAllowConcurrent, setEditingAllowConcurrent] = React.useState(false)
  const [savingServices, setSavingServices] = React.useState(false)
  const [editingPasscodeFor, setEditingPasscodeFor] = React.useState<string | null>(null)
  const [passcodeDraft, setPasscodeDraft] = React.useState('')
  const [passcodeVisible, setPasscodeVisible] = React.useState(false)
  const [savingPasscode, setSavingPasscode] = React.useState(false)
  const [passcodeError, setPasscodeError] = React.useState<string | null>(null)
  const { value: passcodeSavedFor, flash: flashPasscodeSaved } = useAutoFlash<string>(2000)

  const services = React.useMemo(() => status?.services || [], [status?.services])
  const invites = status?.invites || []

  const onlineInviteIds = React.useMemo(
    () => new Set((status?.sessions || []).map((s) => s.invite_id)),
    [status?.sessions],
  )
  const svcNameById = React.useMemo(
    () => new Map(services.map((s) => [s.service_id, s.name])),
    [services],
  )

  const accessors = React.useMemo<SortAccessors<Invite>>(
    () => ({
      name: (i) => (i.name || '').toLowerCase(),
      email: (i) => (i.email || '').toLowerCase(),
      last_login_at: (i) => i.last_login_at ?? null,
      expires_at: (i) => i.expires_at ?? null,
    }),
    [],
  )
  const { sorted, sortKey, sortDir, toggle } = useTableSort(invites, accessors, {
    defaultKey: 'last_login_at',
    defaultDir: 'desc',
  })

  const handleRevokeInvite = (id: string) => {
    if (!confirm('Delete this invite and boot any sessions linked to it? This cannot be undone.')) return
    run(() => client.DELETE('/api/admin/share/invites/{invite_id}', { params: { path: { invite_id: id } } }))
  }

  const openEditServices = (invite: Invite) => {
    setEditingServicesFor(invite.id)
    setEditingServicesDraft(invite.service_ids || [])
    setEditingMaskIps(!!invite.pii_policy?.mask_ips)
    setEditingAllowConcurrent(!!invite.allow_concurrent_sessions)
  }

  const handleSaveServices = async (inviteId: string) => {
    setSavingServices(true)
    onError('')
    try {
      await unwrapClient(client.PATCH('/api/admin/share/invites/{invite_id}/services', {
        params: { path: { invite_id: inviteId } }, body: { service_ids: editingServicesDraft },
      }))
      await unwrapClient(client.PATCH('/api/admin/share/invites/{invite_id}/pii', {
        params: { path: { invite_id: inviteId } }, body: { mask_ips: editingMaskIps },
      }))
      await unwrapClient(client.PATCH('/api/admin/share/invites/{invite_id}/sharing', {
        params: { path: { invite_id: inviteId } }, body: { allow_concurrent_sessions: editingAllowConcurrent },
      }))
      setEditingServicesFor(null)
      await onRefresh()
    } catch (e) {
      onError(extractApiError(e))
    } finally {
      setSavingServices(false)
    }
  }

  const openEditPasscode = (invite: Invite) => {
    setEditingPasscodeFor(invite.id)
    setPasscodeDraft('')
    setPasscodeVisible(false)
    setPasscodeError(null)
  }

  const handleSavePasscode = async (inviteId: string) => {
    const parsed = PasscodeDraftSchema.safeParse(passcodeDraft)
    if (!parsed.success) return
    setSavingPasscode(true)
    setPasscodeError(null)
    try {
      await unwrapClient(client.PATCH('/api/admin/share/invites/{invite_id}/passcode', {
        params: { path: { invite_id: inviteId } }, body: { passcode: parsed.data },
      }))
      setEditingPasscodeFor(null)
      setPasscodeDraft('')
      flashPasscodeSaved(inviteId)
      await onRefresh()
    } catch (e) {
      setPasscodeError(extractApiError(e))
    } finally {
      setSavingPasscode(false)
    }
  }

  const handleCopyShareCard = (invite: Invite) => {
    setLastCopiedInviteId(invite.id)
    void copy(buildShareCard(invite, status?.public_url ?? null, services, isPasskeyMode ? 'passkey' : 'share_passcode_oauth'))
  }

  const inviteColumns: BasicColumnDef<Invite>[] = [
    {
      id: 'name',
      cell: ({ row }) => {
        const invite = row.original
        const online = onlineInviteIds.has(invite.id)
        return (
          <>
            <div className="flex items-center gap-1.5">
              {online && (
                <span
                  className="h-2 w-2 rounded-full bg-emerald-500 shrink-0 animate-pulse"
                  role="img"
                  title="Online now (has an active session)"
                  aria-label="Online now"
                />
              )}
              <span>{invite.name}</span>
              <Badge
                variant="outline"
                className="text-[10px] font-normal"
                title={
                  isPasskeyMode
                    ? 'Signs in via WebAuthn Passkey'
                    : invite.auth_method === 'oauth'
                      ? 'Signs in via SSO / OIDC'
                      : 'Signs in with a passcode'
                }
              >
                {isPasskeyMode
                  ? 'Passkey'
                  : invite.auth_method === 'oauth'
                    ? `SSO${invite.oauth_provider ? ` · ${invite.oauth_provider}` : ''}`
                    : 'Passcode'}
              </Badge>
              {!isPasskeyMode && invite.allow_concurrent_sessions && (
                <Badge variant="outline" className="text-[10px] font-normal" title="Multiple people can use this link at the same time">
                  Shared
                </Badge>
              )}
            </div>
            {onViewAuditLogs && (
              <button
                type="button"
                onClick={() => onViewAuditLogs(invite.email)}
                aria-label={`View audit logs for ${invite.email}`}
                className="text-[10px] text-primary hover:underline block mt-0.5 text-left font-normal"
              >
                view audit logs
              </button>
            )}
          </>
        )
      },
    },
    {
      id: 'email',
      cell: ({ row }) => row.original.email,
    },
    {
      id: 'last_login_at',
      cell: ({ row }) =>
        row.original.last_login_at ? (
          formatDeterministicUTC(row.original.last_login_at)
        ) : (
          <span className="text-muted-foreground">Never</span>
        ),
    },
    {
      id: 'services',
      cell: ({ row }) => (
        <div className="flex flex-col gap-1 items-start">
          {(row.original.service_ids || []).map((s: string) => {
            const nm = svcNameById.get(s)
            return (
              <Badge key={s} variant="secondary" className="text-[10px]" title={nm ? `${nm} (${s})` : s}>
                {nm ? (
                  <>
                    {nm} <span className="opacity-60">({s})</span>
                  </>
                ) : (
                  s
                )}
              </Badge>
            )
          })}
        </div>
      ),
    },
    {
      id: 'expires_at',
      cell: ({ row }) => formatDeterministicUTC(row.original.expires_at),
    },
    {
      id: 'actions',
      cell: ({ row }) => {
        const invite = row.original
        return (
          <>
            <Button size="sm" variant="ghost" onClick={() => handleCopyShareCard(invite)} title="Copy share card">
              {copied && lastCopiedInviteId === invite.id ? <Check className="h-3 w-3 text-emerald-500" /> : <Copy className="h-3 w-3" />}
            </Button>
            <Popover open={qrInviteId === invite.id} onOpenChange={(o) => setQrInviteId(o ? invite.id : null)}>
              <PopoverTrigger
                render={(props: React.ComponentPropsWithRef<'button'>) => (
                  <Button {...props} size="sm" variant="ghost" title="QR code" disabled={!status?.public_url}>
                    <QrCode className="h-3 w-3" />
                  </Button>
                )}
              />
              <PopoverContent className="w-56 items-center text-center">
                <div className="text-xs font-semibold">{invite.name || invite.email}</div>
                {status?.public_url ? (
                  <>
                    <QRCodeCanvas value={`${status.public_url}/share-login`} size={180} className="mx-auto" aria-label={`QR code for ${invite.email}`} />
                    <div className="text-[10px] text-muted-foreground break-all font-mono">{status.public_url}/share-login</div>
                  </>
                ) : (
                  <div className="text-xs text-muted-foreground">Start sharing to generate a QR.</div>
                )}
              </PopoverContent>
            </Popover>
            {!isPasskeyMode && (
              <Popover open={editingServicesFor === invite.id} onOpenChange={(o) => (o ? openEditServices(invite) : setEditingServicesFor(null))}>
                <PopoverTrigger
                  render={(props: React.ComponentPropsWithRef<'button'>) => (
                    <Button {...props} size="sm" variant="ghost" title="Edit invite (services, privacy, shared logins)">
                      <Pencil className="h-3 w-3" />
                    </Button>
                  )}
                />
                <PopoverContent className="w-72">
                  <div className="text-xs font-semibold mb-1">Authorized services</div>
                  <div className="space-y-1 max-h-48 overflow-y-auto">
                    {services.map((svc) => {
                      const checked = editingServicesDraft.includes(svc.service_id)
                      return (
                        <label key={svc.service_id} className="flex items-center gap-2 text-sm cursor-pointer">
                          <Checkbox
                            checked={checked}
                            onCheckedChange={(v) =>
                              setEditingServicesDraft((prev) =>
                                v ? [...prev, svc.service_id] : prev.filter((id) => id !== svc.service_id),
                              )
                            }
                          />
                          <span className="truncate">{svc.name}</span>
                        </label>
                      )
                    })}
                    {!services.length && <p className="text-xs text-muted-foreground">No services available.</p>}
                  </div>
                  <label className="flex items-center gap-2 text-sm cursor-pointer pt-2 mt-2 border-t">
                    <Checkbox checked={editingMaskIps} onCheckedChange={(v) => setEditingMaskIps(!!v)} />
                    <span>Anonymize client IPs (mask PII)</span>
                  </label>
                  <label className="flex items-center gap-2 text-sm cursor-pointer pt-2 mt-2 border-t">
                    <Checkbox checked={editingAllowConcurrent} onCheckedChange={(v) => setEditingAllowConcurrent(!!v)} />
                    <span>Allow shared logins (multiple people at once)</span>
                  </label>
                  <div className="flex justify-end gap-1 pt-2 border-t">
                    <Button size="sm" variant="ghost" onClick={() => setEditingServicesFor(null)} disabled={savingServices}>
                      Cancel
                    </Button>
                    <Button size="sm" onClick={() => handleSaveServices(invite.id)} disabled={savingServices}>
                      {savingServices && <Loader2 className="h-3 w-3 mr-1 animate-spin" />}
                      Save
                    </Button>
                  </div>
                </PopoverContent>
              </Popover>
            )}
            {!isPasskeyMode && invite.auth_method !== 'oauth' && (
              <Popover open={editingPasscodeFor === invite.id} onOpenChange={(o) => (o ? openEditPasscode(invite) : setEditingPasscodeFor(null))}>
                <PopoverTrigger
                  render={(props: React.ComponentPropsWithRef<'button'>) => (
                    <Button {...props} size="sm" variant="ghost" title="Update passcode (re-send share card afterwards)">
                      {passcodeSavedFor === invite.id ? <Check className="h-3 w-3 text-emerald-500" /> : <KeyRound className="h-3 w-3" />}
                    </Button>
                  )}
                />
                <PopoverContent className="w-72">
                  <div className="text-xs font-semibold mb-1">New passcode</div>
                  <div className="text-[10px] text-muted-foreground mb-2">
                    Sessions using the old passcode keep working until they expire — but new logins will need the new one.
                  </div>
                  <div className="flex items-center gap-1">
                    <input
                      type={passcodeVisible ? 'text' : 'password'}
                      className="flex h-8 w-full rounded border border-input bg-background px-2 py-1 text-xs"
                      value={passcodeDraft}
                      onChange={(e) => { setPasscodeDraft(e.target.value); setPasscodeError(null) }}
                      placeholder="e.g. ocean-breeze-cabin-42"
                      autoFocus
                    />
                    <Button size="sm" variant="ghost" type="button" onClick={() => setPasscodeVisible((v) => !v)} title={passcodeVisible ? 'Hide' : 'Show'}>
                      {passcodeVisible ? <EyeOff className="h-3 w-3" /> : <Eye className="h-3 w-3" />}
                    </Button>
                  </div>
                  {passcodeError && <div className="text-[11px] text-destructive pt-1">{passcodeError}</div>}
                  <div className="flex justify-end gap-1 pt-2 border-t mt-2">
                    <Button size="sm" variant="ghost" onClick={() => setEditingPasscodeFor(null)} disabled={savingPasscode}>
                      Cancel
                    </Button>
                    <Button size="sm" onClick={() => handleSavePasscode(invite.id)} disabled={savingPasscode || !passcodeDraft}>
                      {savingPasscode && <Loader2 className="h-3 w-3 mr-1 animate-spin" />}
                      Save
                    </Button>
                  </div>
                </PopoverContent>
              </Popover>
            )}
            <Button
              size="sm"
              variant="ghost"
              onClick={() => handleRevokeInvite(invite.id)}
              disabled={busy}
              title="Delete invite (boots any active sessions)"
            >
              <Trash2 className="h-3 w-3 text-destructive" />
            </Button>
          </>
        )
      },
    },
  ]
  const inviteTable = useTable({ features: basicTableFeatures, data: sorted, columns: inviteColumns })

  return (
    <section className="rounded-lg border bg-card p-4 space-y-3" data-testid="admin-share-invites-panel">
      <div className="flex items-center justify-between gap-2">
        <div className="flex items-center gap-1.5">
          <h4 className="text-sm font-semibold">Active invitations</h4>
          <CardHelpButton title="Active invitations" label="Active invitations help">
            <ShareInvitesHelp />
          </CardHelpButton>
        </div>
        <Button size="sm" onClick={() => setCreateOpen(true)} data-testid="admin-share-new-invite-btn">
          <Plus className="h-4 w-4 mr-1" />
          New invitation
        </Button>
      </div>

      <Table>
        <TableHeader>
          <TableRow>
            <SortableHead label="Name" sortKey="name" activeKey={sortKey} dir={sortDir} onSort={toggle} />
            <SortableHead label="Email" sortKey="email" activeKey={sortKey} dir={sortDir} onSort={toggle} />
            <SortableHead label="Last login" sortKey="last_login_at" activeKey={sortKey} dir={sortDir} onSort={toggle} />
            <TableHead>Services</TableHead>
            <SortableHead label="Expires" sortKey="expires_at" activeKey={sortKey} dir={sortDir} onSort={toggle} />
            <TableHead className="text-right">Actions</TableHead>
          </TableRow>
        </TableHeader>
        <TableBody>
          {inviteTable.getRowModel().rows.map((tableRow) => (
            <TableRow key={tableRow.original.id}>
              {tableRow.getVisibleCells().map((cell) => {
                const cellClass =
                  cell.column.id === 'name'
                    ? 'font-medium'
                    : cell.column.id === 'last_login_at'
                      ? 'text-xs whitespace-nowrap'
                      : cell.column.id === 'actions'
                        ? 'text-right space-x-1'
                        : 'text-xs'
                return (
                  <TableCell key={cell.id} className={cellClass}>
                    {typeof cell.column.columnDef.cell === 'function'
                      ? cell.column.columnDef.cell(cell.getContext())
                      : flexRender(cell.column.columnDef.cell, cell.getContext())}
                  </TableCell>
                )
              })}
            </TableRow>
          ))}
          {!invites.length && (
            <TableRow>
              <TableCell colSpan={6} className="text-center text-xs text-muted-foreground">No invitations yet.</TableCell>
            </TableRow>
          )}
        </TableBody>
      </Table>

      <CreateInviteDialog open={createOpen} onOpenChange={setCreateOpen} services={services} onCreated={onRefresh} />
    </section>
  )
}
