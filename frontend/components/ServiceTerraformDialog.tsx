'use client'

import React from 'react'
import { useQuery } from '@tanstack/react-query'
import { Copy, Download, FileJson, FileText, Loader2, Zap } from 'lucide-react'
import { adminFetch, getApiBase } from '@/lib/api'
import { isCloudMode } from '@/lib/cloud-engine/mode'
import { cn, copyToClipboard, downloadBlob, panelDialogContent, panelDialogFooter, panelDialogHeaderSolid } from '@/lib/utils'
import { buildZipBlob } from '@/lib/zip'
import { Button } from '@/components/ui/button'
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from '@/components/ui/dialog'
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs'
import type { ServiceConfig } from '@/types/api'

const SERVICE_TERRAFORM_TABS = [
  {
    value: 'instructions',
    label: 'Instructions',
    icon: FileText,
    defaultFile: 'instructions',
    match: (f: string) => f === 'instructions',
  },
  {
    value: 'logging',
    label: 'Logging Service',
    icon: Zap,
    defaultFile: 'logging_service.tf.json',
    match: (f: string) =>
      f === 'logging_service.tf.json' ||
      f === 'log_format.vcl' ||
      f === 'rum_format.vcl' ||
      f.startsWith('capture_snippets/'),
  },
  {
    value: 'all',
    label: 'All Files',
    icon: FileJson,
    defaultFile: undefined,
    match: () => true,
  },
] as const

export interface ServiceTerraformDialogProps {
  service: ServiceConfig | null
  open: boolean
  onOpenChange: (open: boolean) => void
}

export function ServiceTerraformDialog({ service, open, onOpenChange }: ServiceTerraformDialogProps) {
  const sid = service?.service_id ?? ''
  const [selectedFile, setSelectedFile] = React.useState('instructions')
  const [prevDialogKey, setPrevDialogKey] = React.useState(() => `${open}:${sid}`)
  const dialogKey = `${open}:${sid}`
  if (dialogKey !== prevDialogKey) {
    setPrevDialogKey(dialogKey)
    if (open) setSelectedFile('instructions')
  }
  const [exporting, setExporting] = React.useState(false)

  const { data: files = {}, isLoading, error } = useQuery({
    queryKey: ['service-terraform-preview', sid],
    enabled: open && Boolean(sid),
    queryFn: async ({ signal }) => {
      const res = await adminFetch(`${getApiBase()}/api/services/${encodeURIComponent(sid)}/terraform/preview`, {
        credentials: 'include',
        signal,
      })
      if (!res.ok) throw new Error(`Failed to render Terraform preview (${res.status})`)
      return (await res.json()) as Record<string, string>
    },
  })

  const handleExport = async () => {
    if (!sid) return
    setExporting(true)
    try {
      if (isCloudMode()) {
        let exportFiles = files
        if (Object.keys(exportFiles).length === 0) {
          const res = await adminFetch(`${getApiBase()}/api/services/${encodeURIComponent(sid)}/terraform/preview`, {
            credentials: 'include',
          })
          if (!res.ok) throw new Error(`Export failed (${res.status})`)
          exportFiles = (await res.json()) as Record<string, string>
        }
        downloadBlob(buildZipBlob(exportFiles), `fastly-log-analysis-${sid}-terraform.zip`)
        return
      }
      const res = await adminFetch(`${getApiBase()}/api/services/${encodeURIComponent(sid)}/terraform/export`, {
        credentials: 'include',
      })
      if (!res.ok) throw new Error(`Export failed (${res.status})`)
      downloadBlob(await res.blob(), `fastly-log-analysis-${sid}-terraform.zip`)
    } finally {
      setExporting(false)
    }
  }

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className={cn('sm:max-w-5xl h-[82vh]', panelDialogContent)}>
        <DialogHeader className={panelDialogHeaderSolid}>
          <div className="flex items-center justify-between gap-4 pr-6">
            <div>
              <DialogTitle className="flex items-center gap-2">
                <FileJson className="h-5 w-5 text-primary" />
                Terraform Configuration — {service?.name}
              </DialogTitle>
              <DialogDescription>
                Add these service-only resources to your <code className="font-mono">fastly_service_vcl</code> targeting bucket{' '}
                <code className="font-mono">{service?.fos_bucket || 'provisioned bucket'}</code>.
              </DialogDescription>
            </div>
            <Button size="sm" onClick={() => void handleExport()} disabled={exporting || isLoading}>
              <Download className="h-4 w-4 mr-1.5" />
              {exporting ? 'Exporting…' : 'Export as ZIP'}
            </Button>
          </div>
        </DialogHeader>
        <div className="flex-1 overflow-hidden p-6 flex flex-col min-h-0">
          {isLoading ? (
            <div className="flex-1 flex items-center justify-center border border-dashed rounded-lg bg-muted/10">
              <Loader2 className="h-6 w-6 animate-spin text-muted-foreground" />
            </div>
          ) : error ? (
            <div className="p-4 border border-destructive/30 rounded-lg bg-destructive/10 text-destructive text-sm">
              {error instanceof Error ? error.message : 'Failed to load Terraform configuration'}
            </div>
          ) : (
            <Tabs
              defaultValue="instructions"
              className="flex-1 flex flex-col min-h-0"
              onValueChange={(tab) => {
                const found = SERVICE_TERRAFORM_TABS.find((t) => t.value === tab)
                if (found?.defaultFile && files[found.defaultFile]) setSelectedFile(found.defaultFile)
              }}
            >
              <TabsList className="grid w-full grid-cols-3 shrink-0">
                {SERVICE_TERRAFORM_TABS.map(({ value, label, icon: Icon }) => (
                  <TabsTrigger key={value} value={value} className="flex items-center gap-2">
                    <Icon className="w-3.5 h-3.5" /> {label}
                  </TabsTrigger>
                ))}
              </TabsList>
              {SERVICE_TERRAFORM_TABS.map(({ value, match }) => (
                <TabsContent key={value} value={value} className="flex-1 flex gap-4 min-h-0 pt-4 mt-0">
                  <div className="w-64 shrink-0 flex flex-col gap-1 overflow-y-auto pr-2 border-r">
                    {Object.keys(files)
                      .filter(match)
                      .sort((a, b) => a.localeCompare(b))
                      .map((fileName) => (
                        <button
                          key={fileName}
                          type="button"
                          onClick={() => setSelectedFile(fileName)}
                          className={cn(
                            'text-left px-3 py-2 rounded-md text-[11px] font-mono transition-colors truncate',
                            selectedFile === fileName
                              ? 'bg-primary text-primary-foreground font-bold shadow-sm'
                              : 'hover:bg-muted text-muted-foreground',
                          )}
                        >
                          {fileName}
                        </button>
                      ))}
                  </div>
                  <div className="flex-1 bg-muted rounded-lg border overflow-hidden flex flex-col">
                    <div className="px-4 py-2 border-b bg-muted/50 flex items-center justify-between shrink-0">
                      <span className="text-[10px] font-mono text-muted-foreground">{selectedFile}</span>
                      <Button
                        variant="ghost"
                        size="icon"
                        aria-label={`Copy ${selectedFile} to clipboard`}
                        className="h-6 w-6 hover:bg-muted-foreground/10"
                        onClick={() => void copyToClipboard(files[selectedFile] || '')}
                      >
                        <Copy className="h-3 w-3" />
                      </Button>
                    </div>
                    <div className="flex-1 overflow-auto p-4">
                      <pre className="text-xs font-mono text-muted-foreground whitespace-pre leading-relaxed">
                        {files[selectedFile] || 'Select a file on the left to preview its content.'}
                      </pre>
                    </div>
                  </div>
                </TabsContent>
              ))}
            </Tabs>
          )}
        </div>
        <DialogFooter className={panelDialogFooter}>
          <Button variant="outline" onClick={() => onOpenChange(false)}>
            Close
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  )
}
