import type { QueryClient } from '@tanstack/react-query'
import { client, unwrapClient, queryKeys, adminFetch } from '@/lib/api'
import { isCloudMode } from '@/lib/cloud-engine/mode'
import { downloadBlob } from '@/lib/utils'
import { buildZipBlob } from '@/lib/zip'
import { SERVICE_DEFAULTS, effectiveLogPeriod } from '@/lib/serviceDefaults'
import { generateOpaqueBucketName, generateOpaqueSubdomainPrefix } from '@/lib/opaqueNames'
import { WizardDraftHeaderSchema } from './wizardSchemas'
import {
  INITIAL_CONFIG,
  WIZARD_DRAFT_VERSION,
  type PersistedConfig,
  type ProvisionConfig,
  type ProvisionService,
  type Step,
  type ValidateResponse,
  type WizardDraft,
  type WizardMode,
} from './types'

function buildTerraformPayload(token: string, selectedService: ProvisionService, config: ProvisionConfig) {
  return {
    token,
    logging_service_id: selectedService.id,
    service_name: selectedService.name,
    endpoint_name: config.endpoint_name,
    fos_region: config.fos_region,
    fos_bucket_name: config.fos_bucket_name,
    fos_prefix: config.fos_prefix,
    sample_rate: String(config.sample_rate),
    ipw_sampling: Boolean(config.ipw_sampling),
    edge_only: config.edge_only,
    custom_condition: config.custom_condition,
    log_period: String(effectiveLogPeriod(config.log_period)),
    rum_log_period: String(effectiveLogPeriod(config.rum_log_period || SERVICE_DEFAULTS.rumLogPeriodSeconds)),
    cdn_service_name: config.cdn_service_name,
    cdn_prefix: config.cdn_prefix,
    cdn_shield: config.cdn_shield,
    log_fields: config.log_fields,
    logging_enabled: config.logging_enabled,
    rum_enabled: config.rum_enabled,
    rum_custom_condition: config.rum_custom_condition,
    faro_version: config.faro_version,
    cmcd_enabled: config.cmcd_enabled,
    cmcd_mode: config.cmcd_mode,
    cmcd_version: config.cmcd_version,
    service_only: true,
  }
}

export interface FetchTerraformPreviewArgs {
  token: string
  selectedService: ProvisionService | null
  config: ProvisionConfig
  setIsFetchingTerraform: (b: boolean) => void
  setTerraformFiles: (f: Record<string, string>) => void
  setSelectedTfFile: (f: string) => void
}

export async function runFetchTerraformPreview(args: FetchTerraformPreviewArgs) {
  const { token, selectedService, config, setIsFetchingTerraform, setTerraformFiles, setSelectedTfFile } = args
  if (!selectedService) return
  setIsFetchingTerraform(true)
  try {
    const files = await unwrapClient(
      client.POST("/api/provision/terraform/preview", {
        body: buildTerraformPayload(token, selectedService, config),
      }),
    )
    if (files) {
      setTerraformFiles(files)
      const preferred = files["instructions"]
        ? "instructions"
        : files["main.tf"]
          ? "main.tf"
          : Object.keys(files)[0]
      if (preferred) setSelectedTfFile(preferred)
    }
  } catch (e) {
    console.error(e)
  } finally {
    setIsFetchingTerraform(false)
  }
}

export async function runExportTerraform(args: {
  token: string
  selectedService: ProvisionService | null
  config: ProvisionConfig
  terraformFiles?: Record<string, string>
}) {
  const { token, selectedService, config, terraformFiles } = args
  if (!selectedService) return
  try {
    if (isCloudMode()) {
      const files =
        terraformFiles && Object.keys(terraformFiles).length > 0
          ? terraformFiles
          : await unwrapClient(
              client.POST("/api/provision/terraform/preview", {
                body: buildTerraformPayload(token, selectedService, config),
              }),
            )
      if (!files) throw new Error("Export failed")
      downloadBlob(buildZipBlob(files), "fastly-log-analysis-terraform.zip")
      return
    }
    const response = await adminFetch("/api/provision/terraform/export", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(buildTerraformPayload(token, selectedService, config)),
    })
    if (!response.ok) throw new Error("Export failed")
    downloadBlob(await response.blob(), "fastly-log-analysis-terraform.zip")
  } catch (e) {
    console.error("Failed to export Terraform", e)
  }
}

export interface ModalCloseDeps {
  status: string
  isDone: boolean
  onOpenChange: (open: boolean) => void
  selectedService: ProvisionService | null
  setActiveServiceId: (id: string) => void
  queryClient: Pick<QueryClient, "invalidateQueries">
  setStep: (s: Step) => void
  setMode: (m: WizardMode) => void
  setSearch: (s: string) => void
  setSelectedService: (s: ProvisionService | null) => void
  setIsDeploying: (b: boolean) => void
  reset: () => void
  resetConfig: () => void
  setNgwafWorkspaces: (w: { id: string; name: string }[]) => void
  setNgwafFetching: (b: boolean) => void
  setNgwafFetchError: (s: string) => void
}

export function buildHandleModalClose(deps: ModalCloseDeps) {
  return (isOpen: boolean) => {
    if (deps.status === "streaming") return
    deps.onOpenChange(isOpen)
    if (!isOpen) {
      if (deps.status === "done") {
        if (deps.selectedService?.id) deps.setActiveServiceId(deps.selectedService.id)
        deps.queryClient.invalidateQueries({ queryKey: queryKeys.bootstrap() })
        clearDraft()
        window.location.reload()
      } else {
        setTimeout(() => {
          deps.setStep("mode")
          deps.setMode(null)
          deps.setSearch("")
          deps.setSelectedService(null)
          deps.setIsDeploying(false)
          deps.reset()
          deps.resetConfig()
          deps.setNgwafWorkspaces([])
          deps.setNgwafFetching(false)
          deps.setNgwafFetchError("")
        }, 300)
      }
    }
  }
}

export interface DeployArgs {
  token: string
  selectedService: ProvisionService | null
  config: ProvisionConfig
  setIsDeploying: (b: boolean) => void
  start: (urlPath: string, body?: Record<string, unknown>) => void
}

export function runDeploy({ token, selectedService, config, setIsDeploying, start }: DeployArgs) {
  if (!selectedService) return
  setIsDeploying(true)
  const body: Record<string, unknown> = {
    token,
    service_id: selectedService.id,
    service_name: selectedService.name,
    endpoint_name: config.endpoint_name,
    fos_region: config.fos_region,
    fos_bucket_name: config.fos_bucket_name,
    fos_prefix: config.fos_prefix,
    sample_rate: String(config.sample_rate),
    ipw_sampling: Boolean(config.ipw_sampling),
    edge_only: config.edge_only,
    custom_condition: config.custom_condition,
    log_period: String(effectiveLogPeriod(config.log_period)),
    rum_log_period: String(effectiveLogPeriod(config.rum_log_period || SERVICE_DEFAULTS.rumLogPeriodSeconds)),
    cdn_service_name: config.cdn_service_name,
    cdn_shield: config.cdn_shield,
    enable_cron_sync: config.enable_cron_sync,
    delete_after: config.delete_after,
    snapshot_interval_minutes: Number(config.snapshot_interval_minutes),
    log_retention_days: Number(config.log_retention_days),
    rum_retention_days: Number(config.rum_retention_days),
    log_fields: config.log_fields ? JSON.stringify(config.log_fields) : null,
    cmcd_enabled: config.cmcd_enabled,
    cmcd_mode: config.cmcd_mode,
    cmcd_version: config.cmcd_version,
    logging_enabled: config.logging_enabled,
    rum_enabled: config.rum_enabled,
    rum_custom_condition: config.rum_custom_condition,
    faro_version: config.faro_version || null,
    bucket_generated: true,
    cdn_domain_generated: Boolean(config.cdn_domain_generated),
    terraform_managed: Boolean(config.terraform_managed),
  }
  if (config.cdn_prefix) body.cdn_url = `https://${config.cdn_prefix}.global.ssl.fastly.net`
  if (config.capture === "attached") body.capture = "attached"
  else if (config.terraform_managed || config.capture === "terraform") body.capture = "terraform"
  start("/api/provision/execute", body)
}

export interface ValidateMutationDeps {
  token: string
  setTokenInfo: (info: { id: string; name: string; type: "user" | "automation" }) => void
  setConfig: (updater: (prev: ProvisionConfig) => ProvisionConfig) => void
  setStep: (s: Step) => void
  mode: string | null
}

export const validateMutationFn = (token: string) => async (serviceId: string) =>
  await unwrapClient(client.POST("/api/provision/validate", { body: { token, service_id: serviceId } }))

export function buildValidateOnSuccess(deps: ValidateMutationDeps) {
  return (data: ValidateResponse | undefined) => {
    const tokenInfo = data?.token_info
    if (tokenInfo?.id && tokenInfo.name && tokenInfo.type) {
      deps.setTokenInfo({ id: tokenInfo.id, name: tokenInfo.name, type: tokenInfo.type })
    }
    const defaults = data?.defaults
    if (defaults) {
      deps.setConfig((prev) => {
        const defaultBucket = defaults.fos_bucket_name?.trim().toLowerCase() || ""
        const defaultCdnPrefix = defaults.cdn_prefix?.trim().toLowerCase() || ""
        const nextBucket = defaultBucket || prev.fos_bucket_name || generateOpaqueBucketName()
        const nextCdnPrefix = defaultCdnPrefix || prev.cdn_prefix || generateOpaqueSubdomainPrefix()
        const cdnDomainGenerated = defaultCdnPrefix
          ? true
          : prev.cdn_prefix
            ? Boolean(prev.cdn_domain_generated)
            : true
        return {
          ...prev,
          endpoint_name: defaults.endpoint_name || "Fastly Object Storage Logs",
          fos_region: defaults.fos_region || "us-east-1",
          fos_bucket_name: nextBucket,
          fos_bucket_generated: true,
          fos_prefix: defaults.fos_prefix || "",
          cdn_service_name: defaults.cdn_service_name || `${data.service_name} (CDN)`,
          cdn_prefix: nextCdnPrefix,
          cdn_domain_generated: cdnDomainGenerated,
        }
      })
    }
    deps.setStep("features")
  }
}

export async function runCheckDomain({
  prefix,
  setDomainStatus,
  setDomainMessage,
}: {
  prefix: string
  setDomainStatus: (s: "idle" | "checking" | "available" | "taken" | "error") => void
  setDomainMessage: (m: string) => void
}) {
  if (!prefix || prefix.length < 3) return
  setDomainStatus("checking")
  try {
    const data = await unwrapClient(client.GET("/api/provision/check-domain", { params: { query: { prefix } } }))
    if (data?.available) {
      setDomainStatus("available")
      setDomainMessage("Domain available!")
    } else {
      setDomainStatus("taken")
      setDomainMessage("This domain prefix is already in use.")
    }
  } catch {
    setDomainStatus("error")
  }
}

export const WIZARD_DRAFT_KEY = "provision-wizard-draft-v3"
const SECRET_KEYS = ["cdn_secret"] as const

export function stripSecretsFromConfig(config: ProvisionConfig): PersistedConfig {
  const out: Partial<ProvisionConfig> = { ...config }
  for (const key of SECRET_KEYS) delete out[key]
  return out as PersistedConfig
}

export function mergePersistedConfig(persisted: PersistedConfig): ProvisionConfig {
  return { ...INITIAL_CONFIG, ...persisted, cdn_secret: "" }
}

function safeLocalStorage(): Storage | null {
  try {
    return typeof window === "undefined" ? null : window.localStorage
  } catch {
    return null
  }
}

export function loadDraft(): WizardDraft | null {
  const ls = safeLocalStorage()
  if (!ls) return null
  try {
    const raw = ls.getItem(WIZARD_DRAFT_KEY)
    if (!raw) return null
    const parsed = JSON.parse(raw) as WizardDraft
    if (!parsed || typeof parsed !== "object") return null
    if (parsed.version !== WIZARD_DRAFT_VERSION) {
      try {
        ls.removeItem(WIZARD_DRAFT_KEY)
      } catch {
      }
      return null
    }
    const check = WizardDraftHeaderSchema.safeParse(parsed)
    return !check.success || parsed.step === "mode" ? null : parsed
  } catch {
    return null
  }
}

export function saveDraft(draft: WizardDraft): void {
  const ls = safeLocalStorage()
  if (!ls) return
  try {
    ls.setItem(
      WIZARD_DRAFT_KEY,
      JSON.stringify({
        ...draft,
        config: stripSecretsFromConfig({ ...INITIAL_CONFIG, ...(draft.config as ProvisionConfig) }),
      }),
    )
  } catch {
    /* private-mode browsers throw; intentional no-op */
  }
}

export function clearDraft(): void {
  const ls = safeLocalStorage()
  if (ls) {
    try {
      ls.removeItem(WIZARD_DRAFT_KEY)
    } catch {
    }
  }
}

export function subscribeDraft(cb: (next: WizardDraft | null) => void): () => void {
  if (typeof window === "undefined") return () => undefined
  const handler = (e: StorageEvent) => {
    if (e.key !== WIZARD_DRAFT_KEY) return
    if (e.newValue === null) {
      cb(null)
      return
    }
    try {
      const parsed = JSON.parse(e.newValue) as WizardDraft
      cb(parsed && parsed.version === WIZARD_DRAFT_VERSION ? parsed : null)
    } catch {
      cb(null)
    }
  }
  window.addEventListener("storage", handler)
  return () => window.removeEventListener("storage", handler)
}

export function makeDraftId(): string {
  return typeof crypto !== "undefined" && typeof crypto.randomUUID === "function"
    ? crypto.randomUUID()
    : `draft-${Date.now()}-${Math.random().toString(36).slice(2, 10)}`
}
