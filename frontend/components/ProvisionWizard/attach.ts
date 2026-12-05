import { client, unwrapClient } from '@/lib/api'
import { isCloudMode } from '@/lib/cloud-engine/mode'
import type { components } from '@/types/api.generated'
import type { LogFieldsConfig, ProvisionConfig, ValidateResponse } from './types'
import {
  GENERATED_DEFAULT_OFF_FIELD_IDS,
  GENERATED_LOGGABLE_GROUP_IDS,
  GENERATED_SCORING_ATTACH_FIELDS,
  type GeneratedScoringAttachField,
} from '@/lib/generated/catalogMeta.generated'

// Cloud's attach mode logs a service whose capture VCL another install
// manages; Cloud then owns only its marker, this endpoint and its condition.
export const ATTACH_ENDPOINT_NAME = "FLP Cloud Logs"

const ATTACHABLE_ERRORS = new Set(["service_managed_by_other_install", "managed_resources_not_owned"])

export type AttachOffer =
  | { serviceId: string; available: true; missingFields: string[]; data: ValidateResponse }
  | { serviceId: string; available: false; reason: string }

const ALL_LOG_FIELD_GROUPS = GENERATED_LOGGABLE_GROUP_IDS

export type ScoringAttachCustomField = Omit<GeneratedScoringAttachField, never> & {
  enabled: boolean
}

export const SCORING_ATTACH_CUSTOM_FIELDS: readonly GeneratedScoringAttachField[] = GENERATED_SCORING_ATTACH_FIELDS

function mergeScoringAttachFields(
  existing: LogFieldsConfig["custom_fields"] | undefined,
  missingFields: readonly string[],
): NonNullable<LogFieldsConfig["custom_fields"]> {
  const existingList = Array.isArray(existing) ? existing : []
  const scoringByName = new Map(
    SCORING_ATTACH_CUSTOM_FIELDS.map((field) => [
      field.name,
      { ...field, enabled: !missingFields.includes(field.name) },
    ]),
  )
  const seen = new Set<string>()
  const merged = existingList.map((cf) => {
    const name = typeof (cf as { name?: unknown })?.name === "string" ? String((cf as { name: string }).name) : ""
    if (name && scoringByName.has(name)) {
      seen.add(name)
      return { ...cf, ...scoringByName.get(name)! }
    }
    return cf
  })
  for (const [name, field] of scoringByName) {
    if (!seen.has(name)) merged.push(field)
  }
  return merged as NonNullable<LogFieldsConfig["custom_fields"]>
}

/** Asks Cloud whether a service another install manages can be attached to. */
export async function resolveAttachOffer(
  error: unknown,
  token: string,
  serviceId: string,
  logFields: LogFieldsConfig,
): Promise<AttachOffer | null> {
  if (!isCloudMode() || !(error instanceof Error) || !ATTACHABLE_ERRORS.has(error.message)) return null
  const body = {
    token,
    service_id: serviceId,
    capture: "attached",
    ...((logFields.groups?.length ?? 0) > 0 ? { log_fields: logFields } : {}),
  } as components["schemas"]["ProvisionValidateRequest"]
  try {
    let data = await unwrapClient(client.POST("/api/provision/validate", { body }))
    let capture = (data as { capture?: { missing_fields?: unknown; scoring_present?: unknown } } | undefined)?.capture
    let missingFields = Array.isArray(capture?.missing_fields) ? capture.missing_fields.map(String) : []
    const existingNames = new Set(
      (logFields.custom_fields ?? []).map((cf) => String((cf as { name?: unknown })?.name ?? "")),
    )
    if (capture?.scoring_present === true && SCORING_ATTACH_CUSTOM_FIELDS.some((f) => !existingNames.has(f.name))) {
      const candidateFields: LogFieldsConfig = {
        ...logFields,
        groups: (logFields.groups?.length ?? 0) > 0 ? logFields.groups : [...ALL_LOG_FIELD_GROUPS],
        custom_fields: mergeScoringAttachFields(logFields.custom_fields, []),
      }
      data = await unwrapClient(
        client.POST("/api/provision/validate", {
          body: { token, service_id: serviceId, capture: "attached", log_fields: candidateFields } as components["schemas"]["ProvisionValidateRequest"],
        }),
      )
      capture = (data as { capture?: { missing_fields?: unknown; scoring_present?: unknown } } | undefined)?.capture
      missingFields = Array.isArray(capture?.missing_fields) ? capture.missing_fields.map(String) : []
    }
    return { serviceId, available: true, missingFields, data: data as ValidateResponse }
  } catch (attachError) {
    return { serviceId, available: false, reason: attachError instanceof Error ? attachError.message : String(attachError) }
  }
}

export function applyAttach(prev: ProvisionConfig, offer?: AttachOffer): ProvisionConfig {
  const base: ProvisionConfig = {
    ...prev,
    capture: "attached",
    endpoint_name: ATTACH_ENDPOINT_NAME,
    logging_enabled: true,
  }
  if (!offer?.available) return base
  const capture = (offer.data as {
    capture?: { rum_present?: unknown; cmcd_present?: unknown; scoring_present?: unknown }
  } | undefined)?.capture
  const missingSet = new Set(offer.missingFields)
  const fieldOverrides: Record<string, boolean> = Object.fromEntries(offer.missingFields.map((id) => [id, false]))
  for (const id of GENERATED_DEFAULT_OFF_FIELD_IDS) {
    if (!missingSet.has(id)) {
      fieldOverrides[id] = true
    }
  }
  const customFields = capture?.scoring_present === true
    ? mergeScoringAttachFields(prev.log_fields.custom_fields, offer.missingFields)
    : (prev.log_fields.custom_fields ?? [])
  return {
    ...base,
    rum_enabled: capture?.rum_present === true,
    cmcd_enabled: capture?.cmcd_present === true,
    log_fields: {
      ...prev.log_fields,
      groups: [...ALL_LOG_FIELD_GROUPS],
      custom_fields: customFields,
      field_overrides: fieldOverrides,
    },
  }
}

export function clearAttach(prev: ProvisionConfig): ProvisionConfig {
  if (prev.capture !== "attached") return prev
  return {
    ...prev,
    capture: "managed",
    endpoint_name: prev.endpoint_name === ATTACH_ENDPOINT_NAME ? "" : prev.endpoint_name,
  }
}

export function attachUnavailableMessage(reason: string): string {
  return reason === "capture_vcl_missing"
    ? "Another install manages this service, but its capture VCL snippets are missing, so Cloud cannot attach to it."
    : `Another install manages this service and Cloud cannot attach to it (${reason}).`
}
