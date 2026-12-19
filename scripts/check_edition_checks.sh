#!/usr/bin/env bash
# P2: shrinking ratchet on direct edition checks (isCloudMode / IS_CLOUD_MODE / NEXT_PUBLIC_DEPLOYMENT_MODE)
# outside the transport boundary allowlist:
#   - frontend/lib/api.ts
#   - frontend/lib/cloud-engine/**
#   - frontend/hooks/useBootstrap.ts (bootstrap capability fallback)
#
# Counts every matching line (imports and references) across frontend/{app,components,hooks,lib}/,
# excluding test files (*.test.*, *.spec.*, __tests__/**) and the allowlist above.
#
# Other transport/SSR/defaults files intentionally NOT silently allowlisted (tracked in BASELINE):
#   - frontend/hooks/useAdminStream.ts (SSE vs Cloud catalog poll transport)
#   - frontend/hooks/useEventStream.ts (cloudStreamFetch transport and Cloud seed/cron-runs skip)
#   - frontend/hooks/useAnalystAndServiceHooks.ts (Cloud client cache wipe on logout)
#   - frontend/hooks/useDashboardCardDefinitions.ts (fallback when bootstrap.capabilities.edition is unset)
#   - frontend/lib/serviceDefaults.ts (minLogPeriodSeconds default)
#   - frontend/lib/ssr/upstream.ts (SSR seed guard before client bootstrap)
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR/.."
# shellcheck source=scripts/lib/ratchet_common.sh
source "$SCRIPT_DIR/lib/ratchet_common.sh"

PATTERN='isCloudMode|IS_CLOUD_MODE|NEXT_PUBLIC_DEPLOYMENT_MODE'
TOTAL_CEILING=53
PATHSPECS=(
  'frontend/app/'
  'frontend/components/'
  'frontend/hooks/'
  'frontend/lib/'
  ':(exclude)frontend/**/*.test.*'
  ':(exclude)frontend/**/*.spec.*'
  ':(exclude)frontend/**/__tests__/**'
  ':(exclude)frontend/lib/api.ts'
  ':(exclude)frontend/lib/cloud-engine/**'
  ':(exclude)frontend/hooks/useBootstrap.ts'
)

BASELINE='
frontend/app/control-room/_sections/ControlRoomWidgets.tsx 4
frontend/app/control-room/_sections/useControlRoomStream.ts 11
frontend/app/how-it-works/page.tsx 2
frontend/app/insights/page.tsx 2
frontend/app/network/_sections/TransportSection.tsx 2
frontend/app/security/_sections/SecurityClient.tsx 2
frontend/components/LogSettingsModal/LogSettingsModal.tsx 2
frontend/components/ProvisionWizard/attach.ts 2
frontend/components/ProvisionWizard/steps/StorageSubPanels.tsx 2
frontend/components/ProvisionWizard/useWizardState.ts 4
frontend/components/ProvisionWizard/wizardActions.ts 2
frontend/components/ServerFooter.tsx 1
frontend/components/ServiceTerraformDialog.tsx 2
frontend/hooks/useAdminStream.ts 3
frontend/hooks/useAnalystAndServiceHooks.ts 2
frontend/hooks/useDashboardCardDefinitions.ts 2
frontend/hooks/useEventStream.ts 4
frontend/lib/serviceDefaults.ts 2
frontend/lib/ssr/upstream.ts 2
'

matches=$(git_grep_matches -nE "$PATTERN" -- "${PATHSPECS[@]}") || exit 2
counts=""
total=0
if [ -n "$matches" ]; then
  counts=$(printf '%s\n' "$matches" | cut -d: -f1 | sort | uniq -c) || exit 2
  total=$(printf '%s\n' "$matches" | wc -l | tr -d ' ') || exit 2
fi

check_ratchet_counts \
  "$counts" \
  "$BASELINE" \
  "direct edition-check line(s), baseline allows __ALLOWED__ (P2)." \
  "Use useCapabilities() from @/hooks/useBootstrap instead of isCloudMode/IS_CLOUD_MODE/NEXT_PUBLIC_DEPLOYMENT_MODE outside the transport boundary." \
  "edition checks (non-allowlisted): $total (ceiling: $TOTAL_CEILING)"

if (( total > TOTAL_CEILING )); then
  echo "ERROR: total non-allowlisted edition-check lines ($total) exceed ceiling ($TOTAL_CEILING)." >&2
  exit 1
fi
if (( total < TOTAL_CEILING )); then
  echo "NOTE: count ($total) is below the ceiling ($TOTAL_CEILING) — ratchet TOTAL_CEILING and BASELINE down in this PR." >&2
fi
echo "OK: non-allowlisted edition checks are within the ratchet baseline."
