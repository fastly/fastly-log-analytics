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
#   - frontend/app/origin/_sections/OriginClient.tsx (deferred transport follow-up)
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR/.."
# shellcheck source=scripts/lib/ratchet_common.sh
source "$SCRIPT_DIR/lib/ratchet_common.sh"

PATTERN='isCloudMode|IS_CLOUD_MODE|NEXT_PUBLIC_DEPLOYMENT_MODE'
TOTAL_CEILING=169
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
frontend/app/admin/_sections/AdminGlobalSettings.tsx 4
frontend/app/admin/_sections/AdminOverviewCards.tsx 3
frontend/app/admin/_sections/AdminServicesTable.tsx 2
frontend/app/admin/clickhouse/_sections/ClickHouseAdminClient.tsx 2
frontend/app/admin/queue/_sections/AdminQueueClient.tsx 2
frontend/app/admin/share/CreateInviteDialog.tsx 4
frontend/app/admin/share/InvitationsPanel.tsx 2
frontend/app/admin/share/page.tsx 2
frontend/app/admin/usage-log/_sections/LogAccountingPanel.tsx 3
frontend/app/assets-shield/_sections/AssetsClient.tsx 2
frontend/app/cache/CacheClient.tsx 7
frontend/app/control-room/_sections/BotSourcesAndJobsPanels.tsx 2
frontend/app/control-room/_sections/ControlRoomOverviewTab.tsx 9
frontend/app/control-room/_sections/ControlRoomWidgets.tsx 4
frontend/app/control-room/_sections/QuarantineSection.tsx 4
frontend/app/control-room/_sections/useControlRoomStream.ts 11
frontend/app/dashboard/_sections/DashboardCore.tsx 2
frontend/app/fastly-value/_sections/FastlyValueClient.tsx 3
frontend/app/how-it-works/page.tsx 2
frontend/app/insights/page.tsx 2
frontend/app/logs/_sections/LogsClient.tsx 2
frontend/app/logs/_sections/LogsCronConsole.tsx 2
frontend/app/logs/_sections/LogsCronTab.tsx 2
frontend/app/logs/_sections/LogsFileBrowser.tsx 4
frontend/app/network/_sections/NetworkClient.tsx 2
frontend/app/network/_sections/TransportSection.tsx 2
frontend/app/origin/_sections/OriginClient.tsx 2
frontend/app/performance/_sections/PerformanceClient.tsx 2
frontend/app/query/_sections/QueryToolbarAndResults.tsx 2
frontend/app/rum/_sections/RumClient.tsx 2
frontend/app/rum/_sections/RumStatusSection.tsx 2
frontend/app/security/_sections/BotsSection.tsx 2
frontend/app/security/_sections/SecurityClient.tsx 2
frontend/app/share-login/page.tsx 14
frontend/app/usage/_sections/UsageClient.tsx 2
frontend/app/usage/_sections/UsageStatCards.tsx 3
frontend/components/AppLayout.tsx 2
frontend/components/CommandPalette.tsx 2
frontend/components/CronSettingsModal/CronSettingsSections.tsx 2
frontend/components/LogSettingsModal/LogSettingsModal.tsx 2
frontend/components/ProvisionWizard/attach.ts 2
frontend/components/ProvisionWizard/steps/CredentialsStep.tsx 3
frontend/components/ProvisionWizard/steps/ReviewStep.tsx 2
frontend/components/ProvisionWizard/steps/StorageStep.tsx 2
frontend/components/ProvisionWizard/steps/StorageSubPanels.tsx 3
frontend/components/ProvisionWizard/useWizardState.ts 4
frontend/components/ProvisionWizard/wizardActions.ts 2
frontend/components/ServerFooter.tsx 1
frontend/components/ServiceTerraformDialog.tsx 2
frontend/components/SyncStatusBadge/SyncStatusBadge.tsx 2
frontend/components/SystemHealthCard.tsx 2
frontend/components/TeardownDialog.tsx 2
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
