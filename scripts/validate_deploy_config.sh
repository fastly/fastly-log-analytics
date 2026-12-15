#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo_root"

export POSTGRES_PASSWORD="${POSTGRES_PASSWORD:-deploy-validation-placeholder}"
export CLICKHOUSE_PASSWORD="${CLICKHOUSE_PASSWORD:-deploy-validation-placeholder}"
export HIGH_SCALE_CURSOR_SECRET="${HIGH_SCALE_CURSOR_SECRET:-deploy-validation-cursor-secret}"
export ADMIN_GATEWAY_SECRET="${ADMIN_GATEWAY_SECRET:-deploy-validation-sentinel-credential}"
export ADMIN_GATEWAY_REQUIRED="${ADMIN_GATEWAY_REQUIRED:-1}"
export LOCAL_HOSTS="${LOCAL_HOSTS:-admin.example.test}"
export ADMIN_GATEWAY_HOST="${ADMIN_GATEWAY_HOST:-admin.example.test}"
export ADMIN_GATEWAY_CERT_DIR="${ADMIN_GATEWAY_CERT_DIR:-/deploy-validation/admin-certs}"
export LOCAL_PUBLIC_HOST="${LOCAL_PUBLIC_HOST:-analyst.example.test}"
export LOCAL_PUBLIC_CERT_DIR="${LOCAL_PUBLIC_CERT_DIR:-/deploy-validation/public-certs}"

validate_compose() {
  local files=("$@")
  local args=()
  local label

  printf -v label '%s + ' "${files[@]}"
  label="${label% + }"
  printf 'Validating Compose: %s\n' "$label"
  for file in "${files[@]}"; do
    args+=(-f "$file")
  done
  docker compose "${args[@]}" config -q
}

validate_compose docker-compose.yml
validate_compose docker-compose.yml docker-compose.prod.yml
validate_compose docker-compose.multipod.yml
validate_compose docker-compose.multipod.yml docker-compose.observability.yml
validate_compose docker-compose.yml docker-compose.admin-mtls.yml
validate_compose docker-compose.yml docker-compose.admin-mtls.yml docker-compose.public-https.yml
validate_compose \
  docker-compose.yml \
  docker-compose.prod.yml \
  docker-compose.admin-mtls.yml \
  docker-compose.admin-mtls.prod.yml

if command -v helm >/dev/null 2>&1; then
  main_chart=deploy/chart/fastly-log-analytics
  main_values=(
    --set secrets.metadataDsn=postgresql://fla:pw@postgres:5432/fla
    --set secrets.cursorSecret=ci-cursor-secret
  )
  printf 'Validating Helm chart: %s\n' "$main_chart"
  helm lint "$main_chart" "${main_values[@]}"
  helm template ci-validate "$main_chart" "${main_values[@]}" >/dev/null
  helm template ci-validate "$main_chart" \
    --set global.privateObservability.enabled=true \
    "${main_values[@]}" >/dev/null

  clickhouse_chart=deploy/chart/clickhouse
  clickhouse_values=(--set auth.password=deploy-validation-placeholder)
  printf 'Validating Helm chart: %s\n' "$clickhouse_chart"
  helm lint "$clickhouse_chart" "${clickhouse_values[@]}"
  helm template ci-validate "$clickhouse_chart" "${clickhouse_values[@]}" >/dev/null

  gateway_chart=deploy/chart/admin-gateway
  gateway_values=(
    --set host=admin.example.test
    --set image=registry.example.test/fastly-log-analytics/admin-gateway:ci
    --set existingSecret=deploy-validation-gateway
    --set frontendUpstream=frontend:3000
    --set backendUpstream=backend:8000
  )
  printf 'Validating Helm chart: %s\n' "$gateway_chart"
  helm lint "$gateway_chart" "${gateway_values[@]}"
  helm template ci-validate "$gateway_chart" "${gateway_values[@]}" >/dev/null
else
  if [[ "${REQUIRE_HELM:-0}" == "1" ]]; then
    echo "helm is required for deploy validation" >&2
    exit 1
  fi
  echo "helm not installed; skipping chart lint/template"
fi

echo "Deploy configuration validation passed."
