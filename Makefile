.PHONY: help test test-ci test-db fast-ci release-confidence-tests release-confidence-offline lint lint-frontend format typecheck typecheck-expanded ci install install-hooks dev clean gen-types gen-cloud-types openapi-types verify-deps secret-scan security-scan-bandit deps-check knip osv outdated perf perf-ci security-regression verify ratchet scorer-package scorer-test scorer-audit compute-test compute-lint compute-audit cloud-sync-catalog cloud-sync-check generated-check cloud-test cloud-lint cloud-audit cloud-soak cloud-build cloud-deploy admin-reset trim-target test-frontend-ci openapi-drift e2e e2e-all deploy-validate stray-file-gate stack-restart stack-up stack-down stack-ps stack-logs stack-health otel-guard urllib-guard dateparse-guard retry-guard coalesce-guard edition-checks-guard

# Prevent a VIRTUAL_ENV from another project leaking into uv commands
unexport VIRTUAL_ENV

help:
	@echo "Targets: make test, make fast-ci, make release-confidence-offline, make ci, make cloud-test, make admin-reset [NAME=fla] [VERBOSE=1]"


install:
	uv sync
	cd frontend && npm ci

install-hooks:
	uv run pre-commit install

# Backend + frontend with hot reload. Thin alias for the documented
# `./run.sh --dev` entry point so `make dev` (README Development section)
# works alongside the other make targets.
dev:
	./run.sh --dev


# Build the matrix-less local scorer Wasm package (compute/scorer/pkg/session-scorer.tar.gz,
# gitignored; Docker images build their own). The matrix is served from the
# scoring_matrix KV Store at runtime. --auto-yes auto-approves the fastly.toml
# post_build (wasm-opt) prompt so non-interactive builds do not abort.
scorer-package:
	cd compute/scorer && PATH="$$HOME/.cargo/bin:$$PATH" fastly compute build --auto-yes
	@echo "Built compute/scorer/pkg/session-scorer.tar.gz (gitignored; Docker images build their own)."

# Run the Rust scorer's native unit tests (normalize/cookie/matrix
# cross-language parity, session-expiry boundaries, wire-format round-trips).
scorer-test:
	@if command -v cargo > /dev/null || [ -x "$$HOME/.cargo/bin/cargo" ]; then \
		PATH="$$HOME/.cargo/bin:$$PATH" cargo test --manifest-path compute/Cargo.toml -p session-scorer --locked; \
	else \
		echo "⚠️  Skipping scorer-test: cargo not on PATH."; \
		echo "    Install: https://rustup.rs   (rust-toolchain.toml pins the version)"; \
	fi

compute-test:
	@if command -v cargo-nextest > /dev/null || [ -x "$$HOME/.cargo/bin/cargo-nextest" ]; then \
		cd compute && PATH="$$HOME/.cargo/bin:$$PATH" cargo nextest run --workspace --locked --all-targets --no-fail-fast; \
	else \
		cd compute && PATH="$$HOME/.cargo/bin:$$PATH" cargo test --workspace --locked --all-targets; \
	fi

# rustup resolves rust-toolchain.toml from cwd, not --manifest-path. Run
# inside compute so local and CI checks both use the pinned workspace toolchain.
compute-lint:
	cd compute && PATH="$$HOME/.cargo/bin:$$PATH" cargo fmt --all -- --check
	cd compute && PATH="$$HOME/.cargo/bin:$$PATH" cargo clippy --workspace --locked --all-targets --all-features -- -D warnings

.PHONY: compute-wasm-check cloud-infra-test cloud-browser-test cloud-e2e cloud-ci test-e2e-security

compute-wasm-check:
	cd compute && PATH="$$HOME/.cargo/bin:$$PATH" cargo check -p fastly-log-analytics-cloud --locked --target wasm32-wasip1 --bin fastly-log-analytics-cloud
	cd compute && PATH="$$HOME/.cargo/bin:$$PATH" cargo clippy -p fastly-log-analytics-cloud --locked --target wasm32-wasip1 --bin fastly-log-analytics-cloud -- -D warnings

cloud-infra-test:
	PYTHONPATH=. uv run pytest -p tests.skip_gate compute/cloud/infra compute/cloud/tools -o addopts="-q -rs --strict-markers"
	uv run python scripts/check_secret_values.py
	uv run python scripts/check_cloud_infra_imports.py
	uv run mypy --check-untyped-defs --explicit-package-bases --follow-imports=silent scripts/ compute/cloud/infra/ compute/cloud/tools/

cloud-browser-test:
	cd frontend && STATIC_EXPORT=1 NEXT_PUBLIC_DEPLOYMENT_MODE=cloud npx vitest run lib/cloud-engine/

cloud-e2e:
	cd frontend && node e2e/cloud/native-servers.mjs --build-only
	cd frontend && NODE_OPTIONS="--max-http-header-size=65536" FLA_SKIP_NEXT_BUILD=1 FLA_E2E_NATIVE=1 PROJECTS=chromium PLAYWRIGHT_WORKERS=1 npx playwright test --project=chromium --output=test-results/cloud

test-e2e-security:
	FLA_FAIL_ON_SKIP=1 uv run pytest -n 0 --timeout=300 tests/e2e_security

# Mirrors the Cloud Compute & Browser Engine job, including dedicated native
# browser acceptance. Excluding Cloud specs from Standard must not drop coverage.
cloud-ci: test-e2e-security
	$(MAKE) generated-check
	$(MAKE) compute-lint
	$(MAKE) compute-test
	$(MAKE) compute-wasm-check
	FALCO_REQUIRED=1 FLA_FAIL_ON_SKIP=1 $(MAKE) vcl-test
	RUN_DISPOSABLE_JOURNEY=1 FLA_REQUIRE_GATES=RUN_DISPOSABLE_JOURNEY FLA_FAIL_ON_SKIP=1 uv run pytest -n 0 --timeout=300 "tests/high_scale/test_disposable_journey.py::test_disposable_real_store_journey[cloud]"
	FLA_FAIL_ON_SKIP=1 $(MAKE) cloud-infra-test
	$(MAKE) cloud-browser-test
	$(MAKE) cloud-build
	$(MAKE) cloud-e2e

compute-audit:
	@if command -v cargo-audit > /dev/null || [ -x "$$HOME/.cargo/bin/cargo-audit" ]; then \
		cd compute && PATH="$$HOME/.cargo/bin:$$PATH" cargo audit --file Cargo.lock; \
	else \
		echo "⚠️  Skipping compute-audit: cargo-audit not on PATH (cargo install cargo-audit --locked)."; \
	fi

NAME ?= fla
VERBOSE ?= 0
TARGET_MAX_GB ?= 20
AR_wasm32_wasip1 ?= $(shell PATH="$$HOME/.cargo/bin:$$PATH" rustc +1.96.0 --print sysroot 2>/dev/null)/lib/rustlib/$(shell PATH="$$HOME/.cargo/bin:$$PATH" rustc +1.96.0 -vV 2>/dev/null | sed -n 's/^host: //p')/bin/llvm-ar
export AR_wasm32_wasip1
# zstd-sys builds freestanding for wasm32-wasip1 against its own wasm-shim headers.
# Ubuntu clang otherwise searches the host glibc /usr/include for wasm targets and
# fails; Apple clang has no such path, so this is a no-op on macOS.
CFLAGS_wasm32_wasip1 ?= -nostdlibinc
export CFLAGS_wasm32_wasip1

cloud-sync-catalog:
	PYTHONPATH=. uv run python compute/cloud/tools/generator_fixtures.py --write
	uv run python scripts/generate_catalog_artifacts.py

cloud-sync-check:
	git diff --exit-code compute/cloud/src/logging/catalog.json compute/cloud/src/logging/cmcd.json compute/cloud/vcl/capture/templates.json compute/cloud/tests/generator_fixtures.json frontend/lib/generated/catalogMeta.generated.ts frontend/lib/generated/capabilities.generated.ts frontend/lib/generated/rumSchema.generated.ts compute/cloud/src/capabilities_generated.rs frontend/lib/generated/routes.generated.ts frontend/static-export-policy.json compute/cloud/src/routes_generated.rs

generated-check:
	$(MAKE) openapi-drift
	$(MAKE) cloud-sync-check

cloud-test:
	$(MAKE) -C compute/cloud test

cloud-lint:
	$(MAKE) -C compute/cloud lint

cloud-audit: compute-audit
	uv run python scripts/check_secret_values.py

cloud-soak:
	$(MAKE) -C compute/cloud soak

cloud-build:
	$(MAKE) -C compute/cloud build

cloud-deploy:
	$(MAKE) -C compute/cloud deploy

admin-reset:
	@$(MAKE) --no-print-directory -C compute/cloud admin-reset NAME="$(NAME)" VERBOSE="$(VERBOSE)"

trim-target:
	$(MAKE) -C compute/cloud trim-target TARGET_MAX_GB="$(TARGET_MAX_GB)"


test:
	uv run pytest

test-v:
	uv run pytest -v

test-reconciler:
	uv run pytest tests/provision/declarative/ -v --cov=backend/provision/declarative --cov-fail-under=95

lint:
	uv run ruff check .

lint-fix:
	uv run ruff check --fix .

format:
	uv run ruff format .

format-check:
	uv run ruff format --check .

typecheck:
	uv run mypy backend/

# Advisory transitive ratchet: cloud-infra-test blocks on scripts/, compute/cloud/infra/,
# and compute/cloud/tools/ with --follow-imports=silent; without that flag, transitive
# backend/ and tests/ imports still carry a pre-existing baseline.
typecheck-expanded:
	uv run mypy --check-untyped-defs --explicit-package-bases scripts/ compute/cloud/infra/ compute/cloud/tools/

# Enforce no cross-router imports + core ↛ routers. Same gate CI
# runs in .github/workflows/ci.yml. Pre-existing edges are baselined
# in pyproject.toml [tool.importlinter]; new ones fail.
import-contracts:
	uv run lint-imports


gen-types:
	cd frontend && npm run gen:types

gen-cloud-types:
	uv run python scripts/generate_bot_source_catalog.py
	cd frontend && npm run gen:cloud-types

openapi-types: gen-types

test-frontend:
	cd frontend && npm test

typecheck-frontend: gen-types
	cd frontend && npx tsc --noEmit

# Frontend ESLint count-ceiling gate. ESLint is otherwise gated nowhere
# (CI runs the Python import-linter; `make lint` is ruff), so `as any` and
# rules-of-hooks violations had been accumulating unchecked. The gate fails
# if the error count rises above the committed ceiling; ratchet it DOWN as
# violations are removed. See scripts/check_eslint_count.sh.
lint-frontend:
	bash scripts/check_eslint_count.sh


outdated:
	@echo "Checking for outdated Python packages..."
	@uv pip list --outdated || true
	@echo "\nChecking for outdated Node packages..."
	@cd frontend && npm outdated || true

osv:
	uv run python scripts/check_osv.py

# Secret scanner — gitleaks, configured via .gitleaks.toml at repo root.
# Scans git history by default (no `--no-git`), so any committed credential
# trips the gate even if later removed. Use `gitleaks detect --no-git`
# locally to also scan the working tree (catches secrets in untracked /
# unstaged files before you accidentally `git add` them).
#
# Suppression mechanisms in increasing scope:
#   - inline `#gitleaks:allow` on the offending line
#   - .gitleaksignore — fingerprint list for one-off historical findings
#   - .gitleaks.toml [allowlist] paths — for whole files / directories
#
# Skips cleanly with a loud warning if the binary isn't on PATH. Production
# CI installs it via curl in .github/workflows/ci.yml (same pattern as falco).
secret-scan:
	uv run python scripts/check_secret_values.py
	@if command -v gitleaks > /dev/null; then \
		gitleaks detect --no-banner --redact --config .gitleaks.toml --exit-code 1; \
	else \
		echo "⚠️  Skipping secret-scan: gitleaks not on PATH."; \
		echo "    Install: brew install gitleaks   (or see https://github.com/gitleaks/gitleaks#installing)"; \
		echo "    Pre-commit + CI install it automatically — local dev is recommended."; \
	fi

# Bandit pattern-based Python security scan. Gated at HIGH severity
# only — the MEDIUM tier is dominated by B608 (string-built SQL) false
# positives the codebase defends against via backend/core/sql_validator.py
# + escape_sql_literal, which bandit can't see. HIGH catches the real
# issues (weak-hash misuse, eval/exec, shell=True). Run ad-hoc with
# ``uv run bandit -r backend/ -ll`` to also see the noisy mediums.
security-scan-bandit:
	uv run bandit -r backend/ -lll --quiet

# Deptry dep-hygiene scan: catches direct imports of transitive deps
# (DEP003), unused declared deps (DEP002), missing declared deps
# (DEP001). Per-rule ignores live in pyproject.toml [tool.deptry] for
# the runtime-only and extras-served cases that can't be detected
# statically. A NEW transitive import or NEW unused dep fails this.
deps-check:
	uv run deptry backend/ scripts/ compute/cloud/infra/ compute/cloud/tools/

# Knip frontend dead-code scan: dead exports + unused deps. Config in
# frontend/knip.config.ts. Advisory target — useful after a refactor
# to surface ``export``s no one consumes any more. NOT wired into
# ``make ci`` because the baseline still has ~27 intentional cases
# (public API types in types/api.ts, internal helpers that should
# drop their ``export`` keyword) that need per-export curation.
knip:
	# ``--no-exit-code`` keeps the target advisory — the report prints
	# but the build doesn't fail. Tightening to gating requires
	# per-export curation of the ~27 baseline cases (public API types
	# in types/api.ts, internal helpers that should drop their
	# ``export`` keyword).
	cd frontend && npx knip --no-progress --no-exit-code

# Verify package.json + package-lock.json resolve cleanly under `npm ci`.
# Local `make ci` previously used the already-installed node_modules and
# silently tolerated peer-dep conflicts that would break GitHub Actions
# (which runs `npm ci` from scratch). Use --dry-run so this stays fast.
verify-deps:
	@cd frontend && npm ci --dry-run --silent && echo "frontend deps resolve cleanly"

vcl-test:
	@if command -v falco > /dev/null; then \
		uv run pytest tests/core/test_vcl_semantics.py && \
		falco lint -I compute/cloud/vcl/front -I compute/cloud/vcl/front/tests compute/cloud/vcl/front/tests/main.vcl && \
		falco test -I compute/cloud/vcl/front -I compute/cloud/vcl/front/tests compute/cloud/vcl/front/tests/main.vcl; \
	elif [ "$$FALCO_REQUIRED" = "1" ]; then \
		echo "falco is required (FALCO_REQUIRED=1) but not in PATH" >&2; exit 1; \
	else \
		echo "Skipping VCL tests: falco linter not found in PATH"; \
	fi


# Backend tests AS CI RUNS THEM: pytest-xdist + the coverage floor + the env
# flags that make falco/terraform-dependent tests HARD-FAIL instead of skip
# (ci.yml "Tests (pytest with coverage)"). MUST use `-n auto` (NOT `-n 4`) to
# match ci.yml's worker count: parallelism-dependent races (e.g. a per-test
# connection close colliding with a live worker thread → segfault) only surface
# at CI's worker density. A lower `-n` here was why `make ci` went green while
# the ci.yml pull_request run segfaulted (2026-06-23).
#
# `nice -n 15` keeps all `-n auto` workers (so race density is unchanged) but
# runs them at low scheduling priority — on a many-core dev Mac `-n auto` pins
# every core and the machine goes unresponsive; niced workers yield to your
# editor/browser so the UI stays smooth, and still get full CPU when you're
# idle. Local ergonomics only: ci.yml runs the `uv run pytest` lines directly
# (it does NOT call this target), and on a dedicated runner nice is a no-op, so
# CI behaviour and worker-density parity are untouched.
#
# Two coverage runs, separate from the serial offline security suite.
# The `terraform_cli`-marked tests shell out to the real
# `terraform` binary (init + test/validate). They're isolated subprocess work
# that gains NOTHING from xdist, and under the niced `-n auto` pool one such
# test's xdist worker HARD-CRASHED ("worker 'gwN' crashed", no traceback) —
# the niced parent's low priority is inherited by the terraform subprocess,
# starving it inside the already-saturated pool. So:
#   Run 1 — the fast suite, parallel + niced, with `-m "not terraform_cli"`.
#           Writes fresh coverage (NO --cov-append), no --cov-fail-under yet
#           (premature gate), report suppressed (--cov-report=).
#   Run 2 — the heavyweight terraform tests, SERIAL (`-n 0`) and un-niced
#           (normal priority so the subprocess isn't starved), APPENDING
#           coverage (--cov-append) so the single 85% gate evaluates the
#           COMBINED data. This run owns the final --cov-report=term +
#           --cov-fail-under=85.
#
# Run 1 also turns on the real-database suites exactly as ci.yml does (tests/gates.py), so it
# needs Docker and the test Postgres (`make test-db` starts the same throwaway container CI
# uses); pytest stops at once if either is unreachable, a required gate that is off fails
# rather than skips, and so does any skip tests.gates.ALLOWED_SKIPS does not list (FLA_FAIL_ON_SKIP).
test-db:
	docker start fla-test-postgres 2>/dev/null || docker run -d --name fla-test-postgres \
		-e POSTGRES_USER=fla -e POSTGRES_PASSWORD=fla_test_password -e POSTGRES_DB=fla_test \
		-p 5432:5432 postgres:16-alpine

CI_GATE_ENV := RUN_RUM_CLICKHOUSE_INTEGRATION=1 RUN_HS_READERS_CLICKHOUSE_INTEGRATION=1 \
	RUN_HS_CONSOLE_ACCESS_INTEGRATION=1 RUN_DISPOSABLE_POSTGRES_INTEGRATION=1 \
	HIGH_SCALE_POSTGRES_TEST_DSN=$${METADATA_DSN:-postgresql://fla:fla_test_password@localhost:5432/fla_test} \
	FLA_REQUIRE_GATES=RUN_RUM_CLICKHOUSE_INTEGRATION,RUN_HS_READERS_CLICKHOUSE_INTEGRATION,RUN_HS_CONSOLE_ACCESS_INTEGRATION,RUN_DISPOSABLE_POSTGRES_INTEGRATION,HIGH_SCALE_POSTGRES_TEST_DSN \
	FLA_FAIL_ON_SKIP=1 ADMIN_MTLS_TEST_REQUIRED=1
test-ci: test-e2e-security
	FALCO_REQUIRED=1 $(CI_GATE_ENV) nice -n 15 uv run pytest -n auto -m "not terraform_cli and not flaky_quarantine" --ignore=tests/e2e_security --cov=backend --cov-report=
	FALCO_REQUIRED=1 TERRAFORM_VALIDATE=1 FLA_FAIL_ON_SKIP=1 uv run pytest -n 0 -m terraform_cli --cov=backend --cov-append --cov-report=term --cov-fail-under=85

# Frontend tests AS CI RUNS THEM: vitest with all four coverage floors.
# Bare `npm test` applies none of these.
test-frontend-ci:
	cd frontend && npx vitest run --coverage --coverage.thresholds.lines=66 --coverage.thresholds.statements=65 --coverage.thresholds.functions=54 --coverage.thresholds.branches=52

# RustSec advisory scan (ci.yml scorer "Audit dependencies"). cargo test
# does NOT check advisories. Skips with a warning if cargo-audit is absent.
scorer-audit: compute-audit

# OpenAPI type-drift guard (ci.yml frontend "Detect drift in generated
# OpenAPI types"). Regenerates then fails if the tracked output changed.
openapi-drift: gen-types gen-cloud-types
	@PYTHONPATH=. uv run python compute/cloud/tools/generator_fixtures.py --check
	@uv run python scripts/generate_bot_source_catalog.py --check
	@uv run python scripts/generate_catalog_artifacts.py --check
	@uv run python scripts/generate_route_catalog.py --check
	@cd frontend && git diff --exit-code types/api.generated.ts openapi.json lib/cloud-engine/cloud-openapi.json lib/cloud-engine/cloud-api.generated.ts ../catalog_data/bot_sources_generated.py \
		|| { echo "OpenAPI types out of sync — run 'make gen-types' and commit." >&2; exit 1; }

# Perf gate AS CI RUNS IT: emit latest.json from synthetic load, then compare
# to baseline.json (ci.yml "Emit perf samples" + "Perf gate").
perf-ci:
	uv run python scripts/emit_perf_latest.py && bash scripts/perf_gate.sh

# Fast local loop (~1-2m): contract drift, typechecks, linter, focused vitest, and focused unit tests
fast-ci:
	$(MAKE) generated-check
	@$(MAKE) -j4 typecheck-frontend lint-frontend lint format-check typecheck stray-file-gate
	cd frontend && npx vitest run hooks/ lib/ stores/ __tests__/contract/
	uv run pytest tests/contract tests/security tests/models tests/architecture tests/utils
	$(MAKE) release-confidence-tests

# Deterministic cross-stack release assertions omitted by the directory-scoped
# fast suites above. Cloud browser-side assertions remain in `hooks/ lib/`.
release-confidence-tests:
	uv run pytest \
		tests/high_scale/test_ingest_controller.py::test_canonical_fixture_ingest_and_query_parity \
		tests/high_scale/test_canonical_parity.py::test_canonical_fixture_six_paginated_objects_interrupted_publication_parity \
		tests/high_scale/test_perf_recovery_gates.py::test_pr_deterministic_query_work_and_backlog_chunk_bounds \
		tests/remote_access/test_middleware.py::test_admin_attachment_analyst_scope_and_revocation_lifecycle \
		tests/routers/test_services_router.py::test_custom_field_lifecycle_validates_changes_rejects_unsupported_values_and_removes
	cd frontend && STATIC_EXPORT=1 NEXT_PUBLIC_DEPLOYMENT_MODE=cloud npx vitest run lib/cloud-engine/dashboard/bounded-scan.test.ts
	cd compute && PATH="$$HOME/.cargo/bin:$$PATH" cargo test --locked -p fastly-log-analytics-cloud --test ingest canonical_fixture_has_cross_stack_ingest_parity
	cd compute && PATH="$$HOME/.cargo/bin:$$PATH" cargo test --locked -p fastly-log-analytics-cloud --test ingest canonical_fixture_six_paginated_objects_interrupted_publication_parity
	cd compute && PATH="$$HOME/.cargo/bin:$$PATH" cargo test --locked -p fastly-log-analytics-cloud --test ingest storage_tree_replays_the_same_cursor_after_a_failed_list
	cd compute && PATH="$$HOME/.cargo/bin:$$PATH" cargo test --locked -p fastly-log-analytics-cloud --test route_auth analyst_attachment_is_read_only_and_revocation_invalidates_the_session
	cd compute && PATH="$$HOME/.cargo/bin:$$PATH" cargo test --locked -p fastly-log-analytics-cloud --test service_jobs custom_field_lifecycle_rejects_bad_types_and_allows_change_and_removal_before_commit

# Offline release soak: no deploy, browser, or generated live traffic. The
# ignored simulation asserts sustained-ingest backlog, scan lag, and latency.
release-confidence-offline:
	$(MAKE) cloud-soak

# Playwright E2E — runs fast Chromium smoke suite by default (2 workers, retries: 0).
# Avoids re-installing node_modules / browsers unless missing.
e2e:
	@if [ ! -d frontend/node_modules ]; then (cd frontend && npm ci); fi
	cd frontend && npx playwright test

# Full cross-browser matrix (Chromium, Firefox, WebKit) for nightly/scheduled runs
e2e-all:
	@if [ ! -d frontend/node_modules ]; then (cd frontend && npm ci); fi
	cd frontend && PROJECTS=all npx playwright test

# Mirrors EVERY gating GitHub workflow (ci.yml AND e2e.yml) step-for-step, so a
# green `make ci` == green CI — no separate command to forget. Runs the full
# backend suite (-n auto, matching ci.yml's worker count), the frontend unit
# suite, every static/security gate, AND the Playwright Chromium e2e smoke suite
# (use `make e2e-all` for chromium+firefox+webkit). Intentionally heavy (several minutes + a browser
# install): use `make test-ci` / `make test-frontend-ci` / `make e2e` for fast
# focused loops, but run the whole `make ci` before pushing to be confident.
# The fast static/security gates run FIRST to fail fast in seconds before the
# multi-minute test suites. Pytest and Vitest run sequentially to prevent
# CPU core exhaustion and memory swap thrashing.
ci:
	$(MAKE) gen-types
	@$(MAKE) -j4 typecheck-frontend lint-frontend lint format-check typecheck import-contracts deps-check security-scan-bandit vcl-test scorer-test scorer-audit verify-deps secret-scan osv otel-guard urllib-guard dateparse-guard retry-guard coalesce-guard edition-checks-guard security-regression generated-check deploy-validate stray-file-gate
	# One serial invocation runs the shared test-e2e-security prerequisite only once.
	$(MAKE) -j1 test-ci test-frontend-ci cloud-ci
	$(MAKE) perf-ci
	$(MAKE) e2e


# Synthetic Parquet microbenchmark gate. Reads tests/perf/baseline.json + latest.json.
# Skips if latest.json is absent unless emitted via `make perf-ci` / `emit_perf_latest.py`.
perf:
	bash scripts/perf_gate.sh

# Security-regression count gate. Asserts the
# @pytest.mark.security_regression count stays monotonically >= floor.
security-regression:
	bash scripts/check_security_regression_count.sh

# ADR-08 §5: fail if a tracked deploy file activates the
# OTEL_EXPORTER=console spam mode (the 2026-06-10 prod-stdout-flood incident).
otel-guard:
	bash scripts/check_no_console_otel.sh

# Ban raw urllib HTTP in backend app modules (route Fastly calls through
# the central client, other fetches through backend.utils.http).
urllib-guard:
	bash scripts/check_no_raw_urllib.sh

# Ban new raw strptime/fromisoformat/.replace(tzinfo=UTC) in
# backend/core + backend/repositories (use backend/utils/date_utils.py).
dateparse-guard:
	bash scripts/check_no_raw_dateparse.sh

# Ban new hand-rolled for/while + try/except + sleep retry loops in
# backend/ (use backend/core/retry.py:retry_call).
retry-guard:
	bash scripts/check_no_handrolled_retry.sh

# Ban new inline COALESCE( null-default SQL in repositories and
# analytical query builders (use backend/core/metric_expressions.py).
coalesce-guard:
	bash scripts/check_no_inline_metric_coalesce.sh

# Ban new direct isCloudMode/IS_CLOUD_MODE/NEXT_PUBLIC_DEPLOYMENT_MODE checks
# outside the transport boundary (use useCapabilities() from @/hooks/useBootstrap).
edition-checks-guard:
	bash scripts/check_edition_checks.sh

# The local stack is BOTH compose files; omitting the observability one drops
# Grafana/Prometheus/Tempo and their exporters.
COMPOSE_STACK := -f docker-compose.multipod.yml -f docker-compose.observability.yml

# App services whose image bakes in the source tree. Only configs/ and data/
# are bind-mounted, so a .py edit is invisible until the image is
# rebuilt — `stack-restart` rebuilds these, `stack-up` does not.
#
# metadata-schema-init belongs here even though it is a one-shot: it has its
# own `build:` block, so compose gives it its OWN image rather than reusing
# the backend's. Omitting it meant `up` started it from a stale image and it
# died with ModuleNotFoundError on a module that had just been added.
COMPOSE_APP := backend worker frontend metadata-schema-init

# Rebuild the app images and recreate those containers. Use after ANY code
# change. --force-recreate is what picks up new images and changed env.
stack-restart:
	docker compose $(COMPOSE_STACK) build $(COMPOSE_APP)
	docker compose $(COMPOSE_STACK) up -d --force-recreate $(COMPOSE_APP)
	@$(MAKE) --no-print-directory stack-health

# Bring the stack up / apply compose or env changes. No rebuild, so code edits
# are NOT picked up — use stack-restart for those.
stack-up:
	docker compose $(COMPOSE_STACK) up -d
	@$(MAKE) --no-print-directory stack-health

# Stop the containers, keeping volumes (never `down -v` — that drops Postgres,
# which holds the operational metadata and ingest control plane).
stack-down:
	docker compose $(COMPOSE_STACK) down

stack-ps:
	docker compose $(COMPOSE_STACK) ps

stack-logs:
	docker compose $(COMPOSE_STACK) logs -f --tail=100 $(COMPOSE_APP)

# Wait for the API to answer, then print deep health. A `degraded` reading with
# "Process interrupted by server restart" right after a recreate is just the
# in-flight cron that got killed; it clears on the next successful tick.
stack-health:
	@printf 'waiting for the API'; \
	for i in $$(seq 1 30); do \
		if curl -fsS http://localhost/api/health >/dev/null 2>&1; then printf ' up\n'; break; fi; \
		printf '.'; sleep 2; \
	done
	@# NOT -f here: deep health answers 503 when a service is degraded, and
	@# -f would turn that meaningful body into "not answering".
	@curl -sS 'http://localhost/api/health?deep=1' 2>/dev/null \
		| python3 -m json.tool 2>/dev/null \
		|| echo 'API not answering — try: make stack-logs'

# Deploy-surface validation. The script owns the complete Compose/chart matrix;
# CI calls the same entry point.
deploy-validate:
	bash scripts/validate_deploy_config.sh

# Stray-artifact gate: fails if any *.bak file or a ROOT-level openapi.json is
# tracked (frontend/openapi.json is the canonical generated spec; a root copy
# is always editor/session debris). Mirrors the "Stray file gate" step in ci.yml.
stray-file-gate:
	@stray="$$(git ls-files '*.bak' 'openapi.json')"; \
	if [ -n "$$stray" ]; then \
		echo "ERROR: stray files are tracked (delete them or add to .gitignore):"; \
		echo "$$stray"; \
		exit 1; \
	fi

# Pre-deploy gate. `ci` now runs every gating GitHub workflow itself (ci.yml +
# e2e.yml), so verify is just an alias kept for muscle memory / older docs.
verify: ci

# CI gate ratchet helper. After lifting coverage in a touched module,
# bump the gate in .github/workflows/ci.yml's --cov-fail-under.
# This target prints the current values + suggests the next floor
# ("current actual − 2pp" per existing convention).
ratchet:
	@echo "Current backend gate:"
	@grep -E "cov-fail-under" .github/workflows/ci.yml
	@echo
	@echo "Current frontend gates (lines/statements/functions/branches):"
	@grep -E "coverage.thresholds" .github/workflows/ci.yml
	@echo
	@echo "Edit .github/workflows/ci.yml to bump. Floor: current actual − 2pp."


clean:
	find . -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null || true
	find . -name "*.pyc" -delete 2>/dev/null || true
	rm -rf .mypy_cache .ruff_cache
