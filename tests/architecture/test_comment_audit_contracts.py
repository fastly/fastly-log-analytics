"""Architectural contracts for comment audit hygiene, ADR pointers, DEBT tags, JSDocs, and R1/R3 refactors."""

from __future__ import annotations

import functools
import io
import re
import tokenize
from pathlib import Path

import pytest

pytestmark = pytest.mark.no_postgres

_REPO_ROOT = Path(__file__).resolve().parents[2]
_SELF_REL_PATH = "tests/architecture/test_comment_audit_contracts.py"

_EXPECTED_ADRS: dict[str, tuple[str, str, int]] = {
    "ADR-023": ("23", "23-nextjs-ssr-hydration-and-edge-caching.md", 15),
    "ADR-024": ("24", "24-postgres-thread-affinity-pool-and-dialect-shim.md", 5),
    "ADR-025": ("25", "25-edge-session-scorer-security-invariants.md", 13),
    "ADR-026": ("26", "26-rum-provisioning-activation-and-drift-ordering.md", 2),
    "ADR-027": ("27", "27-cloud-kv-cas-monotonic-commit-protocol.md", 1),
    "ADR-028": ("28", "28-live-share-session-resync-and-cookie-samesite.md", 3),
}

_EXPECTED_DEBT_IDS = frozenset(
    {
        "P4-1",
        "FLA-DEBT-001",
        "FLA-DEBT-003",
        "FLA-DEBT-004",
        "FLA-DEBT-006",
    }
)

_EXCLUDED_PARTS = frozenset(
    {
        "node_modules",
        ".next",
        "target",
        "__pycache__",
        ".venv",
        "cassettes",
        "fixtures",
        "snapshots",
        "playwright-report",
        "test-results",
        "coverage",
    }
)

_COMMENT_SCAN_SUFFIXES = frozenset(
    {
        ".py",
        ".rs",
        ".ts",
        ".tsx",
        ".mjs",
        ".js",
        ".cjs",
        ".vcl",
        ".toml",
        ".yaml",
        ".yml",
        ".sh",
        ".sql",
        ".css",
        ".hcl",
        ".caddy",
        ".tpl",
        ".xml",
        ".groovy",
    }
)

_COMMENT_SCAN_EXACT_NAMES = frozenset(
    {
        "Dockerfile",
        "Makefile",
        "Caddyfile",
        "Jenkinsfile",
        ".env.example",
    }
)

_RUST_TOKEN_RE = re.compile(
    r'b?r(?P<hashes>#+)"[\s\S]*?"(?P=hashes)'
    r'|b?r"[\s\S]*?"'
    r'|b?"(?:\\.|[^"\\])*"'
    r"|b?'(?:\\(?:x[0-9a-fA-F]{2}|u\{[0-9a-fA-F_]+\}|.)|[^'\\\n])'"
    r"|//[^\n]*"
    r"|/\*[\s\S]*?\*/"
)

_TS_TOKEN_RE = re.compile(
    r'"(?:\\.|[^"\\\n])*"'
    r"|'(?:\\.|[^'\\\n])*'"
    r"|`(?:\\.|[^`\\])*`"
    r"|//[^\n]*"
    r"|/\*[\s\S]*?\*/"
)

_ADR_MENTION_RE = re.compile(r"\bADR-0?2[3-8]\b")
_ADR_POINTER_RE = re.compile(r"^(#|//) (ADR-02[3-8]): (\S.*)$")
_UNTRACKED_MARKER_RE = re.compile(r"(?i)\b(?:TODO|FIXME|HACK)\b|temporary workaround")
_DEBT_TAG_RE = re.compile(r"^(#|//) DEBT\(([A-Za-z0-9_-]+)\): (\S.*)$")
_BOX_DIVIDER_RE = re.compile(r"[─═━]{2,}")
_HELM_COMMENT_RE = re.compile(r"\{\{/\*[\s\S]*?\*/\}\}")
_XML_COMMENT_RE = re.compile(r"<!--[\s\S]*?-->")
_CLOSING_DELIMS = frozenset({"}", "};", "},", ")", ");", "],", "]"})


def _is_excluded(rel_path: str, parts: tuple[str, ...], filename: str) -> bool:
    if rel_path in {_SELF_REL_PATH, "frontend/openapi.json"}:
        return True
    if rel_path.startswith(("backend/static/", "frontend/public/")):
        return True
    if ".generated." in filename:
        return True
    return any(part in _EXCLUDED_PARTS for part in parts)


def _extract_comments_from_text(source: str, suffix: str) -> list[tuple[int, str]]:
    if suffix == ".py":
        return [
            (tok.start[0], tok.string.strip())
            for tok in tokenize.generate_tokens(io.StringIO(source).readline)
            if tok.type == tokenize.COMMENT
        ]
    if suffix == ".rs":
        return [
            (source.count("\n", 0, m.start()) + 1, m.group(0).strip())
            for m in _RUST_TOKEN_RE.finditer(source)
            if m.group(0).startswith(("//", "/*"))
        ]
    if suffix in {".ts", ".tsx", ".mjs", ".js", ".cjs", ".css", ".groovy"}:
        return [
            (source.count("\n", 0, m.start()) + 1, m.group(0).strip())
            for m in _TS_TOKEN_RE.finditer(source)
            if m.group(0).startswith(("//", "/*"))
        ]
    if suffix == ".vcl":
        return [
            (lineno, line.lstrip().strip())
            for lineno, line in enumerate(source.splitlines(), start=1)
            if line.lstrip().startswith(("#", "//"))
        ]
    if suffix == ".sql":
        return [
            (lineno, line.lstrip().strip())
            for lineno, line in enumerate(source.splitlines(), start=1)
            if line.lstrip().startswith("--")
        ]
    if suffix == ".xml":
        return [(source.count("\n", 0, m.start()) + 1, m.group(0).strip()) for m in _XML_COMMENT_RE.finditer(source)]
    comments = [
        (lineno, line.lstrip().strip())
        for lineno, line in enumerate(source.splitlines(), start=1)
        if line.lstrip().startswith("#")
    ]
    if suffix in {".yaml", ".yml", ".tpl"}:
        for match in _HELM_COMMENT_RE.finditer(source):
            comments.append((source.count("\n", 0, match.start()) + 1, match.group(0).strip()))
    return comments


def _is_scannable_file(path: Path) -> bool:
    return (
        path.suffix in _COMMENT_SCAN_SUFFIXES
        or path.name in _COMMENT_SCAN_EXACT_NAMES
        or path.name.startswith("Caddyfile.")
    )


def _effective_suffix(path: Path) -> str:
    if path.name == "Jenkinsfile":
        return ".groovy"
    if path.suffix in _COMMENT_SCAN_SUFFIXES:
        return path.suffix
    return ".sh"


def _iter_tree_files(subtrees: tuple[str, ...], extra_files: tuple[str, ...] = ()) -> list[Path]:
    found: set[Path] = set()
    for rel_dir in subtrees:
        base = _REPO_ROOT / rel_dir
        if not base.exists():
            continue
        for path in base.rglob("*"):
            if not path.is_file() or not _is_scannable_file(path):
                continue
            rel_parts = path.relative_to(_REPO_ROOT).parts
            rel_posix = "/".join(rel_parts)
            if not _is_excluded(rel_posix, rel_parts, path.name):
                found.add(path)
    for rel_file in extra_files:
        candidate = _REPO_ROOT / rel_file
        if candidate.is_file():
            found.add(candidate)
    return sorted(found)


@functools.cache
def _scan_adr_subtrees() -> list[tuple[str, str, list[tuple[int, str]]]]:
    records: list[tuple[str, str, list[tuple[int, str]]]] = []
    for path in _iter_tree_files(("backend", "compute", "frontend")):
        rel = path.relative_to(_REPO_ROOT).as_posix()
        source = path.read_text(encoding="utf-8")
        records.append((rel, source, _extract_comments_from_text(source, _effective_suffix(path))))
    return records


@functools.cache
def _scan_debt_auditable_comments() -> list[tuple[str, int, str]]:
    subtrees = (
        "backend",
        "scripts",
        "deploy",
        "caddy",
        "clickhouse",
        "observability",
        ".github",
        "compute/cloud/src",
        "compute/cloud/tests",
        "compute/cloud/infra",
        "compute/cloud/tools",
        "compute/cloud/vcl",
        "compute/scorer/src",
        "compute/scorer/tests",
        "compute/common/src",
        "frontend/app",
        "frontend/components",
        "frontend/hooks",
        "frontend/lib",
        "frontend/stores",
        "frontend/types",
        "frontend/scripts",
        "frontend/__tests__",
        "frontend/e2e",
        "tests",
    )
    extras = (
        "Makefile",
        "run.sh",
        "Caddyfile",
        ".env.example",
        ".gitleaks.toml",
        ".pre-commit-config.yaml",
        "pyproject.toml",
        "docker-compose.yml",
        "docker-compose.prod.yml",
        "docker-compose.multipod.yml",
        "docker-compose.observability.yml",
        "docker-compose.admin-mtls.yml",
        "docker-compose.admin-mtls.prod.yml",
        "docker-compose.public-https.yml",
        "compute/Cargo.toml",
        "compute/.cargo/audit.toml",
        "compute/rust-toolchain.toml",
        "frontend/next.config.ts",
        "frontend/proxy.ts",
    )
    collected: list[tuple[str, int, str]] = []
    for path in _iter_tree_files(subtrees, extras):
        rel = path.relative_to(_REPO_ROOT).as_posix()
        source = path.read_text(encoding="utf-8")
        for lineno, text in _extract_comments_from_text(source, _effective_suffix(path)):
            collected.append((rel, lineno, text))
    return collected


def _validate_adr_pointers(
    rel_path: str,
    source: str,
    comments: list[tuple[int, str]],
) -> tuple[dict[str, int], list[str]]:
    counts: dict[str, int] = {}
    errors: list[str] = []
    lines = source.splitlines()
    for lineno, comment in comments:
        if not _ADR_MENTION_RE.search(comment):
            continue
        if "\n" in comment:
            errors.append(f"{rel_path}:{lineno}: ADR pointer must be single-line: {comment[:80]!r}")
            continue
        match = _ADR_POINTER_RE.fullmatch(comment)
        if match is None:
            errors.append(f"{rel_path}:{lineno}: malformed ADR pointer: {comment!r}")
            continue
        _, adr_id, summary = match.groups()
        summary_clean = summary.strip()
        if len(summary_clean) < 20 or len(summary_clean.split()) < 4:
            errors.append(f"{rel_path}:{lineno}: trivial ADR summary: {summary_clean!r}")
            continue
        if lines[lineno - 1].strip() != comment:
            errors.append(f"{rel_path}:{lineno}: ADR pointer must stand on its own line above code")
            continue
        next_idx = lineno
        if next_idx < len(lines) and lines[next_idx].strip() == "":
            next_idx += 1
        if next_idx >= len(lines):
            errors.append(f"{rel_path}:{lineno}: ADR pointer is at EOF with no following code")
            continue
        following = lines[next_idx].strip()
        if not following or following in _CLOSING_DELIMS or _ADR_MENTION_RE.search(following):
            errors.append(f"{rel_path}:{lineno}: ADR pointer not followed by code (got {following!r})")
            continue
        if following.startswith(("#", "//", "/*")) and not following.startswith("#["):
            errors.append(f"{rel_path}:{lineno}: ADR pointer followed by comment instead of code: {following!r}")
            continue
        counts[adr_id] = counts.get(adr_id, 0) + 1
    return counts, errors


def _validate_debt_and_untracked_comments(
    comments: list[tuple[str, int, str]],
) -> tuple[list[str], list[str], list[str]]:
    untracked_errors: list[str] = []
    debt_format_errors: list[str] = []
    debt_ids: list[str] = []
    for rel_path, lineno, comment in comments:
        if _UNTRACKED_MARKER_RE.search(comment):
            untracked_errors.append(f"{rel_path}:{lineno}: {comment[:120]}")
        if "DEBT(" in comment:
            if "\n" in comment:
                debt_format_errors.append(f"{rel_path}:{lineno}: multi-line DEBT comment")
                continue
            match = _DEBT_TAG_RE.fullmatch(comment)
            if match is None:
                debt_format_errors.append(f"{rel_path}:{lineno}: malformed DEBT tag: {comment!r}")
                continue
            _, debt_id, summary = match.groups()
            if len(summary.strip()) < 20:
                debt_format_errors.append(f"{rel_path}:{lineno}: trivial DEBT summary: {summary!r}")
                continue
            debt_ids.append(debt_id)
    return untracked_errors, debt_format_errors, debt_ids


def _extract_immediately_preceding_jsdoc(source: str, export_prefix: str) -> str | None:
    lines = source.splitlines()
    export_indices = [idx for idx, line in enumerate(lines) if line.startswith(export_prefix)]
    if len(export_indices) != 1:
        return None
    end_idx = export_indices[0] - 1
    if end_idx < 0 or not lines[end_idx].strip().endswith("*/"):
        return None
    start_idx = end_idx
    while start_idx >= 0 and not lines[start_idx].strip().startswith("/**"):
        stripped = lines[start_idx].strip()
        if not stripped.startswith("*"):
            return None
        start_idx -= 1
    if start_idx < 0:
        return None
    if start_idx > 0 and lines[start_idx - 1].strip().endswith("*/"):
        return None
    block = "\n".join(lines[start_idx : end_idx + 1])
    prose = re.sub(r"^/\*\*|\*/$|^\s*\*\s?", "", block, flags=re.MULTILINE).strip()
    return block if len(prose) >= 20 else None


def test_adr_documents_and_readme_index_integrity() -> None:
    adr_dir = _REPO_ROOT / "docs" / "adr"
    readme_text = (adr_dir / "README.md").read_text(encoding="utf-8")
    for adr_id, (short_num, filename, _) in _EXPECTED_ADRS.items():
        adr_path = adr_dir / filename
        assert adr_path.is_file(), f"Missing ADR file: docs/adr/{filename}"
        body = adr_path.read_text(encoding="utf-8")
        assert len(body.strip()) >= 200, f"ADR file too short or empty: docs/adr/{filename}"
        first_heading = next((ln for ln in body.splitlines() if ln.startswith("# ")), "")
        assert f"ADR-{short_num}" in first_heading or adr_id in first_heading, (
            f"ADR heading mismatch in docs/adr/{filename}: {first_heading!r}"
        )
        assert "**Status:** Accepted" in body, f"Missing Accepted status in docs/adr/{filename}"
        for required_section in ("## Context", "## Decision", "## Consequences"):
            assert required_section in body, f"Missing {required_section!r} in docs/adr/{filename}"
        row_re = re.compile(
            rf"^\|\s*\[ADR-0?{short_num}\]\({re.escape(filename)}\)\s*\|[^|\n]+\|\s*Accepted\s*\|[^|\n]+\|\s*$",
            re.MULTILINE,
        )
        assert row_re.search(readme_text), f"docs/adr/README.md missing Accepted table row for {adr_id} ({filename})"


def test_adr_inline_source_pointers_contract() -> None:
    adr_dir = _REPO_ROOT / "docs" / "adr"
    readme_text = (adr_dir / "README.md").read_text(encoding="utf-8")
    total_counts: dict[str, int] = {adr_id: 0 for adr_id in _EXPECTED_ADRS}
    all_errors: list[str] = []

    for rel_path, source, comments in _scan_adr_subtrees():
        file_counts, file_errors = _validate_adr_pointers(rel_path, source, comments)
        all_errors.extend(file_errors)
        for adr_id, count in file_counts.items():
            short_num, filename, _ = _EXPECTED_ADRS[adr_id]
            target_doc = adr_dir / filename
            if not target_doc.is_file() or not target_doc.read_text(encoding="utf-8").strip():
                all_errors.append(f"{rel_path}: {adr_id} target docs/adr/{filename} missing or empty")
            if filename not in readme_text:
                all_errors.append(f"{rel_path}: {adr_id} ({filename}) not indexed in docs/adr/README.md")
            total_counts[adr_id] = total_counts.get(adr_id, 0) + count

    assert not all_errors, "ADR pointer violations:\n" + "\n".join(all_errors)
    expected_counts = {adr_id: expected for adr_id, (_, _, expected) in _EXPECTED_ADRS.items()}
    assert sum(total_counts.values()) == 39
    assert total_counts == expected_counts


@pytest.mark.parametrize(
    ("suffix", "snippet"),
    [
        (".py", "# ADR-024: Acquire cron lease atomically via partial unique index\n"),
        (".rs", "// ADR-025: Gate scorer execution on X-Edge-Scorer-Auth secret\n}\n"),
        (
            ".ts",
            "/* ADR-023: Multi-line block pointer\n * second line */\nexport const x = 1;\n",
        ),
        (".py", "# ADR-024: too short\nx = 1\n"),
        (
            ".ts",
            "// ADR-023 missing colon before explanation text here\nexport const x = 1;\n",
        ),
        (
            ".ts",
            "// ADR-023: Valid explanation separated by two blank lines\n\n\nexport const x = 1;\n",
        ),
        (
            ".py",
            "x = 1  # ADR-024: Inline trailing pointer instead of line above code\ny = 2\n",
        ),
    ],
)
def test_adr_pointer_validator_rejects_malformed_cases(suffix: str, snippet: str) -> None:
    comments = _extract_comments_from_text(snippet, suffix)
    _, errors = _validate_adr_pointers("synthetic" + suffix, snippet, comments)
    assert errors


def test_no_untracked_todo_fixme_hack_or_workaround_comments() -> None:
    untracked_errors, _, _ = _validate_debt_and_untracked_comments(_scan_debt_auditable_comments())
    assert not untracked_errors, "Untracked hack/workaround markers found:\n" + "\n".join(untracked_errors)


def test_standardized_debt_tags_contract() -> None:
    _, debt_format_errors, debt_ids = _validate_debt_and_untracked_comments(_scan_debt_auditable_comments())
    assert not debt_format_errors, "Malformed DEBT tags:\n" + "\n".join(debt_format_errors)
    assert len(debt_ids) == 5
    assert frozenset(debt_ids) == _EXPECTED_DEBT_IDS


@pytest.mark.parametrize(
    ("suffix", "source", "expect_untracked", "expect_debt_err", "expected_ids"),
    [
        (
            ".py",
            'msg = "TODO: string literal is not a comment"\n# DEBT(FLA-DEBT-001): Valid one-line risk summary for tracking\n',
            False,
            False,
            ["FLA-DEBT-001"],
        ),
        (
            ".rs",
            "fn f<'a>(s: &'a str) -> &'a str { s }\n// FIXME: broken edge case\n",
            True,
            False,
            [],
        ),
        (
            ".ts",
            "// temporary workaround until upstream ships fix\nexport const v = 1;\n",
            True,
            False,
            [],
        ),
        (
            ".py",
            "# DEBT(FLA-DEBT-001) missing colon and risk summary\n",
            False,
            True,
            [],
        ),
        (
            ".yaml",
            "{{/* TODO: untracked helm template comment */}}\nreplicaCount: 1\n",
            True,
            False,
            [],
        ),
    ],
)
def test_debt_and_marker_scanner_adversarial_cases(
    suffix: str,
    source: str,
    expect_untracked: bool,
    expect_debt_err: bool,
    expected_ids: list[str],
) -> None:
    raw_comments = [("sample" + suffix, ln, txt) for ln, txt in _extract_comments_from_text(source, suffix)]
    untracked_errs, debt_errs, ids = _validate_debt_and_untracked_comments(raw_comments)
    assert bool(untracked_errs) is expect_untracked
    assert bool(debt_errs) is expect_debt_err
    assert ids == expected_ids


def test_no_box_drawing_section_divider_banners() -> None:
    offenders = [
        f"{rel_path}:{lineno}: {comment[:120]}"
        for rel_path, lineno, comment in _scan_debt_auditable_comments()
        if rel_path != ".env.example" and _BOX_DIVIDER_RE.search(comment)
    ]
    assert not offenders, "Box-drawing section-divider comment banners found:\n" + "\n".join(offenders)


@pytest.mark.parametrize(
    ("suffix", "source", "expect_banner"),
    [
        (".py", "# ── Section divider ──\nx = 1\n", True),
        (".py", 'vcl = "# ── PASS 1: capture scorer response ──"\n', False),
    ],
)
def test_box_drawing_banner_scanner_distinguishes_comments_from_literals(
    suffix: str,
    source: str,
    expect_banner: bool,
) -> None:
    comments = _extract_comments_from_text(source, suffix)
    has_banner = any(_BOX_DIVIDER_RE.search(comment) for _, comment in comments)
    assert has_banner is expect_banner


@pytest.mark.parametrize(
    ("rel_path", "export_prefix", "expected_phrase"),
    [
        (
            "frontend/app/admin/queries/_sections/useQueryMonitorState.ts",
            "export function useQueryMonitorUrlState(",
            "Live Query Monitor",
        ),
        (
            "frontend/lib/cloud-engine/dashboard/summaries.ts",
            "export function planFilteredSummaries(",
            "planRollup",
        ),
        (
            "frontend/lib/cloud-engine/insights-rollup.ts",
            "export async function insightsFromRollup(",
            "unfiltered /insights request",
        ),
        (
            "frontend/lib/cloud-engine/origin-rollup.ts",
            "export function originAggregatesFromRollup(",
            "queryOriginAggregates",
        ),
        (
            "frontend/lib/cloud-engine/usage/estimate.ts",
            "export function estimateMonthly(",
            "Monthly cost:",
        ),
    ],
)
def test_relocated_public_export_jsdocs_immediately_precede_exports(
    rel_path: str,
    export_prefix: str,
    expected_phrase: str,
) -> None:
    source = (_REPO_ROOT / rel_path).read_text(encoding="utf-8")
    jsdoc = _extract_immediately_preceding_jsdoc(source, export_prefix)
    assert jsdoc is not None, f"{rel_path}: missing JSDoc immediately preceding {export_prefix!r}"
    assert expected_phrase in jsdoc


def test_jsdoc_adjacency_helper_rejects_displaced_or_stacked_blocks() -> None:
    displaced = (
        "/** Useful docs explaining the exported behavior in detail. */\nconst X = 1;\nexport function fn() {}\n"
    )
    blank_gap = "/** Useful docs explaining the exported behavior in detail. */\n\nexport function fn() {}\n"
    stacked = (
        "/** Orphaned docs from another symbol that stayed above. */\n"
        "/** Useful docs explaining the exported behavior in detail. */\n"
        "export function fn() {}\n"
    )
    valid = "/** Useful docs explaining the exported behavior in detail. */\nexport function fn() {}\n"
    assert _extract_immediately_preceding_jsdoc(displaced, "export function fn") is None
    assert _extract_immediately_preceding_jsdoc(blank_gap, "export function fn") is None
    assert _extract_immediately_preceding_jsdoc(stacked, "export function fn") is None
    assert _extract_immediately_preceding_jsdoc(valid, "export function fn") is not None


def test_health_snapshot_omits_fos_by_default(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import backend.config as svcconfig
    import backend.core.clickhouse as ch_mod
    import backend.cron.scheduler as scheduler_mod
    import backend.routers.admin.health as health_mod

    fos_calls: list[dict[str, str]] = []
    monkeypatch.setattr(svcconfig, "list_service_ids", lambda: [])
    monkeypatch.setattr(svcconfig, "config_lock_degraded", lambda: False)
    monkeypatch.setattr(svcconfig, "list_configs", lambda: [{"service_id": "svc-1", "name": "svc-1"}])
    monkeypatch.setattr(
        svcconfig,
        "config_to_source",
        lambda cfg: {"service_id": str(cfg["service_id"])},
    )
    monkeypatch.setattr(
        health_mod._db,
        "fos_reachable",
        lambda src: (fos_calls.append(src), {"reachable": True})[1],
    )
    monkeypatch.setattr(ch_mod, "get_clickhouse_client", lambda: None)
    monkeypatch.setattr(health_mod.os, "getloadavg", lambda: (1.234, 2.345, 3.456))
    monkeypatch.setattr(
        scheduler_mod,
        "list_active_runs",
        lambda: [
            {
                "run_id": "run-1",
                "service_id": "svc-1",
                "task": "sync",
                "started_at": 1_700_000_000,
            }
        ],
    )

    snap_default = health_mod.health_snapshot(probe_fos=False)
    assert "fos" not in snap_default
    assert fos_calls == []
    assert snap_default["load"] == {"avg_1m": 1.23, "avg_5m": 2.35, "avg_15m": 3.46}
    assert snap_default["in_flight_runs"] == [
        {
            "run_id": "run-1",
            "service_id": "svc-1",
            "task": "sync",
            "started_at": "2023-11-14T22:13:20+00:00",
        }
    ]
    assert snap_default["config_lock_degraded"] is False
    assert snap_default["clickhouse"] == {"reachable": False}

    snap_probed = health_mod.health_snapshot(probe_fos=True)
    assert snap_probed["fos"] == {"svc-1": {"reachable": True}}
    assert fos_calls == [{"service_id": "svc-1"}]


def test_restore_from_fos_rejects_bad_service_ids_and_redacts_key_mint_failures() -> None:
    import backend.high_scale.cold_start_restore as csr

    with pytest.raises(ValueError, match="service_id"):
        csr.restore_from_fos(
            service_id="../invalid",
            bucket="valid-bucket",
            region="us-east-1",
            fastly_api_key="sentinel-api-secret-xyz",
        )

    sentinel_secret = "sentinel-fastly-token-987654321"

    def _failing_mint(*_args: object, **_kwargs: object) -> dict[str, str]:
        raise RuntimeError(f"upstream auth rejected key {sentinel_secret}")

    with pytest.raises(RuntimeError) as exc_info:
        csr.restore_from_fos(
            service_id="svc_valid_1",
            bucket="valid-bucket",
            region="us-east-1",
            fastly_api_key=sentinel_secret,
            ensure_fos_key_fn=_failing_mint,
        )
    assert sentinel_secret not in str(exc_info.value)
