"""Generalized Compute service Wasm deployment & package provenance verification.

Supports both `compute/cloud` (`fla` / `fla-worker`) and `compute/scorer` (`session-scorer`).
Re-exports session-scoring deployment helpers for backwards compatibility.
"""

from __future__ import annotations

import hashlib
import io
import json
import re
import subprocess
import tarfile
import uuid
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from backend.core.fastly.client import fastly_raw
from backend.provision.session_scoring.wasm_deploy import (
    DEFAULT_ASSET_EXT_REGEX,
    DEFAULT_ENFORCE_STATUS_CODE,
    SCORING_BACKEND_API_NAME,
    SCORING_BACKEND_VCL_NAME,
    SCORING_DELIVER_NAME,
    SCORING_DOMAIN_TEMPLATE,
    SCORING_ENFORCE_NAME,
    SCORING_FETCH_NAME,
    SCORING_MISS_NAME,
    SCORING_PASS_NAME,
    SCORING_RECV_NAME,
    SCORING_SERVICE_NAME_PREFIX,
    SCORING_SNIPPET_PRIORITY,
    EntitlementError,
    _assert_vcl_string_safe,
    _deploy_wasm_package,
    _find_scoring_service,
    _live_package_files_hash,
    _package_sha,
    _remove_scoring_backend,
    _remove_scoring_snippets,
    _scoring_domain,
    _scoring_service_name,
    delete_scoring_service,
    deliver_snippet,
    enforce_reason_phrase,
    enforce_snippet,
    ensure_scoring_service,
    fetch_snippet,
    generate_scoring_vcl,
    miss_snippet,
    pass_snippet,
    recv_snippet,
    resolve_enforce_status_code,
    resolve_exclude_url_regex,
    scorer_vcl_fingerprint,
    scoring_snippet_names,
    shipped_scorer_identity,
)

EARLY_HINTS_FILE = "early-hints.json"
STATIC_ASSETS_FILE = "static-assets.tar.gz"
STATIC_MANIFEST_FILE = "static-manifest.json"
# Every path `scripts/release_compute.py` snapshots into the Cloud package (it embeds frontend/out,
# compute/common, catalog_data and backend/static), so a change to any of them makes a build stale.
CLOUD_RELEASE_INPUTS = ("compute", "frontend", "catalog_data", "backend/static")


def _git(root: Path, *args: str) -> str:
    result = subprocess.run(
        ["git", "-C", str(root), *args],
        text=True,
        capture_output=True,
        check=True,
    )
    return result.stdout.strip()


def verify_package_provenance(
    root: Path,
    package: Path,
    *,
    tree_subdir: str | None = None,
    tree_paths: Sequence[str] | None = None,
    git_fn=_git,
) -> dict[str, str]:
    """Verify `provenance.json`, SHA-256 package digest, clean git inputs, and embedded Wasm build SHA.

    The release inputs default to every snapshot input (`CLOUD_RELEASE_INPUTS`); their git tree
    manifests at the recorded build SHA and at HEAD must match.
    """
    provenance = json.loads((package.parent / "provenance.json").read_text())
    sha = provenance.get("build_sha", "")
    digest = provenance.get("package_sha256", "")
    if not re.fullmatch(r"[a-f0-9]{40}", sha) or not re.fullmatch(r"[a-f0-9]{64}", digest):
        raise ValueError("Invalid frozen build provenance")
    contents = package.read_bytes()
    if hashlib.sha256(contents).hexdigest() != digest:
        raise ValueError("Package changed after the recorded build")
    paths = tuple(tree_paths) if tree_paths else (tree_subdir,) if tree_subdir else CLOUD_RELEASE_INPUTS
    if git_fn(root, "status", "--porcelain", "--untracked-files=all", "--", *paths):
        listed = ", ".join(f"{path}/" for path in paths)
        raise ValueError(f"Runtime has uncommitted inputs; commit {listed} before a release")
    current = git_fn(root, "ls-tree", "HEAD", "--", *paths)
    if not current:
        raise ValueError("Runtime source is missing from HEAD")
    if git_fn(root, "ls-tree", sha, "--", *paths) != current:
        raise ValueError("Runtime source changed after the build")
    with tarfile.open(fileobj=io.BytesIO(contents), mode="r:gz") as archive:
        members = [member for member in archive.getmembers() if member.isfile() and member.name.endswith(".wasm")]
        if len(members) != 1:
            raise ValueError("Package must contain exactly one Wasm binary")
        stream = archive.extractfile(members[0])
        if stream is None or sha.encode() not in stream.read():
            raise ValueError("Package Wasm does not contain its frozen built SHA")
    verified = {"build_sha": sha, "package_sha256": digest}
    if "early_hints_sha256" in provenance:
        hints_digest = provenance["early_hints_sha256"]
        if not isinstance(hints_digest, str) or not re.fullmatch(r"[a-f0-9]{64}", hints_digest):
            raise ValueError("Invalid frozen build provenance")
        hints = package.parent / EARLY_HINTS_FILE
        if not hints.is_file() or hashlib.sha256(hints.read_bytes()).hexdigest() != hints_digest:
            raise ValueError("Early hints changed after the recorded build")
        verified["early_hints_sha256"] = hints_digest
    has_static_manifest = "static_manifest_sha256" in provenance
    has_static_assets = "static_assets_sha256" in provenance
    if has_static_manifest != has_static_assets:
        raise ValueError("Invalid frozen build provenance")
    if has_static_manifest and has_static_assets:
        manifest_digest = provenance["static_manifest_sha256"]
        if not isinstance(manifest_digest, str) or not re.fullmatch(r"[a-f0-9]{64}", manifest_digest):
            raise ValueError("Invalid frozen build provenance")
        manifest_path = package.parent / STATIC_MANIFEST_FILE
        if not manifest_path.is_file():
            raise ValueError("Static manifest changed after the recorded build")
        manifest_bytes = manifest_path.read_bytes()
        if hashlib.sha256(manifest_bytes).hexdigest() != manifest_digest:
            raise ValueError("Static manifest changed after the recorded build")
        manifest = json.loads(manifest_bytes)
        if not isinstance(manifest, dict) or manifest.get("build_sha") != sha:
            raise ValueError("Static manifest build SHA does not match provenance")
        verified["static_manifest_sha256"] = manifest_digest
        assets_digest = provenance["static_assets_sha256"]
        if not isinstance(assets_digest, str) or not re.fullmatch(r"[a-f0-9]{64}", assets_digest):
            raise ValueError("Invalid frozen build provenance")
        assets_path = package.parent / STATIC_ASSETS_FILE
        if not assets_path.is_file() or hashlib.sha256(assets_path.read_bytes()).hexdigest() != assets_digest:
            raise ValueError("Static assets archive changed after the recorded build")
        verified["static_assets_sha256"] = assets_digest
    return verified


def load_early_hints(package: Path, provenance: dict[str, str]) -> dict[str, Any] | None:
    """Return the build's early hints only when their bytes match the verified provenance digest."""
    digest = provenance.get("early_hints_sha256")
    if digest is None:
        return None
    data = (package.parent / EARLY_HINTS_FILE).read_bytes()
    if hashlib.sha256(data).hexdigest() != digest:
        raise ValueError("Early hints changed after the recorded build")
    return json.loads(data)


def load_static_manifest(package: Path, provenance: dict[str, str]) -> dict[str, Any] | None:
    """Return the build's static asset manifest only when its bytes match the verified provenance digest."""
    digest = provenance.get("static_manifest_sha256")
    if digest is None:
        return None
    manifest_path = package.parent / STATIC_MANIFEST_FILE
    if not manifest_path.is_file():
        raise ValueError("Static manifest changed after the recorded build")
    data = manifest_path.read_bytes()
    if hashlib.sha256(data).hexdigest() != digest:
        raise ValueError("Static manifest changed after the recorded build")
    manifest = json.loads(data)
    if not isinstance(manifest, dict) or manifest.get("build_sha") != provenance.get("build_sha"):
        raise ValueError("Static manifest build SHA does not match provenance")
    return manifest


def upload_wasm_package(
    service_id: str,
    version: int,
    package: Path,
    token: str,
    *,
    filename: str | None = None,
) -> dict[str, Any]:
    """Upload a `.tar.gz` Wasm package to a Fastly Compute service version."""
    pkg_bytes = package.read_bytes()
    boundary = "fla-" + uuid.uuid4().hex
    pkg_name = filename or package.name
    body = (
        (
            f"--{boundary}\r\n"
            f'Content-Disposition: form-data; name="package"; filename="{pkg_name}"\r\n'
            "Content-Type: application/gzip\r\n\r\n"
        ).encode()
        + pkg_bytes
        + f"\r\n--{boundary}--\r\n".encode()
    )
    raw = fastly_raw(
        "PUT",
        f"/service/{service_id}/version/{version}/package",
        body,
        content_type=f"multipart/form-data; boundary={boundary}",
        token=token,
    )
    return json.loads(raw) if raw else {}


__all__ = [
    "DEFAULT_ASSET_EXT_REGEX",
    "DEFAULT_ENFORCE_STATUS_CODE",
    "EntitlementError",
    "SCORING_BACKEND_API_NAME",
    "SCORING_BACKEND_VCL_NAME",
    "SCORING_DELIVER_NAME",
    "SCORING_DOMAIN_TEMPLATE",
    "SCORING_ENFORCE_NAME",
    "SCORING_FETCH_NAME",
    "SCORING_MISS_NAME",
    "SCORING_PASS_NAME",
    "SCORING_RECV_NAME",
    "SCORING_SERVICE_NAME_PREFIX",
    "SCORING_SNIPPET_PRIORITY",
    "_assert_vcl_string_safe",
    "_deploy_wasm_package",
    "_find_scoring_service",
    "_live_package_files_hash",
    "_package_sha",
    "_remove_scoring_backend",
    "_remove_scoring_snippets",
    "_scoring_domain",
    "_scoring_service_name",
    "STATIC_ASSETS_FILE",
    "STATIC_MANIFEST_FILE",
    "delete_scoring_service",
    "deliver_snippet",
    "enforce_reason_phrase",
    "enforce_snippet",
    "ensure_scoring_service",
    "fetch_snippet",
    "generate_scoring_vcl",
    "load_early_hints",
    "load_static_manifest",
    "miss_snippet",
    "pass_snippet",
    "recv_snippet",
    "resolve_enforce_status_code",
    "resolve_exclude_url_regex",
    "scorer_vcl_fingerprint",
    "scoring_snippet_names",
    "shipped_scorer_identity",
    "upload_wasm_package",
    "verify_package_provenance",
]
