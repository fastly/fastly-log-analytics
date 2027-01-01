"""Generalized Compute release builder (`compute/cloud` and `compute/scorer`) with frozen `git archive` snapshots and `provenance.json`."""

from __future__ import annotations

import argparse
import fcntl
import gzip
import hashlib
import io
import json
import os
import re
import shutil
import subprocess
import sys
import tarfile
import time
from html.parser import HTMLParser
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))


def git(root: Path, *args: str) -> str:
    return subprocess.check_output(["git", "-C", str(root), *args], text=True).strip()


def _runtime_dir(_root: Path) -> str:
    return "compute/cloud"


# Paths `snapshot_sources` archives into a build; the package embeds every one of them.
RELEASE_INPUTS = ("compute", "frontend", "catalog_data", "backend/static")
_OPTIONAL_RELEASE_INPUTS = {"catalog_data", "backend/static"}
_RELEASE_SOURCES = ", ".join(f"{path}/" for path in RELEASE_INPUTS)


def _release_paths(subdir: str | None) -> tuple[str, ...]:
    return (subdir,) if subdir else RELEASE_INPUTS


def check_clean_app_tree(root: Path, subdir: str | None = None) -> str:
    paths = _release_paths(subdir)
    if git(root, "status", "--porcelain", "--untracked-files=all", "--", *paths):
        listed = ", ".join(f"{path}/" for path in paths)
        raise RuntimeError(f"Runtime has uncommitted inputs; commit {listed} before a release")
    return git(root, "rev-parse", "HEAD")


def app_tree_sha(root: Path, rev: str = "HEAD", subdir: str | None = None) -> str:
    """Return a digest of the git tree ids of every release input at `rev`."""
    manifest = git(root, "ls-tree", rev, "--", *_release_paths(subdir))
    if not manifest:
        raise RuntimeError(f"Runtime source is missing from {rev}")
    return hashlib.sha256(manifest.encode()).hexdigest()


def frozen_source(root: Path) -> str:
    return check_clean_app_tree(root)


def verify_source(root: Path, built_sha: str) -> None:
    check_clean_app_tree(root)
    if app_tree_sha(root, built_sha) != app_tree_sha(root, "HEAD"):
        raise RuntimeError("Runtime source changed after the build")


def snapshot_sources(root: Path, sha: str, destination: Path) -> None:
    archive_paths = [path for path in RELEASE_INPUTS if path not in _OPTIONAL_RELEASE_INPUTS or (root / path).is_dir()]
    data = subprocess.check_output(["git", "-C", str(root), "archive", sha, *archive_paths])
    with tarfile.open(fileobj=io.BytesIO(data)) as archive:
        archive.extractall(destination, filter="data")


def stabilize_mtimes(source_dir: Path, state_file: Path) -> None:
    """Preserve mtimes for unchanged files and directories so incremental
    TypeScript, Turbopack, and Cargo caches are not invalidated by snapshot extraction."""
    previous: dict[str, list[int | str]] = {}
    if state_file.is_file():
        try:
            loaded = json.loads(state_file.read_text())
            if isinstance(loaded, dict):
                previous = loaded
        except (OSError, ValueError):
            previous = {}
    now_ns = time.time_ns()
    updated: dict[str, list[int | str]] = {}
    dirs: list[Path] = [source_dir]
    for path in sorted(source_dir.rglob("*")):
        if path.is_symlink():
            continue
        if path.is_dir():
            dirs.append(path)
            continue
        if not path.is_file():
            continue
        rel = str(path.relative_to(source_dir))
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        entry = previous.get(rel)
        if isinstance(entry, list) and len(entry) == 2 and entry[0] == digest and isinstance(entry[1], int):
            mtime_ns = entry[1]
        else:
            mtime_ns = now_ns
        os.utime(path, ns=(mtime_ns, mtime_ns))
        updated[rel] = [digest, mtime_ns]
    for directory in sorted(dirs, key=lambda d: len(d.parts), reverse=True):
        child_mtimes = [child.stat().st_mtime_ns for child in directory.iterdir() if not child.is_symlink()]
        dir_mtime_ns = max(child_mtimes, default=1_700_000_000_000_000_000)
        os.utime(directory, ns=(dir_mtime_ns, dir_mtime_ns))
    state_file.parent.mkdir(parents=True, exist_ok=True)
    state_file.write_text(json.dumps(updated) + "\n")


def _move_cached_path(src: Path, dst: Path) -> None:
    if not src.exists():
        return
    dst.parent.mkdir(parents=True, exist_ok=True)
    if dst.exists():
        if dst.is_dir():
            shutil.rmtree(dst)
        else:
            dst.unlink()
    shutil.move(str(src), str(dst))


def web_out_cache_key(web_tree_sha: str, recipe: bytes) -> str:
    """Key cached web/out by the frontend tree and this build recipe, so a recipe fix rebuilds."""
    return hashlib.sha256(web_tree_sha.encode() + b"\0" + recipe).hexdigest()


def restore_web_out(web: Path, cache_dir: Path, web_tree_sha: str) -> bool:
    cached_out = cache_dir / "web-out"
    cached_sha = cache_dir / "web-out.sha256"
    if cached_out.is_dir() and cached_sha.is_file() and cached_sha.read_text().strip() == web_tree_sha:
        _move_cached_path(cached_out, web / "out")
        return True
    if cached_out.is_dir():
        shutil.rmtree(cached_out)
    cached_sha.unlink(missing_ok=True)
    return False


def save_web_out(web: Path, cache_dir: Path, web_tree_sha: str, web_out_ready: bool) -> None:
    if web_out_ready and (web / "out").is_dir():
        _move_cached_path(web / "out", cache_dir / "web-out")
        (cache_dir / "web-out.sha256").write_text(web_tree_sha + "\n")


_SCORER_PKG_REL = "compute/scorer/pkg/session-scorer.tar.gz"


def scorer_pkg_cache_key(scorer_tree_sha: str, recipe: bytes) -> str:
    """Key cached scorer package by compute/scorer + common workspace tree and this build recipe."""
    return hashlib.sha256(b"scorer\0" + scorer_tree_sha.encode() + b"\0" + recipe).hexdigest()


def restore_scorer_pkg(snapshot: Path, cache_dir: Path, cache_key: str) -> bool:
    cached_pkg = cache_dir / "scorer-pkg/session-scorer.tar.gz"
    cached_sha = cache_dir / "scorer-pkg.sha256"
    if cached_pkg.is_file() and cached_sha.is_file() and cached_sha.read_text().strip() == cache_key:
        dst = snapshot / _SCORER_PKG_REL
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(cached_pkg, dst)
        return True
    if (cache_dir / "scorer-pkg").is_dir():
        shutil.rmtree(cache_dir / "scorer-pkg")
    cached_sha.unlink(missing_ok=True)
    return False


def save_scorer_pkg(snapshot: Path, cache_dir: Path, cache_key: str, ready: bool) -> None:
    built_pkg = snapshot / _SCORER_PKG_REL
    if ready and built_pkg.is_file():
        dst = cache_dir / "scorer-pkg/session-scorer.tar.gz"
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(built_pkg, dst)
        (cache_dir / "scorer-pkg.sha256").write_text(cache_key + "\n")


REQUIRED_STATIC_ASSETS = ("maplibre-gl-worker.mjs", "maplibre-gl-shared.mjs")


def check_static_assets(out: Path) -> None:
    missing = [name for name in REQUIRED_STATIC_ASSETS if not (out / name).is_file()]
    if missing:
        raise RuntimeError(f"Static export is missing {', '.join(missing)}; map pages cannot load their worker")


def _excluded_static_export_file(rel: str) -> bool:
    name = rel.rsplit("/", 1)[-1]
    is_dev_mjs = name.endswith(".mjs") and (name.endswith("-dev.mjs") or "-dev." in name)
    return (
        is_dev_mjs
        or name.endswith(".ts")
        or (rel.startswith("_next/static/media/maplibre-gl-worker.") and rel.endswith(".mjs"))
    )


EARLY_HINTS_FILE = "early-hints.json"
STATIC_ASSETS_FILE = "static-assets.tar.gz"
STATIC_MANIFEST_FILE = "static-manifest.json"
STATIC_COMPRESSIBLE_EXTS = frozenset({".wasm", ".js", ".mjs", ".css", ".json", ".geojson", ".topojson", ".tsv", ".svg"})
STATIC_CONTENT_TYPES: dict[str, str] = {
    ".js": "application/javascript",
    ".mjs": "application/javascript",
    ".css": "text/css",
    ".json": "application/json",
    ".map": "application/json",
    ".geojson": "application/json",
    ".topojson": "application/json",
    ".svg": "image/svg+xml",
    ".png": "image/png",
    ".ico": "image/x-icon",
    ".woff2": "font/woff2",
    ".woff": "font/woff",
    ".txt": "text/plain; charset=utf-8",
    ".tsv": "text/tab-separated-values; charset=utf-8",
    ".wasm": "application/wasm",
}
_VERSIONED_DUCKDB_CORE = re.compile(r"duckdb/[^/]+/(?:duckdb-[^/]+|extensions/[^/]+/.+)")
# Chrome acts on at most a handful of 103 preloads usefully; past ~10 they compete with the HTML.
EARLY_HINTS_MAX_LINKS = 10
EARLY_HINTS_MAX_SCRIPTS = 6
EARLY_HINTS_MAX_BYTES = 4096
_HINT_HREF = re.compile(r"/(?!/)[A-Za-z0-9._~/%-]+")
_HINT_ROUTE = re.compile(r"/(?:[A-Za-z0-9_-]+(?:/[A-Za-z0-9_-]+)*)?")
_HINT_RESERVED = {"api", "auth", "fos", "_tick", "_flush", "_next", "duckdb", "geo"}


class _HeadResources(HTMLParser):
    """Collect the render-critical resources a Next static export declares in <head>."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.in_head = True
        self.styles: list[str] = []
        self.fonts: list[str] = []
        self.scripts: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if not self.in_head:
            return
        if tag == "body":
            self.in_head = False
            return
        attr = {name.lower(): value for name, value in attrs}
        if tag == "link":
            href = attr.get("href") or ""
            rel = (attr.get("rel") or "").lower().split()
            if not _HINT_HREF.fullmatch(href):
                return
            if "stylesheet" in rel and attr.get("media") in (None, "", "all"):
                crossorigin = "; crossorigin" if "crossorigin" in attr else ""
                self.styles.append(f"<{href}>; rel=preload; as=style{crossorigin}")
            elif "preload" in rel and attr.get("as") == "font":
                kind = attr.get("type") or ""
                type_param = f"; type={kind}" if re.fullmatch(r"font/[a-z0-9.+-]+", kind) else ""
                # Fonts are always fetched in CORS mode; without crossorigin the preload is wasted.
                self.fonts.append(f"<{href}>; rel=preload; as=font{type_param}; crossorigin")
        elif tag == "script":
            src = attr.get("src") or ""
            # Chrome ignores modulepreload in a 103, and nomodule scripts never run in modern browsers.
            if "nomodule" in attr or attr.get("type") not in (None, "", "text/javascript"):
                return
            if _HINT_HREF.fullmatch(src):
                crossorigin = "; crossorigin" if "crossorigin" in attr else ""
                self.scripts.append(f"<{src}>; rel=preload; as=script{crossorigin}")

    def handle_endtag(self, tag: str) -> None:
        if tag == "head":
            self.in_head = False


def _route_for(out: Path, page: Path) -> str:
    relative = page.relative_to(out).with_suffix("").as_posix()
    return "/" if relative == "index" else f"/{relative}"


def _duckdb_links(out: Path) -> list[str]:
    versions = sorted(path for path in (out / "duckdb").glob("*") if path.is_dir())
    if len(versions) != 1:
        raise RuntimeError("Static export must contain exactly one /duckdb/<version>/ directory")
    v2_worker = versions[0] / "duckdb-browser-eh.v2.worker.js"
    worker = v2_worker if v2_worker.is_file() else versions[0] / "duckdb-browser-eh.worker.js"
    wasm = versions[0] / "duckdb-eh.wasm"
    missing = [path.name for path in (worker, wasm) if not path.is_file()]
    if missing:
        raise RuntimeError(f"Static export is missing DuckDB assets: {', '.join(missing)}")
    hrefs = ["/" + path.relative_to(out).as_posix() for path in (worker, wasm)]
    if not all(_HINT_HREF.fullmatch(href) for href in hrefs):
        raise RuntimeError(f"Unsafe DuckDB asset path for early hints: {hrefs}")
    # DuckDB's own worker fetches both, and a worker never consumes a document preload, so a
    # preload is fetched unused (console warning). A prefetch only warms the HTTP cache that the
    # worker reads. Chrome ignores prefetch in a 103, so these go on the final response only.
    return [f"<{hrefs[0]}>; rel=prefetch", f"<{hrefs[1]}>; rel=prefetch"]


def _hints_size(links: list[str]) -> int:
    return sum(len("Link: ") + len(link) + 2 for link in links)


def extract_early_hints(out: Path, duckdb_routes: list[str]) -> dict[str, Any]:
    """Derive per-route 103 Link values from the exported HTML so hints always match the build.

    Order: stylesheets, the first boot scripts, fonts, then DuckDB's worker and wasm prefetches
    for routes that start the engine on load.
    """
    data_routes = set(duckdb_routes)
    duckdb: list[str] | None = None
    routes: dict[str, list[str]] = {}
    for page in sorted(out.rglob("*.html")):
        route = _route_for(out, page)
        if route == "/404" or any(part.startswith("_") for part in route.split("/")):
            continue
        if not _HINT_ROUTE.fullmatch(route) or route.split("/")[1] in _HINT_RESERVED:
            raise RuntimeError(f"Unsafe exported route for early hints: {route}")
        parser = _HeadResources()
        parser.feed(page.read_text())
        tail: list[str] = []
        if route in data_routes:
            if duckdb is None:
                duckdb = _duckdb_links(out)
            tail = duckdb
        styles = list(dict.fromkeys(parser.styles))
        fonts = list(dict.fromkeys(parser.fonts))
        room = EARLY_HINTS_MAX_LINKS - len(styles) - len(fonts) - len(tail)
        scripts = list(dict.fromkeys(parser.scripts))[: max(0, min(EARLY_HINTS_MAX_SCRIPTS, room))]
        links = [*[*styles, *scripts, *fonts][: EARLY_HINTS_MAX_LINKS - len(tail)], *tail]
        if _hints_size(links) > EARLY_HINTS_MAX_BYTES:
            raise RuntimeError(f"Early hints for {route} exceed {EARLY_HINTS_MAX_BYTES} bytes")
        # The front VCL emits one early_hints() argument per preload and needs at least two.
        if len(links) - len(tail) >= 2:
            routes[route] = links
    missing = sorted(data_routes - routes.keys())
    if missing:
        raise RuntimeError(f"Static export produced no early hints for {', '.join(missing)}")
    return {"version": 1, "routes": routes}


def render_early_hints(web: Path) -> bytes:
    policy = json.loads((web / "static-export-policy.json").read_text())
    hints = extract_early_hints(web / "out", policy["earlyHintsDuckdbRoutes"])
    return (json.dumps(hints, indent=2, sort_keys=True) + "\n").encode()


def _is_static_bucket_rel(rel: str) -> bool:
    return (
        rel.startswith("_next/static/")
        or rel.startswith("duckdb/")
        or rel.startswith("geo/")
        or rel.startswith("maplibre-gl-")
        or rel in {"favicon.ico", "fastly.svg"}
    )


def classify_static_object_key(rel: str, content_sha256: str) -> tuple[str, bool]:
    """Map a relative `web-out` static asset path to `(s3_key, is_immutable)`."""
    if not re.fullmatch(r"[a-f0-9]{16}(?:[a-f0-9]{48})?", content_sha256):
        raise ValueError("Static asset classification needs a lowercase hex content hash (16 or 64 chars)")
    if (
        not rel
        or rel.startswith("/")
        or "%" in rel
        or "\\" in rel
        or "//" in rel
        or any(part in {"", ".", ".."} for part in rel.split("/"))
    ):
        raise ValueError(f"Unsafe static asset path: {rel!r}")
    if not _is_static_bucket_rel(rel):
        raise ValueError(f"Path does not belong in the static bucket: {rel!r}")
    # next.config.ts hardcodes the static export build ID, so files under it are mutable per build.
    is_immutable = (rel.startswith("_next/static/") and not rel.startswith("_next/static/fla-static-build/")) or bool(
        _VERSIONED_DUCKDB_CORE.fullmatch(rel)
    )
    prefix = "static/immutable" if is_immutable else f"static/hash/{content_sha256[:16]}"
    return f"{prefix}/{rel}", is_immutable


def _cached_variant(raw: bytes, digest: str, cache_dir: Path, codec: str) -> bytes | None:
    target = cache_dir / f"{digest}.{codec}"
    if target.is_file():
        encoded = target.read_bytes()
    else:
        if codec == "gz":
            encoded = gzip.compress(raw, compresslevel=9, mtime=0)
        elif codec == "br":
            import brotli

            encoded = brotli.compress(raw, quality=11, lgwin=22)
        else:
            raise ValueError(f"Unsupported compression codec: {codec}")
        cache_dir.mkdir(parents=True, exist_ok=True)
        tmp = target.with_name(f"{target.name}.{os.getpid()}.tmp")
        tmp.write_bytes(encoded)
        os.replace(tmp, target)
    return encoded if len(encoded) < len(raw) else None


def _add_tar_bytes(archive: tarfile.TarFile, arcname: str, data: bytes) -> None:
    info = tarfile.TarInfo(name=arcname)
    info.size = len(data)
    info.mode = 0o644
    info.mtime = 0
    archive.addfile(info, io.BytesIO(data))


def package_static_assets(
    out: Path,
    build_sha: str,
    cache_dir: Path,
    pkg_dir: Path,
) -> tuple[bytes, bytes]:
    """Bundle non-HTML/non-RSC `web-out` files and `.br`/`.gz` variants into a tarball and manifest."""
    if not re.fullmatch(r"[a-f0-9]{40}", build_sha):
        raise ValueError("Static asset packaging needs a 40-character lowercase build SHA")
    pkg_dir.mkdir(parents=True, exist_ok=True)
    archive_path = pkg_dir / STATIC_ASSETS_FILE
    manifest_path = pkg_dir / STATIC_MANIFEST_FILE
    assets: list[dict[str, Any]] = []
    seen_archive_paths: set[str] = set()
    tmp_archive = archive_path.with_name(f"{archive_path.name}.{os.getpid()}.tmp")
    try:
        with tarfile.open(tmp_archive, mode="w:gz", compresslevel=1) as archive:
            for path in sorted(out.rglob("*")):
                if not path.is_file() or path.is_symlink():
                    continue
                rel = path.relative_to(out).as_posix()
                if not _is_static_bucket_rel(rel) or _excluded_static_export_file(rel):
                    continue
                ext = path.suffix.lower()
                if ext in {".html", ".txt"}:
                    continue
                raw = path.read_bytes()
                raw_sha = hashlib.sha256(raw).hexdigest()
                key, immutable = classify_static_object_key(rel, raw_sha)
                content_type = STATIC_CONTENT_TYPES.get(ext, "application/octet-stream")
                variants: dict[str, dict[str, Any]] = {}

                def _record(variant_name: str, obj_key: str, data: bytes, encoding: str | None) -> None:
                    arcname = f"objects/{obj_key}"
                    if arcname not in seen_archive_paths:
                        _add_tar_bytes(archive, arcname, data)
                        seen_archive_paths.add(arcname)
                    variants[variant_name] = {
                        "key": obj_key,
                        "archive_path": arcname,
                        "size": len(data),
                        "sha256": hashlib.sha256(data).hexdigest(),
                        "content_encoding": encoding,
                    }

                _record("identity", key, raw, None)
                if ext in STATIC_COMPRESSIBLE_EXTS:
                    gz = _cached_variant(raw, raw_sha, cache_dir, "gz")
                    if gz is not None:
                        _record("gzip", f"{key}.gz", gz, "gzip")
                    br = _cached_variant(raw, raw_sha, cache_dir, "br")
                    if br is not None:
                        _record("br", f"{key}.br", br, "br")
                assets.append(
                    {
                        "path": f"/{rel}",
                        "key": key,
                        "immutable": immutable,
                        "content_type": content_type,
                        "variants": variants,
                    }
                )
        os.replace(tmp_archive, archive_path)
    finally:
        tmp_archive.unlink(missing_ok=True)
    manifest = {"version": 1, "build_sha": build_sha, "assets": assets}
    manifest_bytes = (json.dumps(manifest, indent=2, sort_keys=True) + "\n").encode()
    manifest_path.write_bytes(manifest_bytes)
    return archive_path.read_bytes(), manifest_bytes


def restore_node_modules(web: Path, cache_dir: Path) -> None:
    lock_sha = hashlib.sha256((web / "package-lock.json").read_bytes()).hexdigest()
    cached_nm = cache_dir / "node_modules"
    cached_sha = cache_dir / "node_modules.sha256"
    web_nm = web / "node_modules"
    if cached_nm.is_dir() and cached_sha.is_file() and cached_sha.read_text().strip() == lock_sha:
        shutil.move(str(cached_nm), str(web_nm))
        _move_cached_path(cache_dir / "next-cache", web / ".next/cache")
        _move_cached_path(cache_dir / "tsconfig.tsbuildinfo", web / "tsconfig.tsbuildinfo")
        _move_cached_path(cache_dir / "duckdb", web / "public/duckdb")
        # The snapshot lacks gitignored files that postinstall copies into public/ (MapLibre's worker).
        subprocess.run(["npm", "run", "postinstall", "--if-present"], cwd=web, check=True)
        return
    for stale in (
        cached_nm,
        cache_dir / "next-cache",
        cache_dir / "tsconfig.tsbuildinfo",
        cache_dir / "duckdb",
    ):
        if stale.is_dir():
            shutil.rmtree(stale)
        elif stale.exists():
            stale.unlink()
    cached_sha.unlink(missing_ok=True)
    subprocess.run(
        ["npm", "ci", "--no-audit", "--no-fund", "--prefer-offline"],
        cwd=web,
        check=True,
    )
    cached_sha.write_text(lock_sha + "\n")


def save_web_caches(web: Path, cache_dir: Path, npm_ready: bool) -> None:
    cached_nm = cache_dir / "node_modules"
    web_nm = web / "node_modules"
    if npm_ready and web_nm.is_dir() and not cached_nm.exists():
        shutil.move(str(web_nm), str(cached_nm))
    if npm_ready:
        _move_cached_path(web / ".next/cache", cache_dir / "next-cache")
        _move_cached_path(web / "tsconfig.tsbuildinfo", cache_dir / "tsconfig.tsbuildinfo")
        _move_cached_path(web / "public/duckdb", cache_dir / "duckdb")


def prepare_static_export_tree(web: Path) -> None:
    """Prune server-only code and tests from the temporary STATIC_EXPORT=1 frontend."""
    policy = json.loads((web / "static-export-policy.json").read_text())
    for rel in policy["prunePaths"]:
        target = web / rel
        if target.is_dir():
            shutil.rmtree(target)
        elif target.is_file():
            target.unlink()
    # Next type-checks colocated tests even after the export policy removes their shared helpers.
    for directory, dirs, files in web.walk():
        dirs[:] = [name for name in dirs if name not in {"node_modules", ".next"}]
        for name in files:
            if name.endswith((".test.ts", ".test.tsx")):
                (directory / name).unlink()
    app_dir = web / "app"
    if app_dir.is_dir():
        for page_file in app_dir.rglob("*.tsx"):
            text = page_file.read_text()
            updated = re.sub(
                r"export\s+const\s+dynamic\s*=\s*['\"]force-dynamic['\"]",
                "export const dynamic = 'force-static'",
                text,
            )
            if updated != text:
                page_file.write_text(updated)


def build(root: Path, crate: str = "cloud") -> str:
    sha = frozen_source(root)
    runtime_rel = _runtime_dir(root)
    web_rel = "frontend"
    cache_dir = root / "target/release-cache"
    cache_dir.mkdir(parents=True, exist_ok=True)
    default_target = root / "compute/target"
    cargo_target = Path(os.environ.get("CARGO_TARGET_DIR", default_target)).resolve()
    asset_cache = (cache_dir / "precompressed").resolve()
    asset_cache.mkdir(parents=True, exist_ok=True)
    environment = dict(
        os.environ,
        STATIC_EXPORT="1",
        NEXT_PUBLIC_DEPLOYMENT_MODE="cloud",
        FLA_BUILD_SHA=sha,
        CARGO_TARGET_DIR=str(cargo_target),
        FLA_ASSET_CACHE_DIR=str(asset_cache),
    )
    environment.setdefault("CARGO_BUILD_JOBS", str(min(8, os.cpu_count() or 4)))
    if crate == "scorer":
        pkg_rel = "compute/scorer/pkg/session-scorer.tar.gz"
        crate_rel = "compute/scorer"
    else:
        pkg_rel = f"{runtime_rel}/pkg/fla.tar.gz"
        crate_rel = runtime_rel
    package = root / pkg_rel
    snapshot = cache_dir / "work"
    if snapshot.exists():
        shutil.rmtree(snapshot)
    snapshot.mkdir(parents=True, exist_ok=True)
    (snapshot / ".git").mkdir(exist_ok=True)
    web = snapshot / web_rel
    web_tree_parts = [git(root, "rev-parse", f"{sha}:{web_rel}")]
    if (root / "catalog_data").is_dir():
        web_tree_parts.append(git(root, "rev-parse", f"{sha}:catalog_data"))
    recipe_bytes = Path(__file__).read_bytes()
    web_out_key = web_out_cache_key(":".join(web_tree_parts), recipe_bytes)
    scorer_tree_parts = []
    for input_path in ("compute/scorer", "compute/common", "compute/Cargo.toml", "compute/Cargo.lock"):
        if (root / input_path).exists():
            scorer_tree_parts.append(f"{input_path}={git(root, 'rev-parse', f'{sha}:{input_path}')}")
    scorer_pkg_key = scorer_pkg_cache_key(":".join(scorer_tree_parts), recipe_bytes) if scorer_tree_parts else ""
    npm_ready = False
    web_out_ready = False
    scorer_pkg_ready = False
    early_hints: bytes | None = None
    static_archive_bytes: bytes | None = None
    static_manifest_bytes: bytes | None = None
    try:
        snapshot_sources(root, sha, snapshot)
        mtime_root = snapshot / "compute" if (snapshot / "compute").is_dir() else snapshot / crate_rel
        stabilize_mtimes(mtime_root, cache_dir / "source-mtimes.json")
        if crate != "scorer":
            if restore_web_out(web, cache_dir, web_out_key):
                web_out_ready = True
            else:
                restore_node_modules(web, cache_dir)
                npm_ready = True
                prepare_static_export_tree(web)
                if (web / "scripts/copy-duckdb-assets.mjs").is_file():
                    subprocess.run(
                        ["node", "scripts/copy-duckdb-assets.mjs"],
                        cwd=web,
                        env=environment,
                        check=True,
                    )
                subprocess.run(
                    ["npx", "next", "build"],
                    cwd=web,
                    env=environment,
                    check=True,
                )
                if (web / "out").is_dir():
                    stabilize_mtimes(web / "out", cache_dir / "web-out-mtimes.json")
                    web_out_ready = True
            check_static_assets(web / "out")
            early_hints = render_early_hints(web)
            static_archive_bytes, static_manifest_bytes = package_static_assets(
                web / "out",
                sha,
                asset_cache,
                package.parent,
            )
            subprocess.run(
                ["node", "scripts/check-static-budget.mjs", "out/dashboard.html"],
                cwd=web,
                env=environment,
                check=True,
            )
        if crate != "scorer" and (snapshot / "compute/scorer/fastly.toml").is_file():
            if scorer_pkg_key and restore_scorer_pkg(snapshot, cache_dir, scorer_pkg_key):
                scorer_pkg_ready = True
            else:
                subprocess.run(
                    ["fastly", "compute", "build", "--metadata-disable", "--non-interactive"],
                    cwd=snapshot / "compute/scorer",
                    env=environment,
                    check=True,
                )
                scorer_pkg_ready = (snapshot / _SCORER_PKG_REL).is_file()
            if (snapshot / "compute/scorer/pkg").is_dir():
                stabilize_mtimes(snapshot / "compute/scorer/pkg", cache_dir / "scorer-pkg-mtimes.json")
        subprocess.run(
            ["fastly", "compute", "build", "--metadata-disable", "--non-interactive"],
            cwd=snapshot / crate_rel,
            env=environment,
            check=True,
        )
        verify_source(root, sha)
        built = snapshot / pkg_rel
        if not built.is_file():
            raise RuntimeError(f"Fastly build did not produce {pkg_rel}")
        package.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(built, package)
    finally:
        if crate != "scorer":
            save_web_caches(web, cache_dir, npm_ready)
            save_web_out(web, cache_dir, web_out_key, web_out_ready)
            if scorer_pkg_key:
                save_scorer_pkg(snapshot, cache_dir, scorer_pkg_key, scorer_pkg_ready)
        shutil.rmtree(snapshot, ignore_errors=True)

    provenance = {
        "build_sha": sha,
        "package_sha256": hashlib.sha256(package.read_bytes()).hexdigest(),
    }
    hints_path = package.parent / EARLY_HINTS_FILE
    if early_hints is None:
        hints_path.unlink(missing_ok=True)
    else:
        hints_path.write_bytes(early_hints)
        provenance["early_hints_sha256"] = hashlib.sha256(early_hints).hexdigest()
    static_assets_path = package.parent / STATIC_ASSETS_FILE
    static_manifest_path = package.parent / STATIC_MANIFEST_FILE
    if static_archive_bytes is None or static_manifest_bytes is None:
        static_assets_path.unlink(missing_ok=True)
        static_manifest_path.unlink(missing_ok=True)
    else:
        provenance["static_assets_sha256"] = hashlib.sha256(static_archive_bytes).hexdigest()
        provenance["static_manifest_sha256"] = hashlib.sha256(static_manifest_bytes).hexdigest()
    (package.parent / "provenance.json").write_text(json.dumps(provenance) + "\n")
    print(json.dumps({"event": "release.built", **provenance}))
    return sha


def _resolve_root_from_file(file_path: str) -> Path:
    resolved = Path(file_path).resolve()
    if len(resolved.parents) >= 3 and resolved.parents[2].name == "compute":
        return resolved.parents[3]
    return resolved.parents[1]


def main(file_path: str | None = None) -> None:
    from backend.provision.wasm_deploy import verify_package_provenance

    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=["build", "verify", "deploy"])
    parser.add_argument("--name", default="fla")
    parser.add_argument("--crate", choices=["cloud", "scorer"], default="cloud")
    args = parser.parse_args()
    root = _resolve_root_from_file(file_path or __file__)
    runtime_rel = _runtime_dir(root)
    with Path("/tmp/fla-deploy.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if args.command == "build":
            build(root, crate=args.crate)
        if args.command in {"verify", "deploy"}:
            package = root / f"{runtime_rel}/pkg/fla.tar.gz"
            for artifact in (package, package.parent / "provenance.json"):
                if not artifact.is_file():
                    raise RuntimeError(
                        f"Missing release artifact: {artifact}; run make cloud-build from clean committed {_RELEASE_SOURCES} sources"
                    )
            try:
                provenance = verify_package_provenance(root, package, tree_paths=RELEASE_INPUTS, git_fn=git)
            except (
                OSError,
                ValueError,
                tarfile.TarError,
                subprocess.CalledProcessError,
            ) as error:
                error.add_note(
                    f"Commit or revert any {_RELEASE_SOURCES} changes, then run make cloud-build to create a fresh release artifact."
                )
                raise
            print(json.dumps({"event": "release.verified", **provenance}))
        if args.command == "deploy":
            cmd = [
                sys.executable,
                "infra/provision.py",
                "deploy",
                "--name",
                args.name,
                "--package",
                str(package),
            ]
            static_assets = package.parent / STATIC_ASSETS_FILE
            static_manifest = package.parent / STATIC_MANIFEST_FILE
            if static_assets.is_file() and static_manifest.is_file():
                cmd.extend(["--static-assets", str(static_assets), "--static-manifest", str(static_manifest)])
            subprocess.run(
                cmd,
                cwd=root / runtime_rel,
                check=True,
            )


if __name__ == "__main__":
    main()
