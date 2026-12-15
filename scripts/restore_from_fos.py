#!/usr/bin/env python3
"""Standalone CLI for High-Scale zero-DB cold-start restore from FOS."""

from __future__ import annotations

import argparse
import json
import os
import sys
from collections.abc import Sequence
from dataclasses import asdict

from backend.high_scale.cold_start_restore import restore_from_fos, scrub_secrets

_SECRET_VALUE_FLAGS = ("--fastly-api-key", "--fos-access-key", "--fos-secret-key")
_SECRET_FLAG_ERROR = "Error: secret-valued credential flags are not accepted; use environment variables instead."


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="restore_from_fos",
        description=(
            "Restore a brand-new High-Scale installation (empty Postgres & ClickHouse) "
            "from Fastly Object Storage (FOS). Credentials are read from environment variables."
        ),
    )
    parser.add_argument("--service-id", required=True, help="Fastly service ID to restore")
    parser.add_argument("--bucket", required=True, help="FOS bucket name")
    parser.add_argument("--region", required=True, help="FOS region (e.g. us-east-1)")
    parser.add_argument("--prefix", default="", help="Optional FOS base prefix for meta/dr_state.json")
    parser.add_argument(
        "--archive-prefix",
        default="high-scale/archive",
        help="FOS prefix for High-Scale archives (default: high-scale/archive)",
    )
    parser.add_argument(
        "--skip-serving-rebuild",
        action="store_true",
        help="Restore config, Postgres metadata, and archive manifests without rebuilding ClickHouse serving tables",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        dest="json_output",
        help="Emit compact JSON summary to stdout",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    raw_argv = list(argv) if argv is not None else sys.argv[1:]
    if any(arg == flag or arg.startswith(f"{flag}=") for arg in raw_argv for flag in _SECRET_VALUE_FLAGS):
        print(_SECRET_FLAG_ERROR, file=sys.stderr)
        return 2

    parser = build_parser()
    try:
        args = parser.parse_args(raw_argv)
    except SystemExit as exc:
        code = exc.code if isinstance(exc.code, int) else 2
        return code

    fastly_api_key = (os.getenv("FASTLY_API_KEY") or "").strip() or None
    if not fastly_api_key:
        print(
            "Error: provide FASTLY_API_KEY environment variable.",
            file=sys.stderr,
        )
        return 2

    secrets_to_hide = (fastly_api_key,)
    restore_serving_state = not args.skip_serving_rebuild

    from backend.core.metadata.base import closing_pg_pool, ensure_pg_schema

    with closing_pg_pool():
        if os.getenv("METADATA_DSN"):
            ensure_pg_schema()
        try:
            result = restore_from_fos(
                service_id=args.service_id,
                bucket=args.bucket,
                region=args.region,
                prefix=args.prefix,
                archive_prefix=args.archive_prefix,
                fastly_api_key=fastly_api_key,
                restore_serving_state=restore_serving_state,
            )
        except ValueError as exc:
            safe_msg = scrub_secrets(str(exc), secrets_to_hide)
            print(f"Error: {safe_msg}", file=sys.stderr)
            return 2
        except Exception as exc:
            safe_msg = scrub_secrets(str(exc), secrets_to_hide)
            print(f"Error ({type(exc).__name__}): {safe_msg}", file=sys.stderr)
            return 1

    payload = asdict(result)
    if args.json_output:
        print(json.dumps(payload, sort_keys=True))
    else:
        print(
            f"Restored service {result.service_id}: "
            f"dr_state={result.dr_state_restored}, "
            f"views={result.views_restored}, "
            f"alerts={result.alerts_restored}, "
            f"scoring_labels={result.scoring_labels_restored}, "
            f"audit_logs={result.audit_logs_restored}, "
            f"manifests={result.manifests_registered}"
        )
        for domain, info in result.domains_rebuilt.items():
            print(
                f"  domain={domain}: complete={info.get('full_rebuild_complete')}, "
                f"manifests={info.get('manifests_replayed')}, "
                f"rows={info.get('rows_replayed')}, "
                f"errors={len(info.get('errors') or ())}"
            )

    if restore_serving_state:
        incomplete = [
            domain for domain, info in result.domains_rebuilt.items() if not info.get("full_rebuild_complete", False)
        ]
        if incomplete:
            print(
                f"Error: serving rebuild incomplete for domain(s): {', '.join(sorted(incomplete))}",
                file=sys.stderr,
            )
            return 1

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
