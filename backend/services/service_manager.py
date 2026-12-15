"""Service configuration and enriched status manager."""

from __future__ import annotations

import contextvars
import threading
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import backend.utils.dir_size as _dir_size_mod
from backend import config as svcconfig
from backend.core import fos_client as _db
from backend.core.service_defaults import (
    DEFAULT_LOG_PERIOD_SECONDS,
    DEFAULT_SNAPSHOT_INTERVAL_MINUTES,
)
from backend.utils.bounded_cache import BoundedTTLCache
from backend.utils.bounded_cache import CacheRegistry as _CacheRegistry
from backend.utils.dir_size import (
    _DEFAULT_WALK_DIR_STATS,
    get_dir_stats_swr,
)
from backend.utils.dir_size import (
    _DIR_SIZE_CACHE as _shared_dir_size_cache,
)
from backend.utils.dir_size import (
    _DIR_STATS_CACHE as _shared_dir_stats_cache,
)
from backend.utils.dir_size import (
    _dir_size_lock as _shared_dir_size_lock,
)
from backend.utils.dir_size import (
    walk_dir_stats as _walk_dir_stats,
)

_DIR_STATS_TTL_SEC = 300.0
_dir_stats_cache: Any = BoundedTTLCache(maxsize=4096, ttl_seconds=_DIR_STATS_TTL_SEC)
_dir_stats_lock = _shared_dir_size_lock
_dir_stats_refresh_in_flight: set[str] = set()


def _get_dir_stats(path: str) -> tuple[int, int]:
    fn = (
        _dir_size_mod.walk_dir_stats if _dir_size_mod.walk_dir_stats is not _DEFAULT_WALK_DIR_STATS else _walk_dir_stats
    )
    return get_dir_stats_swr(
        path,
        stats_cache=_dir_stats_cache,
        size_cache=_shared_dir_size_cache,
        shared_stats_cache=_shared_dir_stats_cache,
        in_flight=_dir_stats_refresh_in_flight,
        lock=_dir_stats_lock,
        ttl=_DIR_STATS_TTL_SEC,
        walk_fn=fn,
        thread_cls=threading.Thread,
    )


def get_enriched_services(active_service_id: str | None = None) -> list[dict[str, Any]]:
    """Return all configured services enriched with status and database stats.

    Used by both /bootstrap and /services endpoints to ensure consistent representation.
    """
    configs = svcconfig.list_configs()
    name_map = svcconfig.refresh_all_service_names(configs)

    hs_row_counts: dict[str, int] = {}
    missing_row_count_sids = [
        sid
        for cfg in configs
        if (sid := cfg.get("service_id", "")) and not svcconfig.get_status(sid).get("local_rows", 0)
    ]
    if missing_row_count_sids:
        try:
            from backend.high_scale.dashboard import header_metrics as hs_header_metrics
            from backend.high_scale.ingest_controller import get_high_scale_service_registry

            registry = get_high_scale_service_registry()
            hs_targets = [(sid, hs) for sid in missing_row_count_sids if (hs := registry.resolve(sid)) is not None]

            def _fetch_hs_rows(sid: str, hs_svc: Any) -> tuple[str, int]:
                try:
                    hm = hs_header_metrics(hs_svc)
                    return sid, int((hm.get("request") or {}).get("total_rows") or 0)
                except Exception:
                    return sid, 0
                finally:
                    try:
                        from backend.core.metadata import pg_pool

                        pg_pool.release_thread_connection()
                    except Exception:
                        pass

            if len(hs_targets) > 1:
                with ThreadPoolExecutor(max_workers=min(4, len(hs_targets)), thread_name_prefix="svc-hm") as pool:
                    hs_row_counts = dict(
                        fut.result()
                        for fut in [
                            pool.submit(contextvars.copy_context().run, _fetch_hs_rows, sid, hs)
                            for sid, hs in hs_targets
                        ]
                    )
            elif hs_targets:
                sid0, hs0 = hs_targets[0]
                _, cnt0 = _fetch_hs_rows(sid0, hs0)
                hs_row_counts = {sid0: cnt0}
        except Exception:
            pass

    result = []
    for cfg in configs:
        sid = cfg.get("service_id", "")
        if not sid:
            continue
        name = name_map.get(sid, sid)

        src_dict = _db._source_from_config(cfg)
        _, cache_file_count = _get_dir_stats(_db._cache_dir(src_dict))

        prov = cfg.get("provisioning", {})
        cached_status = svcconfig.get_status(sid)
        cron_stats = cached_status.get("cron_stats", {})
        log_row_count = cached_status.get("local_rows", 0) or hs_row_counts.get(sid, 0)

        rum_val = cfg.get("rum")
        rum_dict: dict[str, Any] = rum_val if isinstance(rum_val, dict) else {}
        rum_lp = rum_dict.get("log_period")
        if rum_lp is None:
            rum_lp = cfg.get("rum_log_period")
        if rum_lp is not None:
            try:
                rum_lp = int(rum_lp)
            except (ValueError, TypeError):
                rum_lp = None

        raw_cron_sync = prov.get("cron_sync")
        if isinstance(raw_cron_sync, dict):
            cron_sync_out = {
                **raw_cron_sync,
                "snapshot_interval_minutes": svcconfig.resolve_snapshot_interval_minutes(cfg),
            }
        else:
            cron_sync_out = {
                "enabled": True,
                "interval_mins": 2,
                "log_enabled": True,
                "log_retention_days": 7,
                "delete_after": True,
                "snapshot_interval_minutes": DEFAULT_SNAPSHOT_INTERVAL_MINUTES,
            }

        result.append(
            {
                "service_id": sid,
                "name": name,
                "storage_mode": cfg.get("storage_mode", "cloud"),
                "log_period": cfg.get("log_period", DEFAULT_LOG_PERIOD_SECONDS),
                "fos_bucket": cfg.get("fos_bucket", ""),
                "fos_region": cfg.get("fos_region", ""),
                "cdn_url": src_dict.get("cdn_url", ""),
                "cdn_service_id": cfg.get("cdn_service_id", ""),
                "cache_file_count": cache_file_count,
                "log_row_count": log_row_count,
                "is_active": sid == active_service_id,
                "cron_stats": cron_stats,
                "status": cached_status,
                "cron_sync": cron_sync_out,
                "cron_ngwaf": prov.get(
                    "cron_ngwaf", {"interval_mins": 15, "log_enabled": True, "log_retention_days": 7}
                ),
                "ngwaf_workspace_id": cfg.get("ngwaf_workspace_id"),
                "logging_enabled": svcconfig.is_logging_enabled(cfg),
                "rum_enabled": svcconfig.is_rum_enabled(cfg),
                "rum": cfg.get("rum"),
                "rum_log_period": rum_lp,
                "cmcd_enabled": svcconfig.is_cmcd_enabled(cfg),
                "scoring_enabled": svcconfig.is_scoring_enabled(cfg),
                "active_log_field_ids": svcconfig.active_log_field_ids(cfg),
                "edge_only": svcconfig.is_edge_only(cfg),
            }
        )

    result.sort(key=lambda x: (not x["is_active"], x["name"].lower()))
    return result


_CacheRegistry.register("services.service_manager._dir_stats_cache", _dir_stats_cache)
_CacheRegistry.register("services.service_manager._dir_stats_refresh_in_flight", _dir_stats_refresh_in_flight)
