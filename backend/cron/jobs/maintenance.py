"""Metadata cleanup cron job."""

from __future__ import annotations

import logging

from backend.cron.scheduler import (
    JOB_COLORS,
    RESET_COLOR,
    _display_label,
    _log_and_add_progress,
    cron_run,
    cron_task,
)

logger = logging.getLogger("backend.scheduler")


@cron_task("metadata_cleanup", job_name="metadata_cleanup")
def _run_metadata_cleanup(service_id: str) -> None:
    from backend import config as svcconfig
    from backend.core.fos_client import get_source_for_service
    from backend.core.metadata import cleanup_metadata
    from backend.cron.scheduler import dev_mode_no_crons
    from backend.utils.telemetry import should_defer_cron

    label = f"{JOB_COLORS.get('metadata_cleanup', '')}[metadata_cleanup]{RESET_COLOR}"
    if dev_mode_no_crons():
        logger.info("⏸️  %s %s: dev_mode_no_crons active, skipping metadata cleanup.", label, service_id)
        return
    src = get_source_for_service(service_id)
    if src is None or should_defer_cron("metadata_cleanup", service_id):
        return
    cfg = svcconfig.load_config(service_id) or {}
    retention = cfg.get("metadata_retention") or {}
    _display = _display_label(src, service_id)
    with cron_run(
        service_id,
        "metadata_cleanup",
        source=src,
        error_summary=lambda exc: f"cleanup failed: {exc}",
        finalize_duration=True,
        include_log_output=False,
        skip_log_prefix="metadata_cleanup",
    ) as run:
        if not run.ok:
            return
        run_id = run.run_id
        logger.info("🏎️  %s %s: Starting metadata cleanup.", label, _display)
        result = cleanup_metadata(
            service_id,
            retention,
            on_event=lambda ev: _log_and_add_progress(run_id, service_id, job_name="metadata_cleanup", event=ev),
            exact_usage_log_count=False,
        )
        total_deleted = sum(result["deleted"].values())
        summary_parts = [f"{t}={n}" for t, n in result["deleted"].items() if n]
        if total_deleted:
            vac_str = "yes" if result["vacuumed"] else "skipped (no deletions)"
            summary = f"Trimmed {total_deleted:,} rows ({', '.join(summary_parts)}). VACUUM={vac_str}."
            logger.info(
                "🧹 %s %s: deleted %d rows (%s) vacuumed=%s in %.2fs",
                label,
                _display,
                total_deleted,
                ", ".join(summary_parts),
                result["vacuumed"],
                result["duration_s"],
            )
        else:
            summary = "No rows older than retention windows."
            logger.info("🏁  %s %s: no rows to trim (took %.2fs)", label, _display, result["duration_s"])
        run.success(summary, rows_ingested=total_deleted)
        _log_and_add_progress(
            run_id, service_id, job_name="metadata_cleanup", event={"type": "done", "message": summary}
        )


@cron_task("hourly_rollup_seal", job_name="hourly_rollup_seal")
def _run_hourly_rollup_seal(service_id: str) -> None:
    """Seal settled and dirty hours into ``request_aggregates_1h_v2`` and Insights v2 rollups."""
    from backend.core.clickhouse import get_clickhouse_client
    from backend.cron.scheduler import dev_mode_no_crons
    from backend.high_scale.hourly_rollup import backfill_service

    if dev_mode_no_crons():
        return
    client = get_clickhouse_client()
    if client is None:
        return
    report = backfill_service(client, service_id, days=2, max_hours=4, apply=True)
    if report.rebuilt or report.aborted:
        logger.info(
            "[hourly_rollup_seal] %s: sealed=%d rebuilt=%d open=%d aborted=%d",
            service_id,
            len(report.sealed),
            len(report.rebuilt),
            len(report.open_or_unpublished),
            len(report.aborted),
        )
    _seal_insight_hourly_rollup(client, service_id)
    _sweep_settled_insight_hours(client, service_id)
    _cleanup_stale_insight_repair_generations(client, service_id)
    _seal_session_settled_rollup(client, service_id)
    _seal_network_hourly_rollup(client, service_id)
    _seal_performance_hourly_rollup(client, service_id)
    _seal_origin_hourly_rollup(client, service_id)
    _seal_cmcd_session_hourly_rollup(client, service_id)


def _cleanup_stale_insight_repair_generations(client: object, service_id: str) -> None:
    try:
        from backend.high_scale.insights.rollup_backfill import cleanup_stale_repair_generations

        report = cleanup_stale_repair_generations(client, service_id)  # type: ignore[arg-type]
        if report.repair_batches_pruned or report.marker_batches_pruned:
            logger.info(
                "[hourly_rollup_seal] %s: insight repair cleanup repair_batches=%d marker_batches=%d",
                service_id,
                report.repair_batches_pruned,
                report.marker_batches_pruned,
            )
    except Exception as exc:
        logger.warning("[hourly_rollup_seal] %s: insight repair cleanup failed: %s", service_id, exc)


def _seal_insight_hourly_rollup(client: object, service_id: str) -> None:
    try:
        from backend.high_scale.insights.rollup_backfill import seal_recent_hours
        from backend.high_scale.insights.rollup_migration import PostgresMigrationStore
        from backend.high_scale.postgres_control import PostgresControlPlane

        control = PostgresControlPlane()
        control.create_schema()
        repair_generation_factory = PostgresMigrationStore(control).next_repair_generation
        insight_report = seal_recent_hours(
            client,  # type: ignore[arg-type]
            service_id,
            days=1,
            skip_recent_hours=2,
            max_hours=4,
            repair_generation_factory=repair_generation_factory,
        )
        settled_compacted = int(getattr(insight_report, "settled_compacted", 0) or 0)
        if insight_report.rewritten or settled_compacted:
            logger.info(
                "[hourly_rollup_seal] %s: insights scanned=%d rewritten=%d clean=%d settled_compacted=%d",
                service_id,
                insight_report.scanned,
                insight_report.rewritten,
                insight_report.skipped_clean,
                settled_compacted,
            )
    except Exception as exc:
        logger.warning("[hourly_rollup_seal] %s: insight rollup seal failed: %s", service_id, exc)


def _sweep_settled_insight_hours(client: object, service_id: str) -> None:
    if not (callable(getattr(client, "execute", None)) and callable(getattr(client, "insert_rows", None))):
        return
    try:
        from backend.high_scale.insights.settled_rollup import sweep_dirty_settled_hours

        sweep_report = sweep_dirty_settled_hours(client, service_id, max_hours=4)  # type: ignore[arg-type]
        if (
            sweep_report.backlog
            or sweep_report.compacted
            or sweep_report.unpublished
            or sweep_report.aborted
            or sweep_report.failed
        ):
            logger.info(
                "[hourly_rollup_seal] %s: settled_sweep backlog=%d attempted=%d "
                "settled_compacted=%d clean=%d unpublished=%d aborted=%d failed=%d cooldown_skipped=%d",
                service_id,
                sweep_report.backlog,
                sweep_report.attempted,
                sweep_report.compacted,
                sweep_report.clean,
                sweep_report.unpublished,
                sweep_report.aborted,
                sweep_report.failed,
                sweep_report.cooldown_skipped,
            )
    except Exception as exc:
        logger.warning("[hourly_rollup_seal] %s: settled insight sweep failed: %s", service_id, exc)


def _seal_session_settled_rollup(client: object, service_id: str) -> None:
    try:
        from backend.core.clickhouse.constants import session_rollup_read_enabled, session_rollup_write_enabled
        from backend.high_scale.session_settled_rollup import backfill_settled_sessions

        if not (session_rollup_read_enabled() or session_rollup_write_enabled()):
            return
        sess_report = backfill_settled_sessions(
            client,  # type: ignore[arg-type]
            service_id,
            days=2,
            skip_recent_buckets=1,
            max_buckets=48,
            apply=True,
        )
        if sess_report.compacted or sess_report.joins_repaired or sess_report.aborted:
            logger.info(
                "[hourly_rollup_seal] %s: sessions settled=%d compacted=%d joins_repaired=%d incomplete=%d aborted=%d",
                service_id,
                len(sess_report.settled),
                len(sess_report.compacted),
                len(sess_report.joins_repaired),
                len(sess_report.incomplete),
                len(sess_report.aborted),
            )
    except Exception as exc:
        logger.warning("[hourly_rollup_seal] %s: session settled rollup seal failed: %s", service_id, exc)


def _seal_network_hourly_rollup(client: object, service_id: str) -> None:
    try:
        from backend.high_scale.network_hourly_rollup import backfill_network_hours

        net_report = backfill_network_hours(
            client,  # type: ignore[arg-type]
            service_id,
            days=1,
            max_hours=4,
            apply=True,
        )
        if net_report.rebuilt or net_report.aborted:
            logger.info(
                "[hourly_rollup_seal] %s: network sealed=%d rebuilt=%d open=%d aborted=%d",
                service_id,
                len(net_report.sealed),
                len(net_report.rebuilt),
                len(net_report.open_or_unpublished),
                len(net_report.aborted),
            )
    except Exception as exc:
        logger.warning("[hourly_rollup_seal] %s: network hourly rollup seal failed: %s", service_id, exc)


def _seal_performance_hourly_rollup(client: object, service_id: str) -> None:
    try:
        from backend.high_scale.performance_hourly_rollup import backfill_perf_hours

        perf_report = backfill_perf_hours(
            client,  # type: ignore[arg-type]
            service_id,
            days=1,
            max_hours=4,
            apply=True,
        )
        if perf_report.rebuilt or perf_report.aborted:
            logger.info(
                "[hourly_rollup_seal] %s: performance sealed=%d rebuilt=%d open=%d aborted=%d",
                service_id,
                len(perf_report.sealed),
                len(perf_report.rebuilt),
                len(perf_report.open_or_unpublished),
                len(perf_report.aborted),
            )
    except Exception as exc:
        logger.warning("[hourly_rollup_seal] %s: performance hourly rollup seal failed: %s", service_id, exc)


def _seal_origin_hourly_rollup(client: object, service_id: str) -> None:
    try:
        from backend.high_scale.origin_hourly_rollup import backfill_origin_hours

        origin_report = backfill_origin_hours(
            client,  # type: ignore[arg-type]
            service_id,
            days=1,
            max_hours=4,
            apply=True,
        )
        if origin_report.rebuilt or origin_report.aborted:
            logger.info(
                "[hourly_rollup_seal] %s: origin sealed=%d rebuilt=%d open=%d aborted=%d",
                service_id,
                len(origin_report.sealed),
                len(origin_report.rebuilt),
                len(origin_report.open_or_unpublished),
                len(origin_report.aborted),
            )
    except Exception as exc:
        logger.warning("[hourly_rollup_seal] %s: origin hourly rollup seal failed: %s", service_id, exc)


def _seal_cmcd_session_hourly_rollup(client: object, service_id: str) -> None:
    try:
        from backend.core.clickhouse.constants import cmcd_rollup_read_enabled, cmcd_rollup_write_enabled
        from backend.high_scale.cmcd_session_hourly_rollup import backfill_cmcd_session_hours

        if not (cmcd_rollup_read_enabled() or cmcd_rollup_write_enabled()):
            return
        cmcd_report = backfill_cmcd_session_hours(
            client,  # type: ignore[arg-type]
            service_id,
            days=1,
            max_hours=4,
            apply=True,
        )
        if cmcd_report.rebuilt or cmcd_report.aborted:
            logger.info(
                "[hourly_rollup_seal] %s: cmcd_session sealed=%d rebuilt=%d open=%d aborted=%d",
                service_id,
                len(cmcd_report.sealed),
                len(cmcd_report.rebuilt),
                len(cmcd_report.open_or_unpublished),
                len(cmcd_report.aborted),
            )
    except Exception as exc:
        logger.warning("[hourly_rollup_seal] %s: cmcd session hourly rollup seal failed: %s", service_id, exc)


__all__ = [
    "_run_hourly_rollup_seal",
    "_run_metadata_cleanup",
]
