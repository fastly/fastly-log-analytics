from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock
from uuid import uuid4

import pytest

from backend.high_scale.ingest_controller import (
    INITIAL_SOURCE_CURSOR,
    TERMINAL_SOURCE_CURSOR_PREFIX,
    HighScaleWorkerCoordinator,
    S3SourceObjectLister,
)
from backend.high_scale.postgres_control import PostgresControlPlane

MIDNIGHT = datetime(2027, 1, 1, tzinfo=UTC)


class _Bucket:
    def __init__(self) -> None:
        self.keys: set[str] = set()
        self.requests: list[dict[str, Any]] = []
        self.fail_after: str | None = None
        self.on_list: Callable[[], None] | None = None

    def get_paginator(self, operation: str) -> _Bucket:
        assert operation == "list_objects_v2"
        return self

    def paginate(self, **request: Any) -> list[dict[str, Any]]:
        self.requests.append(request)
        after = request.get("StartAfter", "")
        if after == self.fail_after:
            raise OSError("LIST failed")
        if "ContinuationToken" in request:
            after = request["ContinuationToken"].removeprefix("opaque:")
        keys = sorted(k for k in self.keys if k.startswith(request["Prefix"]) and k > after)
        limit = request["PaginationConfig"]["PageSize"]
        assert 0 < limit <= 500
        page: dict[str, Any] = {"Contents": [{"Key": k, "ETag": '"e"', "Size": 1} for k in keys[:limit]]}
        if len(keys) > limit:
            page.update(IsTruncated=True, NextContinuationToken="opaque:" + keys[limit - 1])
        if self.on_list:
            callback, self.on_list = self.on_list, None
            callback()
        return [page]


class _Service:
    def __init__(self, domain: str, shard: str = "") -> None:
        self.domain = domain
        self.shard = shard
        self.sid = uuid4().hex
        self.bucket = _Bucket()
        self.reads: list[str] = []
        self.after_append: Callable[[], None] | None = None
        self.page_size = 500
        self.control = PostgresControlPlane()
        self.control.create_schema()
        self.owner = self.control.initialize_owner(self.sid, owner="high_scale", source_cursor=INITIAL_SOURCE_CURSOR)

    def key(self, minute: int, name: str) -> str:
        prefix = "request" if self.domain == "request" else "rum"
        dt = MIDNIGHT + timedelta(minutes=minute)
        return f"tenant/raw/{prefix}/{self.shard}{dt:year=%Y/month=%m/day=%d/hour=%H/minute=%M/}{name}"

    def checkpoint(self, key: str) -> None:
        self.control.advance_source_cursor(
            self.sid,
            TERMINAL_SOURCE_CURSOR_PREFIX + key,
            domain=self.domain,
            partition_id=self.shard or "default",
            expected_owner="high_scale",
            expected_owner_epoch=self.owner.owner_epoch,
        )

    def run(self, now: datetime = MIDNIGHT, *, interval: float = 0) -> Any:
        def read(service_id: str, domain: str, key: str) -> bytes:
            self.reads.append(key)
            return b"x"

        def append(**kwargs: Any) -> SimpleNamespace:
            keys = [s.object_key for s, _ in kwargs["sources_payloads"]]
            self.control.mark_sources_appended_batch(
                self.sid,
                keys,
                expected_owner_epoch=self.owner.owner_epoch,
                claim_tokens=kwargs["claim_tokens"],
                domain=self.domain,
                partition_id=self.shard or "default",
                next_cursor=kwargs["next_cursor"],
            )
            if self.after_append:
                callback, self.after_append = self.after_append, None
                callback()
            return SimpleNamespace(sources_count=len(keys))

        reader = MagicMock()
        reader.read_source_object.side_effect = read
        controller = MagicMock()
        controller.ingest_batch.side_effect = append
        coordinator = HighScaleWorkerCoordinator(
            lister=S3SourceObjectLister(self.bucket, bucket="test", prefix="tenant"),
            reader=reader,
            controller=controller,
            ownership=self.control,
            ledger=self.control,
            control_plane=self.control,
            worker_id=uuid4().hex,
            page_size=self.page_size,
            min_discovery_interval_seconds=interval,
        )

        def drain_queued() -> None:
            for _ in range(50):
                with self.control.transaction(read_only=True) as conn:
                    queued = conn.execute(
                        "SELECT 1 FROM high_scale_source_objects "
                        "WHERE service_id=%s AND domain=%s AND status='discovered' AND lease_until IS NULL LIMIT 1",
                        (self.sid, self.domain),
                    ).fetchone()
                if queued is None:
                    return
                drained = coordinator.run_page(
                    service_id=self.sid,
                    domain=self.domain,
                    partition_id=self.shard or "default",
                    partition_prefix=self.shard,
                    now=now,
                    skip_discovery=True,
                )
                if drained.processed == 0 and drained.missing == 0 and drained.duplicates == 0:
                    return

        try:
            result = coordinator.run_page(
                service_id=self.sid,
                domain=self.domain,
                partition_id=self.shard or "default",
                partition_prefix=self.shard,
                now=now,
            )
        finally:
            drain_queued()
        return result


@pytest.mark.parametrize("domain", ["request", "rum_vitals", "rum_errors"])
def test_continuous_arrivals_do_not_hide_late_keys_across_midnight(domain: str) -> None:
    service = _Service(domain)
    service.bucket.keys.add(service.key(-1, "z"))
    service.run(MIDNIGHT - timedelta(seconds=1))
    for i in range(3):
        service.bucket.keys.update({service.key(-1, f"a{i}"), service.key(0, f"b{i}")})
        result = service.run(MIDNIGHT + timedelta(seconds=15 * i))
        assert result.processed == 2
        assert result.next_cursor == TERMINAL_SOURCE_CURSOR_PREFIX + service.key(0, f"b{i}")
    assert sorted(service.reads) == sorted(service.bucket.keys)
    assert len(service.bucket.requests) <= 8


def test_recent_pagination_survives_restarts_and_rollover_without_stealing_forward_cursor() -> None:
    service = _Service("request", "shard=00/")
    service.checkpoint(service.key(-1, "z"))
    service.bucket.keys.update(service.key(-1, f"a{i:04}") for i in range(1001))
    service.bucket.keys.add(service.key(-1, "wrong").replace("shard=00", "shard=01"))
    for i in range(3):
        forward = service.key(i, "forward")
        service.bucket.keys.add(forward)
        result = service.run(MIDNIGHT + timedelta(minutes=i))
        assert result.next_cursor == TERMINAL_SOURCE_CURSOR_PREFIX + forward
        assert forward in service.reads
        assert len(service.bucket.requests) <= 2 * (i + 1)
    assert sorted(service.reads) == sorted(k for k in service.bucket.keys if "shard=00" in k)


def test_failed_recent_list_is_retried_without_losing_forward_progress() -> None:
    service = _Service("request")
    service.checkpoint(service.key(0, "z"))
    service.bucket.keys.update(service.key(0, f"a{i:04}") for i in range(501))
    service.bucket.keys.add(service.key(0, "z1"))
    service.run()
    service.bucket.fail_after = service.key(0, "a0499")
    service.bucket.keys.add(service.key(0, "z2"))
    with pytest.raises(OSError, match="LIST failed"):
        service.run()
    assert service.key(0, "z2") in service.reads
    service.bucket.fail_after = None
    service.run()
    assert sorted(service.reads) == sorted(service.bucket.keys)


def test_cross_pod_gate_does_not_relist_recent_range_on_forward_continuations() -> None:
    service = _Service("rum_vitals")
    service.checkpoint(service.key(-1, "z"))
    late = service.key(-1, "a")
    service.bucket.keys.add(late)
    service.bucket.keys.update(service.key(0, f"b{i:04}") for i in range(501))
    for _ in range(3):
        service.run(interval=60)
    assert sorted(service.reads) == sorted(service.bucket.keys)
    assert len(service.bucket.requests) == 3


@pytest.mark.parametrize("domain", ["request", "rum_vitals"])
@pytest.mark.parametrize("shard", ["", "shard=01/"])
def test_deep_sweep_recovers_keys_outside_recent_window(domain: str, shard: str) -> None:
    service = _Service(domain, shard)
    service.checkpoint(service.key(-1, "z"))
    ancient = service.key(-120, "old")
    service.bucket.keys.add(ancient)
    for i in range(12):
        service.bucket.keys.add(service.key(0, f"b{i:04}"))
        service.run()
    assert sorted(service.reads) == sorted(service.bucket.keys)


@pytest.mark.parametrize("domain", ["request", "rum_vitals"])
def test_busy_deep_page_also_discovers_recent_keys_without_rewriting_duplicates(domain: str) -> None:
    service = _Service(domain)
    service.bucket.keys.update(service.key(0, f"z{i:03}") for i in range(50))
    service.run()
    control = service.control
    with control.transaction(read_only=True) as conn:
        versions = conn.execute(
            "SELECT object_key, xmin::text FROM high_scale_source_objects WHERE service_id=%s ORDER BY object_key",
            (service.sid,),
        ).fetchall()
    previous = control.source_cursor_for(service.sid, domain)
    control.advance_source_cursor(
        service.sid,
        previous,
        domain=domain,
        expected_owner="high_scale",
        expected_owner_epoch=service.owner.owner_epoch,
        reinspection_cursor=INITIAL_SOURCE_CURSOR,
        forward_pages_since_reinspection=10,
    )
    service.bucket.keys.update(service.key(-10, f"x{i:03}") for i in range(501))
    late = service.key(0, "a")
    service.bucket.keys.add(late)
    service.bucket.requests.clear()
    with control.transaction() as conn:
        conn.execute(
            "UPDATE high_scale_source_cursors SET last_listed_at=clock_timestamp() - interval '15 seconds' "
            "WHERE service_id=%s AND domain=%s",
            (service.sid, domain),
        )
    service.run(interval=15)
    assert len(service.bucket.requests) == 2
    assert late in service.reads
    assert control.source_cursor_for(service.sid, domain) == previous
    sweep_cursor, pages = control.source_reinspection_state_for(service.sid, domain)
    assert sweep_cursor != INITIAL_SOURCE_CURSOR and pages == 0
    assert service.key(-10, "x499") in service.reads and service.key(-10, "x500") not in service.reads
    with control.transaction(read_only=True) as conn:
        assert (
            conn.execute(
                "SELECT object_key, xmin::text FROM high_scale_source_objects WHERE service_id=%s "
                "AND object_key = ANY(%s) ORDER BY object_key",
                (service.sid, [key for key, _ in versions]),
            ).fetchall()
            == versions
        )


def test_recent_checkpoint_rejects_stale_owner_and_superseded_slot() -> None:
    service = _Service("request")
    control = service.control
    first = control.acquire_recent_scan(service.sid, "request", partition_id="default", min_interval_seconds=0)
    second = control.acquire_recent_scan(service.sid, "request", partition_id="default", min_interval_seconds=0)
    assert first and second

    def advance(listed_at: datetime, epoch: int) -> None:
        control.advance_recent_scan(
            service.sid,
            "request",
            partition_id="default",
            listed_at=listed_at,
            cursor="stale",
            expected_owner="high_scale",
            expected_owner_epoch=epoch,
        )

    with pytest.raises(ValueError, match="owner epoch"):
        advance(second[1], service.owner.owner_epoch + 1)
    advance(first[1], service.owner.owner_epoch)
    latest = control.acquire_recent_scan(service.sid, "request", partition_id="default", min_interval_seconds=0)
    assert latest and latest[0] == INITIAL_SOURCE_CURSOR


@pytest.mark.parametrize("domain", ["request", "rum_vitals"])
def test_deep_sweep_wraps_despite_more_than_one_page_of_growth_per_interval(domain: str) -> None:
    service = _Service(domain)
    service.page_size = 2
    service.bucket.keys.update(service.key(-30, k) for k in ("b", "c", "d"))
    service.checkpoint(service.key(-30, "d"))
    for _ in range(11):
        service.run()
    late = service.key(-30, "a")
    service.bucket.keys.add(late)
    for i in range(22):
        service.bucket.keys.add(service.key(-20, f"growing-{i:03}"))
        service.run()
    assert late in service.reads


@pytest.mark.parametrize("legacy", [True, False])
def test_deleted_end_of_continuation_does_not_pin_cursor_or_sweep_count(legacy: bool) -> None:
    service = _Service("request")
    service.page_size = 2
    keys = [service.key(-5, key) for key in ("a", "b", "c")]
    service.bucket.keys.update(keys)
    service.run()
    if legacy:
        service.control.advance_source_cursor(
            service.sid,
            "opaque:" + keys[1],
            domain=service.domain,
            expected_owner="high_scale",
            expected_owner_epoch=service.owner.owner_epoch,
        )
    service.bucket.keys.remove(keys[2])
    service.run()
    assert service.control.source_reinspection_state_for(service.sid, service.domain)[1] == 2
    cursor = service.control.source_cursor_for(service.sid, service.domain)
    assert cursor == (INITIAL_SOURCE_CURSOR if legacy else TERMINAL_SOURCE_CURSOR_PREFIX + keys[1])
    service.bucket.keys.add(keys[2])
    service.run()
    service.run()
    assert service.reads == keys


@pytest.mark.parametrize("stage", ["append", "list"])
@pytest.mark.parametrize("shard", ["", "shard=00/"])
def test_slow_worker_never_overwrites_newer_pod_progress(stage: str, shard: str) -> None:
    service = _Service("request", shard)
    first = service.key(-4, "a")
    latest = service.key(-4, "z")
    service.bucket.keys.add(first)

    def other_worker() -> None:
        service.bucket.keys.add(latest)
        service.run()

    if stage == "append":
        service.after_append = other_worker
    else:
        service.bucket.on_list = other_worker
    service.run()
    final = service.control.source_cursor_for(service.sid, "request", partition_id=shard or "default")
    assert final == TERMINAL_SOURCE_CURSOR_PREFIX + latest
    assert sorted(service.reads) == [first, latest]
