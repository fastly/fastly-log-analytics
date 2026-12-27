from datetime import UTC, datetime
from unittest.mock import patch

from backend.high_scale.insights.sql_queries import build_pk_time_sample_clause
from backend.high_scale.postgres_control import insights_hour_cache


def test_fix_a_sql_pk_ranges() -> None:
    b_start = datetime(2026, 12, 26, 0, tzinfo=UTC)
    w_start = datetime(2026, 12, 26, 12, tzinfo=UTC)
    w_end = datetime(2026, 12, 26, 13, tzinfo=UTC)

    w_span = (datetime(2026, 12, 26, 12, 30, tzinfo=UTC), datetime(2026, 12, 26, 13, tzinfo=UTC))
    clause = build_pk_time_sample_clause(
        w_stride=1,
        b_stride=1,
        window_start=w_start,
        window_end=w_end,
        window_rollup_span=w_span,
    )
    assert "intDiv" not in clause
    assert (
        "event_timestamp < {window_start:DateTime64(3)} OR ((event_timestamp >= toDateTime(1798286400, 'UTC') AND event_timestamp < toDateTime(1798288200, 'UTC')))"
        in clause
    )

    b_plan = ([(1798243200, 1798286400)], 1.0)
    clause2 = build_pk_time_sample_clause(
        w_stride=1,
        b_stride=1,
        baseline_start=b_start,
        window_start=w_start,
        window_end=w_end,
        baseline_sample_plan=b_plan,
        rollup_span=None,
        window_only=False,
    )
    assert "intDiv" not in clause2
    assert (
        "event_timestamp >= toDateTime(1798243200, 'UTC') AND event_timestamp < toDateTime(1798286400, 'UTC')"
        in clause2
    )


def test_fix_b_load_coverage_shapes_sig_from_row() -> None:
    row = (
        1798286400,
        False,
        120,
        "987654",
        datetime(2026, 12, 26, 12, tzinfo=UTC),
        120.0,
        1.0,
        None,
        7,
        3,
        120,
        None,
        "a,b,c",
    )

    class _FakeConn:
        def __enter__(self) -> "_FakeConn":
            return self

        def __exit__(self, *_args: object) -> None:
            return None

        def execute(self, _sql: str, _params: object) -> "_FakeConn":
            return self

        def fetchall(self) -> list[tuple[object, ...]]:
            return [row]

    class _FakePool:
        def connection(self, timeout: float = 2.0) -> _FakeConn:
            assert timeout > 0
            return _FakeConn()

    with (
        patch.object(insights_hour_cache, "is_postgres", return_value=True),
        patch.object(insights_hour_cache, "get_pg_pool", return_value=_FakePool()),
    ):
        loaded = insights_hour_cache.load_insights_hour_history("svc", 1, "request_facts", [1798286400])
    assert loaded[1798286400]["coverage_shapes_sig"] == "a,b,c"
