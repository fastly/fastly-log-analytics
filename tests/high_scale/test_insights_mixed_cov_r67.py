from datetime import UTC, datetime

from backend.high_scale.insights.sql_queries import build_pk_time_sample_clause

UTC = UTC


def test_fix_a_sql_pk_ranges():
    # b_full_unsampled
    b_start = datetime(2026, 12, 26, 0, tzinfo=UTC)
    w_start = datetime(2026, 12, 26, 12, tzinfo=UTC)
    w_end = datetime(2026, 12, 26, 13, tzinfo=UTC)

    # 1. w_stride == 1, window_rollup_span is given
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

    # 2. b_full_unsampled (weight <= 1.0) emits PK ranges if b_plan_windows is not empty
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
