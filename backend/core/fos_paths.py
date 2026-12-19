"""Canonical Fastly Object Storage (FOS) log path layouts and S3 list prefixes."""

from __future__ import annotations

from datetime import datetime

ANALYTICS_LOG_LAYOUT = "raw/request/year=%Y/month=%m/day=%d/hour=%H/minute=%M/"
RUM_LOG_LAYOUT = "raw/rum/year=%Y/month=%m/day=%d/hour=%H/minute=%M/"


def analytics_log_path() -> str:
    """Logging-endpoint ``path`` for the main analytics log stream."""
    return ANALYTICS_LOG_LAYOUT


def rum_log_path() -> str:
    """Logging-endpoint ``path`` for the RUM beacon log stream."""
    return RUM_LOG_LAYOUT


def minute_list_prefix(dt: datetime) -> str:
    """S3 LIST ``Prefix`` bounding exactly one closed minute of analytics logs."""
    return dt.strftime(ANALYTICS_LOG_LAYOUT)


def hour_list_prefix(dt: datetime) -> str:
    """S3 LIST ``Prefix`` bounding exactly one closed hour of analytics logs."""
    return dt.strftime("raw/request/year=%Y/month=%m/day=%d/hour=%H/")


def rum_minute_list_prefix(dt: datetime) -> str:
    """S3 LIST ``Prefix`` bounding exactly one closed minute of RUM beacon logs."""
    return dt.strftime(RUM_LOG_LAYOUT)
