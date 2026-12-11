import pytest

pytestmark = pytest.mark.no_postgres
from backend.core.catalog import FASTLY_LOG_LINE_DELIVER_MAX
from backend.core.vcl_generator import VclSafetyError, generate_log_format, generate_traceparent_vcl
from backend.provision.fastly_api import generate_capture_vcl


def test_traceparent_vcl():
    snippets = generate_traceparent_vcl()
    assert "req.http.traceparent !~" in snippets["recv"]
    assert 'randomstr(32, "0123456789abcdef")' in snippets["recv"]
    assert "bereq.http.traceparent = req.http.traceparent" in snippets["miss"]
    assert "bereq.http.traceparent = req.http.traceparent" in snippets["pass"]

    capture = generate_capture_vcl({"groups": ["A", "L"], "field_overrides": {"trace_id": True, "span_id": True}})
    assert "req.http.traceparent" in capture["recv"]
    assert "bereq.http.traceparent = req.http.traceparent" in capture["miss"]
    assert "bereq.http.traceparent = req.http.traceparent" in capture["pass"]


def test_pii_scrub_url():
    config = {
        "groups": ["A", "L"],
        "field_overrides": {"trace_id": True, "span_id": True},
        "pii_query_params": {"token": "scrub", "auth": "scrub", "password": "hmac"},
    }
    log_format = generate_log_format(config)
    assert len(log_format.encode("utf-8")) <= FASTLY_LOG_LINE_DELIVER_MAX
    assert 'querystring.filter(req.url, "token" + querystring.filtersep() + "auth")' in log_format
    assert "regsuball(" in log_format
    assert 'password=)[^&]+", "\\1REDACTED"' in log_format
    assert '"trace_id"' in log_format
    assert '"span_id"' in log_format


def test_pii_scrub_rejects_unsafe_param_name():
    with pytest.raises(VclSafetyError):
        generate_log_format({"groups": ["A"], "pii_query_params": {'bad"param': "scrub"}})
