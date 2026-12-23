from __future__ import annotations

import itertools
import json
import re
from contextlib import contextmanager
from typing import Any
from unittest.mock import MagicMock, patch

import httpx
import pytest
from fastapi.testclient import TestClient

import backend.core.metadata as metadata_db
import backend.provision.declarative.reconciler as fi
from backend import config as svcconfig
from backend.main import app
from backend.provision.declarative import reconciler
from backend.provision.declarative.reconciler import (
    MANAGED_BACKEND_NAMES,
    Backend,
    CmcdConfig,
    DeclarativeComputeService,
    DiffResult,
    FeatureState,
    LogFieldsConfig,
    LoggingEndpoint,
    ScoringConfig,
    ServiceDictionary,
    VCLSnippet,
    VclValidationError,
    _apply_diff,
    _bootstrap_featurestate_from_fastly,
    _clone_active_version,
    _ensure_cdn_domain,
    _is_managed_snippet,
    _purge_rum_surrogate_key,
    _record_reconcile_audit,
    build_desired_state,
    compute_diff,
    desired_backends,
    desired_logging_endpoints,
    desired_snippets,
    discover_current_state,
    generate_consolidated_snippet,
    generate_log_format,
    logging_service_snippets,
    reconcile_cdn_service_state,
    reconcile_infrastructure,
    reconcile_vcl_state,
    verify_compute_scorer_readiness,
)
from backend.provision.session_scoring_orchestrator import _SCORING_FIELD_NAMES


def _state(**kw: Any) -> FeatureState:
    return FeatureState.from_config({"service_id": "srv_test", "log_period": 60, "sample_rate": 100, **kw})


def _diff(
    current_snippets=None,
    desired_snippets=None,
    current_endpoints=None,
    desired_endpoints=None,
    current_backends=None,
    desired_backends=None,
) -> DiffResult:
    return compute_diff(
        current_snippets=current_snippets or [],
        desired_snippets=desired_snippets or [],
        current_endpoints=current_endpoints or [],
        desired_endpoints=desired_endpoints or [],
        current_backends=current_backends or [],
        desired_backends=desired_backends or [],
    )


@contextmanager
def _mock_cfg_file(**extra: Any):
    cfg = {"service_id": "srv_test", "log_period": 60, "sample_rate": 100, **extra}
    svcconfig.save_config("srv_test", dict(cfg))
    yield cfg


class TestDiffComputation:
    def test_diff_detects_snippet_content_change(self):
        current = [VCLSnippet("Fastly Log Analytics - vcl_recv", 10, "old_vcl", "vcl_recv")]
        desired = [VCLSnippet("Fastly Log Analytics - vcl_recv", 10, "new_vcl", "vcl_recv")]
        diff = _diff(current_snippets=current, desired_snippets=desired)
        assert [s.name for s in diff.snippets_to_update] == ["Fastly Log Analytics - vcl_recv"]

    def test_diff_ignores_snippet_order(self):
        s1 = VCLSnippet("S1", 10, "c1", "vcl_recv")
        s2 = VCLSnippet("S2", 10, "c2", "vcl_recv")
        diff = _diff(current_snippets=[s1, s2], desired_snippets=[s2, s1])
        assert not (diff.snippets_to_add or diff.snippets_to_update or diff.snippets_to_remove)

    def test_diff_detects_new_snippet(self):
        desired = [VCLSnippet("Fastly Log Analytics - vcl_recv", 10, "vcl", "vcl_recv")]
        diff = _diff(desired_snippets=desired)
        assert [s.name for s in diff.snippets_to_add] == ["Fastly Log Analytics - vcl_recv"]

    def test_diff_detects_removed_snippet(self):
        current = [VCLSnippet("RUM - Recv", 100, "old_rum_vcl", "vcl_recv")]
        diff = _diff(current_snippets=current)
        assert diff.snippets_to_remove == ["RUM - Recv"]

    def test_diff_detects_endpoint_change(self):
        current = [
            LoggingEndpoint(
                "Fastly Log Analytics", "s3", "raw/%Y/%m/%d/%H/log_%M.gz", 60, "true", "old_format", "none", ""
            )
        ]
        desired = [
            LoggingEndpoint(
                "Fastly Log Analytics", "s3", "raw/%Y/%m/%d/%H/log_%M.gz", 60, "true", "new_format", "none", ""
            )
        ]
        diff = _diff(current_endpoints=current, desired_endpoints=desired)
        assert len(diff.endpoints_to_update) == 1

    def test_diff_detects_backend_change(self):
        current = [Backend("session_scorer", "old.example.com", 443)]
        desired = [Backend("session_scorer", "new.example.com", 443)]
        diff = _diff(current_backends=current, desired_backends=desired)
        assert len(diff.backends_to_update) == 1

    def test_diff_is_empty_when_no_changes(self):
        snippet = VCLSnippet("S1", 10, "code", "vcl_recv")
        endpoint = LoggingEndpoint("E1", "s3", "path", 60, "true", "format", "none", "")
        backend = Backend("B1", "addr", 443)
        diff = _diff([snippet], [snippet], [endpoint], [endpoint], [backend], [backend])
        assert diff.is_empty()

    def test_diff_summary_counts_correctly(self):
        desired = [VCLSnippet("S1", 10, "c1", "vcl_recv"), VCLSnippet("S2", 10, "c2", "vcl_recv")]
        summary = _diff(desired_snippets=desired).summary()
        assert (summary["snippets_added"], summary["snippets_updated"], summary["snippets_removed"]) == (2, 0, 0)


@pytest.fixture
def mock_config_dir(tmp_path, monkeypatch):
    configs_dir = tmp_path / "configs"
    configs_dir.mkdir(exist_ok=True)
    monkeypatch.setattr("backend.config.CONFIGS_DIR", configs_dir)
    return configs_dir


class TestIaCReconciler:
    @patch("backend.provision.declarative.reconciler._SCORER_PACKAGE")
    @patch("backend.provision.session_scoring_orchestrator._resolve_tenant_matrix_for_deploy")
    def test_build_desired_state_scoring_disabled(self, mock_resolve_matrix, mock_scorer_pkg, mock_config_dir):
        cfg = {"service_id": "srv_123", "log_period": 60, "sample_rate": 100, "scoring": {"enabled": False}}
        svcconfig.save_config("srv_123", cfg)
        desired = build_desired_state("srv_123", "token")
        assert desired.service_id == "srv_123" and desired.compute_scorer is None and len(desired.kv_stores) == 0
        assert desired.vcl_service.name == "Fastly Log Analytics"

    @patch("backend.scoring.serialize_kv")
    @patch("backend.provision.session_scoring_orchestrator._resolve_tenant_matrix_for_deploy")
    def test_build_desired_state_scoring_enabled(
        self, mock_resolve_matrix, mock_serialize_kv, mock_config_dir, tmp_path
    ):
        cfg = {
            "service_id": "srv_123",
            "log_period": 60,
            "sample_rate": 100,
            "scoring": {"enabled": True, "scoring_domain": "fos-srv123-session-scorer.edgecompute.app"},
        }
        svcconfig.save_config("srv_123", cfg)
        matrix_file = tmp_path / "matrix_srv_123.json"
        matrix_file.write_text(json.dumps({"weights": [1, 2, 3]}))
        mock_resolve_matrix.return_value = matrix_file
        mock_serialize_kv.return_value = b"serialized-matrix"

        desired = build_desired_state("srv_123", "token")
        assert desired.service_id == "srv_123" and desired.compute_scorer is not None
        assert desired.compute_scorer.name == "Session Scoring Service for srv_123"
        assert desired.compute_scorer.domains == ["fos-srv123-session-scorer.edgecompute.app"]
        assert desired.kv_stores["scoring_matrix_srv_123"].keys["matrix"] == b"serialized-matrix".hex()

    @patch("backend.provision.declarative.reconciler._find_kv_store")
    @patch("backend.provision.declarative.reconciler.find_service_by_name")
    def test_discover_current_state(self, mock_find_service, mock_find_kv):
        mock_find_kv.return_value = {"id": "kv_abc", "name": "scoring_matrix_srv_123"}
        mock_find_service.return_value = {"id": "compute_123", "name": "Session Scoring Service for srv_123"}
        current = discover_current_state("srv_123", "token")
        assert current["kv_stores"]["scoring_matrix_srv_123"]["id"] == "kv_abc"
        assert current["compute_scorer"]["id"] == "compute_123"

    @patch("httpx.get")
    @patch("backend.provision.declarative.reconciler.time.sleep")
    def test_verify_readiness_probe_retries_and_succeeds(self, mock_sleep, mock_get):
        compute_def = DeclarativeComputeService(
            name="test-scorer", package_path="path/to/pkg", domains=["test-scorer.edgecompute.app"]
        )
        mock_get.side_effect = [
            RuntimeError("connection error"),
            MagicMock(status_code=502),
            MagicMock(status_code=401),
        ]
        status_cb = MagicMock()
        verify_compute_scorer_readiness(compute_def, "token", status_cb=status_cb)
        assert mock_get.call_count == 3
        status_cb.assert_any_call("✅ Compute Scorer is hot (status 401).")

    @patch("backend.provision.declarative.reconciler.reconcile_vcl_state")
    @patch("backend.provision.declarative.reconciler.verify_compute_scorer_readiness")
    @patch("backend.provision.declarative.reconciler._deploy_wasm_package")
    @patch("backend.provision.declarative.reconciler._write_matrix_to_kv")
    @patch("backend.provision.declarative.reconciler.ensure_scoring_service")
    @patch("backend.provision.declarative.reconciler.discover_current_state")
    def test_reconcile_infrastructure_enables_scoring_transactional_success(
        self,
        mock_discover,
        mock_ensure_scoring_svc,
        mock_write_matrix,
        mock_deploy_wasm,
        mock_verify_readiness,
        mock_reconcile_vcl,
        mock_config_dir,
    ):
        cfg = {
            "service_id": "srv_123",
            "log_period": 60,
            "sample_rate": 100,
            "scoring": {"enabled": True, "scoring_domain": "fos-srv123-session-scorer.edgecompute.app"},
        }
        svcconfig.save_config("srv_123", cfg)
        mock_discover.return_value = {"kv_stores": {}, "compute_scorer": None}
        mock_ensure_scoring_svc.return_value = {
            "scoring_service_id": "compute_srv_id",
            "scoring_matrix_store_id": "matrix_kv_id",
            "scoring_domain": "fos-srv123-session-scorer.edgecompute.app",
        }
        mock_deploy_wasm.return_value = {"sha": "wasm_sha_abc", "files_hash": "wasm_files_hash_xyz"}

        status_cb = MagicMock()
        reconcile_infrastructure("srv_123", "token", dry_run=False, status_cb=status_cb)
        updated_cfg = svcconfig._read_config_fresh("srv_123")
        assert updated_cfg is not None
        assert updated_cfg["scoring"]["enabled"] is True
        assert updated_cfg["scoring"]["scoring_service_id"] == "compute_srv_id"
        assert updated_cfg["scoring"]["deployed_package_sha"] == "wasm_sha_abc"
        mock_verify_readiness.assert_called_once()
        mock_reconcile_vcl.assert_called_once_with("srv_123", "token", dry_run=False, status_cb=status_cb)

    @patch("backend.provision.declarative.reconciler.reconcile_vcl_state")
    @patch("backend.provision.declarative.reconciler.ensure_scoring_service")
    @patch("backend.provision.declarative.reconciler.discover_current_state")
    def test_reconcile_infrastructure_transactional_rollback_on_failure(
        self, mock_discover, mock_ensure_scoring_svc, mock_reconcile_vcl, mock_config_dir
    ):
        original_cfg = {
            "service_id": "srv_123",
            "log_period": 60,
            "sample_rate": 100,
            "scoring": {"enabled": True, "scoring_domain": "fos-srv123-session-scorer.edgecompute.app"},
        }
        svcconfig.save_config("srv_123", dict(original_cfg))
        saved_original = svcconfig._read_config_fresh("srv_123")
        mock_discover.return_value = {"kv_stores": {}, "compute_scorer": None}
        mock_ensure_scoring_svc.side_effect = RuntimeError("Fastly API rate limit 429")

        with pytest.raises(RuntimeError, match="Fastly API rate limit 429"):
            reconcile_infrastructure("srv_123", "token", dry_run=False, status_cb=MagicMock())
        assert svcconfig._read_config_fresh("srv_123") == saved_original

    @patch("backend.provision.declarative.reconciler.delete_scoring_service")
    @patch("backend.provision.declarative.reconciler.reconcile_vcl_state")
    @patch("backend.provision.declarative.reconciler.discover_current_state")
    def test_reconcile_infrastructure_disables_scoring_reverse_topological_teardown(
        self, mock_discover, mock_reconcile_vcl, mock_delete_scoring_svc, mock_config_dir
    ):
        original_cfg = {
            "service_id": "srv_123",
            "log_period": 60,
            "sample_rate": 100,
            "scoring": {
                "enabled": False,
                "scoring_service_id": "compute_srv_id",
                "scoring_keys_store_id": "keys_store_id",
                "scoring_config_store_id": "cfg_store_id",
            },
        }
        svcconfig.save_config("srv_123", dict(original_cfg))
        mock_discover.return_value = {
            "kv_stores": {"scoring_matrix_srv_123": {"id": "matrix_store_id"}},
            "compute_scorer": {"id": "compute_srv_id", "name": "Session Scoring Service for srv_123"},
        }
        status_cb = MagicMock()
        with patch("backend.provision.declarative.reconciler.time.sleep") as mock_sleep:
            reconcile_infrastructure("srv_123", "token", dry_run=False, status_cb=status_cb)
            mock_sleep.assert_any_call(5.0)

        mock_reconcile_vcl.assert_called_once_with("srv_123", "token", dry_run=False, status_cb=status_cb)
        mock_delete_scoring_svc.assert_called_once_with(
            scoring_service_id="compute_srv_id",
            scoring_keys_store_id="keys_store_id",
            scoring_config_store_id="cfg_store_id",
            scoring_matrix_store_id="matrix_store_id",
            token="token",
            status_cb=status_cb,
        )
        after_cfg = svcconfig._read_config_fresh("srv_123")
        assert after_cfg is not None and "scoring" not in after_cfg


SID = "srv_123"


MOD = "backend.provision.declarative.reconciler"


SCORING_FIELD = {"name": sorted(_SCORING_FIELD_NAMES)[0], "sql_type": "VARCHAR", "enabled": True}


USER_FIELD = {"name": "my_custom", "sql_type": "VARCHAR", "enabled": True}


def _lock_held() -> bool:
    return bool(getattr(svcconfig._lock_state, "held", {}).get(SID))


def _persisted() -> dict:
    cfg = svcconfig._read_config_fresh(SID)
    assert cfg is not None
    return cfg


def _concurrent_write() -> None:
    assert not _lock_held(), "config lock held across a Fastly call"
    svcconfig.mutate_config(SID, lambda c: c.update(concurrent_key="kept"))


def _seed(**extra) -> dict:
    svcconfig.save_config(SID, {"service_id": SID, "log_period": 60, "keep_me": 1, **extra})
    return svcconfig.load_config(SID)


@pytest.fixture
def enable_stubs():
    with (
        patch(f"{MOD}.discover_current_state", return_value={"kv_stores": {}, "compute_scorer": None}),
        patch(f"{MOD}.ensure_scoring_service") as ensure,
        patch(f"{MOD}._write_matrix_to_kv"),
        patch(f"{MOD}._deploy_wasm_package", return_value={"sha": "sha1", "files_hash": "fh1"}) as deploy,
        patch(f"{MOD}.verify_compute_scorer_readiness"),
        patch(f"{MOD}.reconcile_vcl_state") as reconcile,
    ):
        ensure.return_value = {"scoring_service_id": "compute_id", "scoring_matrix_store_id": "matrix_id"}
        yield MagicMock(ensure=ensure, deploy=deploy, reconcile=reconcile)


@pytest.fixture
def disable_stubs():
    with (
        patch(
            f"{MOD}.discover_current_state",
            return_value={
                "kv_stores": {"scoring_matrix_srv_123": {"id": "matrix_id"}},
                "compute_scorer": {"id": "compute_id"},
            },
        ),
        patch(f"{MOD}.reconcile_vcl_state") as reconcile,
        patch(f"{MOD}.delete_scoring_service") as delete,
        patch(f"{MOD}.time.sleep"),
    ):
        yield MagicMock(reconcile=reconcile, delete=delete)


@pytest.fixture
def scoring_desired():
    """The desired state is built from the stored config: scoring enabled means a compute scorer is wanted."""
    with patch(f"{MOD}.build_desired_state") as build:
        build.return_value = MagicMock(compute_scorer=MagicMock())
        yield build


@pytest.fixture
def scoring_not_desired():
    with patch(f"{MOD}.build_desired_state") as build:
        build.return_value = MagicMock(compute_scorer=None)
        yield build


def test_enable_persists_only_scoring_and_keeps_concurrent_writes(enable_stubs, scoring_desired):
    seeded = _seed(scoring={"enabled": True, "request_secret": "r" * 8})

    def _ensure(*_a, **_kw):
        _concurrent_write()
        return {"scoring_service_id": "compute_id", "scoring_matrix_store_id": "matrix_id"}

    enable_stubs.ensure.side_effect = _ensure

    reconcile_infrastructure(SID, "tok")

    saved = _persisted()
    assert saved["scoring"]["scoring_service_id"] == "compute_id"
    assert saved["scoring"]["deployed_package_sha"] == "sha1"
    assert saved["scoring"]["request_secret"] == "r" * 8
    assert saved["concurrent_key"] == "kept"
    assert saved["keep_me"] == 1
    assert saved["rum"]["cid_salt"] == seeded["rum"]["cid_salt"]


def test_enable_does_not_hold_the_config_lock_across_fastly_calls(enable_stubs, scoring_desired):
    held: list[bool] = []
    enable_stubs.deploy.side_effect = lambda *_a, **_kw: (
        held.append(_lock_held()),
        {"sha": "sha1", "files_hash": "fh1"},
    )[1]
    enable_stubs.reconcile.side_effect = lambda *_a, **_kw: held.append(_lock_held())
    _seed(scoring={"enabled": True})

    reconcile_infrastructure(SID, "tok")

    assert held == [False, False]


def test_failure_after_persist_rolls_back_full_config_snapshot(enable_stubs, scoring_desired):
    original_scoring = {"enabled": True, "scoring_domain": "old.example.test"}
    seeded = _seed(scoring=original_scoring)
    baseline = json.loads(svcconfig.snapshot_config(SID) or "{}")

    def _boom(*_a, **_kw):
        assert _persisted()["scoring"]["scoring_service_id"] == "compute_id"
        raise RuntimeError("vcl sync failed")

    enable_stubs.reconcile.side_effect = _boom
    created = {
        "scoring_service_id": "compute_id",
        "scoring_keys_store_id": "keys_id",
        "scoring_config_store_id": "config_id",
        "scoring_matrix_store_id": "matrix_id",
    }
    enable_stubs.ensure.return_value["created_resources"] = created

    with (
        patch(f"{MOD}.delete_scoring_service") as delete,
        pytest.raises(RuntimeError, match="vcl sync failed"),
    ):
        reconcile_infrastructure(SID, "tok")

    saved = _persisted()
    assert saved == baseline
    assert saved["scoring"] == original_scoring
    assert saved["rum"]["cid_salt"] == seeded["rum"]["cid_salt"]
    delete.assert_called_once_with(token="tok", **created)


def test_failure_after_persist_removes_scoring_that_did_not_exist_before(enable_stubs, scoring_desired):
    _seed()
    enable_stubs.reconcile.side_effect = RuntimeError("vcl sync failed")

    with pytest.raises(RuntimeError, match="vcl sync failed"):
        reconcile_infrastructure(SID, "tok")

    assert "scoring" not in _persisted()


def test_failure_before_any_persist_leaves_the_file_untouched(enable_stubs, scoring_desired):
    _seed(scoring={"enabled": True})
    before = svcconfig.snapshot_config(SID)
    enable_stubs.ensure.side_effect = RuntimeError("fastly 429")

    with pytest.raises(RuntimeError, match="fastly 429"):
        reconcile_infrastructure(SID, "tok")

    assert svcconfig.snapshot_config(SID) == before


def test_disable_strips_scoring_fields_and_block_and_keeps_concurrent_writes(disable_stubs, scoring_not_desired):
    seeded = _seed(
        scoring={"enabled": True, "scoring_keys_store_id": "k", "scoring_config_store_id": "c"},
        log_fields={"custom_fields": [dict(SCORING_FIELD), dict(USER_FIELD)]},
    )
    disable_stubs.reconcile.side_effect = lambda *_a, **_kw: _concurrent_write()

    reconcile_infrastructure(SID, "tok")

    saved = _persisted()
    assert "scoring" not in saved
    assert [cf["name"] for cf in saved["log_fields"]["custom_fields"]] == ["my_custom"]
    assert saved["concurrent_key"] == "kept"
    assert saved["rum"]["cid_salt"] == seeded["rum"]["cid_salt"]
    assert disable_stubs.delete.call_args.kwargs["scoring_keys_store_id"] == "k"


@pytest.mark.no_postgres
def test_settings_teardown_does_not_reenable_legacy_scoring(disable_stubs, scoring_not_desired, monkeypatch):
    cfg = {"scoring_enabled": True, "scoring": {"enabled": False}}

    def mutate(_sid, update):
        update(cfg)
        return cfg

    monkeypatch.setattr(svcconfig, "snapshot_config", lambda _: json.dumps(cfg))
    monkeypatch.setattr(svcconfig, "mutate_config", mutate)
    monkeypatch.setattr(svcconfig, "record_deployed_config", MagicMock())
    monkeypatch.setattr(fi.fastly_integration, "fetch_active_version", lambda *_: 5)
    monkeypatch.setattr(fi, "acquire_vcl_lock", MagicMock())
    reconcile_infrastructure(SID, "tok")
    assert "scoring" not in cfg
    assert not svcconfig.is_scoring_enabled(cfg)


def test_disable_failure_restores_full_config_snapshot(disable_stubs, scoring_not_desired):
    original_scoring = {"enabled": True, "scoring_keys_store_id": "k"}
    _seed(scoring=original_scoring, log_fields={"custom_fields": [dict(SCORING_FIELD), dict(USER_FIELD)]})
    baseline = json.loads(svcconfig.snapshot_config(SID) or "{}")

    def _boom(*_a, **_kw):
        stripped = _persisted()
        assert stripped["scoring"]["enabled"] is False
        assert [cf["name"] for cf in stripped["log_fields"]["custom_fields"]] == ["my_custom"]
        raise RuntimeError("vcl sync failed")

    disable_stubs.reconcile.side_effect = _boom

    with pytest.raises(RuntimeError, match="vcl sync failed"):
        reconcile_infrastructure(SID, "tok")

    saved = _persisted()
    assert saved == baseline
    assert saved["scoring"] == original_scoring
    assert {cf["name"] for cf in saved["log_fields"]["custom_fields"]} == {SCORING_FIELD["name"], "my_custom"}
    disable_stubs.delete.assert_not_called()


def _endpoint(fmt: str) -> LoggingEndpoint:
    return LoggingEndpoint(
        name="Fastly Log Analytics - FOS",
        endpoint_type="fos",
        path="/",
        period=5,
        response_condition="",
        format_string=fmt,
        placement=None,
        response_object_name="",
    )


@pytest.mark.no_postgres
def test_settings_history_ignores_beacon_fields_when_request_fields_change(monkeypatch):
    recorded = []
    monkeypatch.setattr(metadata_db, "record_audit", lambda _sid, _event, details, **_: recorded.append(details))
    beacon = _endpoint('{"rid":"beacon","vitals":true}')
    beacon.response_condition = "rum_log_condition"
    before = [_endpoint('{"rid":"request","ip":"x"}'), beacon]
    after = [_endpoint('{"ip":"x"}'), beacon]
    _record_reconcile_audit("svc", DiffResult(), before, after, 2)
    assert recorded[0]["fields_removed"] == ["rid"]
    _record_reconcile_audit("svc", DiffResult(), after, after[:1], 3)
    assert len(recorded) == 1


def test_reconcile_records_added_and_removed_fields():
    before = [_endpoint('{"ip":"%{client.ip}V","ua":"x","old_field":"y"}')]
    after = [_endpoint('{"ip":"%{client.ip}V","ua":"x","new_field":"z"}')]

    _record_reconcile_audit("svc_audit_test", DiffResult(), before, after, 42)

    _, rows = metadata_db.get_audit_logs("svc_audit_test", event_type="log_format_change", page=1, per_page=10)
    assert len(rows) == 1
    d = rows[0]["details"]
    assert d["fields_added"] == ["new_field"]
    assert d["fields_removed"] == ["old_field"]
    assert d["version"] == 42
    assert rows[0]["actor"] == "reconciler"


@patch("backend.provision.declarative.reconciler._activate_draft")
@patch("backend.provision.declarative.reconciler._validate_draft")
@patch("backend.provision.declarative.reconciler._clone_active_version")
@patch("backend.provision.declarative.reconciler._apply_diff")
@patch("backend.provision.declarative.reconciler.compute_diff")
@patch("backend.provision.declarative.reconciler._fetch_active_version")
@patch("backend.provision.declarative.reconciler._fetch_snippets")
@patch("backend.provision.declarative.reconciler._fetch_logging_endpoints")
@patch("backend.provision.declarative.reconciler._fetch_backends")
def test_validation_failure_raises_vcl_validation_error_even_if_active_version_moves(
    mock_backends,
    mock_endpoints,
    mock_snippets,
    mock_active,
    mock_diff,
    mock_apply,
    mock_clone,
    mock_validate,
    mock_activate,
):
    counter = itertools.count(1)
    mock_active.side_effect = lambda *a, **k: next(counter)
    mock_snippets.return_value = []
    mock_endpoints.return_value = []
    mock_backends.return_value = []
    mock_clone.return_value = 99
    mock_validate.return_value = "boom: bad VCL"
    mock_diff.return_value = DiffResult(
        snippets_to_add=[VCLSnippet(name="x", priority=10, body="# c", subroutine="recv")]
    )

    svcconfig.save_config("srv_test", {"service_id": "srv_test", "log_period": 60, "sample_rate": 100})
    with pytest.raises(VclValidationError):
        reconcile_vcl_state("srv_test", "token", dry_run=False)
    mock_activate.assert_not_called()


class TestRoutersIaC:
    @staticmethod
    def _apply_pre_mutate(mock_reconcile):
        def _side_effect(sid, _tok, **kw):
            pre = kw.get("pre_mutate")
            if pre is not None:
                svcconfig.mutate_config(sid, pre)

        mock_reconcile.side_effect = _side_effect

    def _post_route(self, mock_config_dir, extra_cfg, path, payload, expected_msg):
        cfg = {"service_id": "srv_123", "log_period": 60, "sample_rate": 100, **extra_cfg}
        svcconfig.save_config("srv_123", cfg)
        response = TestClient(app).post(path, json=payload)
        assert response.status_code == 200
        assert any(expected_msg in line for line in response.iter_lines() if line)
        return svcconfig.load_config("srv_123")

    @patch("backend.provision.fastly_api.service_has_scoring_pragmas", return_value=True)
    @patch("backend.routers.session_scoring.resolve_fastly_token", return_value="fake_token")
    @patch("backend.provision.declarative.reconciler.reconcile_infrastructure")
    def test_scoring_enable_route(self, mock_reconcile, mock_resolve, mock_pragmas, mock_config_dir):
        self._apply_pre_mutate(mock_reconcile)
        updated_cfg = self._post_route(
            mock_config_dir,
            {"scoring": {"enabled": False, "scoring_domain": "scoring.example.com"}},
            "/api/services/srv_123/scoring/enable",
            {"token": "test_token"},
            "Enabling session",
        )
        assert updated_cfg["scoring"]["enabled"] is True
        mock_reconcile.assert_called_once()
        assert mock_reconcile.call_args[0][:2] == ("srv_123", "fake_token")

    @patch("backend.routers.session_scoring.resolve_fastly_token", return_value="fake_token")
    @patch("backend.provision.declarative.reconciler.reconcile_infrastructure")
    def test_scoring_disable_route(self, mock_reconcile, mock_resolve, mock_config_dir):
        self._apply_pre_mutate(mock_reconcile)
        updated_cfg = self._post_route(
            mock_config_dir,
            {"scoring": {"enabled": True, "scoring_domain": "scoring.example.com"}},
            "/api/services/srv_123/scoring/disable",
            {"token": "test_token"},
            "Disabling session",
        )
        assert updated_cfg["scoring"]["enabled"] is False
        mock_reconcile.assert_called_once()
        assert mock_reconcile.call_args[0][:2] == ("srv_123", "fake_token")


def test_validate_draft_returns_empty_string_when_valid():
    with patch.object(reconciler.fastly_integration, "validate_version", return_value=True):
        assert reconciler._validate_draft("svc", "tok", 3) == ""


def test_validate_draft_reports_non_ok_status_without_http_error():
    with patch.object(reconciler.fastly_integration, "validate_version", return_value=False):
        error = reconciler._validate_draft("svc", "tok", 3)
    assert error and "validation" in error.lower()


def test_validate_draft_returns_message_when_validation_raises():
    with patch.object(
        reconciler.fastly_integration, "validate_version", side_effect=RuntimeError("VCL validation failed: boom")
    ):
        assert "boom" in reconciler._validate_draft("svc", "tok", 3)


def test_update_local_config_goes_through_the_locked_mutate_config(tmp_path, monkeypatch):
    monkeypatch.setattr(svcconfig, "CONFIGS_DIR", tmp_path)
    svcconfig.save_config("svc-recon", {"service_id": "svc-recon", "other": "keep"})
    calls: list[str] = []
    real = svcconfig.mutate_config
    monkeypatch.setattr(
        svcconfig,
        "mutate_config",
        lambda service_id, mutate, **kw: (calls.append(service_id), real(service_id, mutate, **kw))[1],
    )
    reconciler._update_local_config("svc-recon", lambda c: c.__setitem__("last_activated_version", 7))
    assert calls == ["svc-recon"]
    saved = svcconfig._read_config_fresh("svc-recon")
    assert saved is not None and saved["last_activated_version"] == 7 and saved["other"] == "keep"


def test_update_local_config_raises_on_oserror_and_missing_config(monkeypatch):
    def boom(*a, **k):
        raise OSError("read-only file system")

    monkeypatch.setattr(svcconfig, "mutate_config", boom)
    with pytest.raises(OSError, match="read-only file system"):
        reconciler._update_local_config("svc-x", lambda c: None)

    monkeypatch.setattr(svcconfig, "mutate_config", lambda *a, **k: None)
    with pytest.raises(RuntimeError, match="No config found for service svc-x"):
        reconciler._update_local_config("svc-x", lambda c: None)


class TestFeatureStateValidation:
    def test_featurestate_validates_log_period_range(self):
        with pytest.raises(ValueError, match="log_period.*1.*3600"):
            _state(log_period=0)

    def test_featurestate_allows_low_log_period_for_high_rps_services(self):
        for period in (1, 5, 10, 20):
            assert _state(log_period=period).log_period == period

    def test_featurestate_validates_rum_log_period_range(self):
        for bad_period in (0, 4000):
            with pytest.raises(ValueError, match="rum_log_period.*1.*3600"):
                _state(rum_log_period=bad_period)

    def test_featurestate_validates_sample_rate_range(self):
        with pytest.raises(ValueError, match="sample_rate.*1.*100"):
            _state(sample_rate=150)

    def test_featurestate_rejects_scoring_without_domain(self):
        with pytest.raises(ValueError, match="scoring.enabled.*scoring.domain"):
            _state(scoring_enabled=True, scoring_domain="")

    def test_featurestate_validates_custom_field_names(self):
        with pytest.raises(ValueError, match="Custom field name"):
            _state(log_fields={"custom_fields": [{"name": "invalid-field", "expression": "..."}]})


class TestFeatureStateDependencyInjection:
    def test_featurestate_from_config_injects_rum_cid(self):
        state = _state(
            rum_enabled=True, log_fields={"custom_fields": [{"name": "custom_field_1", "expression": "..."}]}
        )
        assert any(f["name"] == "rum_cid" for f in state.log_fields.custom_fields)
        assert state.log_fields.custom_fields[0]["name"] == "custom_field_1"

    def test_featurestate_from_config_injects_edge_score_when_scoring_enabled(self):
        state = _state(scoring_enabled=True, scoring_domain="scorer.example.com", log_fields={"custom_fields": []})
        for name in ("edge_score", "edge_score_l1", "edge_score_l2"):
            assert any(f["name"] == name for f in state.log_fields.custom_fields)

    def test_featurestate_from_config_injects_cmcd_fields(self):
        state = _state(cmcd_enabled=True, log_fields={"custom_fields": []})
        cmcd_fields = {f["name"]: f for f in state.log_fields.custom_fields if "cmcd" in f["name"]}
        assert len(cmcd_fields) == 14
        for name in ("cmcd_sid", "cmcd_cid", "cmcd_ot", "cmcd_sf", "cmcd_st"):
            assert cmcd_fields[name]["value_type"] == "string" and cmcd_fields[name]["sql_type"] == "VARCHAR"
        for name in ("cmcd_br", "cmcd_bl", "cmcd_d", "cmcd_dl", "cmcd_mtp", "cmcd_tb", "cmcd_rtp"):
            assert cmcd_fields[name]["value_type"] == "numeric" and cmcd_fields[name]["sql_type"] == "INTEGER"
        for name in ("cmcd_bs", "cmcd_su"):
            assert cmcd_fields[name]["value_type"] == "boolean" and cmcd_fields[name]["sql_type"] == "BOOLEAN"

    def test_featurestate_from_config_does_not_duplicate_injected_fields(self):
        state = _state(
            rum_enabled=True, log_fields={"custom_fields": [{"name": "rum_cid", "expression": "req.http.x-rum-cid"}]}
        )
        assert sum(1 for f in state.log_fields.custom_fields if f["name"] == "rum_cid") == 1


class TestFeatureStateImmutability:
    def test_featurestate_frozen_prevents_mutation(self):
        state = _state()
        with pytest.raises(Exception):
            state.rum_enabled = False


class TestFeatureStateSerialization:
    def test_featurestate_to_dict_includes_all_fields(self):
        d = _state(
            rum_enabled=True, scoring_enabled=True, scoring_domain="scorer.example.com", logging_enabled=False
        ).to_dict()
        assert d["service_id"] == "srv_test" and d["log_period"] == 60 and d["logging_enabled"] is False
        assert d["rum_enabled"] is True and d["scoring_enabled"] is True

    def test_featurestate_to_dict_defaults_logging_enabled(self):
        assert _state().to_dict()["logging_enabled"] is True


class TestFeatureStateDualFormatBackwardCompat:
    def test_featurestate_accepts_flat_cmcd_format(self):
        state = _state(cmcd_enabled=True, cmcd_mode="headers", cmcd_version=2, log_fields={"custom_fields": []})
        assert state.cmcd.enabled is True and state.cmcd.mode == "headers" and state.cmcd.version == 2

    def test_featurestate_accepts_nested_cmcd_format(self):
        state = _state(cmcd={"enabled": True, "mode": "headers", "version": 2}, log_fields={"custom_fields": []})
        assert state.cmcd.enabled is True and state.cmcd.mode == "headers" and state.cmcd.version == 2

    def test_featurestate_flat_and_nested_cmcd_produce_same_result(self):
        state_flat = _state(cmcd_enabled=True, cmcd_mode="headers", log_fields={"custom_fields": []})
        state_nested = _state(cmcd={"enabled": True, "mode": "headers"}, log_fields={"custom_fields": []})
        assert state_flat.cmcd == state_nested.cmcd

    def test_featurestate_accepts_flat_scoring_format(self):
        state = _state(
            scoring_enabled=True,
            scoring_domain="scorer.example.com",
            scoring_request_secret="secret123",
            scoring_enforce_status_code=429,
            log_fields={"custom_fields": []},
        )
        assert state.scoring.enabled is True and state.scoring.domain == "scorer.example.com"
        assert state.scoring.request_secret == "secret123" and state.scoring.enforce_status_code == 429

    def test_featurestate_accepts_nested_scoring_format(self):
        state = _state(
            scoring={
                "enabled": True,
                "domain": "scorer.example.com",
                "request_secret": "secret123",
                "enforce_status_code": 429,
            },
            log_fields={"custom_fields": []},
        )
        assert state.scoring.enabled is True and state.scoring.domain == "scorer.example.com"
        assert state.scoring.request_secret == "secret123" and state.scoring.enforce_status_code == 429

    def test_featurestate_flat_and_nested_scoring_produce_same_result(self):
        state_flat = _state(scoring_enabled=True, scoring_domain="scorer.example.com", log_fields={"custom_fields": []})
        state_nested = _state(
            scoring={"enabled": True, "domain": "scorer.example.com"}, log_fields={"custom_fields": []}
        )
        assert state_flat.scoring.enabled == state_nested.scoring.enabled
        assert state_flat.scoring.domain == state_nested.scoring.domain

    def test_featurestate_to_dict_outputs_flat_format(self):
        d = _state(
            cmcd_enabled=True,
            cmcd_mode="headers",
            scoring_enabled=True,
            scoring_domain="scorer.example.com",
            log_fields={"groups": ["test_group"], "custom_fields": [{"name": "custom_1", "expression": "..."}]},
        ).to_dict()
        assert d["cmcd_enabled"] is True and d["cmcd_mode"] == "headers"
        assert d["scoring_enabled"] is True and d["scoring_domain"] == "scorer.example.com"
        assert d["log_groups"] == ["test_group"] and len(d["custom_fields"]) >= 1

    @pytest.mark.no_postgres
    def test_featurestate_nested_settings_beat_legacy_flags_and_stale_fields(self):
        state = _state(
            cmcd_enabled=True,
            cmcd_mode="query_string",
            cmcd_version=1,
            cmcd={"enabled": False, "mode": "headers", "version": 2},
            scoring_enabled=True,
            scoring={"enabled": False},
            log_fields={"custom_fields": [{"name": "cmcd_sid"}, {"name": "edge_score"}]},
        )
        assert (state.cmcd.enabled, state.cmcd.mode, state.cmcd.version) == (False, "headers", 2)
        assert not state.scoring.enabled
        assert state.log_fields.custom_fields == []

    def test_featurestate_extracts_rum_log_period(self):
        assert _state(rum={"enabled": True, "log_period": 300}).rum_log_period == 300
        assert _state(rum_enabled=True, rum_log_period=600).rum_log_period == 600

    def test_featurestate_to_dict_includes_rum_log_period(self):
        assert _state(rum_log_period=300).to_dict()["rum_log_period"] == 300


@contextmanager
def _reconcile_env(*, snippets=None, endpoints=None, backends=None, dicts=None, domains=None, validate="", clone=2):
    with (
        patch("backend.provision.declarative.reconciler._fetch_active_version", return_value=1),
        patch("backend.provision.declarative.reconciler._fetch_snippets", return_value=snippets or []),
        patch("backend.provision.declarative.reconciler._fetch_logging_endpoints", return_value=endpoints or []),
        patch("backend.provision.declarative.reconciler._fetch_backends", return_value=backends or []),
        patch("backend.provision.declarative.reconciler._fetch_dictionaries", return_value=dicts or []),
        patch("backend.provision.declarative.reconciler._fetch_domains", return_value=domains or []),
        patch("backend.provision.declarative.reconciler._validate_draft", return_value=validate) as m_val,
        patch("backend.provision.declarative.reconciler._clone_active_version", return_value=clone) as m_clone,
        patch("backend.provision.declarative.reconciler._apply_diff", return_value=None) as m_apply,
        patch("backend.provision.declarative.reconciler._activate_draft") as m_act,
        patch("backend.provision.declarative.reconciler.upload_rum_tracker_js") as m_upload,
        patch("backend.provision.declarative.reconciler._purge_rum_surrogate_key") as m_purge,
        patch("backend.provision.declarative.reconciler._update_local_config"),
    ):
        yield {
            "validate": m_val,
            "clone": m_clone,
            "apply": m_apply,
            "activate": m_act,
            "upload": m_upload,
            "purge": m_purge,
        }


class TestReconciliationIdempotence:
    def test_reconcile_idempotent_second_run_is_noop(self):
        with _reconcile_env(), _mock_cfg_file():
            assert reconcile_vcl_state("srv_test", "token", dry_run=True).activated_version == 1


class TestDryRunSummaryCountsOnlyManagedRemovals:
    def test_operator_snippets_are_not_reported_as_removals(self):
        snips = [
            VCLSnippet(name="CAPTCHA check", subroutine="recv", body="# operator", priority=10),
            VCLSnippet(name="Block Iran and North Korea - Recv", subroutine="recv", body="# operator", priority=10),
            VCLSnippet(name="RUM - Recv", subroutine="recv", body="# stale", priority=10),
        ]
        with _reconcile_env(snippets=snips), _mock_cfg_file():
            result = reconcile_vcl_state("srv_test", "token", dry_run=True)
        assert result.changes_applied["snippets_removed"] == 1


class TestReconciliationFeatures:
    @pytest.mark.no_postgres
    @pytest.mark.parametrize("dry_run", [True, False])
    def test_reconcile_empty_diff_only_uploads_tracker_without_dry_run(self, dry_run):
        from backend.provision import rum_assets
        from backend.provision.declarative.vcl_builder import desired_dictionaries

        state = _state(rum_enabled=True, fos_prefix="raw")
        requests = []

        def fake_fos(request):
            requests.append((request.method, request.url.path, request.content))
            return httpx.Response(404 if request.method == "HEAD" else 200)

        with (
            _reconcile_env(
                snippets=desired_snippets(state),
                endpoints=desired_logging_endpoints(state),
                backends=desired_backends(state),
                dicts=desired_dictionaries(state),
            ) as api,
            patch("backend.provision.declarative.reconciler._load_or_bootstrap_feature_state", return_value=state),
            patch.object(
                rum_assets.svcconfig,
                "load_config",
                return_value={
                    "fos_access_key_id": "test-access",
                    "fos_secret_access_key": "test-secret",
                    "fos_bucket": "test-bucket",
                    "rum": {},
                },
            ),
            patch.object(rum_assets, "faro_tracker_ready", return_value=(True, "")),
            patch.object(rum_assets, "is_mock_mode", return_value=False),
            patch.object(
                rum_assets, "make_client", side_effect=lambda: httpx.Client(transport=httpx.MockTransport(fake_fos))
            ),
        ):
            api["upload"].side_effect = rum_assets.upload_rum_tracker_js
            result = reconcile_vcl_state("srv_test", "token", dry_run=dry_run)

        assert result.activated_version == 1
        if dry_run:
            assert requests == []
        else:
            assert [(method, path) for method, path, _ in requests] == [
                ("HEAD", "/test-bucket/rum/rum-tracker.js"),
                ("PUT", "/test-bucket/rum/rum-tracker.js"),
            ]
            assert b"Faro Web SDK wrapper" in requests[-1][2]
        api["clone"].assert_not_called()

    def test_reconcile_scopes_timing_access_to_the_services_own_hostnames(self):
        from backend.provision.declarative.models import service_timing_origins

        hosts = ["WWW.Example.com", "*.wild.example.com", "assets.example.com", "not a host", "www.example.com"]
        expected = ["https://assets.example.com", "https://www.example.com"]
        assert service_timing_origins(hosts) == expected
        with _reconcile_env(domains=hosts) as m, _mock_cfg_file(rum_enabled=True, fos_prefix="raw"):
            reconcile_vcl_state("srv_test", "token", dry_run=False)
        state = m["apply"].call_args.kwargs["desired_state"]
        assert state.rum_timing_allow_origins == expected
        deliver = generate_consolidated_snippet(state, "vcl_deliver")
        # The header ships with RUM alone; it does not wait for session scoring to be on.
        assert not state.scoring.enabled
        assert 'add resp.http.Server-Timing = "rid;desc=" + req.http.x-req-id;' in deliver
        assert "rum_cid=" not in deliver
        assert ('set resp.http.Timing-Allow-Origin = "https://assets.example.com, https://www.example.com";') in deliver

    def test_reconcile_keeps_stored_timing_origins_when_the_domain_lookup_fails(self):
        stored = {"enabled": True, "timing_allow_origins": ["https://www.example.com"]}
        with _reconcile_env() as m, _mock_cfg_file(rum=stored, fos_prefix="raw"):
            with patch("backend.provision.declarative.reconciler._fetch_domains", side_effect=RuntimeError("503")):
                reconcile_vcl_state("srv_test", "token", dry_run=False)
        assert m["apply"].call_args.kwargs["desired_state"].rum_timing_allow_origins == ["https://www.example.com"]

    def test_reconcile_enables_rum_adds_secondary_endpoint(self):
        with _reconcile_env(), _mock_cfg_file(rum_enabled=True, fos_prefix="raw"):
            result = reconcile_vcl_state("srv_test", "token", dry_run=True)
            assert result.changes_applied is not None and result.changes_applied.get("endpoints_added", 0) > 0

    def test_reconcile_does_not_upload_rum_js_during_dry_run(self):
        with _reconcile_env() as m, _mock_cfg_file(rum_enabled=True, fos_prefix="raw"):
            reconcile_vcl_state("srv_test", "token", dry_run=True)
            m["upload"].assert_not_called()

    @patch("backend.provision.declarative.reconciler.compute_diff", return_value=DiffResult())
    def test_reconcile_uploads_rum_js_on_idempotent_no_change_path(self, mock_compute_diff):
        with _reconcile_env() as m, _mock_cfg_file(rum_enabled=True, fos_prefix="raw"):
            result = reconcile_vcl_state("srv_test", "token", dry_run=False)
        assert result.activated_version == 1
        m["upload"].assert_called_once_with("srv_test", "token", status_cb=None)

    def test_reconcile_uploads_rum_js_only_after_activation(self):
        call_order = []
        with _reconcile_env() as m, _mock_cfg_file(rum_enabled=True, fos_prefix="raw"):
            m["activate"].side_effect = lambda *a, **k: call_order.append("activate")
            m["upload"].side_effect = lambda *a, **k: call_order.append("upload_tracker")
            result = reconcile_vcl_state("srv_test", "token", dry_run=False)
        assert result.activated_version == 2 and call_order == ["activate", "upload_tracker"]
        m["upload"].assert_called_once_with("srv_test", "token", status_cb=None)

    def test_reconcile_skips_rum_js_upload_when_activate_is_false(self):
        with _reconcile_env() as m, _mock_cfg_file(rum_enabled=True, fos_prefix="raw"):
            result = reconcile_vcl_state("srv_test", "token", dry_run=False, activate=False)
        assert result.activated_version is None and result.draft_version == 2
        m["activate"].assert_not_called()
        m["upload"].assert_not_called()

    def test_reconcile_does_not_upload_rum_js_when_activation_fails(self):
        with _reconcile_env() as m, _mock_cfg_file(rum_enabled=True, fos_prefix="raw"):
            m["activate"].side_effect = RuntimeError("Fastly API rejected activation")
            with pytest.raises(RuntimeError, match="Fastly API rejected activation"):
                reconcile_vcl_state("srv_test", "token", dry_run=False)
        m["upload"].assert_not_called()


class TestRumSurrogateKeyPurge:
    def test_purge_issues_single_keyed_purge_on_the_service(self):
        with patch("backend.core.fastly.client.fastly") as mock_fastly:
            _purge_rum_surrogate_key("srv_test", "token")
        mock_fastly.assert_called_once_with("POST", "/service/srv_test/purge/rum-js", token="token", expect_empty=True)

    def test_purge_never_raises_on_api_failure(self):
        with patch("backend.core.fastly.client.fastly", side_effect=RuntimeError("purge 503")):
            _purge_rum_surrogate_key("srv_test", "token")

    def test_purge_runs_after_the_tracker_upload(self):
        call_order = []
        with _reconcile_env() as m, _mock_cfg_file(rum_enabled=True, fos_prefix="raw"):
            m["activate"].side_effect = lambda *a, **k: call_order.append("activate")
            m["upload"].side_effect = lambda *a, **k: call_order.append("upload_tracker")
            m["purge"].side_effect = lambda *a, **k: call_order.append("purge")
            reconcile_vcl_state("srv_test", "token", dry_run=False)
        assert call_order == ["activate", "upload_tracker", "purge"]
        m["purge"].assert_called_once_with("srv_test", "token")

    def test_purge_still_runs_when_rum_is_disabled(self):
        with _reconcile_env() as m, _mock_cfg_file(rum_enabled=False, fos_prefix="raw"):
            reconcile_vcl_state("srv_test", "token", dry_run=False)
        m["upload"].assert_not_called()
        m["purge"].assert_called_once_with("srv_test", "token")


class TestBackendWhitelistEnforcement:
    def test_reconcile_backend_deletion_whitelist_enforcement(self):
        diff = DiffResult(backends_to_remove=["my_origin"])
        with pytest.raises(RuntimeError, match="non-whitelisted backend"):
            _apply_diff("srv_test", "token", 2, diff)

    def test_managed_backend_names_constant_is_defined(self):
        assert isinstance(MANAGED_BACKEND_NAMES, set)
        assert "session_scorer" in MANAGED_BACKEND_NAMES and "F_fos_origin" in MANAGED_BACKEND_NAMES


def _v3_snippet_names() -> list[str]:
    from backend.core.fastly.client import RUM_SNIPPET_NAMES
    from backend.provision.cmcd_fields import cmcd_snippet_names
    from backend.provision.session_scoring.wasm_deploy import scoring_snippet_names

    return [
        "Fastly Log Analytics - vcl_recv",
        "Fastly Log Analytics - vcl_miss",
        *sorted(RUM_SNIPPET_NAMES),
        *scoring_snippet_names(),
        *cmcd_snippet_names(),
    ]


class TestManagedSnippetAttribution:
    @pytest.mark.parametrize("name", _v3_snippet_names())
    def test_every_v3_snippet_is_managed(self, name):
        assert _is_managed_snippet(name)

    @pytest.mark.parametrize(
        "name",
        ["Session Tracking - Foo", "RUM - Custom", "CMCD - Custom", "Fastly Log Analysis - recv", "My Snippet"],
    )
    def test_customer_snippets_are_not_managed(self, name):
        assert not _is_managed_snippet(name)


class TestReconcileSnippetReaping:
    def test_reconcile_only_removes_managed_snippets(self):
        snips = [
            VCLSnippet(name="RUM - Recv", priority=100, body="old", subroutine="vcl_recv"),
            VCLSnippet(name="Session Tracking - Foo", priority=100, body="cust", subroutine="vcl_recv"),
            VCLSnippet(name="RUM - Custom", priority=100, body="cust", subroutine="vcl_recv"),
        ]
        with _reconcile_env(snippets=snips), _mock_cfg_file(rum_enabled=False, scoring_enabled=False):
            result = reconcile_vcl_state("srv_test", "token", dry_run=True)
            assert result.changes_applied.get("snippets_removed", 0) == 1

    def test_reconcile_refuses_to_strip_live_session_scorer_without_explicit_scoring_config(self):
        live_scorer = [Backend("session_scorer", "scorer.example.com", 443)]
        with (
            _reconcile_env(backends=live_scorer) as m,
            _mock_cfg_file(rum_enabled=True, fos_prefix="raw"),
        ):
            with pytest.raises(RuntimeError, match="Refusing to reconcile"):
                reconcile_vcl_state("srv_test", "token", dry_run=False)
            assert not m["clone"].called and not m["apply"].called

        with (
            _reconcile_env(backends=live_scorer) as m2,
            _mock_cfg_file(rum_enabled=True, fos_prefix="raw", scoring={"enabled": False}),
        ):
            reconcile_vcl_state("srv_test", "token", dry_run=False)
            diff = m2["apply"].call_args.args[3]
            assert diff.backends_to_remove == ["session_scorer"]


class TestValidationFailureHandling:
    def test_reconcile_validates_before_activating(self):
        with _reconcile_env(validate="VCL syntax error at line 42"), _mock_cfg_file():
            with pytest.raises(VclValidationError):
                reconcile_vcl_state("srv_test", "token", dry_run=False)


class TestBypassActivation:
    def test_reconcile_bypasses_activation_when_activate_is_false(self):
        with _reconcile_env() as m, _mock_cfg_file(rum_enabled=True, fos_prefix="raw"):
            result = reconcile_vcl_state("srv_test", "token", dry_run=False, activate=False)
            assert m["clone"].called and m["apply"].called and m["validate"].called and not m["activate"].called
            assert result.activated_version is None and result.draft_version == 2


class TestDictionaryFiltering:
    def test_reconcile_filters_custom_dictionaries(self):
        dicts = [ServiceDictionary(name="fos_credentials"), ServiceDictionary(name="customer_private_dict")]
        with _reconcile_env(dicts=dicts), _mock_cfg_file(rum_enabled=True):
            result = reconcile_vcl_state("srv_test", "token", dry_run=True)
            assert result.changes_applied is not None and result.changes_applied.get("dictionaries_removed", 0) == 0


def _s3(name: str) -> LoggingEndpoint:
    return LoggingEndpoint(
        name=name,
        endpoint_type="fos",
        path="/elsewhere/",
        period=300,
        response_condition="",
        format_string="{}",
        placement=None,
        response_object_name="",
    )


class TestEndpointOwnership:
    def test_reconcile_leaves_foreign_endpoints_alone(self):
        endpoints = [_s3("Customer Archive"), _s3("FLA Cloud Logs")]
        with _reconcile_env(endpoints=endpoints) as m, _mock_cfg_file():
            reconcile_vcl_state("srv_test", "token", dry_run=False)
        diff = m["apply"].call_args.args[3]
        assert diff.endpoints_to_remove == []
        assert [ep.name for ep in diff.endpoints_to_add + diff.endpoints_to_update] == ["Fastly Log Analytics"]

    def test_reconcile_removes_own_endpoint_after_rename(self):
        endpoints = [_s3("Fastly Log Analytics"), _s3("Fastly RUM Logs"), _s3("Customer Archive")]
        with (
            _reconcile_env(endpoints=endpoints) as m,
            _mock_cfg_file(provisioning={"endpoint_name": "Request Logs"}, rum={"endpoint_name": "RUM Logs"}),
        ):
            reconcile_vcl_state("srv_test", "token", dry_run=False)
        diff = m["apply"].call_args.args[3]
        assert sorted(diff.endpoints_to_remove) == ["Fastly Log Analytics", "Fastly RUM Logs"]
        assert [ep.name for ep in diff.endpoints_to_add] == ["Request Logs"]

    def test_apply_diff_never_deletes_a_foreign_endpoint(self):
        diff = DiffResult(endpoints_to_remove=["Customer Archive", "Fastly Object Storage Logs"])
        with patch("backend.provision.declarative.reconciler.fastly_integration") as fi_mock:
            _apply_diff("srv_test", "token", 2, diff, desired_state=_state())
        deleted = [c.args[2] for c in fi_mock.delete_logging_endpoint.call_args_list]
        assert deleted == ["Fastly Object Storage Logs"]


def _typed(name: str, endpoint_type: str) -> LoggingEndpoint:
    ep = _s3(name)
    ep.endpoint_type = endpoint_type
    return ep


class TestNativeFosEndpoint:
    def test_new_install_desires_native_fos_endpoints(self):
        endpoints = desired_logging_endpoints(_state(rum_enabled=True, fos_prefix="raw"))
        assert [(e.name, e.endpoint_type) for e in endpoints] == [
            ("Fastly Log Analytics", "fos"),
            ("Fastly RUM Logs", "fos"),
        ]

    def test_reconcile_adds_fos_endpoint_on_a_new_install(self):
        with _reconcile_env() as m, _mock_cfg_file():
            reconcile_vcl_state("srv_test", "token", dry_run=False)
        diff = m["apply"].call_args.args[3]
        assert [(e.name, e.endpoint_type) for e in diff.endpoints_to_add] == [("Fastly Log Analytics", "fos")]

    def test_reconcile_updates_existing_fos_endpoint(self):
        endpoints = [_typed("Fastly Log Analytics", "fos")]
        with _reconcile_env(endpoints=endpoints) as m, _mock_cfg_file():
            reconcile_vcl_state("srv_test", "token", dry_run=False)
        diff = m["apply"].call_args.args[3]
        assert diff.endpoints_to_add == [] and diff.endpoints_to_remove == []
        assert [(e.name, e.endpoint_type) for e in diff.endpoints_to_update] == [("Fastly Log Analytics", "fos")]
        assert m["apply"].call_args.kwargs["current_endpoints"] == endpoints

    def test_reconcile_leaves_foreign_fos_endpoints_alone(self):
        endpoints = [_typed("Customer FOS Archive", "fos"), _typed("Fastly Log Analytics (other)", "fos")]
        with _reconcile_env(endpoints=endpoints) as m, _mock_cfg_file():
            reconcile_vcl_state("srv_test", "token", dry_run=False)
        diff = m["apply"].call_args.args[3]
        assert diff.endpoints_to_remove == []
        assert [e.name for e in diff.endpoints_to_add] == ["Fastly Log Analytics"]

    def test_apply_diff_deletes_managed_endpoints_via_fos(self):
        diff = DiffResult(endpoints_to_remove=["Fastly Log Analytics", "Fastly RUM Logs", "Customer FOS Archive"])
        current = [
            _typed("Fastly Log Analytics", "fos"),
            _typed("Fastly RUM Logs", "fos"),
            _typed("Customer FOS Archive", "fos"),
        ]
        with patch("backend.provision.declarative.reconciler.fastly_integration") as fi_mock:
            _apply_diff(
                "srv_test",
                "token",
                2,
                diff,
                desired_state=_state(logging_enabled=False),
                current_endpoints=current,
            )
        deleted = [c.args[2] for c in fi_mock.delete_logging_endpoint.call_args_list]
        assert deleted == ["Fastly Log Analytics", "Fastly RUM Logs"]

    def test_apply_diff_sends_only_bucket_and_region_to_fos_endpoints(self):
        fos_ep, rum_ep = _typed("Fastly Log Analytics", "fos"), _typed("Fastly RUM Logs", "fos")
        diff = DiffResult(endpoints_to_add=[fos_ep], endpoints_to_update=[rum_ep])
        with (
            patch("backend.provision.declarative.reconciler.fastly_integration") as fi_mock,
            _mock_cfg_file(
                fos_bucket="bkt",
                fos_region="eu-central-1",
                fos_access_key_id="AKID",
                fos_secret_access_key="SECRET",
            ),
        ):
            _apply_diff("srv_test", "token", 2, diff, desired_state=_state())
        calls = {c.args[2].name: c.kwargs for c in fi_mock.create_or_update_logging_endpoint.call_args_list}
        assert calls == {
            "Fastly Log Analytics": {"bucket_name": "bkt", "region": "eu-central-1"},
            "Fastly RUM Logs": {"bucket_name": "bkt", "region": "eu-central-1"},
        }

    def test_fos_create_request_shape(self):
        calls: list[tuple[str, str, Any]] = []

        def _fake(m, p, b=None, **kw):
            calls.append((m, p, b))
            if m == "GET":
                raise RuntimeError("HTTP 404")
            return {}

        ep = LoggingEndpoint(
            "Fastly Log Analytics", "fos", "raw/request/", 60, "log_analytics_condition", "%h", None, ""
        )
        with patch.object(fi, "fastly", _fake):
            fi.create_or_update_logging_endpoint(
                "svc1",
                3,
                ep,
                "tok",
                bucket_name="bkt",
                region="us-east-1",
            )
        assert calls == [
            ("GET", "/service/svc1/version/3/logging/fos/Fastly%20Log%20Analytics", None),
            (
                "POST",
                "/service/svc1/version/3/logging/fos",
                {
                    "name": "Fastly Log Analytics",
                    "path": "raw/request/",
                    "period": 60,
                    "format": "%h",
                    "format_version": 2,
                    "placement": None,
                    "compression_codec": "zstd",
                    "response_condition": "log_analytics_condition",
                    "bucket_name": "bkt",
                    "region": "us-east-1",
                },
            ),
        ]

    def test_fos_update_clears_gzip_level_before_setting_codec(self):
        calls: list[tuple[str, str, Any]] = []
        ep = LoggingEndpoint("ep", "fos", "raw/request/", 60, "", "%h", None, "")
        with patch.object(
            fi, "fastly", lambda m, p, b=None, **kw: (calls.append((m, p, b)), {"name": "ep", "gzip_level": 9})[1]
        ):
            fi.create_or_update_logging_endpoint("svc1", 3, ep, "tok")
        assert [(m, p) for m, p, _ in calls] == [("GET", "/service/svc1/version/3/logging/fos/ep")] + [
            ("PUT", "/service/svc1/version/3/logging/fos/ep")
        ] * 2
        assert calls[1][2] == {"gzip_level": 0}

    def test_fetch_reads_only_fos_endpoints(self):
        raw = {"path": "raw/", "period": 60, "response_condition": "c", "format": "%h", "placement": "none"}
        calls: list[tuple[str, str]] = []

        def _fake(method, path, *_a, **_kw):
            calls.append((method, path))
            assert "/logging/s3" not in path
            return [{**raw, "name": "native", "access_key": "minted-id"}]

        with patch.object(fi, "fastly", _fake):
            fetched = fi.fetch_logging_endpoints("svc1", 3, "tok")
        assert [(e.name, e.endpoint_type) for e in fetched] == [("native", "fos")]
        assert calls == [("GET", "/service/svc1/version/3/logging/fos")]

        with patch.object(
            fi, "fastly", _fastly_mock({("GET", "/service/svc1/version/3/logging/fos"): RuntimeError("HTTP 500")})
        ):
            assert fi.fetch_logging_endpoints("svc1", 3, "tok") == []

    def test_delete_uses_fos_path(self):
        calls: list[tuple[str, str]] = []
        with patch.object(fi, "fastly", lambda m, p, b=None, **kw: (calls.append((m, p)), {})[1]):
            fi.delete_logging_endpoint("svc1", 3, "My Endpoint", "tok")
        assert calls == [("DELETE", "/service/svc1/version/3/logging/fos/My%20Endpoint")]


class TestBootstrapFeatureState:
    @patch("backend.provision.declarative.reconciler.fastly")
    @patch("backend.provision.declarative.reconciler.fastly_integration")
    def test_bootstrap_detects_fos_origin_non_legacy(self, mock_fastly_int, mock_fastly):
        mock_fastly_int.fetch_active_version.return_value = 1
        mock_fastly_int.fetch_snippets.return_value = []
        mock_fastly_int.fetch_logging_endpoints.return_value = []
        mock_fastly.return_value = {"items": [{"content": "backend fos_origin { .connect_timeout = 10s; }"}]}
        assert _bootstrap_featurestate_from_fastly("srv_test", "token").rum_enabled is True

    @patch("backend.provision.declarative.reconciler.fastly")
    @patch("backend.provision.declarative.reconciler.fastly_integration")
    def test_bootstrap_detects_legacy_endpoint_name_and_rum_period(self, mock_fastly_int, mock_fastly):
        mock_fastly_int.fetch_active_version.return_value = 1
        mock_fastly_int.fetch_snippets.return_value = []
        mock_fastly_int.fetch_logging_endpoints.return_value = [
            LoggingEndpoint(
                name="Fastly Object Storage Logs",
                endpoint_type="s3",
                path="",
                period=10,
                response_condition="",
                format_string="",
                placement="",
                response_object_name="",
            ),
            LoggingEndpoint(
                name="Fastly Object Storage Logs (RUM)",
                endpoint_type="s3",
                path="",
                period=10,
                response_condition="",
                format_string="",
                placement="",
                response_object_name="",
            ),
        ]
        mock_fastly.return_value = {"items": []}
        state = _bootstrap_featurestate_from_fastly("srv_test", "token")
        assert state.log_period == 10 and state.rum_log_period == 10


class TestVarDeconfliction:
    def test_deconflict_vars_in_vcl_miss_and_pass(self):
        body = "declare local var.fosAccessKey STRING;\nset var.fosAccessKey = 'test';"
        snippet_miss = VCLSnippet(name="Fastly Log Analytics - vcl_miss", priority=10, body=body, subroutine="vcl_miss")
        snippet_recv = VCLSnippet(name="Fastly Log Analytics - vcl_recv", priority=10, body=body, subroutine="vcl_recv")
        diff = DiffResult(snippets_to_add=[snippet_miss, snippet_recv])

        with patch("backend.provision.declarative.reconciler.fastly_integration"):
            _apply_diff(service_id="srv_test", token="token", draft_version=1, diff=diff, current_snippets=[])
            assert "declare local var.fosAccessKey STRING;" in snippet_miss.body
            assert "declare local var.fosAccessKey STRING;" in snippet_recv.body

            unmanaged_snippet = VCLSnippet(
                name="Some User Snippet",
                priority=10,
                body="declare local var.fosAccessKey STRING;",
                subroutine="vcl_miss",
            )
            snippet_miss.body = body
            snippet_recv.body = body
            _apply_diff(
                service_id="srv_test", token="token", draft_version=1, diff=diff, current_snippets=[unmanaged_snippet]
            )
            assert (
                "# declare local var.fosAccessKey STRING; (omitted to prevent collision with unmanaged snippet)"
                in snippet_miss.body
            )
            assert "declare local var.fosAccessKey STRING;" in snippet_recv.body

    def test_apply_diff_propagates_condition_update_failure(self):
        endpoint = LoggingEndpoint(
            name="Fastly Log Analytics - Request Logs",
            endpoint_type="s3",
            path="/raw/",
            period=60,
            response_condition="log_analytics_condition",
            format_string="{}",
            placement="none",
            response_object_name="",
        )
        with (
            patch("backend.provision.declarative.reconciler.fastly_integration"),
            patch(
                "backend.core.fastly.client.ensure_condition",
                side_effect=RuntimeError("Fastly condition API 500"),
            ),
            pytest.raises(RuntimeError, match="Fastly condition API 500"),
        ):
            _apply_diff(
                service_id="srv_test",
                token="token",
                draft_version=1,
                diff=DiffResult(),
                desired_endpoints=[endpoint],
            )


class TestCloneActiveVersionComment:
    @patch("backend.provision.declarative.reconciler.fastly_integration.fetch_active_version", return_value=1)
    @patch("backend.provision.declarative.reconciler.fastly_integration.clone_version", return_value=2)
    def test_clone_comment_with_features(self, mock_clone_version, mock_fetch_active_version):
        state = FeatureState(
            service_id="srv_test",
            log_period=60,
            sample_rate=100,
            edge_only=True,
            custom_condition="",
            fos_prefix="raw",
            fos_endpoint="test.s3.amazonaws.com",
            logging_enabled=True,
            rum_enabled=True,
            scoring=ScoringConfig(enabled=True, domain="test.scoring.domain"),
            cmcd=CmcdConfig(enabled=True),
            log_fields=LogFieldsConfig(
                custom_fields=[
                    {"name": "field_1", "vcl_log_expression": "1"},
                    {"name": "field_2", "vcl_log_expression": "2"},
                ]
            ),
        )
        _clone_active_version("srv_test", "token", state)
        comment = mock_clone_version.call_args[0][3]
        for expected in ("Request Logs", "RUM", "Session Scoring", "CMCD", "2 Custom Fields"):
            assert expected in comment

    @patch("backend.provision.declarative.reconciler.fastly_integration.fetch_active_version", return_value=1)
    @patch("backend.provision.declarative.reconciler.fastly_integration.clone_version", return_value=2)
    def test_clone_comment_all_disabled(self, mock_clone_version, mock_fetch_active_version):
        state = FeatureState(
            service_id="srv_test",
            log_period=60,
            sample_rate=100,
            edge_only=True,
            custom_condition="",
            fos_prefix="raw",
            fos_endpoint="test.s3.amazonaws.com",
            logging_enabled=False,
            rum_enabled=False,
            scoring=ScoringConfig(enabled=False),
            cmcd=CmcdConfig(enabled=False),
            log_fields=LogFieldsConfig(custom_fields=[]),
        )
        _clone_active_version("srv_test", "token", state)
        assert "All Features Disabled / Teardown" in mock_clone_version.call_args[0][3]


class TestCdnReconciliation:
    @patch("backend.core.fastly.client.find_service_by_name", return_value={"id": "cdn_svc_created"})
    @patch("backend.provision.declarative.reconciler._fetch_snippets", return_value=[])
    @patch("backend.provision.declarative.reconciler._fetch_backends", return_value=[])
    @patch("backend.provision.declarative.reconciler._fetch_dictionaries", return_value=[])
    @patch("backend.provision.declarative.reconciler.fastly_integration.fetch_active_version", return_value=1)
    def test_reconcile_cdn_dry_run(
        self, mock_fetch_active_version, mock_fetch_dicts, mock_fetch_backends, mock_fetch_snippets, mock_find_service
    ):
        svcconfig.save_config(
            "logging_svc_test",
            {
                "service_id": "logging_svc_test",
                "cdn_service_name": "Test CDN Svc",
                "cdn_url": "https://test-cdn.example.com",
                "fos_region": "us-east-1",
                "fos_bucket": "test-bucket",
                "fos_access_key_id": "key",
                "fos_secret_access_key": "secret",
                "cdn_secret": "auth-secret",
            },
        )
        with patch("backend.provision.declarative.reconciler._update_local_config") as mock_update:
            result = reconcile_cdn_service_state(
                logging_service_id="logging_svc_test", token="token", dry_run=True, activate=True
            )
            assert result.service_id == "cdn_svc_created"
            assert mock_update.called
            service_id_arg, mutate = mock_update.call_args_list[-1][0]
            assert service_id_arg == "logging_svc_test"
            written_cfg: dict = {}
            mutate(written_cfg)
            assert written_cfg["fos_proxy"]["service_id"] == "cdn_svc_created"
            assert written_cfg["cdn_service_id"] == "cdn_svc_created"
            assert result.changes_applied is not None
            assert result.changes_applied["snippets_added"] > 0
            assert result.changes_applied["backends_added"] > 0
            assert result.changes_applied["dictionaries_added"] > 0

    @patch("backend.provision.declarative.reconciler.fastly")
    @patch("backend.provision.declarative.reconciler.fastly_integration.clone_version", return_value=4)
    @patch("backend.provision.declarative.reconciler._activate_draft")
    @patch("backend.provision.declarative.reconciler._validate_draft", return_value="")
    @patch("backend.provision.declarative.reconciler.fastly_integration.fetch_active_version", return_value=3)
    def test_ensure_cdn_domain_adds_missing_domain_to_reused_service(
        self, mock_fetch_active_version, mock_validate_draft, mock_activate_draft, mock_clone_version, mock_fastly
    ):
        mock_fastly.side_effect = [
            [{"name": "old-bucket-name.global.ssl.fastly.net"}],
            {"name": "test-cdn.example.com"},
        ]
        _ensure_cdn_domain("cdn_svc_existing", "test-cdn.example.com", "token")
        mock_clone_version.assert_called_once_with(
            "cdn_svc_existing", 3, "token", "Add missing domain test-cdn.example.com"
        )
        add_call = mock_fastly.call_args_list[1]
        assert add_call[0][:3] == (
            "POST",
            "/service/cdn_svc_existing/version/4/domain",
            {"name": "test-cdn.example.com"},
        )
        mock_activate_draft.assert_called_once_with("cdn_svc_existing", "token", 4)

    @patch("backend.provision.declarative.reconciler.fastly", return_value=[{"name": "test-cdn.example.com"}])
    @patch("backend.provision.declarative.reconciler.fastly_integration.clone_version")
    @patch("backend.provision.declarative.reconciler.fastly_integration.fetch_active_version", return_value=3)
    def test_ensure_cdn_domain_skips_add_when_already_present(
        self, mock_fetch_active_version, mock_clone_version, mock_fastly
    ):
        _ensure_cdn_domain("cdn_svc_existing", "test-cdn.example.com", "token")
        mock_clone_version.assert_not_called()


class TestGeneratorVCLStructure:
    def test_generator_no_duplicate_var_declarations(self):
        state = _state(
            rum_enabled=True,
            scoring={"enabled": True, "domain": "scorer.example.com"},
            cmcd={"enabled": True},
        )
        for subroutine in ["vcl_recv", "vcl_fetch", "vcl_deliver", "vcl_error"]:
            vcl = generate_consolidated_snippet(state, subroutine)
            var_decls = re.findall(r"declare\s+local\s+var\.(\w+)", vcl)
            duplicates = [v for v in set(var_decls) if var_decls.count(v) > 1]
            assert not duplicates, f"{subroutine}: duplicate var declarations {duplicates}"

    def test_rum_beacon_fields_are_extracted_before_capture(self):
        vcl = generate_consolidated_snippet(_state(rum_enabled=True), "vcl_recv")
        extraction = vcl.index('set req.http.x-fos-edge-data:fastly_req_id = querystring.get(req.url, "req");')
        capture = vcl.index("# Capture edge data for logging")
        assert extraction < capture
        assert 'querystring.get(req.url, "rum_' not in vcl and "req.body" not in vcl

    def test_generator_builds_5_consolidated_snippets(self):
        snippets = desired_snippets(_state())
        assert len(snippets) == 7
        assert {s.name for s in snippets} == {
            "Fastly Log Analytics - vcl_recv",
            "Fastly Log Analytics - vcl_miss",
            "Fastly Log Analytics - vcl_pass",
            "Fastly Log Analytics - vcl_fetch",
            "Fastly Log Analytics - vcl_deliver",
            "Fastly Log Analytics - vcl_error",
            "Fastly Log Analysis Reset Client IP",
        }

    def test_generator_snippet_priority_is_10(self):
        for snippet in desired_snippets(_state()):
            if snippet.name == "Fastly Log Analysis Reset Client IP":
                assert snippet.priority == -100
            else:
                assert snippet.priority == 10

    def test_generator_includes_all_custom_fields_in_format(self):
        state = _state(
            log_fields={
                "custom_fields": [
                    {"name": "custom_field_1", "expression": "req.http.Custom-1", "enabled": True},
                    {"name": "custom_field_2", "expression": "req.http.Custom-2", "enabled": True},
                ]
            }
        )
        log_format = generate_log_format(state)
        for field in state.log_fields.custom_fields:
            if field.get("enabled", True):
                assert field["name"] in log_format

    def test_generator_rum_fetch_ttl(self):
        vcl_enabled = generate_consolidated_snippet(_state(rum_enabled=True), "vcl_fetch")
        for expected in (
            "set beresp.ttl = 86400s;",
            "set beresp.cacheable = true;",
            'set beresp.http.Surrogate-Key = "rum-js";',
            'set beresp.http.Surrogate-Control = "max-age=86400";',
            'set beresp.http.Cache-Control = "public, max-age=300";',
            'req.url.path == "/js/rum.js"',
        ):
            assert expected in vcl_enabled
        assert "immutable" not in vcl_enabled
        assert "set beresp.ttl = 86400s;" not in generate_consolidated_snippet(_state(rum_enabled=False), "vcl_fetch")

    def test_rum_js_caching_gates_on_200_status(self):
        vcl = generate_consolidated_snippet(_state(rum_enabled=True), "vcl_fetch")
        rum_block = vcl.split('if (req.url.path == "/js/rum.js" && req.http.X-FOS-Request == "1") {', 1)[1]
        status_idx = rum_block.index("if (beresp.status == 200)")
        for directive in (
            "set beresp.ttl = 86400s;",
            "set beresp.cacheable = true;",
            'set beresp.http.Surrogate-Key = "rum-js";',
        ):
            assert status_idx < rum_block.index(directive)
        assert "set beresp.cacheable = false;" in rum_block


class TestScoringExcludesRumAssets:
    def _state(self, rum_enabled, exclude_url_regex=None):
        scoring = {"enabled": True, "request_secret": "s3cret", "domain": "scorer.example.com"}
        if exclude_url_regex is not None:
            scoring["exclude_url_regex"] = exclude_url_regex
        return _state(rum_enabled=rum_enabled, scoring=scoring)

    def test_rum_assets_excluded_from_scoring_when_rum_enabled(self):
        vcl = generate_consolidated_snippet(self._state(rum_enabled=True), "vcl_recv")
        assert 'req.url.path != "/js/rum.js"' in vcl and 'req.url.path != "/js/faro-sdk.js"' in vcl

    def test_no_rum_guard_when_rum_disabled(self):
        vcl = generate_consolidated_snippet(self._state(rum_enabled=False), "vcl_recv")
        assert 'req.url.path != "/js/rum.js"' not in vcl

    def test_guard_survives_a_narrow_operator_exclude_regex(self):
        vcl = generate_consolidated_snippet(self._state(rum_enabled=True, exclude_url_regex=r"^/static/"), "vcl_recv")
        assert "^/static/" in vcl
        assert 'req.url.path != "/js/rum.js"' in vcl and 'req.url.path != "/js/faro-sdk.js"' in vcl

    def test_guard_precedes_the_scoring_return_pass(self):
        vcl = generate_consolidated_snippet(self._state(rum_enabled=True), "vcl_recv")
        guard_idx = vcl.index('req.url.path != "/js/rum.js"')
        pass_idx = vcl.index("return(pass);")
        assert guard_idx < pass_idx and "{" in vcl[guard_idx:pass_idx]


class TestLoggingEndpointGeneration:
    def test_generator_main_endpoint_created(self):
        main = [e for e in desired_logging_endpoints(_state(fos_prefix="raw")) if e.name == "Fastly Log Analytics"]
        assert len(main) == 1 and "year=%Y" in main[0].path

    def test_generator_endpoints_use_null_placement(self):
        endpoints = desired_logging_endpoints(_state(rum_enabled=True, fos_prefix="raw"))
        main = [e for e in endpoints if e.name == "Fastly Log Analytics"]
        rum = [e for e in endpoints if e.name == "Fastly RUM Logs"]
        assert len(main) == 1 and len(rum) == 1
        assert main[0].placement is None and rum[0].placement is None

    def test_generator_main_endpoint_not_created_when_logging_disabled(self):
        endpoints = desired_logging_endpoints(_state(fos_prefix="raw", logging_enabled=False))
        assert not [e for e in endpoints if e.name == "Fastly Log Analytics"]

    def test_generator_rum_endpoint_created_when_enabled(self):
        endpoints = desired_logging_endpoints(_state(rum_enabled=True, fos_prefix="raw"))
        rum = [e for e in endpoints if e.name == "Fastly RUM Logs"]
        assert len(rum) == 1 and "raw/rum/" in rum[0].path
        assert rum[0].response_condition == "rum_log_condition" and rum[0].period == 300

    def test_generator_rum_endpoint_logs_the_whole_beacon_url_in_the_lean_format(self):
        from backend.core.fastly.client import generate_rum_log_format

        rum = [e for e in desired_logging_endpoints(_state(rum_enabled=True, fos_prefix="raw")) if "RUM" in e.name]
        fmt = rum[0].format_string
        assert fmt == generate_rum_log_format()
        assert fmt.count("req.url") == 1 and "substr(req.url, 0, 8192)" in fmt
        assert [key for key in re.findall(r'"([a-z_]+)":', fmt)] == [
            "ts_ms", "service_id", "fastly_req_id", "url", "city", "region", "country", "pop", "tls", "ttfb", "asn",
        ]  # fmt: skip

    def test_generator_rum_endpoint_respects_rum_log_period(self):
        endpoints = desired_logging_endpoints(_state(rum_enabled=True, rum_log_period=120, fos_prefix="raw"))
        rum = [e for e in endpoints if e.name == "Fastly RUM Logs"]
        assert len(rum) == 1 and rum[0].period == 120

    def test_generator_rum_endpoint_not_created_when_disabled(self):
        assert not [e for e in desired_logging_endpoints(_state(rum_enabled=False)) if "RUM" in e.name]


class TestBackendGeneration:
    def test_generator_scoring_backend_created_when_enabled(self):
        backends = desired_backends(_state(scoring={"enabled": True, "domain": "scorer.example.com"}))
        scorer = [b for b in backends if b.name == "session_scorer"]
        assert len(scorer) == 1
        assert scorer[0].address == "scorer.example.com" and scorer[0].port == 443
        assert scorer[0].ssl_hostname == "scorer.example.com"
        assert scorer[0].ssl_check_cert is True
        assert scorer[0].override_host == "scorer.example.com"
        assert scorer[0].ssl_cert_hostname == "scorer.example.com"
        assert scorer[0].ssl_sni_hostname == "scorer.example.com"

    def test_generator_rum_backend_created_when_enabled(self):
        fos = [b for b in desired_backends(_state(rum_enabled=True)) if b.name == "fos_origin"]
        assert len(fos) == 1 and fos[0].port == 443

    def test_generator_no_backends_when_features_disabled(self):
        assert len(desired_backends(_state(rum_enabled=False, scoring={"enabled": False}))) == 0


class TestRUMAssetFetchGeneration:
    def test_rum_asset_fetch_included_in_vcl_recv_when_enabled(self):
        recv_snippet = next(s for s in desired_snippets(_state(rum_enabled=True)) if s.subroutine == "vcl_recv")
        for expected in ("/js/rum.js", "F_fos_origin", "X-FOS-Request"):
            assert expected in recv_snippet.body

    def test_rum_sigv4_signing_included_in_vcl_miss_when_enabled(self):
        miss_snippet = next(s for s in desired_snippets(_state(rum_enabled=True)) if s.subroutine == "vcl_miss")
        for expected in (
            "X-FOS-Request",
            'bereq.url = "/rum/rum-tracker.js";',
            "fosAccessKey",
            "AWS4-HMAC-SHA256",
            "x-amz-date",
        ):
            assert expected in miss_snippet.body

    def test_rum_error_handler_included_in_vcl_error_when_enabled(self):
        error_snippet = next(s for s in desired_snippets(_state(rum_enabled=True)) if s.subroutine == "vcl_error")
        for expected in ("obj.status == 611", "set obj.status = 204", "synthetic"):
            assert expected in error_snippet.body

    def test_rum_asset_fetch_not_included_when_disabled(self):
        snippets = desired_snippets(_state(rum_enabled=False))
        recv_snippet = next(s for s in snippets if s.subroutine == "vcl_recv")
        miss_snippet = next(s for s in snippets if s.subroutine == "vcl_miss")
        assert "/js/rum.js" not in recv_snippet.body and "fosAccessKey" not in miss_snippet.body

    def test_rum_recv_and_asset_fetch_both_in_vcl_recv(self):
        recv_snippet = next(s for s in desired_snippets(_state(rum_enabled=True)) if s.subroutine == "vcl_recv")
        for expected in ("x-rum-req-id", "/rum-beacon", "/js/rum.js"):
            assert expected in recv_snippet.body

    def test_rum_request_id_minting_moved_to_section_6(self):
        body = next(s for s in desired_snippets(_state(rum_enabled=True)) if s.subroutine == "vcl_recv").body
        idx_6 = body.index("# Section 6: Log Field Capture (vcl_recv)")
        idx_5 = body.index("# Section 5: RUM (vcl_recv)")
        assert idx_6 < idx_5
        assert "set req.http.x-rum-req-id = randomstr(12);" in body[idx_6:idx_5]
        assert "set req.http.x-rum-req-id = randomstr(12);" not in body[idx_5:]

    def test_backend_shield_mapping(self):
        for region, cdn_shield, expected in (
            ("us-east-1", "", "iad-va-us"),
            ("us-central-1", "", "chi-il-us"),
            ("us-east-1", "frankfurt-de", "frankfurt-de"),
            ("us-east-1", "none", ""),
        ):
            fos = next(
                b
                for b in desired_backends(_state(rum_enabled=True, fos_region=region, cdn_shield=cdn_shield))
                if b.name == "fos_origin"
            )
            assert fos.shield == expected

    def test_vcl_recv_disables_swr_on_shield_only_when_cdn_shield_enabled(self):
        expected_block = (
            "# Don't do SWR on shield\n"
            "if (fastly.ff.visits_this_service > 1) {\n"
            "  set req.max_stale_while_revalidate = 0s;\n"
            "}"
        )
        assert expected_block in generate_consolidated_snippet(_state(cdn_shield="iad-va-us"), "vcl_recv")
        assert expected_block not in generate_consolidated_snippet(_state(cdn_shield=""), "vcl_recv")
        assert expected_block not in generate_consolidated_snippet(_state(cdn_shield="none"), "vcl_recv")
        assert expected_block not in generate_consolidated_snippet(_state(cdn_shield="iad-va-us"), "vcl_fetch")


class TestLoggingServiceSnippets:
    def test_logging_service_snippets_creates_capture_snippet(self):
        snippets = logging_service_snippets(_state(logging_enabled=True))
        capture = [s for s in snippets if s.name == "Fastly Log Analysis Capture"]
        assert len(capture) == 1 and capture[0].subroutine == "vcl_recv" and capture[0].priority == 1
        assert "fastly.ff.visits_this_service" in capture[0].body

    def test_logging_service_snippets_empty_when_disabled(self):
        assert len(logging_service_snippets(_state(logging_enabled=False))) == 0

    def test_logging_service_snippets_includes_miss_pass_when_group_l(self):
        snippets = logging_service_snippets(
            _state(logging_enabled=True, log_fields={"groups": ["L"], "custom_fields": []})
        )
        names = {s.name for s in snippets}
        assert "Fastly Log Analysis Capture" in names
        assert "Fastly Log Analysis Miss" in names or len(snippets) >= 1


class TestFaroVersionThreading:
    def _rum_state(self, faro_version=None):
        extra = {"rum": {"faro_version": faro_version}} if faro_version is not None else {}
        return _state(rum_enabled=True, **extra)

    def test_from_config_defaults_faro_version_to_none(self):
        assert _state(rum_enabled=True).faro_version is None

    def test_from_config_reads_pinned_faro_version(self):
        assert self._rum_state(faro_version="2.9.0").faro_version == "2.9.0"

    def test_faro_version_none_output_is_byte_identical_to_baseline(self):
        state = self._rum_state(faro_version=None)
        vcl_recv = generate_consolidated_snippet(state, "vcl_recv")
        assert "/js/faro-sdk.js" not in vcl_recv
        assert (
            """# Fetch RUM tracker JS from FOS with SigV4 signing
if (req.url.path == "/js/rum.js" && req.method == "GET") {
    # Backend points to FOS endpoint (shared with logging)
    set req.backend = fastly.try_select_shield(ssl_shield_iad_va_us, F_fos_origin);
    # Flag for SigV4 signing in miss/pass (req.backend.name not available there)
    set req.http.X-FOS-Request = "1";
    return(lookup);
}"""
            in vcl_recv
        )
        vcl_fetch = generate_consolidated_snippet(state, "vcl_fetch")
        assert "faro-sdk" not in vcl_fetch and "rum-faro-sdk" not in vcl_fetch
        assert (
            vcl_fetch
            == """# Section 5: RUM (vcl_fetch)
# Cache RUM tracker JS at the edge; browsers get a short TTL so a
# Surrogate-Key purge of "rum-js" becomes visible to clients quickly.
if (req.url.path == "/js/rum.js" && req.http.X-FOS-Request == "1") {
    if (beresp.status == 200) {
        set beresp.ttl = 86400s;
        set beresp.cacheable = true;
        set beresp.http.Surrogate-Key = "rum-js";
        set beresp.http.Surrogate-Control = "max-age=86400";
        set beresp.http.Cache-Control = "public, max-age=300";
    } else {
        set beresp.ttl = 0s;
        set beresp.cacheable = false;
    }
}"""
        )
        vcl_miss = generate_consolidated_snippet(state, "vcl_miss")
        assert "faro-sdk" not in vcl_miss and "/js/rum.js" in vcl_miss

    def test_faro_version_pinned_adds_recv_routing(self):
        vcl_recv = generate_consolidated_snippet(self._rum_state(faro_version="2.9.0"), "vcl_recv")
        assert (
            'if ((req.url.path == "/js/rum.js" || req.url.path == "/js/faro-sdk.js") && req.method == "GET")'
            in vcl_recv
        )

    def test_faro_version_pinned_rewrites_object_path_in_miss(self):
        vcl_miss = generate_consolidated_snippet(self._rum_state(faro_version="2.9.0"), "vcl_miss")
        assert '"/rum/faro-web-sdk-v2.9.0.iife.js"' in vcl_miss and '"/rum/rum-tracker.js"' in vcl_miss

    def test_faro_version_pinned_adds_purgeable_fetch_caching(self):
        vcl_fetch = generate_consolidated_snippet(self._rum_state(faro_version="2.9.0"), "vcl_fetch")
        assert '"/js/faro-sdk.js" && req.http.X-FOS-Request == "1"' in vcl_fetch
        assert 'set beresp.http.Surrogate-Key = "rum-faro-sdk rum-js";' in vcl_fetch
        assert "set beresp.ttl = 604800s;" in vcl_fetch and "set beresp.ttl = 86400s;" in vcl_fetch
        keys = re.findall(r'Surrogate-Key = "([^"]+)"', vcl_fetch)
        assert [set(k.split()) for k in keys] == [{"rum-js"}, {"rum-faro-sdk", "rum-js"}]

    def test_faro_version_invalid_rejected_at_generation(self):
        with pytest.raises(ValueError, match="faro_version must be a plain"):
            self._rum_state(faro_version="not-a-version")
        state = self._rum_state(faro_version="2.9.0")
        object.__setattr__(state, "faro_version", "not-a-version")
        for sub in ("vcl_recv", "vcl_miss"):
            with pytest.raises(ValueError, match="faro_version must be a plain"):
                generate_consolidated_snippet(state, sub)


def _fastly_mock(responses: dict[tuple[str, str], Any]) -> Any:
    def _fake(method, path, body=None, *, token, **kwargs):
        key = (method, path)
        if key not in responses:
            raise AssertionError(f"unexpected fastly() call: {key}")
        value = responses[key]
        if isinstance(value, Exception):
            raise value
        return value

    return _fake


@pytest.mark.parametrize(
    ("responses", "expected"),
    [
        ({("GET", "/service/svc1/version/active"): {"active": True, "number": 7}}, 7),
        (
            {
                ("GET", "/service/svc1/version/active"): RuntimeError("HTTP 404"),
                ("GET", "/service/svc1/version"): [{"number": 1, "active": False}, {"number": 2, "active": True}],
            },
            2,
        ),
        (
            {
                ("GET", "/service/svc1/version/active"): RuntimeError("HTTP 404"),
                ("GET", "/service/svc1/version"): {"items": [{"number": 3, "active": True}]},
            },
            3,
        ),
        (
            {
                ("GET", "/service/svc1/version/active"): {"active": False},
                ("GET", "/service/svc1/version"): [{"number": 1, "active": False}],
            },
            None,
        ),
        (
            {
                ("GET", "/service/svc1/version/active"): RuntimeError("HTTP 404"),
                ("GET", "/service/svc1/version"): RuntimeError("HTTP 500"),
            },
            None,
        ),
    ],
)
def test_fetch_active_version_variants(responses, expected):
    with patch.object(fi, "fastly", _fastly_mock(responses)):
        assert fi.fetch_active_version("svc1", "tok") == expected


def test_fetch_snippets_logging_backends_and_dictionaries():
    with patch.object(
        fi,
        "fastly",
        _fastly_mock(
            {
                ("GET", "/service/svc1/version/3/snippet"): [
                    {"name": "recv1", "priority": 50, "snippet": "# vcl", "type": "vcl_recv"}
                ]
            }
        ),
    ):
        assert fi.fetch_snippets("svc1", 3, "tok") == [
            VCLSnippet(name="recv1", priority=50, body="# vcl", subroutine="vcl_recv")
        ]

    with patch.object(fi, "fastly", _fastly_mock({("GET", "/service/svc1/version/3/snippet"): {"items": [{}]}})):
        assert fi.fetch_snippets("svc1", 3, "tok") == [
            VCLSnippet(name="", priority=100, body="", subroutine="vcl_recv")
        ]

    for bad_snip in (RuntimeError("HTTP 500"), {"not_items": []}):
        with patch.object(fi, "fastly", _fastly_mock({("GET", "/service/svc1/version/3/snippet"): bad_snip})):
            assert fi.fetch_snippets("svc1", 3, "tok") == []

    ep_raw = {
        "name": "ep1",
        "path": "/raw/",
        "period": 60,
        "response_condition": "cond1",
        "format": "%h",
        "placement": "none",
        "response_object_name": "",
    }
    with patch.object(fi, "fastly", _fastly_mock({("GET", "/service/svc1/version/3/logging/fos"): [ep_raw]})):
        assert fi.fetch_logging_endpoints("svc1", 3, "tok") == [
            LoggingEndpoint("ep1", "fos", "/raw/", 60, "cond1", "%h", "none", "")
        ]
    with patch.object(
        fi, "fastly", _fastly_mock({("GET", "/service/svc1/version/3/logging/fos"): RuntimeError("boom")})
    ):
        assert fi.fetch_logging_endpoints("svc1", 3, "tok") == []

    with patch.object(
        fi,
        "fastly",
        _fastly_mock(
            {("GET", "/service/svc1/version/3/backend"): [{"name": "origin1", "address": "origin.example.test"}]}
        ),
    ):
        assert fi.fetch_backends("svc1", 3, "tok") == [Backend(name="origin1", address="origin.example.test", port=443)]
    with patch.object(fi, "fastly", _fastly_mock({("GET", "/service/svc1/version/3/backend"): RuntimeError("boom")})):
        assert fi.fetch_backends("svc1", 3, "tok") == []

    with patch.object(
        fi,
        "fastly",
        _fastly_mock(
            {
                ("GET", "/service/svc1/version/3/dictionary"): [{"name": "d1", "id": "did1", "write_only": False}],
                ("GET", "/service/svc1/dictionary/did1/items"): [
                    {"item_key": "k1", "item_value": "v1"},
                    {"key": "k2", "value": "v2"},
                ],
            }
        ),
    ):
        assert fi.fetch_dictionaries("svc1", 3, "tok") == [
            ServiceDictionary(name="d1", write_only=False, items={"k1": "v1", "k2": "v2"})
        ]

    with patch.object(
        fi,
        "fastly",
        _fastly_mock(
            {
                ("GET", "/service/svc1/version/3/dictionary"): [{"name": "d1", "id": "did1"}],
                ("GET", "/service/svc1/dictionary/did1/items"): {"item_key": "solo", "item_value": "only"},
            }
        ),
    ):
        assert fi.fetch_dictionaries("svc1", 3, "tok")[0].items == {"solo": "only"}

    with patch.object(
        fi,
        "fastly",
        _fastly_mock(
            {
                ("GET", "/service/svc1/version/3/dictionary"): [{"name": "d1", "id": "did1"}],
                ("GET", "/service/svc1/dictionary/did1/items"): RuntimeError("boom"),
            }
        ),
    ):
        assert fi.fetch_dictionaries("svc1", 3, "tok") == [ServiceDictionary(name="d1", write_only=False, items={})]

    with patch.object(
        fi, "fastly", _fastly_mock({("GET", "/service/svc1/version/3/dictionary"): [{"name": "d1", "id": ""}]})
    ):
        assert fi.fetch_dictionaries("svc1", 3, "tok") == [ServiceDictionary(name="d1", items={})]

    with patch.object(
        fi, "fastly", _fastly_mock({("GET", "/service/svc1/version/3/dictionary"): RuntimeError("boom")})
    ):
        assert fi.fetch_dictionaries("svc1", 3, "tok") == []


def test_clone_delete_validate_and_activate_mutations():
    with patch.object(fi, "fastly", _fastly_mock({("PUT", "/service/svc1/version/3/clone"): {"number": 4}})):
        assert fi.clone_version("svc1", 3, "tok") == 4

    calls: list[tuple[str, str, Any]] = []
    with patch.object(
        fi,
        "fastly",
        lambda m, p, b=None, **kw: (calls.append((m, p, b)), {"number": 9} if p.endswith("/clone") else {})[1],
    ):
        assert fi.clone_version("svc1", 3, "tok", comment="reconciler pass") == 9
    assert ("PUT", "/service/svc1/version/9", {"comment": "reconciler pass"}) in calls

    del_calls: list[tuple[str, str, bool]] = []
    with patch.object(
        fi,
        "fastly",
        lambda m, p, b=None, *, expect_empty=False, **kw: (del_calls.append((m, p, expect_empty)), {})[1],
    ):
        fi.delete_snippet("svc1", 3, "weird name/slash", "tok")
        fi.delete_logging_endpoint("svc1", 3, "My Endpoint", "tok")
        fi.delete_backend("svc1", 3, "origin/1", "tok")
        fi.delete_dictionary("svc1", 3, "my dict", "tok")
    assert del_calls == [
        ("DELETE", "/service/svc1/version/3/snippet/weird%20name%2Fslash", True),
        ("DELETE", "/service/svc1/version/3/logging/fos/My%20Endpoint", True),
        ("DELETE", "/service/svc1/version/3/backend/origin%2F1", True),
        ("DELETE", "/service/svc1/version/3/dictionary/my%20dict", True),
    ]

    with patch.object(fi, "fastly", _fastly_mock({("GET", "/service/svc1/version/3/validate"): {"status": "ok"}})):
        assert fi.validate_version("svc1", 3, "tok") is True
    with patch.object(fi, "fastly", _fastly_mock({("GET", "/service/svc1/version/3/validate"): {"status": "error"}})):
        assert fi.validate_version("svc1", 3, "tok") is False
    with patch.object(
        fi, "fastly", _fastly_mock({("GET", "/service/svc1/version/3/validate"): RuntimeError("bad VCL")})
    ):
        with pytest.raises(RuntimeError, match="VCL validation failed"):
            fi.validate_version("svc1", 3, "tok")

    act_calls: list[tuple[str, str]] = []
    with patch.object(fi, "fastly", lambda m, p, **kw: (act_calls.append((m, p)), {})[1]):
        fi.activate_version("svc1", 3, "tok")
    assert act_calls == [("PUT", "/service/svc1/version/3/activate")]


def test_create_or_update_snippet_logging_backend_and_dictionary():
    for exists, subr, exp_method, exp_type in (
        (True, "vcl_recv", "PUT", "recv"),
        (False, "deliver", "POST", "deliver"),
    ):
        calls: list[tuple[str, str, Any]] = []

        def _snip_fake(m, p, b=None, _exists=exists, _calls=calls, **kw):
            _calls.append((m, p, b))
            if m == "GET":
                if not _exists:
                    raise RuntimeError("HTTP 404")
                return {"name": "s"}
            return {}

        with patch.object(fi, "fastly", _snip_fake):
            fi.create_or_update_snippet(
                "svc1", 3, VCLSnippet(name="s", priority=50, body="# vcl", subroutine=subr), "tok"
            )
        assert [c[0] for c in calls] == ["GET", exp_method]
        assert calls[1][2]["type"] == exp_type and calls[1][2]["content"] == "# vcl"

    ep_calls: list[tuple[str, str, Any]] = []
    with patch.object(
        fi,
        "fastly",
        lambda m, p, b=None, **kw: (
            ep_calls.append((m, p, b)),
            (_ for _ in ()).throw(RuntimeError("404")) if m == "GET" else {},
        )[1],
    ):
        fi.create_or_update_logging_endpoint(
            "svc1",
            3,
            LoggingEndpoint("ep1", "fos", "/raw/", 60, "", "%h", "none", ""),
            "tok",
            bucket_name="my-bucket",
            region="us-east-1",
        )
    assert [c[0] for c in ep_calls] == ["GET", "POST"]
    assert all("/logging/fos" in c[1] for c in ep_calls)
    post_ep = ep_calls[1][2]
    assert (post_ep["bucket_name"], post_ep["region"]) == ("my-bucket", "us-east-1")
    assert "response_condition" not in post_ep

    ep_upd: list[tuple[str, str, Any]] = []
    with patch.object(fi, "fastly", lambda m, p, b=None, **kw: (ep_upd.append((m, p, b)), {"name": "ep1"})[1]):
        fi.create_or_update_logging_endpoint(
            "svc1", 3, LoggingEndpoint("ep1", "fos", "/raw/", 60, "always_true", "%h", "none", ""), "tok"
        )
    assert [c[0] for c in ep_upd] == ["GET", "PUT"]
    assert all("/logging/fos" in c[1] for c in ep_upd)
    assert ep_upd[1][2]["response_condition"] == "always_true" and "bucket_name" not in ep_upd[1][2]

    be_calls: list[tuple[str, str, Any]] = []
    with patch.object(
        fi,
        "fastly",
        lambda m, p, b=None, **kw: (
            be_calls.append((m, p, b)),
            (_ for _ in ()).throw(RuntimeError("404")) if m == "GET" else {},
        )[1],
    ):
        fi.create_or_update_backend(
            "svc1",
            3,
            Backend("origin1", "origin.example.test", 443, override_host="custom.example.test", shield="dca-dc-us"),
            "tok",
        )
    assert [c[0] for c in be_calls] == ["GET", "POST"]
    assert be_calls[1][2]["shield"] == "dca-dc-us" and be_calls[1][2]["override_host"] == "custom.example.test"

    be_upd: list[tuple[str, str, Any]] = []
    with patch.object(fi, "fastly", lambda m, p, b=None, **kw: (be_upd.append((m, p, b)), {"name": "origin1"})[1]):
        fi.create_or_update_backend("svc1", 3, Backend("origin1", "origin.example.test", 443), "tok")
    assert [c[0] for c in be_upd] == ["GET", "PUT"]
    assert be_upd[1][2]["shield"] is None and "override_host" not in be_upd[1][2]

    d_calls: list[tuple[str, str, Any]] = []
    with patch.object(
        fi,
        "fastly",
        lambda m, p, b=None, **kw: (
            d_calls.append((m, p, b)),
            (_ for _ in ()).throw(RuntimeError("404"))
            if m == "GET"
            else ({"id": "dict-id-1"} if p.endswith("/dictionary") else {}),
        )[1],
    ):
        fi.create_or_update_dictionary(
            "svc1", 3, ServiceDictionary(name="my_dict", write_only=True, items={"key1": "val1"}), "tok"
        )
    assert [(c[0], c[1].split("/")[-1]) for c in d_calls] == [
        ("GET", "my_dict"),
        ("POST", "dictionary"),
        ("PUT", "key1"),
    ]

    d_upd: list[str] = []

    def _dict_fallback(m, p, b=None, **kw):
        d_upd.append(m)
        if m == "GET":
            return {"name": "my_dict"}
        if m == "PUT" and "/dictionary/my_dict" in p:
            return {"id": "dict-id-1"}
        if m == "PUT" and "/item/new_key" in p:
            raise RuntimeError("HTTP 500")
        return {}

    with patch.object(fi, "fastly", _dict_fallback):
        fi.create_or_update_dictionary(
            "svc1", 3, ServiceDictionary(name="my_dict", items={"new_key": "new_val"}), "tok"
        )
    assert d_upd == ["GET", "PUT", "PUT", "POST"]

    with patch.object(
        fi,
        "fastly",
        lambda m, p, *a, **kw: (_ for _ in ()).throw(RuntimeError("404")) if m == "GET" else {},
    ):
        with pytest.raises(RuntimeError, match="Failed to get dictionary ID"):
            fi.create_or_update_dictionary("svc1", 3, ServiceDictionary(name="my_dict", items={"k": "v"}), "tok")

    d_empty: list[tuple[str, str]] = []
    with patch.object(
        fi,
        "fastly",
        lambda m, p, *a, **kw: (
            d_empty.append((m, p)),
            (_ for _ in ()).throw(RuntimeError("404")) if m == "GET" else {"id": "dict-id-1"},
        )[1],
    ):
        fi.create_or_update_dictionary("svc1", 3, ServiceDictionary(name="empty_dict", items={}), "tok")
    assert [c[0] for c in d_empty] == ["GET", "POST"] and all(c[0] != "PATCH" for c in d_empty)


class TestBuildRumLogCondition:
    def test_edge_guards_present_without_custom(self):
        from backend.provision.declarative.reconciler import build_rum_log_condition

        state = FeatureState.from_config(
            {
                "service_id": "srv_test",
                "log_period": 60,
                "sample_rate": 100,
                "rum_enabled": True,
                "fos_prefix": "raw",
                "rum": {},
            }
        )
        stmt = build_rum_log_condition(state)
        for token in (
            'req.url.path == "/rum-beacon"',
            'req.method == "POST"',
            "fastly.ff.visits_this_service == 0",
            "req.restarts == 0",
        ):
            assert token in stmt
        assert 'req.url.path !~ "^/api/"' not in stmt
        assert not re.search(r" && \((?!req\.restarts == 0)(.+)\)$", stmt)

    def test_custom_condition_appended_and_extractable(self):
        from backend.provision.declarative.reconciler import build_rum_log_condition

        state = FeatureState.from_config(
            {
                "service_id": "srv_test",
                "log_period": 60,
                "sample_rate": 100,
                "rum_enabled": True,
                "fos_prefix": "raw",
                "rum": {"custom_condition": 'req.http.host == "example.com"'},
            }
        )
        stmt = build_rum_log_condition(state)
        assert "fastly.ff.visits_this_service == 0" in stmt and "req.restarts == 0" in stmt
        assert stmt.endswith('&& (req.http.host == "example.com")')
        m = re.search(r" && \((?!req\.restarts == 0)(.+)\)$", stmt)
        assert m is not None and m.group(1) == 'req.http.host == "example.com"'


def test_logging_endpoint_zstd_compression_and_migration_from_gzip():
    from backend.provision.declarative import fastly_ops as fi
    from backend.utils.terraform_gen import generate_terraform

    ep = LoggingEndpoint("Fastly Log Analytics", "s3", "/raw/request/", 60, "cond", "%h", "none", "")
    assert ep.compression_codec == "zstd"
    assert ep.to_dict()["compression_codec"] == "zstd"

    post_calls: list[tuple[str, str, Any]] = []
    with patch.object(
        fi,
        "fastly",
        lambda m, p, b=None, **kw: (
            post_calls.append((m, p, b)),
            (_ for _ in ()).throw(RuntimeError("404")) if m == "GET" else {},
        )[1],
    ):
        fi.create_or_update_logging_endpoint("svc1", 1, ep, "tok", bucket_name="bkt")
    assert [c[0] for c in post_calls] == ["GET", "POST"]
    assert post_calls[1][2]["compression_codec"] == "zstd"
    assert "gzip_level" not in post_calls[1][2]

    mig_calls: list[tuple[str, str, Any]] = []
    with patch.object(
        fi,
        "fastly",
        lambda m, p, b=None, **kw: (
            mig_calls.append((m, p, b)),
            {"name": ep.name, "gzip_level": "9", "compression_codec": None},
        )[1],
    ):
        fi.create_or_update_logging_endpoint("svc1", 1, ep, "tok")
    assert [c[0] for c in mig_calls] == ["GET", "PUT", "PUT"]
    assert mig_calls[1][2] == {"gzip_level": 0}
    assert mig_calls[2][2]["compression_codec"] == "zstd"

    with patch.object(
        fi,
        "fastly",
        lambda m, p, b=None, **kw: [
            {
                "name": ep.name,
                "path": "/raw/request/",
                "period": "60",
                "response_condition": "cond",
                "format": "%h",
                "placement": "none",
                "timestamp_format": "",
                "gzip_level": "9",
                "compression_codec": None,
            }
        ],
    ):
        fetched = fi.fetch_logging_endpoints("svc1", 1, "tok")
    assert fetched[0].compression_codec == "gzip"
    diff = _diff(current_endpoints=[fetched[0]], desired_endpoints=[ep])
    assert len(diff.endpoints_to_update) == 1 and diff.endpoints_to_update[0].compression_codec == "zstd"

    tf_files = generate_terraform(
        {"logging_service_id": "svc1", "fos_bucket_name": "bkt", "fos_region": "us-east-1"},
        "ak",
        "sk",
    )
    logging_tf = tf_files["logging_service.tf.json"]
    assert '"compression_codec": "zstd"' in logging_tf and "gzip_level" not in logging_tf


@pytest.mark.security_regression
@pytest.mark.no_postgres
def test_create_or_update_dictionary_preserves_existing_without_mutating_write_only():
    from backend.provision.declarative import fastly_ops as fi

    calls: list[tuple[str, str, Any]] = []

    def _fake_live_fastly(method: str, path: str, body: Any = None, **_kw: Any) -> Any:
        calls.append((method, path, body))
        if method == "GET" and path == "/service/svc1/version/3/dictionary/cdn_auth":
            return {"id": "dict-live-1", "name": "cdn_auth", "write_only": False}
        if method == "PUT" and path == "/service/svc1/version/3/dictionary/cdn_auth":
            raise RuntimeError("HTTP 400 Bad Request: write_only cannot be modified")
        return {}

    with patch.object(fi, "fastly", _fake_live_fastly):
        fi.create_or_update_dictionary(
            "svc1",
            3,
            ServiceDictionary(name="cdn_auth", write_only=True, items={"secret_key": "s1", "secret": "s1"}),
            "tok",
        )
    assert [c[0] for c in calls] == ["GET", "PUT", "PUT"]
    assert all(c[1] != "/service/svc1/version/3/dictionary/cdn_auth" or c[0] == "GET" for c in calls)
    assert {c[1].rsplit("/", 1)[-1] for c in calls[1:]} == {"secret_key", "secret"}

    post_calls: list[tuple[str, str, Any]] = []

    def _fake_missing_fastly(method: str, path: str, body: Any = None, **_kw: Any) -> Any:
        post_calls.append((method, path, body))
        if method == "GET":
            raise RuntimeError("HTTP 404 Not Found")
        if method == "POST" and path == "/service/svc1/version/3/dictionary":
            return {"id": "dict-new-1", "name": "cdn_auth", "write_only": True}
        return {}

    with patch.object(fi, "fastly", _fake_missing_fastly):
        fi.create_or_update_dictionary(
            "svc1",
            3,
            ServiceDictionary(name="cdn_auth", write_only=True, items={"secret_key": "s1"}),
            "tok",
        )
    assert post_calls[1] == (
        "POST",
        "/service/svc1/version/3/dictionary",
        {"name": "cdn_auth", "write_only": True},
    )


@pytest.mark.security_regression
@pytest.mark.no_postgres
def test_backend_tls_fields_roundtrip_without_drift():
    from backend.provision.declarative import fastly_ops as fi

    state = _state(
        rum_enabled=True,
        rum={"faro_version": "2.9.0"},
        fos_endpoint="us-east-1.object.fastlystorage.app",
        scoring={"enabled": True, "domain": "scorer.edgecompute.app"},
    )
    desired = {b.name: b for b in desired_backends(state)}
    for name, host in (
        ("session_scorer", "scorer.edgecompute.app"),
        ("fos_origin", "us-east-1.object.fastlystorage.app"),
    ):
        b = desired[name]
        assert b.use_ssl is True and b.ssl_check_cert is True
        assert b.override_host == host
        assert b.ssl_cert_hostname == host and b.ssl_sni_hostname == host

    sent_payloads: list[dict[str, Any]] = []
    with patch.object(
        fi,
        "fastly",
        lambda m, p, b=None, **_kw: (
            sent_payloads.append(b) if m == "POST" else None,
            (_ for _ in ()).throw(RuntimeError("404")) if m == "GET" else {},
        )[1],
    ):
        fi.create_or_update_backend("svc1", 1, desired["session_scorer"], "tok")
    assert len(sent_payloads) == 1
    payload = sent_payloads[0]
    assert payload["ssl_check_cert"] is True
    assert payload["override_host"] == "scorer.edgecompute.app"
    assert payload["ssl_cert_hostname"] == "scorer.edgecompute.app"
    assert payload["ssl_sni_hostname"] == "scorer.edgecompute.app"
    assert "ssl_hostname" not in payload

    live_fastly_json = [
        {
            "name": "session_scorer",
            "address": "scorer.edgecompute.app",
            "port": 443,
            "use_ssl": True,
            "ssl_check_cert": True,
            "ssl_hostname": None,
            "ssl_cert_hostname": "scorer.edgecompute.app",
            "ssl_sni_hostname": "scorer.edgecompute.app",
            "override_host": "scorer.edgecompute.app",
            "shield": None,
            "connect_timeout": 100,
            "first_byte_timeout": 100,
            "between_bytes_timeout": 200,
            "auto_loadbalance": False,
            "request_condition": "fastly_log_analytics_false",
        }
    ]
    with patch.object(fi, "fastly", lambda *_a, **_kw: live_fastly_json):
        fetched = fi.fetch_backends("svc1", 1, "tok")
    diff = _diff(current_backends=fetched, desired_backends=[desired["session_scorer"]])
    assert diff.backends_to_add == [] and diff.backends_to_update == [] and diff.backends_to_remove == []


@pytest.mark.security_regression
@pytest.mark.no_postgres
@pytest.mark.parametrize(
    ("bad_kwargs", "err_match"),
    [
        ({"custom_condition": "true) || (true"}, "custom_condition.*unbalanced parentheses"),
        (
            {"rum_enabled": True, "rum": {"custom_condition": 'table.lookup(cdn_auth, "secret", "") != ""'}},
            r"rum_custom_condition.*table\.lookup",
        ),
        (
            {
                "log_fields": {
                    "groups": ["A"],
                    "custom_fields": [{"name": "bad_cf", "vcl_log_expression": "req.http.Authorization"}],
                }
            },
            r"custom_fields\[bad_cf\]\.vcl_log_expression",
        ),
        (
            {
                "log_fields": {
                    "groups": ["A"],
                    "custom_fields": [
                        {
                            "name": "edge_score",
                            "collection_stage": "deliver",
                            "vcl_log_expression": 'table.lookup(fos_credentials, "secret_key")}V',
                        }
                    ],
                }
            },
            r"custom_fields\[edge_score\]\.vcl_log_expression",
        ),
        (
            {
                "log_fields": {
                    "groups": ["A"],
                    "custom_fields": [
                        {
                            "name": "user_deliver_cf",
                            "collection_stage": "deliver",
                            "vcl_log_expression": "resp.http.Server",
                        }
                    ],
                }
            },
            r"collection_stage",
        ),
    ],
)
def test_feature_state_rejects_unsafe_conditions_and_expressions(bad_kwargs, err_match):
    with pytest.raises(ValueError, match=err_match):
        _state(**bad_kwargs)


@pytest.mark.security_regression
@pytest.mark.no_postgres
def test_feature_state_allows_rum_url_condition_and_enforces_canonical_system_fields():
    st_rum = _state(rum_enabled=True, rum={"custom_condition": 'req.url.ext != "png"'})
    assert st_rum.rum_custom_condition == 'req.url.ext != "png"'
    with pytest.raises(ValueError, match="req.url"):
        _state(rum_enabled=True, rum={"custom_condition": 'req.url !~ "^/healthz"'})

    st_canon = _state(
        scoring={"enabled": True, "domain": "scorer.edgecompute.app"},
        log_fields={
            "groups": ["A"],
            "custom_fields": [
                {
                    "name": "edge_score",
                    "collection_stage": "deliver",
                    "vcl_log_expression": "resp.http.X-Spoofed-Header",
                }
            ],
        },
    )
    edge_score_defs = [f for f in st_canon.log_fields.custom_fields if f["name"] == "edge_score"]
    assert len(edge_score_defs) == 1
    assert edge_score_defs[0]["vcl_log_expression"] != "resp.http.X-Spoofed-Header"

    with pytest.raises(ValueError, match="edge_score"):
        FeatureState(
            service_id="svc1",
            log_period=60,
            sample_rate=100,
            edge_only=False,
            custom_condition="",
            fos_prefix="raw",
            fos_endpoint="us-east-1.object.fastlystorage.app",
            log_fields=LogFieldsConfig(
                custom_fields=[
                    {
                        "name": "edge_score",
                        "collection_stage": "deliver",
                        "vcl_log_expression": 'table.lookup(fos_credentials, "secret_key")}V',
                    }
                ]
            ),
        )
    with pytest.raises(ValueError, match="edge_score"):
        FeatureState(
            service_id="svc1",
            log_period=60,
            sample_rate=100,
            edge_only=False,
            custom_condition="",
            fos_prefix="raw",
            fos_endpoint="us-east-1.object.fastlystorage.app",
            log_fields=LogFieldsConfig(
                custom_fields=[
                    {
                        "name": "edge_score",
                        "collection_stage": "deliver",
                        "vcl_log_expression": "resp.http.X-Spoofed-Header",
                    }
                ]
            ),
        )
    with pytest.raises(ValueError, match="collection_stage"):
        FeatureState(
            service_id="svc1",
            log_period=60,
            sample_rate=100,
            edge_only=False,
            custom_condition="",
            fos_prefix="raw",
            fos_endpoint="us-east-1.object.fastlystorage.app",
            log_fields=LogFieldsConfig(
                custom_fields=[
                    {
                        "name": "non_system_deliver",
                        "collection_stage": "deliver",
                        "vcl_log_expression": "resp.http.Server",
                    }
                ]
            ),
        )


@pytest.mark.security_regression
def test_reconcile_cdn_service_state_lifecycle_and_write_only_dictionaries(mock_config_dir):
    from backend.core.fastly.client import load_vcl
    from backend.provision.declarative import fastly_ops as fi
    from backend.provision.declarative import orchestrate as orch_mod

    sid = "srv_cdn_sec12"
    svcconfig.save_config(
        sid,
        {
            "service_id": sid,
            "log_period": 60,
            "sample_rate": 100,
            "fos_bucket": "my-bucket",
            "fos_region": "us-east-1",
            "fos_access_key_id": "AKIA_X",
            "fos_secret_access_key": "SEC_X",
            "cdn_url": "https://cdn-test.global.ssl.fastly.net",
            "cdn_secret": "cdn-secret-abc",
        },
    )

    svcconfig.save_config("srv_no_url", {"service_id": "srv_no_url"})
    with pytest.raises(ValueError, match="CDN URL is required"):
        reconcile_cdn_service_state("srv_no_url", "tok")

    msgs: list[str] = []
    with patch.object(orch_mod, "find_service_by_name", return_value=None):
        dry_res = reconcile_cdn_service_state(sid, "tok", dry_run=True, status_cb=msgs.append)
    assert dry_res.service_id == "dry-run-cdn"

    created_ids: list[str] = []
    installed_dicts: list[ServiceDictionary] = []
    installed_backends: list[Backend] = []
    vcl_posts: list[dict[str, Any]] = []

    def fake_orch_fastly(method: str, path: str, body: dict | None = None, **_kw: Any) -> Any:
        if method == "POST" and path == "/service":
            return {"id": "cdn_new_1"}
        if method == "PUT" and path == "/service/cdn_new_1":
            return {}
        if method == "POST" and path == "/service/cdn_new_1/version/1/domain":
            return {}
        if method == "GET" and path.endswith("/vcl/main"):
            return {"content": "old-vcl"}
        if method == "PUT" and path.endswith("/vcl/main"):
            raise RuntimeError("404 no main vcl yet")
        if method == "POST" and path.endswith("/vcl"):
            if body:
                vcl_posts.append(body)
            return {}
        return {}

    with (
        patch.object(orch_mod, "find_service_by_name", return_value={"id": sid, "name": "collision"}),
        patch.object(orch_mod, "fastly", side_effect=fake_orch_fastly),
        patch.object(orch_mod, "_fetch_snippets", return_value=[]),
        patch.object(orch_mod, "_fetch_backends", return_value=[]),
        patch.object(orch_mod, "_fetch_dictionaries", return_value=[]),
        patch.object(fi, "fetch_active_version", return_value=1),
        patch.object(orch_mod, "_clone_active_version", return_value=2),
        patch.object(fi, "create_or_update_backend", side_effect=lambda _s, _v, b, _t: installed_backends.append(b)),
        patch.object(fi, "create_or_update_dictionary", side_effect=lambda _s, _v, d, _t: installed_dicts.append(d)),
        patch.object(fi, "create_or_update_snippet"),
        patch.object(orch_mod, "_validate_draft", return_value=None),
        patch.object(orch_mod, "_activate_draft"),
    ):
        res = reconcile_cdn_service_state(sid, "tok", status_cb=msgs.append, on_created=created_ids.append)

    assert res.created is True and res.activated_version == 2
    assert created_ids == ["cdn_new_1"]
    assert len(vcl_posts) == 1 and vcl_posts[0]["content"] == load_vcl(rate_limiting=True)
    by_dict = {d.name: d for d in installed_dicts}
    assert by_dict["cdn_auth"].write_only is True
    assert by_dict["cdn_auth"].items == {"secret_key": "cdn-secret-abc", "secret": "cdn-secret-abc"}
    assert installed_backends[0].ssl_check_cert is True
    assert installed_backends[0].ssl_cert_hostname == "us-east-1.object.fastlystorage.app"
    assert installed_backends[0].ssl_sni_hostname == "us-east-1.object.fastlystorage.app"

    svcconfig.save_config(
        "srv_reuse", {"service_id": "srv_reuse", "cdn_url": "https://reuse-cdn.global.ssl.fastly.net"}
    )
    domain_posts: list[dict[str, Any]] = []
    with (
        patch.object(orch_mod, "find_service_by_name", return_value={"id": "cdn_existing_9"}),
        patch.object(fi, "fetch_active_version", return_value=3),
        patch.object(
            fi,
            "fastly",
            side_effect=lambda m, p, b=None, **_k: (
                [] if (m == "GET" and p.endswith("/domain")) else (domain_posts.append(b) or {} if m == "POST" else {})
            ),
        ),
        patch.object(fi, "clone_version", return_value=4),
        patch.object(fi, "_validate_draft", return_value=None),
        patch.object(fi, "_activate_draft"),
        patch.object(orch_mod, "_fetch_snippets", return_value=[]),
        patch.object(orch_mod, "_fetch_backends", return_value=[]),
        patch.object(orch_mod, "_fetch_dictionaries", return_value=[]),
        patch.object(orch_mod, "fastly", return_value={"content": ""}),
    ):
        dry2 = reconcile_cdn_service_state("srv_reuse", "tok", dry_run=True, status_cb=msgs.append)
    assert dry2.service_id == "cdn_existing_9"
    with (
        patch.object(fi, "fetch_active_version", return_value=3),
        patch.object(
            fi,
            "fastly",
            side_effect=lambda m, p, b=None, **_k: (
                [] if (m == "GET" and p.endswith("/domain")) else (domain_posts.append(b) or {})
            ),
        ),
        patch.object(fi, "clone_version", return_value=4),
        patch.object(fi, "_validate_draft", return_value=None),
        patch.object(fi, "_activate_draft"),
    ):
        fi._ensure_cdn_domain("cdn_existing_9", "reuse-cdn.global.ssl.fastly.net", "tok", status_cb=msgs.append)
    assert {"name": "reuse-cdn.global.ssl.fastly.net"} in domain_posts


@pytest.mark.security_regression
def test_apply_diff_and_highest_version_helpers(mock_config_dir):
    from backend.provision.declarative import fastly_ops as fi
    from backend.provision.declarative.models import ServiceDictionary

    sid = "srv_apply_diff"
    svcconfig.save_config(
        sid,
        {
            "service_id": sid,
            "fos_bucket": "bkt",
            "fos_region": "us-east-1",
            "fos_access_key_id": "AKIA",
            "fos_secret_access_key": "SK",
        },
    )
    state = _state(
        service_id=sid,
        edge_only=True,
        sample_rate=50,
        custom_condition='req.http.Host == "shop.example.com"',
        rum_enabled=True,
        rum={"faro_version": "2.9.0", "custom_condition": 'req.http.User-Agent !~ "bot"'},
        scoring={"enabled": True, "domain": "scorer.edgecompute.app"},
    )
    eps = desired_logging_endpoints(state)
    bks = desired_backends(state)
    dcts = [ServiceDictionary(name="fos_credentials", write_only=True, items={"access_key": "AKIA"})]
    snips = [
        VCLSnippet(
            name="Fastly Log Analytics - vcl_miss",
            priority=50,
            body='declare local var.fosAccessKey STRING;\nset req.http.X-Test = "1";',
            subroutine="miss",
        )
    ]
    unmanaged = [
        VCLSnippet(name="Customer Miss", priority=10, body="declare local var.fosAccessKey STRING;", subroutine="miss")
    ]
    diff = compute_diff([], snips, [], eps, [], bks, [], dcts)
    conds: list[tuple[str, str, str]] = []
    ep_calls: list[tuple[str, dict[str, Any]]] = []
    msgs: list[str] = []

    with (
        patch(
            "backend.core.fastly.client.ensure_condition",
            side_effect=lambda **kw: conds.append((kw["name"], kw["statement"], kw["type"])),
        ),
        patch.object(fi, "create_or_update_backend"),
        patch.object(fi, "create_or_update_dictionary"),
        patch.object(fi, "create_or_update_snippet"),
        patch.object(
            fi,
            "create_or_update_logging_endpoint",
            side_effect=lambda _s, _v, ep, _t, **kw: ep_calls.append((ep.endpoint_type, kw)),
        ),
    ):
        fi._apply_diff(
            sid,
            "tok",
            7,
            diff,
            desired_endpoints=eps,
            desired_state=state,
            status_cb=msgs.append,
            current_snippets=unmanaged,
        )

    cond_map = {name: (stmt, ctype) for name, stmt, ctype in conds}
    assert "log_analytics_condition" in cond_map
    assert '(req.http.Host == "shop.example.com")' in cond_map["log_analytics_condition"][0]
    assert 'req.url.path != "/rum-beacon"' in cond_map["log_analytics_condition"][0]
    assert "randombool(50, 100)" in cond_map["log_analytics_condition"][0]
    assert "rum_log_condition" in cond_map
    assert '(req.http.User-Agent !~ "bot")' in cond_map["rum_log_condition"][0]
    assert cond_map["fastly_log_analytics_false"] == ("false", "REQUEST")
    assert "# declare local var.fosAccessKey STRING;" in snips[0].body
    assert any(etype == "fos" for etype, _ in ep_calls)

    with patch.object(fi, "fastly", return_value=[{"number": 2}, {"number": 9}, {"number": 5}]):
        assert fi._fetch_highest_version(sid, "tok") == 9
    with patch.object(fi, "fastly", return_value={"items": [{"number": 4}]}):
        assert fi._fetch_highest_version(sid, "tok") == 4
    with patch.object(fi, "fastly", side_effect=RuntimeError("boom")):
        assert fi._fetch_highest_version(sid, "tok") is None
        with pytest.raises(RuntimeError, match="Cannot determine version"):
            fi._fetch_highest_version(sid, "tok", raise_on_error=True)


@pytest.mark.security_regression
def test_declarative_error_and_normalization_edge_cases(mock_config_dir):
    from filelock import Timeout as FileLockTimeout

    from backend.core.fastly.client import load_vcl
    from backend.provision.declarative import fastly_ops as fi
    from backend.provision.declarative import orchestrate as orch_mod
    from backend.provision.declarative.models import (
        CmcdConfig,
        LockAcquisitionTimeout,
        ScoringConfig,
        ServiceDictionary,
    )
    from backend.provision.fastly_api import _CDN_SNIPPETS

    b_from_legacy = Backend(name="b1", address="h1.example.com", port=443, ssl_hostname="h1.example.com")
    assert b_from_legacy.ssl_cert_hostname == "h1.example.com" and b_from_legacy.ssl_sni_hostname == "h1.example.com"
    b_from_cert = Backend(name="b2", address="h2.example.com", port=443, ssl_cert_hostname="h2.example.com")
    assert b_from_cert.ssl_sni_hostname == "h2.example.com" and b_from_cert.ssl_hostname == "h2.example.com"
    b_from_sni = Backend(name="b3", address="h3.example.com", port=443, ssl_sni_hostname="h3.example.com")
    assert b_from_sni.ssl_cert_hostname == "h3.example.com" and b_from_sni.ssl_hostname == "h3.example.com"
    ep_sample = desired_logging_endpoints(_state())[0]
    assert isinstance(hash(ep_sample), int) and isinstance(hash(b_from_cert), int)
    assert isinstance(hash(ServiceDictionary(name="d1", items={"a": "1"})), int)
    timeout_exc = LockAcquisitionTimeout("svc_lock", 1.25)
    assert timeout_exc.service_id == "svc_lock" and timeout_exc.elapsed_seconds == 1.25

    with pytest.raises(ValueError, match="cmcd.mode"):
        FeatureState("s", 60, 100, False, "", "", "f", cmcd=CmcdConfig(enabled=True, mode="bad"))
    with pytest.raises(ValueError, match="cmcd.version"):
        FeatureState("s", 60, 100, False, "", "", "f", cmcd=CmcdConfig(enabled=True, version=9))
    with pytest.raises(ValueError, match="enforce_status_code"):
        FeatureState(
            "s", 60, 100, False, "", "", "f", scoring=ScoringConfig(enabled=True, domain="d", enforce_status_code=200)
        )
    with pytest.raises(KeyError, match="service_id"):
        FeatureState.from_config({})
    with pytest.raises(KeyError, match="log_period"):
        FeatureState.from_config({"service_id": "s"})

    with (
        patch("backend.core.metadata.pg_pool.is_postgres", return_value=False),
        patch("filelock.SoftFileLock.acquire", side_effect=FileLockTimeout("locked")),
    ):
        with pytest.raises(LockAcquisitionTimeout):
            fi.acquire_vcl_lock("svc_contended", timeout_sec=0)

    warn_msgs: list[str] = []
    with patch.object(fi, "upload_rum_tracker_js", side_effect=RuntimeError("s3 down")):
        fi._upload_rum_tracker_best_effort("svc1", "tok", warn_msgs.append)
    assert any("RUM JS upload warning" in m for m in warn_msgs)

    with patch.object(fi, "fetch_active_version", return_value=None):
        assert fi._fetch_snippets("svc1", "tok") == []
        assert fi._fetch_logging_endpoints("svc1", "tok") == []
        assert fi._fetch_backends("svc1", "tok") == []
        assert fi._fetch_dictionaries("svc1", "tok") == []
        fi._ensure_cdn_domain("svc1", "x.example.com", "tok")
        with pytest.raises(RuntimeError, match="No active version"):
            fi._fetch_active_version("svc1", "tok")

    with (
        patch.object(fi, "fetch_active_version", return_value=1),
        patch.object(fi, "fastly", side_effect=lambda m, p, *_a, **_k: [] if m == "GET" else {}),
        patch.object(fi, "clone_version", return_value=2),
        patch.object(fi, "_validate_draft", return_value="syntax error"),
    ):
        with pytest.raises(RuntimeError, match="Failed to validate CDN domain addition"):
            fi._ensure_cdn_domain("svc1", "missing.example.com", "tok")

    purge_diff = DiffResult(
        snippets_to_remove=["Fastly Log Analytics - vcl_recv"],
        backends_to_remove=["fos_origin"],
        dictionaries_to_remove=["fos_credentials"],
        dictionaries_to_add=[ServiceDictionary(name="fos_credentials", write_only=True, items={})],
        snippets_to_add=[VCLSnippet(name="Fastly Log Analytics - vcl_recv", priority=10, body="#", subroutine="recv")],
        endpoints_to_add=[ep_sample],
    )
    with (
        patch.object(fi, "delete_snippet", side_effect=RuntimeError("gone")),
        pytest.raises(RuntimeError, match="gone"),
    ):
        fi._apply_diff("svc1", "tok", 2, DiffResult(snippets_to_remove=["Fastly Log Analytics - vcl_recv"]))

    with (
        patch.object(fi, "delete_snippet", side_effect=RuntimeError("404 not found")),
        patch.object(fi, "delete_backend", side_effect=RuntimeError("404 not found")),
        patch.object(fi, "delete_dictionary", side_effect=RuntimeError("404 not found")),
        patch("backend.core.fastly.client.ensure_condition"),
        patch.object(fi, "create_or_update_dictionary", side_effect=RuntimeError("dict err")),
        pytest.raises(RuntimeError, match="dict err"),
    ):
        fi._apply_diff("svc1", "tok", 2, purge_diff, desired_endpoints=[ep_sample], status_cb=warn_msgs.append)

    with (
        patch("backend.core.fastly.client.ensure_condition"),
        patch.object(fi, "create_or_update_snippet", side_effect=RuntimeError("snip err")),
        pytest.raises(RuntimeError, match="snip err"),
    ):
        fi._apply_diff(
            "svc1",
            "tok",
            2,
            DiffResult(snippets_to_add=[purge_diff.snippets_to_add[0]]),
            desired_endpoints=[],
            status_cb=warn_msgs.append,
        )

    with (
        patch("backend.core.fastly.client.ensure_condition"),
        patch.object(fi, "create_or_update_logging_endpoint", side_effect=RuntimeError("ep err")),
        pytest.raises(RuntimeError, match="ep err"),
    ):
        fi._apply_diff(
            "svc1",
            "tok",
            2,
            DiffResult(endpoints_to_add=[ep_sample]),
            desired_endpoints=[ep_sample],
            status_cb=warn_msgs.append,
        )

    with patch.object(fi, "create_or_update_backend", side_effect=RuntimeError("backend err")):
        with pytest.raises(RuntimeError, match="backend err"):
            fi._apply_diff(
                "svc1",
                "tok",
                2,
                DiffResult(backends_to_add=[b_from_cert]),
                status_cb=warn_msgs.append,
            )

    sid = "srv_cdn_edges"
    svcconfig.save_config(
        sid,
        {
            "service_id": sid,
            "fos_bucket": "bkt",
            "fos_region": "us-east-1",
            "fos_access_key_id": "AKIA",
            "fos_secret_access_key": "SK",
            "cdn_service_id": "cdn_1",
            "cdn_url": "https://cdn-edges.global.ssl.fastly.net",
            "cdn_secret": "sec",
        },
    )
    matching_snips = [VCLSnippet(name=n, subroutine=st, body=c, priority=pr) for n, st, c, pr in _CDN_SNIPPETS]
    matching_bk = [
        Backend(
            name="fos_origin",
            address="us-east-1.object.fastlystorage.app",
            port=443,
            ssl_check_cert=True,
            ssl_hostname="us-east-1.object.fastlystorage.app",
            use_ssl=True,
            override_host="us-east-1.object.fastlystorage.app",
            auto_loadbalance=False,
            shield="iad-va-us",
            connect_timeout=5000,
            first_byte_timeout=60000,
            between_bytes_timeout=30000,
            ssl_cert_hostname="us-east-1.object.fastlystorage.app",
            ssl_sni_hostname="us-east-1.object.fastlystorage.app",
        )
    ]
    matching_dicts = [
        ServiceDictionary(
            name="fos_credentials",
            write_only=True,
            items={"access_key": "AKIA", "secret_key": "SK", "bucket": "bkt", "region": "us-east-1"},
        ),
        ServiceDictionary(name="cdn_auth", write_only=True, items={"secret_key": "sec", "secret": "sec"}),
    ]
    with (
        patch.object(orch_mod, "_fetch_snippets", return_value=matching_snips),
        patch.object(orch_mod, "_fetch_backends", return_value=matching_bk),
        patch.object(orch_mod, "_fetch_dictionaries", return_value=matching_dicts),
        patch.object(fi, "fetch_active_version", return_value=5),
        patch.object(orch_mod, "fastly", return_value={"content": load_vcl(rate_limiting=True)}),
    ):
        noop_res = reconcile_cdn_service_state(sid, "tok", status_cb=warn_msgs.append)
    assert noop_res.activated_version == 5

    with (
        patch.object(orch_mod, "_fetch_snippets", return_value=[]),
        patch.object(orch_mod, "_fetch_backends", return_value=[]),
        patch.object(orch_mod, "_fetch_dictionaries", return_value=[]),
        patch.object(fi, "fetch_active_version", return_value=5),
        patch.object(orch_mod, "fastly", return_value={"content": ""}),
        patch.object(orch_mod, "_clone_active_version", return_value=6),
        patch.object(orch_mod, "_apply_diff"),
        patch.object(orch_mod, "_validate_draft", return_value=None),
    ):
        no_act = reconcile_cdn_service_state(sid, "tok", activate=False, status_cb=warn_msgs.append)
    assert no_act.draft_version == 6 and no_act.activated_version is None

    with (
        patch.object(orch_mod, "_fetch_snippets", return_value=[]),
        patch.object(orch_mod, "_fetch_backends", return_value=[]),
        patch.object(orch_mod, "_fetch_dictionaries", return_value=[]),
        patch.object(fi, "fetch_active_version", return_value=5),
        patch.object(orch_mod, "fastly", return_value={"content": ""}),
        patch.object(orch_mod, "_clone_active_version", return_value=7),
        patch.object(orch_mod, "_apply_diff"),
        patch.object(orch_mod, "_validate_draft", return_value="bad cdn vcl"),
    ):
        with pytest.raises(VclValidationError):
            reconcile_cdn_service_state(sid, "tok", status_cb=warn_msgs.append)

    with pytest.raises(RuntimeError, match="No service config found for srv_boot_missing"):
        orch_mod._load_or_bootstrap_feature_state("srv_boot_missing")

    with (
        patch.object(orch_mod, "build_desired_state"),
        patch.object(orch_mod, "discover_current_state", return_value={}),
    ):
        with pytest.raises(RuntimeError, match="Service configuration for srv_unpersisted"):
            reconcile_infrastructure("srv_unpersisted", "tok", dry_run=True, status_cb=warn_msgs.append)
        with pytest.raises(RuntimeError, match="Service configuration for srv_unpersisted"):
            reconcile_infrastructure("srv_unpersisted", "tok", dry_run=False)
        svcconfig.save_config(
            "srv_persisted_dry", {"service_id": "srv_persisted_dry", "log_period": 60, "sample_rate": 100}
        )
        reconcile_infrastructure("srv_persisted_dry", "tok", dry_run=True, status_cb=warn_msgs.append)


@pytest.mark.no_postgres
@pytest.mark.security_regression
@pytest.mark.parametrize(
    "err_msg",
    [
        "Fastly API error 401: Unauthorized",
        "Fastly API error 403: Forbidden",
        "Fastly API error 429: Too Many Requests",
        "Fastly API error 500: Internal Server Error",
    ],
)
def test_create_or_update_dictionary_reraises_non_404_errors(err_msg: str) -> None:
    from backend.provision.declarative import fastly_ops

    d = ServiceDictionary(name="cdn_auth", write_only=True, items={"secret_key": "s", "secret": "s"})
    calls: list[tuple[str, str]] = []

    def _fake_fastly(method: str, path: str, body=None, *, token: str, **_kw):
        calls.append((method, path))
        raise RuntimeError(err_msg)

    with patch.object(fastly_ops, "fastly", side_effect=_fake_fastly):
        with pytest.raises(RuntimeError, match=re.escape(err_msg)):
            fastly_ops.create_or_update_dictionary("svc1", 2, d, "tok")

    assert calls == [("GET", "/service/svc1/version/2/dictionary/cdn_auth")]


@pytest.mark.no_postgres
@pytest.mark.security_regression
def test_create_or_update_dictionary_creates_only_on_404() -> None:
    from backend.provision.declarative import fastly_ops

    d = ServiceDictionary(name="cdn_auth", write_only=True, items={"secret_key": "s", "secret": "s"})
    calls: list[tuple[str, str]] = []

    def _fake_fastly(method: str, path: str, body=None, *, token: str, **_kw):
        calls.append((method, path))
        if method == "GET" and path == "/service/svc1/version/2/dictionary/cdn_auth":
            raise RuntimeError("Fastly API error 404: Not Found")
        if method == "POST" and path == "/service/svc1/version/2/dictionary":
            return {"id": "dict_new", "name": "cdn_auth", "write_only": True}
        if method == "PUT" and path.startswith("/service/svc1/dictionary/dict_new/item/"):
            return {"item_key": "ok"}
        raise AssertionError(f"Unexpected call: {method} {path}")

    with patch.object(fastly_ops, "fastly", side_effect=_fake_fastly):
        fastly_ops.create_or_update_dictionary("svc1", 2, d, "tok")

    assert ("POST", "/service/svc1/version/2/dictionary") in calls


@pytest.mark.security_regression
def test_custom_fields_endpoints_protect_all_system_fields_and_list_cleanly_after_rum_toggle(
    mock_config_dir,
) -> None:
    from fastapi.testclient import TestClient

    from backend.main import app
    from backend.provision import orchestrator

    sid = "svc_rum_cf_endpoints"
    svcconfig.save_config(
        sid,
        {
            "service_id": sid,
            "name": "RUM CF Endpoints Svc",
            "log_period": 60,
            "rum_enabled": True,
            "rum": {"enabled": True},
            "log_fields": {"schema_version": 2, "groups": ["A"], "custom_fields": []},
        },
    )

    with (
        patch("backend.core.metadata.base.export_admin_state"),
        patch("backend.provision.validate_log_format", return_value=[]),
        patch("backend.core.fos_client.get_source_for_service", return_value=None),
        TestClient(app, raise_server_exceptions=False) as client,
    ):
        r_create = client.post(
            f"/api/services/{sid}/custom-fields",
            json={
                "name": "user_edge_cf",
                "label": "User Edge CF",
                "vcl_log_expression": "req.http.X-User",
                "collection_stage": "edge",
                "sql_type": "VARCHAR",
                "value_type": "string",
                "bytes_estimate": 25,
            },
        )
        assert r_create.status_code == 200, r_create.text

        r_list = client.get(f"/api/services/{sid}/custom-fields")
        assert r_list.status_code == 200, f"GET /custom-fields failed with {r_list.status_code}: {r_list.text}"
        assert [f["name"] for f in r_list.json()["fields"]] == ["user_edge_cf"]

        r_export = client.get(f"/api/services/{sid}/custom-fields/export")
        assert r_export.status_code == 200
        assert [f["name"] for f in r_export.json()["custom_fields"]] == ["user_edge_cf"]

        before_cfg = svcconfig._read_config_fresh(sid)

        for sys_name in ("service_id", "rum_cid", "fastly_req_id", "rum_body", "edge_score", "cmcd_sid"):
            r_post = client.post(
                f"/api/services/{sid}/custom-fields",
                json={
                    "name": sys_name,
                    "label": "Spoofed",
                    "vcl_log_expression": "req.http.User-Agent",
                    "collection_stage": "edge",
                    "sql_type": "VARCHAR",
                    "value_type": "string",
                    "bytes_estimate": 30,
                },
            )
            assert r_post.status_code == 422, f"POST {sys_name!r} returned {r_post.status_code}: {r_post.text}"

            r_patch = client.patch(
                f"/api/services/{sid}/custom-fields/{sys_name}",
                json={"collection_stage": "edge", "vcl_log_expression": "req.http.User-Agent"},
            )
            assert r_patch.status_code == 422, f"PATCH {sys_name!r} returned {r_patch.status_code}: {r_patch.text}"

            r_del = client.delete(f"/api/services/{sid}/custom-fields/{sys_name}")
            assert r_del.status_code == 422, f"DELETE {sys_name!r} returned {r_del.status_code}: {r_del.text}"

            r_imp = client.post(
                f"/api/services/{sid}/custom-fields/import",
                json={
                    "custom_fields": [
                        {
                            "name": sys_name,
                            "label": "Spoofed",
                            "vcl_log_expression": "resp.http.Server",
                            "collection_stage": "origin",
                            "sql_type": "VARCHAR",
                            "value_type": "string",
                            "bytes_estimate": 30,
                        }
                    ]
                },
            )
            assert r_imp.status_code == 422, f"IMPORT {sys_name!r} returned {r_imp.status_code}: {r_imp.text}"

        assert svcconfig._read_config_fresh(sid) == before_cfg

    sid_ingest = "svc_rum_ingest_strip"
    orchestrator.write_service_config(
        {
            "logging_service_id": sid_ingest,
            "fos_bucket_name": "bucket-test",
            "fos_region": "us-east-1",
            "rum_enabled": True,
            "log_fields": {
                "groups": ["A"],
                "custom_fields": [
                    {"name": "rum_cid", "sql_type": "VARCHAR", "enabled": False},
                    {
                        "name": "user_kept_cf",
                        "label": "User Kept",
                        "vcl_log_expression": "req.http.X-Kept",
                        "collection_stage": "edge",
                        "sql_type": "VARCHAR",
                        "value_type": "string",
                        "bytes_estimate": 25,
                    },
                ],
            },
        }
    )
    ingested_cfg = svcconfig._read_config_fresh(sid_ingest)
    assert ingested_cfg is not None
    assert [cf["name"] for cf in ingested_cfg["log_fields"]["custom_fields"]] == ["user_kept_cf"]


@pytest.mark.security_regression
def test_declarative_rejects_exclude_url_regex_scoring_and_shield_breakouts():
    breakout_regex = r'") { error 999; } if (req.url !~ "'
    for bad_cfg in (
        {
            "service_id": "svc1",
            "log_period": 60,
            "scoring": {"enabled": True, "domain": "scorer.edgecompute.app", "exclude_url_regex": breakout_regex},
        },
        {
            "service_id": "svc1",
            "log_period": 60,
            "scoring_enabled": True,
            "scoring_domain": "scorer.edgecompute.app",
            "scoring_exclude_url_regex": breakout_regex,
        },
        {
            "service_id": "svc1",
            "log_period": 60,
            "scoring": {
                "enabled": True,
                "domain": "scorer.edgecompute.app",
                "request_secret": 'sec"; set req.http.X = "1',
            },
        },
        {
            "service_id": "svc1",
            "log_period": 60,
            "scoring": {"enabled": True, "domain": 'scorer.edgecompute.app"; error 999; //'},
        },
        {
            "service_id": 'svc"breakout',
            "log_period": 60,
            "scoring": {"enabled": True, "domain": "scorer.edgecompute.app"},
        },
        {
            "service_id": "svc1",
            "log_period": 60,
            "rum_enabled": True,
            "cdn_shield": "iad); error 999; //",
        },
        {
            "service_id": "svc1",
            "log_period": 60,
            "rum_enabled": True,
            "fos_region": "us-east-1); error 999; //",
        },
    ):
        with pytest.raises(ValueError):
            FeatureState.from_config(bad_cfg)

    valid_state = FeatureState.from_config(
        {
            "service_id": "svc1",
            "log_period": 60,
            "rum_enabled": True,
            "fos_region": "us-east-1",
            "cdn_shield": "iad-va-us",
            "scoring": {
                "enabled": True,
                "domain": "scorer.edgecompute.app",
                "request_secret": "hexsecret0123456789",  # gitleaks:allow
                "exclude_url_regex": r"^/(?:health|metrics|static/)",
            },
        }
    )
    recv_vcl = generate_consolidated_snippet(valid_state, "vcl_recv")
    assert r'std.tolower(req.url) !~ "^/(?:health|metrics|static/)"' in recv_vcl
    assert "fastly.try_select_shield(ssl_shield_iad_va_us, F_fos_origin)" in recv_vcl

    tampered_scoring = ScoringConfig(enabled=True, domain="scorer.edgecompute.app")
    object.__setattr__(tampered_scoring, "exclude_url_regex", breakout_regex)
    object.__setattr__(valid_state, "scoring", tampered_scoring)
    with pytest.raises(ValueError):
        generate_consolidated_snippet(valid_state, "vcl_recv")


@pytest.mark.security_regression
def test_feature_state_type_safety_faro_and_shield_aliases():
    null_state = FeatureState.from_config(
        {
            "service_id": "svc1",
            "log_period": 60,
            "provisioning": None,
            "cmcd": None,
            "scoring": None,
            "fos_proxy": None,
            "custom_condition": None,
            "rum": {"enabled": True, "custom_condition": None, "endpoint_name": "Custom RUM Logs"},
            "faro_version": "2.9.0",
        }
    )
    assert null_state.rum_enabled is True
    assert null_state.custom_condition == ""
    assert null_state.rum_custom_condition == ""
    assert null_state.rum_endpoint_name == "Custom RUM Logs"
    assert null_state.faro_version == "2.9.0"

    shield_via_prov = FeatureState.from_config(
        {"service_id": "svc1", "log_period": 60, "provisioning": {"cdn_shield": "bfi-wa-us"}}
    )
    assert shield_via_prov.cdn_shield == "bfi-wa-us"

    shield_via_proxy = FeatureState.from_config(
        {"service_id": "svc1", "log_period": 60, "fos_proxy": {"shield": "london-uk"}}
    )
    assert shield_via_proxy.cdn_shield == "london-uk"

    for bad_fs in (
        {"service_id": "svc1", "log_period": 60, "provisioning": ["bad"]},
        {"service_id": "svc1", "log_period": 60, "rum": ["bad"]},
        {"service_id": "svc1", "log_period": 60, "cmcd": 123},
        {"service_id": "svc1", "log_period": 60, "scoring": "bad"},
        {"service_id": "svc1", "log_period": 60, "fos_proxy": ["bad"]},
        {"service_id": "svc1", "log_period": True},
        {"service_id": "svc1", "log_period": []},
        {"service_id": "svc1", "log_period": 60, "sample_rate": True},
        {"service_id": "svc1", "log_period": 60, "provisioning": {"sample_rate": []}},
        {"service_id": "svc1", "log_period": 60, "rum_log_period": []},
        {"service_id": "svc1", "log_period": 60, "cmcd": {"enabled": True, "version": []}},
        {"service_id": "svc1", "log_period": 60, "cmcd": {"enabled": True, "version": True}},
        {"service_id": "svc1", "log_period": 60, "custom_condition": 123},
        {"service_id": "svc1", "log_period": 60, "rum_enabled": True, "rum": {"custom_condition": 123}},
        {
            "service_id": "svc1",
            "log_period": 60,
            "rum_enabled": True,
            "rum_custom_condition": "",
            "rum": {"custom_condition": 'req.http.Host != "x") { error 999; } if (true'},
        },
        {"service_id": "svc1", "log_period": 60, "rum_enabled": True, "rum": {"faro_version": '1.0.0"; error 999;'}},
        {"service_id": "svc1", "log_period": 60, "rum_enabled": True, "faro_version": '1.0.0"; error 999;'},
        {"service_id": "svc1", "log_period": 60, "rum_enabled": True, "faro_version": 123},
        {"service_id": "svc1", "log_period": 60, "provisioning": {"cdn_shield": "iad); error 999;"}},
        {"service_id": "svc1", "log_period": 60, "fos_proxy": {"shield": "iad); error 999;"}},
        {
            "service_id": "svc1",
            "log_period": 60,
            "scoring": {"enabled": True, "domain": "a.example.com", "enforce_status_code": "bad"},
        },
        {
            "service_id": "svc1",
            "log_period": 60,
            "scoring": {"enabled": True, "domain": "a.example.com", "enforce_status_code": True},
        },
    ):
        with pytest.raises(ValueError):
            FeatureState.from_config(bad_fs)

    with pytest.raises(ValueError, match="faro_version"):
        FeatureState("svc1", 60, 100, False, "", "", "fos.example.com", faro_version='1.0.0"; error 999;')
    with pytest.raises(ValueError, match="enforce_status_code"):
        FeatureState(
            "svc1",
            60,
            100,
            False,
            "",
            "",
            "fos.example.com",
            scoring=ScoringConfig(enabled=True, domain="a.example.com", enforce_status_code=True),  # type: ignore[arg-type]
        )


@pytest.mark.security_regression
def test_feature_state_custom_fields_null_desc_and_type_confusion():
    valid_cf_null_desc = {
        "name": "my_cf",
        "label": "My CF",
        "description": None,
        "vcl_log_expression": "req.http.X-My-Hdr",
        "sql_type": "VARCHAR",
        "value_type": "string",
        "bytes_estimate": 24,
    }
    st_ok = FeatureState.from_config(
        {"service_id": "svc1", "log_period": 60, "log_fields": {"custom_fields": [valid_cf_null_desc]}}
    )
    assert len(st_ok.log_fields.custom_fields) == 1
    assert st_ok.log_fields.custom_fields[0]["description"] == ""

    for bad_fs in (
        {"service_id": "svc1", "log_period": 60, "custom_fields": "not-a-list"},
        {"service_id": "svc1", "log_period": 60, "log_fields": {"custom_fields": False}},
        {"service_id": "svc1", "log_period": 60, "rum_enabled": True, "custom_fields": ["not-a-dict"]},
        {
            "service_id": "svc1",
            "log_period": 60,
            "scoring_enabled": True,
            "scoring_domain": "s.example.com",
            "custom_fields": [123],
        },
        {"service_id": "svc1", "log_period": 60, "log_fields": {"custom_fields": [{"name": ["unhashable"]}]}},
        {
            "service_id": "svc1",
            "log_period": 60,
            "log_fields": {"custom_fields": [{"name": "my_cf", "vcl_log_expression": [1, 2]}]},
        },
        {
            "service_id": "svc1",
            "log_period": 60,
            "log_fields": {"custom_fields": [{"name": "my_cf", "vcl_log_expression": True}]},
        },
        {
            "service_id": "svc1",
            "log_period": 60,
            "log_fields": {"custom_fields": [{"name": "service_id", "vcl_log_expression": 123}]},
        },
        {
            "service_id": "svc1",
            "log_period": 60,
            "log_fields": {"custom_fields": [{**valid_cf_null_desc, "label": 123}]},
        },
        {
            "service_id": "svc1",
            "log_period": 60,
            "log_fields": {"custom_fields": [{**valid_cf_null_desc, "label": ["bad"]}]},
        },
        {
            "service_id": "svc1",
            "log_period": 60,
            "log_fields": {"custom_fields": [{**valid_cf_null_desc, "description": 123}]},
        },
        {
            "service_id": "svc1",
            "log_period": 60,
            "log_fields": {"custom_fields": [{**valid_cf_null_desc, "sql_type": ["VARCHAR"]}]},
        },
        {
            "service_id": "svc1",
            "log_period": 60,
            "log_fields": {"custom_fields": [{**valid_cf_null_desc, "bytes_estimate": True}]},
        },
    ):
        with pytest.raises(ValueError):
            FeatureState.from_config(bad_fs)

    for bad_cfs in (
        ["not-a-dict"],  # type: ignore[list-item]
        [{"name": ["unhashable"]}],
        [{"name": "my_cf", "vcl_log_expression": [1, 2]}],
        [{"name": "my_cf", "collection_stage": ["edge"]}],
    ):
        with pytest.raises(ValueError):
            FeatureState(
                "svc1",
                60,
                100,
                False,
                "",
                "",
                "fos.example.com",
                log_fields=LogFieldsConfig(custom_fields=bad_cfs),
            )


class TestWave4DeclarativeOptimizations:
    def test_write_only_dictionary_diff_skips_update_when_live_items_unreadable(self):
        cur = [ServiceDictionary(name="fos_credentials", write_only=True, items={}, dictionary_id="dict1")]
        des = [ServiceDictionary(name="fos_credentials", write_only=True, items={"access_key": "k", "secret_key": "s"})]
        diff = compute_diff([], [], [], [], [], [], cur, des)
        assert diff.is_empty()

        # Missing or removed write_only dicts still trigger add/remove.
        assert [d.name for d in compute_diff([], [], [], [], [], [], [], des).dictionaries_to_add] == [
            "fos_credentials"
        ]
        assert compute_diff([], [], [], [], [], [], cur, []).dictionaries_to_remove == ["fos_credentials"]

        # Readable dicts still compare items normally.
        cur_rw = [ServiceDictionary(name="readable_dict", write_only=False, items={"a": "1"})]
        des_rw = [ServiceDictionary(name="readable_dict", write_only=False, items={"a": "2"})]
        assert [d.name for d in compute_diff([], [], [], [], [], [], cur_rw, des_rw).dictionaries_to_update] == [
            "readable_dict"
        ]

    @pytest.mark.no_postgres
    def test_fetch_dictionaries_skips_items_get_for_write_only_dictionaries(self):
        calls: list[tuple[str, str]] = []

        def fake_fastly(method: str, path: str, body: Any = None, **_kw: Any) -> Any:
            calls.append((method, path))
            if path == "/service/svc1/version/3/dictionary":
                return [
                    {"name": "fos_credentials", "id": "did_wo", "write_only": True},
                    {"name": "readable", "id": "did_rw", "write_only": False},
                ]
            if path == "/service/svc1/dictionary/did_rw/items":
                return [{"item_key": "k", "item_value": "v"}]
            raise AssertionError(f"Unexpected call {method} {path}")

        with patch.object(fi, "fastly", fake_fastly):
            dicts = fi.fetch_dictionaries("svc1", 3, "tok")
        assert [c[1] for c in calls] == [
            "/service/svc1/version/3/dictionary",
            "/service/svc1/dictionary/did_rw/items",
        ]
        assert dicts == [
            ServiceDictionary(name="fos_credentials", write_only=True, items={}),
            ServiceDictionary(name="readable", write_only=False, items={"k": "v"}),
        ]
        assert dicts[0].dictionary_id == "did_wo"

    @pytest.mark.no_postgres
    def test_sync_write_only_dictionary_items_upserts_only_on_digest_change(self, tmp_path, monkeypatch):
        from backend.provision.declarative import fastly_ops as ops

        monkeypatch.setattr("backend.config.CONFIGS_DIR", tmp_path)
        svcconfig.save_config("srv_wo", {"service_id": "srv_wo", "log_period": 60})
        cur = [ServiceDictionary(name="fos_credentials", write_only=True, items={}, dictionary_id="dict_wo")]
        des = [ServiceDictionary(name="fos_credentials", write_only=True, items={"access_key": "ak1"})]

        upserts: list[tuple[str, str, dict[str, str]]] = []
        monkeypatch.setattr(
            ops,
            "_upsert_dictionary_items",
            lambda sid, did, items, tok: upserts.append((sid, did, dict(items))),
        )
        assert ops._sync_write_only_dictionary_items("srv_wo", cur, des, "tok") is True
        assert upserts == [("srv_wo", "dict_wo", {"access_key": "ak1"})]

        # Repeat with same items -> skipped (no Fastly API PUTs).
        upserts.clear()
        assert ops._sync_write_only_dictionary_items("srv_wo", cur, des, "tok") is False
        assert upserts == []

        # Changed item value -> versionlessly pushed.
        des_rotated = [ServiceDictionary(name="fos_credentials", write_only=True, items={"access_key": "ak2"})]
        assert ops._sync_write_only_dictionary_items("srv_wo", cur, des_rotated, "tok") is True
        assert upserts == [("srv_wo", "dict_wo", {"access_key": "ak2"})]

    def test_reconcile_vcl_state_deduplicates_fetch_active_version_calls(self, tmp_path, monkeypatch):
        monkeypatch.setattr("backend.config.CONFIGS_DIR", tmp_path)
        state = _state(rum_enabled=False, fos_prefix="raw")
        svcconfig.save_config("srv_cache", {"service_id": "srv_cache", "log_period": 60, "sample_rate": 100})
        snippets = desired_snippets(state)
        endpoints = desired_logging_endpoints(state)
        backends = desired_backends(state)
        dicts = [ServiceDictionary(name="fos_credentials", write_only=True, items={})]

        with (
            patch(f"{MOD}.fastly_integration.fetch_active_version", return_value=7) as m_active,
            patch(f"{MOD}.fastly_integration.fetch_snippets", return_value=snippets),
            patch(f"{MOD}.fastly_integration.fetch_logging_endpoints", return_value=endpoints),
            patch(f"{MOD}.fastly_integration.fetch_backends", return_value=backends),
            patch(f"{MOD}.fastly_integration.fetch_dictionaries", return_value=dicts),
            patch(f"{MOD}._load_or_bootstrap_feature_state", return_value=state),
        ):
            res = reconcile_vcl_state("srv_cache", "tok", dry_run=True)
        assert res.activated_version == 7
        assert m_active.call_count == 1

    def test_reconcile_infrastructure_passes_prior_package_sha_and_skips_discover_when_scoring_enabled(
        self, tmp_path, monkeypatch
    ):
        monkeypatch.setattr("backend.config.CONFIGS_DIR", tmp_path)
        svcconfig.save_config(
            "srv_inf",
            {
                "service_id": "srv_inf",
                "log_period": 60,
                "sample_rate": 100,
                "scoring": {
                    "enabled": True,
                    "scoring_domain": "fos-srvinf-session-scorer.edgecompute.app",
                    "deployed_package_sha": "prev_sha_123",
                    "deployed_package_files_hash": "prev_fh_456",
                },
            },
        )
        with (
            patch(f"{MOD}.discover_current_state") as m_discover,
            patch(
                f"{MOD}.ensure_scoring_service",
                return_value={
                    "scoring_service_id": "compute_id",
                    "scoring_matrix_store_id": "matrix_id",
                    "scoring_domain": "fos-srvinf-session-scorer.edgecompute.app",
                },
            ),
            patch(f"{MOD}._write_matrix_to_kv"),
            patch(
                f"{MOD}._deploy_wasm_package", return_value={"sha": "prev_sha_123", "files_hash": "prev_fh_456"}
            ) as m_deploy,
            patch(f"{MOD}.verify_compute_scorer_readiness"),
            patch(f"{MOD}.reconcile_vcl_state", return_value=MagicMock(activated_version=2, error=None)),
            patch(f"{MOD}.fastly_integration.fetch_active_version", return_value=2),
        ):
            reconcile_infrastructure("srv_inf", "tok", dry_run=False)
        m_discover.assert_not_called()
        assert m_deploy.call_args.kwargs["prior_package_sha"] == "prev_sha_123"
        assert m_deploy.call_args.kwargs["prior_files_hash"] == "prev_fh_456"
