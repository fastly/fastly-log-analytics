"""Helm chart render gates.

Two invariants live here.

**The backend replica invariant.** The chart keeps the backend at one replica
while the stateless ingest workers scale independently via KEDA. The chart
used to gate a backend HPA on the same `autoscaling.enabled` flag as the
worker KEDA ScaledObject, so turning on worker autoscaling — the tier that
DOES scale — also scaled the backend to maxReplicas: 10.

**The installable-defaults invariant.** `values.yaml` requires a valid
PostgreSQL 16 `secrets.metadataDsn` and fails at TEMPLATE time if required
connection values are missing or invalid (such as a non-Postgres DSN or
Valkey SSE backplane without `secrets.valkeyUrl`). These tests pin both
directions: valid defaults render a unified ClickHouse + stateless worker
install, and every incoherent configuration is a `helm template` error.
"""

import hashlib
import re
import subprocess
from xml.etree import ElementTree

import pytest
import yaml

CHART = "./deploy/chart/fastly-log-analytics/"

_PG = "postgresql://fla:pw@postgres:5432/fla"

_CURSOR = "secrets.cursorSecret=helm-test-cursor-secret"
STANDARD = (f"secrets.metadataDsn={_PG}", _CURSOR)

VALKEY = (
    "config.sseBackplane=valkey",
    f"secrets.metadataDsn={_PG}",
    "secrets.valkeyUrl=redis://valkey-master:6379/0",
    _CURSOR,
)


def _helm(*set_args: str) -> subprocess.CompletedProcess:
    cmd = ["helm", "template", "test-release", CHART]
    for arg in set_args:
        cmd += ["--set", arg]
    return subprocess.run(cmd, capture_output=True, text=True)


def _render(*set_args: str) -> list[dict]:
    result = _helm(*set_args)
    assert result.returncode == 0, f"helm template failed: {result.stderr}"
    return [doc for doc in yaml.safe_load_all(result.stdout) if doc]


def _render_error(*set_args: str) -> str:
    result = _helm(*set_args)
    assert result.returncode != 0, f"expected helm template to fail, got:\n{result.stdout}"
    return result.stderr


def _deployment(docs: list[dict], component: str) -> dict:
    return next(doc for doc in docs if doc["kind"] == "Deployment" and component in doc["metadata"]["name"])


def _deployments(docs: list[dict]) -> set[str]:
    return {doc["metadata"]["name"] for doc in docs if doc["kind"] == "Deployment"}


def _env(deployment: dict) -> dict[str, dict]:
    """name -> the whole env entry, so both `value` and `valueFrom` are visible."""
    container = deployment["spec"]["template"]["spec"]["containers"][0]
    return {entry["name"]: entry for entry in container.get("env", [])}


def _autoscaler_targets(docs: list[dict]) -> set[str]:
    """Names every HPA/ScaledObject points at. KEDA's scaleTargetRef carries
    only `name` (kind defaults to Deployment), so both shapes are read the
    same way."""
    return {
        doc["spec"]["scaleTargetRef"]["name"]
        for doc in docs
        if doc["kind"] in ("HorizontalPodAutoscaler", "ScaledObject")
    }


@pytest.mark.no_postgres
def test_backend_wires_bounded_insights_v2_migration() -> None:
    docs = _render(*STANDARD, "config.insightsV2MigrationMaxHours=6")
    env = _env(_deployment(docs, "backend"))
    assert env["INSIGHTS_V2_MIGRATION_MAX_HOURS"]["value"] == "6"
    assert env["INSIGHTS_V2_MIGRATION_INTERVAL_SECONDS"]["value"] == "60"
    assert env["INSIGHTS_V2_IMMUTABLE_DELAY_HOURS"]["value"] == "2"
    assert env["INSIGHTS_V2_FULL_AUDIT_INTERVAL_SECONDS"]["value"] == "86400"
    assert not any("V1" in name or "ROLLBACK" in name for name in env)


@pytest.mark.no_postgres
def test_agg_v2_flags_default_off_and_wire_backend_and_worker() -> None:
    default_docs = _render(*STANDARD)
    for component in ("backend", "worker"):
        env = _env(_deployment(default_docs, component))
        assert "HIGH_SCALE_AGG_V2_DUAL_WRITE" not in env
        assert "HIGH_SCALE_AGG_V2_READ" not in env

    dual_docs = _render(*STANDARD, "config.highScaleAggV2DualWrite=true")
    for component in ("backend", "worker"):
        env = _env(_deployment(dual_docs, component))
        assert env["HIGH_SCALE_AGG_V2_DUAL_WRITE"]["value"] == "true"
        assert "HIGH_SCALE_AGG_V2_READ" not in env

    read_docs = _render(*STANDARD, "config.highScaleAggV2Read=true")
    for component in ("backend", "worker"):
        env = _env(_deployment(read_docs, component))
        assert "HIGH_SCALE_AGG_V2_DUAL_WRITE" not in env
        assert env["HIGH_SCALE_AGG_V2_READ"]["value"] == "true"

    both_docs = _render(
        *STANDARD,
        "config.highScaleAggV2DualWrite=true",
        "config.highScaleAggV2Read=true",
    )
    for component in ("backend", "worker"):
        env = _env(_deployment(both_docs, component))
        assert env["HIGH_SCALE_AGG_V2_DUAL_WRITE"]["value"] == "true"
        assert env["HIGH_SCALE_AGG_V2_READ"]["value"] == "true"


@pytest.mark.no_postgres
def test_perf_dims_v2_flags_default_off_and_wire_backend_and_worker() -> None:
    default_docs = _render(*STANDARD)
    for component in ("backend", "worker"):
        env = _env(_deployment(default_docs, component))
        assert "HIGH_SCALE_PERF_DIMS_V2_DUAL_WRITE" not in env
        assert "HIGH_SCALE_PERF_DIMS_V2_READ" not in env

    dual_docs = _render(*STANDARD, "config.highScalePerfDimsV2DualWrite=true")
    for component in ("backend", "worker"):
        env = _env(_deployment(dual_docs, component))
        assert env["HIGH_SCALE_PERF_DIMS_V2_DUAL_WRITE"]["value"] == "true"
        assert "HIGH_SCALE_PERF_DIMS_V2_READ" not in env

    read_docs = _render(*STANDARD, "config.highScalePerfDimsV2Read=true")
    for component in ("backend", "worker"):
        env = _env(_deployment(read_docs, component))
        assert "HIGH_SCALE_PERF_DIMS_V2_DUAL_WRITE" not in env
        assert env["HIGH_SCALE_PERF_DIMS_V2_READ"]["value"] == "true"

    both_docs = _render(
        *STANDARD,
        "config.highScalePerfDimsV2DualWrite=true",
        "config.highScalePerfDimsV2Read=true",
    )
    for component in ("backend", "worker"):
        env = _env(_deployment(both_docs, component))
        assert env["HIGH_SCALE_PERF_DIMS_V2_DUAL_WRITE"]["value"] == "true"
        assert env["HIGH_SCALE_PERF_DIMS_V2_READ"]["value"] == "true"


@pytest.mark.no_postgres
def test_request_facts_v2_flags_default_off_and_wire_backend_and_worker() -> None:
    default_docs = _render(*STANDARD)
    for component in ("backend", "worker"):
        env = _env(_deployment(default_docs, component))
        assert "HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE" not in env
        assert "HIGH_SCALE_REQUEST_FACTS_V2_READ" not in env

    dual_docs = _render(*STANDARD, "config.highScaleRequestFactsV2DualWrite=true")
    for component in ("backend", "worker"):
        env = _env(_deployment(dual_docs, component))
        assert env["HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE"]["value"] == "true"
        assert "HIGH_SCALE_REQUEST_FACTS_V2_READ" not in env

    read_docs = _render(*STANDARD, "config.highScaleRequestFactsV2Read=true")
    for component in ("backend", "worker"):
        env = _env(_deployment(read_docs, component))
        assert "HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE" not in env
        assert env["HIGH_SCALE_REQUEST_FACTS_V2_READ"]["value"] == "true"

    both_docs = _render(
        *STANDARD,
        "config.highScaleRequestFactsV2DualWrite=true",
        "config.highScaleRequestFactsV2Read=true",
    )
    for component in ("backend", "worker"):
        env = _env(_deployment(both_docs, component))
        assert env["HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE"]["value"] == "true"
        assert env["HIGH_SCALE_REQUEST_FACTS_V2_READ"]["value"] == "true"


@pytest.mark.no_postgres
def test_v1_write_flags_unset_by_default_and_wire_false_and_true() -> None:
    default_docs = _render(*STANDARD)
    for component in ("backend", "worker"):
        env = _env(_deployment(default_docs, component))
        assert "HIGH_SCALE_AGG_V1_WRITE" not in env
        assert "HIGH_SCALE_PERF_DIMS_V1_WRITE" not in env
        assert "HIGH_SCALE_REQUEST_FACTS_V1_WRITE" not in env

    false_docs = _render(
        *STANDARD,
        "config.highScaleAggV1Write=false",
        "config.highScalePerfDimsV1Write=false",
        "config.highScaleRequestFactsV1Write=false",
    )
    for component in ("backend", "worker"):
        env = _env(_deployment(false_docs, component))
        assert env["HIGH_SCALE_AGG_V1_WRITE"]["value"] == "false"
        assert env["HIGH_SCALE_PERF_DIMS_V1_WRITE"]["value"] == "false"
        assert env["HIGH_SCALE_REQUEST_FACTS_V1_WRITE"]["value"] == "false"

    true_docs = _render(
        *STANDARD,
        "config.highScaleAggV1Write=true",
        "config.highScalePerfDimsV1Write=true",
        "config.highScaleRequestFactsV1Write=true",
    )
    for component in ("backend", "worker"):
        env = _env(_deployment(true_docs, component))
        assert env["HIGH_SCALE_AGG_V1_WRITE"]["value"] == "true"
        assert env["HIGH_SCALE_PERF_DIMS_V1_WRITE"]["value"] == "true"
        assert env["HIGH_SCALE_REQUEST_FACTS_V1_WRITE"]["value"] == "true"


@pytest.mark.no_postgres
def test_assets_rollup_flags_default_off_and_wire_backend_and_worker() -> None:
    default_docs = _render(*STANDARD)
    for component in ("backend", "worker"):
        env = _env(_deployment(default_docs, component))
        assert "HIGH_SCALE_ASSETS_ROLLUP_WRITE" not in env
        assert "HIGH_SCALE_ASSETS_ROLLUP_READ" not in env

    write_docs = _render(*STANDARD, "config.highScaleAssetsRollupWrite=true")
    for component in ("backend", "worker"):
        env = _env(_deployment(write_docs, component))
        assert env["HIGH_SCALE_ASSETS_ROLLUP_WRITE"]["value"] == "true"
        assert "HIGH_SCALE_ASSETS_ROLLUP_READ" not in env

    read_docs = _render(*STANDARD, "config.highScaleAssetsRollupRead=true")
    for component in ("backend", "worker"):
        env = _env(_deployment(read_docs, component))
        assert "HIGH_SCALE_ASSETS_ROLLUP_WRITE" not in env
        assert env["HIGH_SCALE_ASSETS_ROLLUP_READ"]["value"] == "true"

    both_docs = _render(
        *STANDARD,
        "config.highScaleAssetsRollupWrite=true",
        "config.highScaleAssetsRollupRead=true",
    )
    for component in ("backend", "worker"):
        env = _env(_deployment(both_docs, component))
        assert env["HIGH_SCALE_ASSETS_ROLLUP_WRITE"]["value"] == "true"
        assert env["HIGH_SCALE_ASSETS_ROLLUP_READ"]["value"] == "true"


@pytest.mark.no_postgres
def test_cursor_secret_is_required_for_high_scale_backends() -> None:
    error = _render_error(f"secrets.metadataDsn={_PG}")

    assert "HIGH_SCALE_CURSOR_SECRET" in error


@pytest.mark.no_postgres
def test_metadata_dsn_is_required_at_template_time() -> None:
    error = _render_error(_CURSOR)

    assert "secrets.metadataDsn" in error
    assert "secrets.existingSecret" in error
    env = _env(_deployment(_render(*STANDARD), "backend"))
    assert env["METADATA_DSN"]["valueFrom"]["secretKeyRef"]["optional"] is False


def test_helm_template():
    docs = _render(*STANDARD)

    kinds = [doc["kind"] for doc in docs]
    assert "Deployment" in kinds
    assert "Service" in kinds
    assert "Ingress" in kinds
    assert "PersistentVolumeClaim" in kinds

    pvc = next(doc for doc in docs if doc["kind"] == "PersistentVolumeClaim")
    assert "storageClassName" not in pvc["spec"]
    assert pvc["spec"]["resources"]["requests"]["storage"] == "20Gi"

    assert _deployment(docs, "backend")["spec"]["replicas"] == 1


def test_default_values_render_a_self_contained_install():
    docs = _render(*STANDARD)
    env = _env(_deployment(docs, "backend"))

    assert env["CLICKHOUSE_ENABLED"]["value"] == "true"
    assert env["SSE_BACKPLANE"]["value"] == "local"

    assert env["VALKEY_URL"]["valueFrom"]["secretKeyRef"] == {
        "name": "test-release-fastly-log-analytics-secrets",
        "key": "VALKEY_URL",
        "optional": True,
    }
    assert env["METADATA_DSN"]["valueFrom"]["secretKeyRef"]["optional"] is False
    secret = next(doc for doc in docs if doc["kind"] == "Secret")
    assert secret["stringData"]["METADATA_DSN"] == _PG
    assert "VALKEY_URL" not in secret["stringData"]
    assert "CELERY_BROKER_URL" not in secret["stringData"]

    names = _deployments(docs)
    assert "test-release-fastly-log-analytics-worker" in names, names
    worker = _deployment(docs, "worker")
    assert worker["spec"]["template"]["spec"]["containers"][0]["command"] == [
        "python",
        "-m",
        "backend.high_scale.worker",
    ]


def _assert_boot_gate_would_pass(docs: list[dict]) -> None:
    for doc in docs:
        if doc["kind"] != "Deployment":
            continue
        name = doc["metadata"]["name"]
        if not name.endswith(("-backend", "-worker")):
            continue
        env = _env(doc)
        assert env["CLICKHOUSE_ENABLED"]["value"] == "true", name
        assert "METADATA_DSN" in env, name


def test_no_rendered_pod_would_fail_the_app_boot_gate():
    _assert_boot_gate_would_pass(_render(*STANDARD))
    _assert_boot_gate_would_pass(_render(*VALKEY))


def test_valkey_backplane_with_a_dsn_but_no_broker_fails_at_template_time():
    stderr = _render_error(
        "config.sseBackplane=valkey",
        f"secrets.metadataDsn={_PG}",
    )

    assert "secrets.valkeyUrl" in stderr


@pytest.mark.no_postgres
def test_rejects_a_non_postgres_metadata_dsn_without_echoing_it():
    stderr = _render_error(
        "secrets.metadataDsn=mysql://fla:sentinel-dsn-password-0001@db/fla",
    )

    assert "secrets.metadataDsn" in stderr
    assert "sentinel-dsn-password-0001" not in stderr


def test_valkey_backplane_without_a_broker_fails_at_template_time():
    stderr = _render_error("config.sseBackplane=valkey")

    assert "secrets.valkeyUrl" in stderr


def test_valkey_backplane_renders_the_full_ingest_fleet():
    docs = _render(*VALKEY)
    names = _deployments(docs)

    assert [name for name in names if "worker" in name], names

    for component in ("backend", "worker"):
        env = _env(_deployment(docs, component))
        assert env["CLICKHOUSE_ENABLED"]["value"] == "true"
        assert env["METADATA_DSN"]["valueFrom"]["secretKeyRef"]["optional"] is False
        assert env["VALKEY_URL"]["valueFrom"]["secretKeyRef"]["key"] == "VALKEY_URL"

    worker_env = _env(_deployment(docs, "worker"))
    assert worker_env["HIGH_SCALE_WORKER_THREADS"]["value"] == "1"
    assert worker_env["HIGH_SCALE_MAX_BATCH_BYTES"]["value"] == "6291456"
    assert worker_env["HIGH_SCALE_MAX_BATCH_OBJECTS"]["value"] == "50"
    assert worker_env["HIGH_SCALE_PUBLISH_MAX_WORKERS"]["value"] == "3"
    assert worker_env["HIGH_SCALE_BATCH_DECODED_MAX_BYTES"]["value"] == "67108864"
    assert "HIGH_SCALE_INSERT_MAX_CHUNK_BYTES" not in worker_env

    override_docs = _render(
        *VALKEY,
        "workers.env.HIGH_SCALE_MAX_BATCH_OBJECTS=",
        "workers.env.HIGH_SCALE_PUBLISH_MAX_WORKERS=2",
        "workers.env.HIGH_SCALE_BATCH_DECODED_MAX_BYTES=33554432",
        "workers.env.HIGH_SCALE_INSERT_MAX_CHUNK_BYTES=8912896",
    )
    override_env = _env(_deployment(override_docs, "worker"))
    assert override_env["HIGH_SCALE_MAX_BATCH_OBJECTS"]["value"] == "50"
    assert override_env["HIGH_SCALE_PUBLISH_MAX_WORKERS"]["value"] == "2"
    assert override_env["HIGH_SCALE_BATCH_DECODED_MAX_BYTES"]["value"] == "33554432"
    assert override_env["HIGH_SCALE_INSERT_MAX_CHUNK_BYTES"]["value"] == "8912896"

    secret = next(doc for doc in docs if doc["kind"] == "Secret")
    assert secret["stringData"]["METADATA_DSN"] == _PG
    assert secret["stringData"]["VALKEY_URL"] == "redis://valkey-master:6379/0"
    assert "CELERY_BROKER_URL" not in secret["stringData"]


def test_the_retired_celery_broker_url_value_is_not_wired():
    docs = _render(
        f"secrets.metadataDsn={_PG}",
        "secrets.celeryBrokerUrl=redis://legacy-valkey:6379/0",
        _CURSOR,
    )
    secret = next(doc for doc in docs if doc["kind"] == "Secret")
    assert "VALKEY_URL" not in secret["stringData"]
    assert "CELERY_BROKER_URL" not in secret["stringData"]
    assert "secrets.valkeyUrl" in _render_error(
        "config.sseBackplane=valkey",
        f"secrets.metadataDsn={_PG}",
        "secrets.celeryBrokerUrl=redis://legacy-valkey:6379/0",
        _CURSOR,
    )


def test_an_existing_secret_wires_only_the_valkey_url_key():
    docs = _render(
        "config.sseBackplane=valkey",
        "secrets.existingSecret=operator-secrets",
        _CURSOR,
    )
    env = _env(_deployment(docs, "backend"))
    assert env["VALKEY_URL"]["valueFrom"]["secretKeyRef"] == {
        "name": "operator-secrets",
        "key": "VALKEY_URL",
        "optional": True,
    }
    assert "CELERY_BROKER_URL" not in env


def test_backend_and_worker_share_clickhouse_and_otel_env():
    for observability, exporter in (("false", "prometheus"), ("true", "otlp")):
        docs = _render(*VALKEY, f"observability.enabled={observability}")
        for component in ("backend", "worker"):
            env = _env(_deployment(docs, component))
            assert env["CLICKHOUSE_ENABLED"]["value"] == "true"
            assert env["OTEL_EXPORTER"]["value"] == exporter
            assert ("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT" in env) == (exporter == "otlp")
            assert ("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT" in env) == (exporter == "otlp")
            if exporter == "otlp":
                assert env["OTEL_EXPORTER_OTLP_METRICS_ENDPOINT"]["value"] == (
                    "http://prometheus:9090/api/v1/otlp/v1/metrics"
                )
                assert env["OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"]["value"] == "http://tempo:4318/v1/traces"

        if exporter == "otlp":
            service_names = {doc["metadata"]["name"] for doc in docs if doc["kind"] == "Service"}
            assert {"prometheus", "tempo"} <= service_names


def test_operator_otlp_endpoints_render_for_high_scale_backend_and_worker():
    metrics = "metrics-endpoint-from-operator"
    traces = "traces-endpoint-from-operator"
    docs = _render(
        *VALKEY,
        "otel.exporter=otlp",
        f"otel.metricsEndpoint={metrics}",
        f"otel.tracesEndpoint={traces}",
    )
    for component in ("backend", "worker"):
        env = _env(_deployment(docs, component))
        assert env["OTEL_EXPORTER"]["value"] == "otlp"
        assert env["OTEL_EXPORTER_OTLP_METRICS_ENDPOINT"]["value"] == metrics
        assert env["OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"]["value"] == traces


def test_otlp_exporter_requires_both_operator_destinations():
    error = _render_error(*VALKEY, "otel.exporter=otlp")
    assert "requires an operator-provided otel.metricsEndpoint" in error

    error = _render_error(
        *VALKEY,
        "otel.exporter=otlp",
        "otel.metricsEndpoint=metrics-endpoint-from-operator",
    )
    assert "requires an operator-provided otel.tracesEndpoint" in error


def test_custom_local_hosts_appends_to_backend_hosts():
    docs = _render(*STANDARD, "config.localHosts=backend-svc\\,frontend-svc")
    env = _env(_deployment(docs, "backend"))
    assert "backend-svc,frontend-svc" in env["LOCAL_HOSTS"]["value"]
    assert "test-release-fastly-log-analytics-backend" in env["LOCAL_HOSTS"]["value"]


def test_existing_secret_satisfies_the_dsn_requirement():
    docs = _render(
        "secrets.existingSecret=fla-connections",
    )

    assert not [doc for doc in docs if doc["kind"] == "Secret"]
    env = _env(_deployment(docs, "backend"))
    assert env["METADATA_DSN"]["valueFrom"]["secretKeyRef"]["name"] == "fla-connections"


# Backend single-replica invariant (ADR-21)


def test_backend_cannot_exceed_one_replica_under_default_values():
    docs = _render(*STANDARD)
    backend = _deployment(docs, "backend")

    assert backend["spec"]["replicas"] == 1
    # Nothing may hand the backend Deployment to an autoscaler: an HPA would
    # override the pinned replica count at runtime.
    assert backend["metadata"]["name"] not in _autoscaler_targets(docs)


def test_backend_stays_single_pod_when_autoscaling_and_replicacount_are_raised():
    docs = _render(*STANDARD, "autoscaling.enabled=true", "replicaCount=5", "autoscaling.minReplicas=3")
    backend = _deployment(docs, "backend")

    assert backend["spec"]["replicas"] == 1
    assert backend["metadata"]["name"] not in _autoscaler_targets(docs)


def test_backend_stays_single_pod_with_the_valkey_backplane_too():
    docs = _render(*VALKEY, "autoscaling.enabled=true", "replicaCount=5", "workers.replicaCount=4")
    backend = _deployment(docs, "backend")

    assert backend["spec"]["replicas"] == 1
    assert backend["metadata"]["name"] not in _autoscaler_targets(docs)
    assert _deployment(docs, "worker")["spec"]["replicas"] == 4


def test_worker_autoscaling_still_works():
    """Pinning the backend to one replica must not disable horizontal KEDA scaling for the stateless ingest worker tier (ADR-21/ADR-22)."""
    docs = _render(*VALKEY, "autoscaling.enabled=true")
    targets = _autoscaler_targets(docs)

    assert any("worker" in name for name in targets), targets
    assert [doc for doc in docs if doc["kind"] == "ScaledObject"]


def _worker_scaler(docs: list[dict]) -> tuple[dict, dict]:
    scaled = next(doc for doc in docs if doc["kind"] == "ScaledObject")
    (trigger,) = scaled["spec"]["triggers"]
    auth = next(
        doc
        for doc in docs
        if doc["kind"] == "TriggerAuthentication" and doc["metadata"]["name"] == trigger["authenticationRef"]["name"]
    )
    return trigger, auth


def test_worker_autoscaling_reads_the_source_backlog_the_worker_drains():
    from backend.high_scale.ingest_controller.coordinator import SourceObjectDescriptor
    from backend.high_scale.postgres_control import PostgresControlPlane

    trigger, auth = _worker_scaler(_render(*STANDARD, "autoscaling.enabled=true"))
    assert trigger["type"] == "postgresql"
    assert auth["spec"]["secretTargetRef"] == [
        {"parameter": "connection", "name": "test-release-fastly-log-analytics-secrets", "key": "METADATA_DSN"}
    ]

    control = PostgresControlPlane()
    control.create_schema()
    services = ("svc-keda-a", "svc-keda-b")
    try:
        with control.transaction(read_only=True) as connection:
            (initial_backlog,) = connection.execute(trigger["metadata"]["query"]).fetchone()
        for sid, count in zip(services, (3, 2), strict=True):
            owner = control.initialize_owner(sid, owner="high_scale", source_cursor="__initial__")
            control.discover_sources_batch(
                sid,
                "request",
                [SourceObjectDescriptor(f"raw/request/{sid}/{i}.gz", f"c{i}", 1) for i in range(count)],
                expected_owner=owner.current_owner,
                expected_owner_epoch=owner.owner_epoch,
            )
        with control.transaction() as connection:
            connection.execute(
                "UPDATE high_scale_source_objects SET status='acknowledged' WHERE object_key = %s",
                ("raw/request/svc-keda-a/0.gz",),
            )
            (backlog,) = connection.execute(trigger["metadata"]["query"]).fetchone()
        assert backlog == initial_backlog + 4
    finally:
        with control.transaction() as connection:
            connection.execute("DELETE FROM high_scale_source_objects WHERE service_id = ANY(%s)", (list(services),))
            connection.execute("DELETE FROM high_scale_ownership WHERE service_id = ANY(%s)", (list(services),))


def test_worker_autoscaling_follows_an_existing_secret():
    trigger, auth = _worker_scaler(_render("secrets.existingSecret=fla-connections", "autoscaling.enabled=true"))
    assert auth["spec"]["secretTargetRef"][0]["name"] == "fla-connections"


def test_worker_autoscaling_without_a_metadata_dsn_fails_at_template_time():
    assert "secrets.metadataDsn" in _render_error(_CURSOR, "autoscaling.enabled=true")


def test_no_worker_scaledobject_without_a_worker_fleet():
    """When workers.enabled=false there is no worker Deployment, so a ScaledObject would
    target a workload that does not exist."""
    docs = _render(*STANDARD, "workers.enabled=false", "autoscaling.enabled=true")

    assert not [doc for doc in docs if doc["kind"] == "ScaledObject"]
    assert all("worker" not in name for name in _autoscaler_targets(docs))


CHART_CLICKHOUSE = "./deploy/chart/clickhouse/"


def _helm_clickhouse(*set_args: str) -> subprocess.CompletedProcess:
    cmd = ["helm", "template", "test-release", CHART_CLICKHOUSE]
    for arg in set_args:
        cmd += ["--set", arg]
    return subprocess.run(cmd, capture_output=True, text=True)


def _render_clickhouse(*set_args: str) -> list[dict]:
    result = _helm_clickhouse(*set_args)
    assert result.returncode == 0, f"helm template failed: {result.stderr}"
    return [doc for doc in yaml.safe_load_all(result.stdout) if doc]


def _render_clickhouse_error(*set_args: str) -> str:
    result = _helm_clickhouse(*set_args)
    assert result.returncode != 0, f"expected helm template to fail, got:\n{result.stdout}"
    return result.stderr


def test_clickhouse_requires_password_or_existing_secret():
    assert "auth.password is required when auth.existingSecret is unset" in _render_clickhouse_error()
    docs = _render_clickhouse("auth.existingSecret=precreated-ch-auth")
    assert not [doc for doc in docs if doc["kind"] == "Secret"]


def test_clickhouse_single_node_default_renders():
    docs = _render_clickhouse("auth.password=test_password")
    kinds = [doc["kind"] for doc in docs]
    assert "StatefulSet" in kinds
    assert "Service" in kinds
    assert "ConfigMap" in kinds
    assert "Secret" in kinds

    sts_docs = [doc for doc in docs if doc["kind"] == "StatefulSet"]
    assert len(sts_docs) == 1
    shard0 = sts_docs[0]
    assert shard0["metadata"]["name"] == "test-release-clickhouse-shard-0"
    assert shard0["spec"]["replicas"] == 1
    vct = shard0["spec"]["volumeClaimTemplates"][0]["spec"]
    assert "storageClassName" not in vct
    assert vct["resources"]["requests"]["storage"] == "100Gi"

    assert not any("keeper" in doc["metadata"]["name"] for doc in docs)

    main_cfg = next(
        doc
        for doc in docs
        if doc["kind"] == "ConfigMap" and doc["metadata"]["name"] == "test-release-clickhouse-config"
    )
    dedup_xml = main_cfg["data"]["dedup.xml"]
    assert "<replicated_deduplication_window>10000</replicated_deduplication_window>" in dedup_xml
    assert "<replicated_deduplication_window_seconds>86400</replicated_deduplication_window_seconds>" in dedup_xml

    syslogs_xml = main_cfg["data"]["system-logs.xml"]
    assert '<trace_log remove="1"/>' in syslogs_xml
    assert '<processors_profile_log remove="1"/>' in syslogs_xml

    macro_cfg = next(doc for doc in docs if doc["kind"] == "ConfigMap" and "macros" in doc["metadata"]["name"])
    assert "<shard>01</shard>" in macro_cfg["data"]["macros.xml"]
    assert "<replica>01</replica>" in macro_cfg["data"]["macros.xml"]

    assert "interserver" not in _clickhouse_container_ports(shard0)
    assert 9009 not in _clickhouse_network_policy_ports(docs)


@pytest.mark.no_postgres
def test_clickhouse_workloads_enabled_by_default_and_can_be_disabled():
    def workloads(*set_args: str) -> tuple[str | None, list[str]]:
        docs = _render_clickhouse("auth.password=test_password", *set_args)
        config = next(doc for doc in docs if doc["metadata"]["name"] == "test-release-clickhouse-config")
        sts = next(doc for doc in docs if doc["kind"] == "StatefulSet")
        mounts = sts["spec"]["template"]["spec"]["containers"][0]["volumeMounts"]
        return config["data"].get("workloads.xml"), [
            m["mountPath"] for m in mounts if m.get("subPath") == "workloads.xml"
        ]

    assert workloads("workloads.enabled=false") == (None, [])
    xml, mounts = workloads()
    assert xml is not None
    assert mounts == ["/etc/clickhouse-server/config.d/workloads.xml"]
    statements = ElementTree.fromstring(xml).findtext("resources_and_workloads") or ""
    assert "CREATE RESOURCE cpu (MASTER THREAD, WORKER THREAD);" in statements
    assert "CREATE WORKLOAD `all` SETTINGS max_concurrent_threads_ratio_to_cores = 1.5;" in statements
    assert "CREATE WORKLOAD default IN `all` " in statements
    assert "CREATE WORKLOAD fla_background IN `all` SETTINGS weight = 1, max_cpu_share = 0.5;" in statements
    assert "max_concurrent_threads_ratio_to_cores = 0.5" not in statements


@pytest.mark.no_postgres
def test_clickhouse_background_pool_satisfies_mergetree_sanity_check():
    docs = _render_clickhouse("auth.password=test_password")
    config = next(doc for doc in docs if doc["metadata"]["name"] == "test-release-clickhouse-config")
    sts = next(doc for doc in docs if doc["kind"] == "StatefulSet")
    mounts = sts["spec"]["template"]["spec"]["containers"][0]["volumeMounts"]
    assert [m["mountPath"] for m in mounts if m.get("subPath") == "background-pool.xml"] == [
        "/etc/clickhouse-server/config.d/background-pool.xml"
    ]
    root = ElementTree.fromstring(config["data"]["background-pool.xml"])
    pool = int(root.findtext("background_pool_size") or "0")
    ratio = int(root.findtext("background_merges_mutations_concurrency_ratio") or "0")
    assert pool == 8
    assert ratio == 4
    slots = pool * ratio
    assert slots >= 25, f"background_pool_size*ratio={slots} < 25 triggers Code 36 on PROJECTION DDL"
    mt = root.find("merge_tree")
    assert mt is not None
    for name in (
        "number_of_free_entries_in_pool_to_lower_max_size_of_merge",
        "number_of_free_entries_in_pool_to_execute_mutation",
        "number_of_free_entries_in_pool_to_execute_optimize_entire_partition",
    ):
        val = mt.findtext(name)
        assert val is not None, name
        assert int(val) <= slots, f"{name}={val} > background_pool_size*ratio={slots}"


def _clickhouse_container_ports(sts: dict) -> dict[str, int]:
    container = next(c for c in sts["spec"]["template"]["spec"]["containers"] if c["name"] == "clickhouse")
    return {port["name"]: port["containerPort"] for port in container["ports"]}


def _clickhouse_network_policy_ports(docs: list[dict]) -> set[int]:
    policy = next(
        doc for doc in docs if doc["kind"] == "NetworkPolicy" and doc["metadata"]["name"].endswith("-clickhouse")
    )
    return {port["port"] for rule in policy["spec"]["ingress"] for port in rule["ports"]}


def _system_log_policy(xml_text: str) -> tuple[set[str], dict[str, str], bool]:
    import xml.etree.ElementTree as ET

    root = ET.fromstring(xml_text)
    removed = {child.tag for child in root if child.get("remove") == "1"}
    ttls = {child.tag: child.findtext("ttl", "").strip() for child in root if child.find("ttl") is not None}
    return removed, ttls, root.find(".//merge_tree") is not None


@pytest.mark.no_postgres
def test_compose_clickhouse_system_logs_match_the_helm_chart_policy():
    docs = _render_clickhouse("auth.password=test_password")
    main_cfg = next(
        doc
        for doc in docs
        if doc["kind"] == "ConfigMap" and doc["metadata"]["name"] == "test-release-clickhouse-config"
    )
    helm_policy = _system_log_policy(main_cfg["data"]["system-logs.xml"])
    compose_policy = _system_log_policy(open("clickhouse/config.d/system_logs.xml", encoding="utf-8").read())

    removed, ttls, has_merge_tree = helm_policy
    assert removed == {
        "trace_log",
        "processors_profile_log",
        "text_log",
        "query_views_log",
        "query_metric_log",
        "background_schedule_pool_log",
    }
    assert ttls == dict.fromkeys(("query_log", "metric_log", "asynchronous_metric_log"), "event_date + INTERVAL 1 DAY")
    assert not has_merge_tree
    assert compose_policy == helm_policy

    mount = "./clickhouse/config.d/system_logs.xml:/etc/clickhouse-server/config.d/system_logs.xml:ro"
    for compose_file in ("docker-compose.yml", "docker-compose.prod.yml", "docker-compose.multipod.yml"):
        assert mount in open(compose_file, encoding="utf-8").read(), compose_file


def test_clickhouse_clustered_2x2_renders_shards_replicas_keeper_macros():
    docs = _render_clickhouse("auth.password=test_password", "shards=2", "replicas=2", "keeper.enabled=true")

    ch_sts = [doc for doc in docs if doc["kind"] == "StatefulSet" and "shard" in doc["metadata"]["name"]]
    assert len(ch_sts) == 2
    for sts in ch_sts:
        assert sts["spec"]["replicas"] == 2

    keeper_sts = next(doc for doc in docs if doc["kind"] == "StatefulSet" and "keeper" in doc["metadata"]["name"])
    assert keeper_sts["spec"]["template"]["spec"]["automountServiceAccountToken"] is False
    assert keeper_sts["spec"]["replicas"] == 3
    keeper_vct = keeper_sts["spec"]["volumeClaimTemplates"][0]["spec"]
    assert "storageClassName" not in keeper_vct
    assert keeper_vct["resources"]["requests"]["storage"] == "10Gi"
    assert any(doc["kind"] == "Service" and "keeper" in doc["metadata"]["name"] for doc in docs)

    main_cfg = next(
        doc
        for doc in docs
        if doc["kind"] == "ConfigMap" and doc["metadata"]["name"] == "test-release-clickhouse-config"
    )
    remote_xml = main_cfg["data"]["remote-servers.xml"]
    assert "test-release-clickhouse-shard-0-0" in remote_xml
    assert "test-release-clickhouse-shard-1-0" in remote_xml
    assert "test-release-clickhouse-keeper-0" in remote_xml

    dedup_xml = main_cfg["data"]["dedup.xml"]
    assert "<replicated_deduplication_window>10000</replicated_deduplication_window>" in dedup_xml
    assert "<replicated_deduplication_window_seconds>86400</replicated_deduplication_window_seconds>" in dedup_xml

    macro_cfgs = {
        doc["metadata"]["name"]: doc["data"]["macros.xml"]
        for doc in docs
        if doc["kind"] == "ConfigMap" and "macros" in doc["metadata"]["name"]
    }
    assert "<shard>01</shard>" in macro_cfgs["test-release-clickhouse-shard-0-macros"]
    assert "<shard>02</shard>" in macro_cfgs["test-release-clickhouse-shard-1-macros"]

    for sts in ch_sts:
        assert _clickhouse_container_ports(sts)["interserver"] == 9009
    policy = next(
        doc for doc in docs if doc["kind"] == "NetworkPolicy" and doc["metadata"]["name"].endswith("-clickhouse")
    )
    peer_rule = next(rule for rule in policy["spec"]["ingress"] if 9009 in {p["port"] for p in rule["ports"]})
    assert peer_rule["from"] == [
        {
            "podSelector": {
                "matchLabels": {
                    "app.kubernetes.io/name": "clickhouse",
                    "app.kubernetes.io/instance": "test-release",
                    "app.kubernetes.io/component": "clickhouse",
                }
            }
        }
    ]
    assert {p["port"] for p in peer_rule["ports"]} == {9009, 9000}


def test_clickhouse_rejects_invalid_topology():
    assert "shards must be at least 1" in _render_clickhouse_error("auth.password=test_password", "shards=0")
    assert "replicas must be at least 1" in _render_clickhouse_error("auth.password=test_password", "replicas=0")
    assert "clustering requires keeper.enabled=true" in _render_clickhouse_error(
        "auth.password=test_password", "shards=2", "replicas=2", "keeper.enabled=false"
    )
    assert "keeper.replicas must be at least 1" in _render_clickhouse_error(
        "auth.password=test_password", "keeper.enabled=true", "keeper.replicas=0"
    )


from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
GATEWAY = ROOT / "deploy/chart/admin-gateway"
APP = ROOT / "deploy/chart/fastly-log-analytics"
GATEWAY_VALUES = (
    "host=admin.example.com",
    "existingSecret=operator-gateway",
    "frontendUpstream=frontend:3000",
    "backendUpstream=backend:8000",
    "image=registry.example.com/fla-admin-gateway:test",
)


def render(chart, values, success=True):
    command = ["helm", "template", "test", str(chart)]
    for value in values:
        command += ["--set", value]
    result = subprocess.run(command, capture_output=True, text=True)
    assert (result.returncode == 0) == success, result.stderr
    return list(yaml.safe_load_all(result.stdout)) if success else result.stderr


def test_gateway_secret_reference_and_tls_only_service():
    docs = render(GATEWAY, GATEWAY_VALUES)
    config = next(doc for doc in docs if doc["kind"] == "ConfigMap")
    assert config["data"]["Caddyfile"] == (GATEWAY / "files/Caddyfile").read_text()
    assert "require_and_verify" in config["data"]["Caddyfile"]
    assert "tls internal" not in config["data"]["Caddyfile"]
    assert not any(doc["kind"] in {"Secret", "Ingress"} for doc in docs)
    service = next(doc for doc in docs if doc["kind"] == "Service")
    assert service["spec"]["type"] == "ClusterIP"
    assert service["spec"]["ports"] == [{"name": "mtls", "port": 8443, "targetPort": "mtls"}]
    pod = next(doc for doc in docs if doc["kind"] == "Deployment")["spec"]["template"]["spec"]
    assert pod["automountServiceAccountToken"] is False
    env = {item["name"]: item for item in pod["containers"][0]["env"]}
    assert env["ADMIN_GATEWAY_PORT"]["value"] == "8443"
    assert env["ADMIN_GATEWAY_SECRET"]["valueFrom"]["secretKeyRef"] == {
        "name": "operator-gateway",
        "key": "ADMIN_GATEWAY_SECRET",
    }
    secret = next(item["secret"] for item in pod["volumes"] if "secret" in item)
    assert {item["key"] for item in secret["items"]} == {"server.crt", "server.key", "client-ca.crt"}
    policy = next(doc for doc in docs if doc["kind"] == "NetworkPolicy")
    assert policy["spec"]["ingress"][0]["ports"][0]["port"] == 8443


@pytest.mark.parametrize(
    "host",
    ["", "*.example.com", "https://example.com", "example.com:443", "bad host", "bad..host", "-bad.host", "bad\nhost"],
)
def test_gateway_rejects_missing_or_wildcard_host(host):
    values = [value for value in GATEWAY_VALUES if not value.startswith("host=")]
    assert "explicit DNS hostname" in render(GATEWAY, [*values, f"host={host}"], success=False)


def test_gateway_requires_existing_secret_and_upstreams():
    for key, expected in (("existingSecret", "existingSecret"), ("frontendUpstream", "frontendUpstream")):
        values = [value for value in GATEWAY_VALUES if not value.startswith(f"{key}=")]
        assert expected in render(GATEWAY, values, success=False)


def test_internal_lb_reservation_has_no_gateway_or_secrets():
    docs = render(
        GATEWAY, ("gateway.enabled=false", "service.type=LoadBalancer", "service.internalProvider=gke-internal")
    )
    assert [doc["kind"] for doc in docs] == ["Service"]
    service = docs[0]
    assert service["metadata"]["annotations"]["cloud.google.com/load-balancer-type"] == "Internal"
    assert service["metadata"]["annotations"]["networking.gke.io/internal-load-balancer-allow-global-access"] == "true"
    assert service["spec"]["ports"][0]["port"] == 8443


def test_bare_loadbalancer_fails_closed():
    assert "internalProvider=gke-internal" in render(
        GATEWAY, (*GATEWAY_VALUES, "service.type=LoadBalancer"), success=False
    )


def test_internal_lb_active_gateway_keeps_original_tls_contract():
    docs = render(GATEWAY, (*GATEWAY_VALUES, "service.type=LoadBalancer", "service.internalProvider=gke-internal"))
    service = next(doc for doc in docs if doc["kind"] == "Service")
    assert service["metadata"]["annotations"]["cloud.google.com/load-balancer-type"] == "Internal"
    assert any(doc["kind"] == "Deployment" for doc in docs)


def test_app_default_is_unchanged_and_mtls_wires_both_containers():
    normal = render(APP, STANDARD)
    assert not any("public-gateway" in doc.get("metadata", {}).get("name", "") for doc in normal)
    docs = render(
        APP,
        (
            *STANDARD,
            "adminGateway.enabled=true",
            "adminGateway.existingSecret=operator-gateway",
            "adminGateway.host=admin.example.com",
            "adminGateway.image=registry.example.com/fla-admin-gateway:test",
        ),
    )
    for component in ("frontend", "backend"):
        deployment = next(
            doc for doc in docs if doc["kind"] == "Deployment" and doc["metadata"]["name"].endswith(f"-{component}")
        )
        env = {item["name"]: item for item in deployment["spec"]["template"]["spec"]["containers"][0]["env"]}
        assert env["ADMIN_GATEWAY_SECRET"]["valueFrom"]["secretKeyRef"]["name"] == "operator-gateway"
        assert env["ADMIN_GATEWAY_REQUIRED"]["value"] == "1"
        if component == "backend":
            assert env["ADMIN_GATEWAY_REQUIRED"]["value"] == "1"
            assert "admin.example.com" in env["LOCAL_HOSTS"]["value"].split(",")
    ingress = next(doc for doc in docs if doc["kind"] == "Ingress")
    for rule in ingress["spec"]["rules"]:
        assert all(path["backend"]["service"]["name"].endswith("-public-gateway") for path in rule["http"]["paths"])
    public = next(
        doc for doc in docs if doc["kind"] == "ConfigMap" and doc["metadata"]["name"].endswith("-public-gateway")
    )
    assert "request_header -X-Admin-Gateway-Token" in public["data"]["Caddyfile"]
    assert "-X-Remote-Analyst" not in public["data"]["Caddyfile"]


@pytest.mark.no_postgres
def test_gateways_preserve_static_cache_and_enable_compression():
    admin_docs = render(GATEWAY, GATEWAY_VALUES)
    admin_cm = next(doc for doc in admin_docs if doc["kind"] == "ConfigMap")
    admin_caddy = admin_cm["data"]["Caddyfile"]

    assert "@non_static" in admin_caddy
    assert "not path /_next/static/* /_next/image* /geo/* /favicon.ico" in admin_caddy
    assert 'header @non_static Cache-Control "no-store"' in admin_caddy
    global_header_block = admin_caddy.split("\theader {\n", 1)[1].split("\n\t}", 1)[0]
    assert "Cache-Control" not in global_header_block
    for sec_directive in (
        "-Server",
        "X-Content-Type-Options nosniff",
        "X-Frame-Options DENY",
        "Referrer-Policy no-referrer",
    ):
        assert sec_directive in global_header_block

    admin_host_block = admin_caddy.split("handle @admin_host {", 1)[1]
    assert "@compressible" in admin_host_block
    assert "not path_regexp sse_stream /(sse|[^/]*-?stream)$" in admin_host_block
    assert "encode @compressible zstd gzip" in admin_host_block
    assert "header_up -Accept-Encoding" in admin_caddy

    app_docs = _render(
        *STANDARD,
        "adminGateway.enabled=true",
        "adminGateway.existingSecret=operator-gateway",
        "adminGateway.host=admin.example.com",
        "adminGateway.image=registry.example.com/fla-admin-gateway:test",
    )
    public_cm = next(
        doc for doc in app_docs if doc["kind"] == "ConfigMap" and doc["metadata"]["name"].endswith("-public-gateway")
    )
    public_caddy = public_cm["data"]["Caddyfile"]
    assert "@compressible" in public_caddy
    assert "not path_regexp sse_stream /(sse|[^/]*-?stream)$" in public_caddy
    assert "encode @compressible zstd gzip" in public_caddy
    assert "header_up -Accept-Encoding" in public_caddy


@pytest.mark.no_postgres
def test_public_gateway_rolls_when_its_caddyfile_changes():
    docs = _render(
        *STANDARD,
        "adminGateway.enabled=true",
        "adminGateway.existingSecret=operator-gateway",
        "adminGateway.host=admin.example.com",
        "adminGateway.image=registry.example.com/fla-admin-gateway:test",
    )
    caddyfile = next(
        doc for doc in docs if doc["kind"] == "ConfigMap" and doc["metadata"]["name"].endswith("-public-gateway")
    )["data"]["Caddyfile"]
    annotations = _deployment(docs, "public-gateway")["spec"]["template"]["metadata"]["annotations"]

    assert annotations["checksum/config"] == hashlib.sha256(caddyfile.encode()).hexdigest()


_PUBLIC_GATEWAY = (
    *STANDARD,
    "adminGateway.enabled=true",
    "adminGateway.existingSecret=operator-gateway",
    "adminGateway.host=admin.example.com",
    "adminGateway.image=registry.example.com/fla-admin-gateway:test",
)


def _public_gateway(*set_args: str) -> tuple[str, dict[str, dict]]:
    docs = _render(*_PUBLIC_GATEWAY, *set_args)
    caddyfile = next(
        doc for doc in docs if doc["kind"] == "ConfigMap" and doc["metadata"]["name"].endswith("-public-gateway")
    )["data"]["Caddyfile"]
    return caddyfile, _env(_deployment(docs, "public-gateway"))


@pytest.mark.no_postgres
def test_public_gateway_reads_forwarded_for_strictly_from_the_configured_proxies():
    default, env = _public_gateway()
    assert "trusted_proxies static 10.0.0.0/8 172.16.0.0/12 192.168.0.0/16\n    trusted_proxies_strict\n" in default
    assert "FLA_ORIGIN_VERIFY_SECRET" not in default
    assert "FLA_ORIGIN_VERIFY_SECRET" not in env

    narrowed, _ = _public_gateway("publicGateway.trustedProxies={100.64.0.0/10}")
    assert "trusted_proxies static 100.64.0.0/10\n    trusted_proxies_strict\n" in narrowed

    no_proxies, _ = _public_gateway("publicGateway.trustedProxies=null")
    assert "trusted_proxies" not in no_proxies


@pytest.mark.no_postgres
@pytest.mark.parametrize("wildcard", ["0.0.0.0/0", "::/0"])
def test_public_gateway_refuses_a_wildcard_trusted_proxy(wildcard):
    error = _render_error(*_PUBLIC_GATEWAY, f"publicGateway.trustedProxies={{10.0.0.0/8,{wildcard}}}")
    assert f"publicGateway.trustedProxies must not contain {wildcard}" in error


@pytest.mark.no_postgres
def test_public_gateway_wires_the_configured_origin_verify_secret():
    caddyfile, env = _public_gateway(
        "publicGateway.originVerify.existingSecret=edge-origin",
        "publicGateway.originVerify.secretKey=verify",
    )
    assert env["FLA_ORIGIN_VERIFY_SECRET"]["valueFrom"]["secretKeyRef"] == {"name": "edge-origin", "key": "verify"}
    assert (
        "    request_header @from_fastly_edge X-Forwarded-For {http.request.header.Fastly-Client-IP}\n"
        "    # Any Fastly service" in caddyfile
    )
    unverified = caddyfile.split("@origin_unverified {", 1)[1].split("\n    }", 1)[0]
    assert '{env.FLA_ORIGIN_VERIFY_SECRET} == "" || ' in unverified
    assert "{http.request.header.X-FLA-Origin-Verify} != {env.FLA_ORIGIN_VERIFY_SECRET}" in unverified
    assert "    }\n    request_header @origin_unverified X-Forwarded-For {client_ip}\n" in caddyfile


def _empty_dirs(docs):
    return [
        volume["emptyDir"]
        for doc in docs
        if doc and doc["kind"] == "Deployment"
        for volume in doc["spec"]["template"]["spec"].get("volumes", [])
        if "emptyDir" in volume
    ]


def test_every_emptydir_is_size_capped_for_admission_policies():
    gateway = _empty_dirs(render(GATEWAY, GATEWAY_VALUES))
    app = _empty_dirs(
        render(
            APP,
            (
                *STANDARD,
                "adminGateway.enabled=true",
                "adminGateway.existingSecret=operator-gateway",
                "adminGateway.host=admin.example.com",
                "adminGateway.image=registry.example.com/fla-admin-gateway:test",
            ),
        )
    )
    assert len(gateway) == 2
    assert all(volume.get("sizeLimit") for volume in gateway + app)
    assert all(volume["sizeLimit"] == "64Mi" for volume in gateway)


def test_gateway_image_override_renders_approved_mirror():
    image = "registry.example.com/mirror/library/caddy:2.11.4-alpine@sha256:" + "a" * 64
    docs = render(GATEWAY, (*GATEWAY_VALUES, f"image={image}"))
    deployment = next(doc for doc in docs if doc["kind"] == "Deployment")
    assert deployment["spec"]["template"]["spec"]["containers"][0]["image"] == image


def test_gateway_image_is_required_in_both_charts():
    without = tuple(value for value in GATEWAY_VALUES if not value.startswith("image="))
    render(GATEWAY, without, success=False)
    render(
        APP,
        (
            *STANDARD,
            "adminGateway.enabled=true",
            "adminGateway.existingSecret=operator-gateway",
            "adminGateway.host=admin.example.com",
        ),
        success=False,
    )
    assert render(GATEWAY, (*without, "gateway.enabled=false"))


def test_ci_publishes_gateway_image_alongside_app_images():
    ci_pipeline = (ROOT / "Jenkinsfile").read_text()
    assert "dockerFile: 'deploy/admin-gateway/Dockerfile'" in ci_pipeline
    assert "FLA_ADMIN_GATEWAY_IMAGE" in ci_pipeline
    assert ci_pipeline.count("containerName: adminGatewayImage") == 2
    dockerfile = (ROOT / "deploy/admin-gateway/Dockerfile").read_text()
    assert 'test -z "$(getcap /usr/bin/caddy)"' in dockerfile
    assert "USER 1000:1000" in dockerfile


def test_gateway_dockerfile_rewrites_caddy_binary_unconditionally():
    dockerfile = (ROOT / "deploy/admin-gateway/Dockerfile").read_text()
    run = " ".join(
        line.strip().rstrip("\\") for line in dockerfile.split("RUN ", 1)[1].split("USER", 1)[0].splitlines()
    )
    assert "setcap" not in run
    assert 'getcap /usr/bin/caddy)" ]' not in run
    assert "cp /usr/bin/caddy /tmp/caddy" in run
    assert "chmod 0755 /tmp/caddy" in run
    assert "mv -f /tmp/caddy /usr/bin/caddy" in run
    assert run.index("cp /usr/bin/caddy") < run.index("mv -f /tmp/caddy")
    assert 'test -z "$(getcap /usr/bin/caddy)"' in run


@pytest.mark.no_postgres
def test_caddy_builds_and_local_references_share_the_reviewed_version():
    version = "2.11.9"
    for path in ("caddy/Dockerfile", "deploy/admin-gateway/Dockerfile"):
        dockerfile = (ROOT / path).read_text()
        assert "CADDY_VERSION" not in dockerfile
        assert "CADDY_IMAGE" not in dockerfile
        assert f"FROM caddy:{version}-builder@" in dockerfile
        assert f"FROM caddy:{version}-alpine@" in dockerfile
        assert not any(line.startswith("FROM ") and "$" in line for line in dockerfile.splitlines())
        assert f"xcaddy build v{version}" in dockerfile
        assert f"caddy version | grep -F v{version}" in dockerfile

    builder_digests = {
        re.search(rf"FROM caddy:{version}-builder@(sha256:[0-9a-f]{{64}})", (ROOT / path).read_text()).group(1)
        for path in ("backend/Dockerfile", "caddy/Dockerfile", "deploy/admin-gateway/Dockerfile")
    }
    assert len(builder_digests) == 1, builder_digests
    runtime_digests = {
        re.search(rf"FROM caddy:{version}-alpine@(sha256:[0-9a-f]{{64}})", (ROOT / path).read_text()).group(1)
        for path in ("caddy/Dockerfile", "deploy/admin-gateway/Dockerfile")
    }
    assert len(runtime_digests) == 1, runtime_digests

    chart = yaml.safe_load((ROOT / "deploy/chart/admin-gateway/Chart.yaml").read_text())
    assert chart["appVersion"] == version
    assert f"image: caddy:{version}-alpine" in (ROOT / "docker-compose.common.yml").read_text()
    assert f"image: caddy-ratelimit:{version}-alpine" in (ROOT / "docker-compose.prod.yml").read_text()
    assert f"image: fla-admin-gateway:{version}" in (ROOT / "docker-compose.admin-mtls.yml").read_text()


@pytest.mark.no_postgres
def test_app_network_policies_render_by_default_and_are_opt_outable():
    docs = _render(*STANDARD)
    netpols = {doc["metadata"]["name"]: doc for doc in docs if doc["kind"] == "NetworkPolicy"}
    assert set(netpols) == {
        "test-release-fastly-log-analytics-backend",
        "test-release-fastly-log-analytics-frontend",
        "test-release-fastly-log-analytics-worker",
    }
    assert not any("-telemetry-" in name for name in netpols)

    default_peers = [
        {"podSelector": {}},
        {"namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": "ingress-nginx"}}},
    ]
    backend_np = netpols["test-release-fastly-log-analytics-backend"]["spec"]
    assert backend_np["podSelector"]["matchLabels"] == {
        "app.kubernetes.io/name": "fastly-log-analytics-backend",
        "app.kubernetes.io/instance": "test-release",
    }
    assert backend_np["policyTypes"] == ["Ingress"]
    assert backend_np["ingress"] == [
        {
            "from": default_peers,
            "ports": [{"protocol": "TCP", "port": 8000}],
        }
    ]

    frontend_np = netpols["test-release-fastly-log-analytics-frontend"]["spec"]
    assert frontend_np["podSelector"]["matchLabels"] == {
        "app.kubernetes.io/name": "fastly-log-analytics-frontend",
        "app.kubernetes.io/instance": "test-release",
    }
    assert frontend_np["policyTypes"] == ["Ingress"]
    assert frontend_np["ingress"] == [
        {
            "from": default_peers,
            "ports": [{"protocol": "TCP", "port": 3000}],
        }
    ]

    worker_np = netpols["test-release-fastly-log-analytics-worker"]["spec"]
    assert worker_np["podSelector"]["matchLabels"] == {
        "app.kubernetes.io/name": "fastly-log-analytics-worker",
        "app.kubernetes.io/instance": "test-release",
    }
    assert worker_np["policyTypes"] == ["Ingress"]
    assert worker_np["ingress"] == []

    disabled_docs = _render(*STANDARD, "networkPolicy.enabled=false")
    assert not [doc for doc in disabled_docs if doc["kind"] == "NetworkPolicy"]

    no_worker_docs = _render(*STANDARD, "workers.enabled=false")
    assert not [
        doc for doc in no_worker_docs if doc["kind"] == "NetworkPolicy" and doc["metadata"]["name"].endswith("-worker")
    ]


@pytest.mark.no_postgres
def test_app_network_policies_support_ingress_from_only_without_public_gateway():
    ingress_peer = (
        "networkPolicy.ingressFrom[0].namespaceSelector.matchLabels.kubernetes\\.io/metadata\\.name=ingress-nginx"
    )
    direct_docs = _render(*STANDARD, ingress_peer)
    direct_nps = {doc["metadata"]["name"]: doc["spec"] for doc in direct_docs if doc["kind"] == "NetworkPolicy"}
    for suffix in ("backend", "frontend"):
        peers = direct_nps[f"test-release-fastly-log-analytics-{suffix}"]["ingress"][0]["from"]
        assert peers == [
            {"podSelector": {}},
            {"namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": "ingress-nginx"}}},
        ]

    gateway_docs = _render(
        *STANDARD,
        ingress_peer,
        "adminGateway.enabled=true",
        "adminGateway.existingSecret=operator-gateway",
        "adminGateway.host=admin.example.com",
        "adminGateway.image=registry.example.com/fla-admin-gateway:test",
    )
    gateway_nps = {doc["metadata"]["name"]: doc["spec"] for doc in gateway_docs if doc["kind"] == "NetworkPolicy"}
    for suffix in ("backend", "frontend"):
        peers = gateway_nps[f"test-release-fastly-log-analytics-{suffix}"]["ingress"][0]["from"]
        assert peers == [{"podSelector": {}}]


@pytest.mark.no_postgres
def test_no_ingress_means_no_out_of_namespace_peer():
    docs = _render(*STANDARD, "ingress.enabled=false")
    for doc in docs:
        if doc["kind"] == "NetworkPolicy" and doc["metadata"]["name"].endswith(("-backend", "-frontend")):
            assert doc["spec"]["ingress"][0]["from"] == [{"podSelector": {}}]


@pytest.mark.no_postgres
def test_chart_readme_ingress_controller_example_renders(tmp_path):
    readme = (ROOT / "deploy/chart/fastly-log-analytics/README.md").read_text()
    match = re.search(r"```yaml\n(networkPolicy:\n.*?)```", readme, re.S)
    assert match, "chart README must carry a ready-to-paste networkPolicy.ingressFrom example"
    example = yaml.safe_load(match.group(1))
    peers = example["networkPolicy"]["ingressFrom"]
    assert peers and all("namespaceSelector" in peer for peer in peers)
    assert all(peer["namespaceSelector"].get("matchLabels") for peer in peers), "never admit every namespace"
    values = tmp_path / "ingress-controller.yaml"
    values.write_text(match.group(1))
    result = subprocess.run(
        ["helm", "template", "test-release", CHART, "-f", str(values), *sum((["--set", a] for a in STANDARD), [])],
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr
    docs = [doc for doc in yaml.safe_load_all(result.stdout) if doc]
    for suffix in ("backend", "frontend"):
        policy = next(
            doc for doc in docs if doc["kind"] == "NetworkPolicy" and doc["metadata"]["name"].endswith(f"-{suffix}")
        )
        assert policy["spec"]["ingress"][0]["from"] == [{"podSelector": {}}, *peers]


@pytest.mark.no_postgres
def test_observability_grafana_network_policy_and_security_context():
    docs = _render(*STANDARD, "observability.enabled=true")
    grafana_np = next(
        doc for doc in docs if doc["kind"] == "NetworkPolicy" and doc["metadata"]["name"].endswith("-grafana")
    )
    assert "-telemetry-" not in grafana_np["metadata"]["name"]
    spec = grafana_np["spec"]
    assert spec["podSelector"]["matchLabels"] == {
        "app.kubernetes.io/name": "fastly-log-analytics-grafana",
        "app.kubernetes.io/instance": "test-release",
    }
    assert spec["policyTypes"] == ["Ingress", "Egress"]
    assert spec["ingress"] == []
    assert spec["egress"] == [
        {
            "to": [
                {
                    "podSelector": {
                        "matchLabels": {
                            "app.kubernetes.io/name": "fastly-log-analytics-prometheus",
                            "app.kubernetes.io/instance": "test-release",
                        }
                    }
                }
            ],
            "ports": [{"protocol": "TCP", "port": 9090}],
        },
        {
            "to": [
                {
                    "podSelector": {
                        "matchLabels": {
                            "app.kubernetes.io/name": "fastly-log-analytics-tempo",
                            "app.kubernetes.io/instance": "test-release",
                        }
                    }
                }
            ],
            "ports": [{"protocol": "TCP", "port": 3200}],
        },
        {
            "ports": [
                {"protocol": "UDP", "port": 53},
                {"protocol": "TCP", "port": 53},
            ]
        },
    ]

    grafana = _deployment(docs, "grafana")
    pod_spec = grafana["spec"]["template"]["spec"]
    assert pod_spec["automountServiceAccountToken"] is False
    assert pod_spec["securityContext"]["runAsNonRoot"] is True
    assert pod_spec["securityContext"]["runAsUser"] == 472
    assert pod_spec["securityContext"]["runAsGroup"] == 472
    assert pod_spec["securityContext"]["fsGroup"] == 472

    grafana_env = _env(grafana)
    assert grafana_env["GF_AUTH_ANONYMOUS_ENABLED"]["value"] == "false"
    assert "GF_AUTH_ANONYMOUS_ORG_ROLE" not in grafana_env

    anon_docs = _render(*STANDARD, "observability.enabled=true", "observability.grafana.anonymousAdmin=true")
    anon_env = _env(_deployment(anon_docs, "grafana"))
    assert anon_env["GF_AUTH_ANONYMOUS_ENABLED"]["value"] == "true"
    assert anon_env["GF_AUTH_ANONYMOUS_ORG_ROLE"]["value"] == "Admin"

    container = pod_spec["containers"][0]
    assert container["securityContext"]["allowPrivilegeEscalation"] is False
    assert container["securityContext"]["capabilities"] == {"drop": ["ALL"]}
    assert container["securityContext"]["readOnlyRootFilesystem"] is True

    mounts = {m["mountPath"] for m in container["volumeMounts"]}
    assert {"/var/lib/grafana", "/var/lib/grafana/dashboards", "/tmp"}.issubset(mounts)
    empty_dirs = [v["emptyDir"] for v in pod_spec["volumes"] if "emptyDir" in v]
    assert empty_dirs
    assert all(ed.get("sizeLimit") for ed in empty_dirs)

    override_docs = _render(
        *STANDARD,
        "observability.enabled=true",
        "observability.grafana.securityContext.readOnlyRootFilesystem=false",
    )
    override_container = _deployment(override_docs, "grafana")["spec"]["template"]["spec"]["containers"][0]
    assert override_container["securityContext"]["readOnlyRootFilesystem"] is False


@pytest.mark.no_postgres
def test_public_chart_defaults_align_with_clickhouse_appversion_and_harden_sa_tokens() -> None:
    docs = _render(
        *STANDARD, "config.corsOrigins=https://analytics.example.com", "config.highScaleProfile=portable-production"
    )
    app_chart = yaml.safe_load(open("./deploy/chart/fastly-log-analytics/Chart.yaml", encoding="utf-8"))
    app_version = app_chart["appVersion"]

    for component in ("backend", "frontend", "worker"):
        dep = _deployment(docs, component)
        spec = dep["spec"]["template"]["spec"]
        assert spec["automountServiceAccountToken"] is False
        image = spec["containers"][0]["image"]
        assert image.endswith(f":{app_version}"), (
            f"{component} image {image} should default to AppVersion {app_version}"
        )

    backend_env = _env(_deployment(docs, "backend"))
    assert backend_env["FLA_PRODUCTION"]["value"] == "1"
    assert backend_env["CORS_ORIGINS"]["value"] == "https://analytics.example.com"
    assert backend_env["HIGH_SCALE_PROFILE"]["value"] == "portable-production"
    worker_env = _env(_deployment(docs, "worker"))
    assert worker_env["FLA_PRODUCTION"]["value"] == "1"
    assert worker_env["HIGH_SCALE_PROFILE"]["value"] == "portable-production"

    default_docs = _render(*STANDARD)
    assert _env(_deployment(default_docs, "backend"))["CORS_ORIGINS"]["value"] == ""
    assert "config.highScaleProfile" in _render_error(*STANDARD, "config.highScaleProfile=bogus")

    ch_docs = _render_clickhouse("auth.password=test_password")
    ch_sts = next(doc for doc in ch_docs if doc["kind"] == "StatefulSet")
    assert ch_sts["spec"]["template"]["spec"]["automountServiceAccountToken"] is False
    ch_values = yaml.safe_load(open("./deploy/chart/clickhouse/values.yaml", encoding="utf-8"))
    assert ch_values["auth"]["username"] == "fla"
    assert ch_values["auth"]["database"] == "fla"
