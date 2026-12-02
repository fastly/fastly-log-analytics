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

import subprocess

import pytest
import yaml

CHART = "./deploy/chart/fastly-log-analytics/"

_PG = "postgresql://fla:pw@postgres:5432/fla"

_CURSOR = "secrets.cursorSecret=helm-test-cursor-secret"
STANDARD = (f"secrets.metadataDsn={_PG}", _CURSOR)

# The minimum an operator must supply to select the scaled Valkey SSE backplane topology.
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
    """Assert the render FAILS and hand back the operator-facing message."""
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
def test_backend_wires_bounded_insights_v2_migration_and_explicit_retirement_policy() -> None:
    docs = _render(
        *STANDARD,
        "config.insightsV2MigrationMaxHours=6",
        "config.insightsV2RetireV1Mv=true",
        "config.insightsV2RollbackHours=336",
    )
    env = _env(_deployment(docs, "backend"))
    assert env["INSIGHTS_V2_MIGRATION_MAX_HOURS"]["value"] == "6"
    assert env["INSIGHTS_V2_MIGRATION_INTERVAL_SECONDS"]["value"] == "60"
    assert env["INSIGHTS_V2_IMMUTABLE_DELAY_HOURS"]["value"] == "2"
    assert env["INSIGHTS_V2_FULL_AUDIT_INTERVAL_SECONDS"]["value"] == "86400"
    assert env["INSIGHTS_V2_RETIRE_V1_MV"]["value"] == "true"
    assert env["INSIGHTS_V2_ROLLBACK_HOURS"]["value"] == "336"
    assert env["INSIGHTS_V2_DROP_V1_TABLE"]["value"] == "false"
    assert env["INSIGHTS_V2_V1_TABLE_RETENTION_HOURS"]["value"] == "720"


@pytest.mark.no_postgres
def test_cursor_secret_is_required_for_high_scale_backends() -> None:
    error = _render_error(f"secrets.metadataDsn={_PG}")

    assert "HIGH_SCALE_CURSOR_SECRET" in error


# ── Installable defaults ──────────────────────────────────────────────────────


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
    """Default values with Postgres metadata DSN render unified ClickHouse backend and stateless ingest worker."""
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
    """Every backend/worker pod must have ClickHouse enabled and METADATA_DSN wired."""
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


# ── Template validation gates ────────────────────────────────────────────────


def test_valkey_backplane_with_a_dsn_but_no_broker_fails_at_template_time():
    stderr = _render_error(
        "config.sseBackplane=valkey",
        f"secrets.metadataDsn={_PG}",
    )

    assert "secrets.valkeyUrl" in stderr


def test_rejects_a_non_postgres_metadata_dsn():
    stderr = _render_error(
        "secrets.metadataDsn=sqlite:///app/data/metadata.db",
    )

    assert "secrets.metadataDsn" in stderr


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
    assert worker_env["HIGH_SCALE_MAX_BATCH_OBJECTS"]["value"] == "10"

    secret = next(doc for doc in docs if doc["kind"] == "Secret")
    assert secret["stringData"]["METADATA_DSN"] == _PG
    assert secret["stringData"]["VALKEY_URL"] == "redis://valkey-master:6379/0"
    assert "CELERY_BROKER_URL" not in secret["stringData"]


def test_deprecated_celery_broker_url_value_still_wires_the_valkey_url():
    docs = _render(
        "config.sseBackplane=valkey",
        f"secrets.metadataDsn={_PG}",
        "secrets.celeryBrokerUrl=redis://legacy-valkey:6379/0",
        _CURSOR,
    )
    secret = next(doc for doc in docs if doc["kind"] == "Secret")
    assert secret["stringData"]["VALKEY_URL"] == "redis://legacy-valkey:6379/0"


def test_an_existing_secret_with_the_old_key_still_reaches_the_app():
    docs = _render(
        "config.sseBackplane=valkey",
        "secrets.existingSecret=operator-secrets",
        _CURSOR,
    )
    env = _env(_deployment(docs, "backend"))
    for name in ("VALKEY_URL", "CELERY_BROKER_URL"):
        assert env[name]["valueFrom"]["secretKeyRef"] == {"name": "operator-secrets", "key": name, "optional": True}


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
    """The production path: connection strings pre-created out of band, so
    the chart templates no Secret and cannot inspect the keys."""
    docs = _render(
        "secrets.existingSecret=fla-connections",
    )

    assert not [doc for doc in docs if doc["kind"] == "Secret"]
    env = _env(_deployment(docs, "backend"))
    assert env["METADATA_DSN"]["valueFrom"]["secretKeyRef"]["name"] == "fla-connections"


# ── Backend single-replica invariant (ADR-18) ────────────────────────────────


def test_backend_cannot_exceed_one_replica_under_default_values():
    docs = _render(*STANDARD)
    backend = _deployment(docs, "backend")

    assert backend["spec"]["replicas"] == 1
    # Nothing may hand the backend Deployment to an autoscaler: an HPA would
    # override the pinned replica count at runtime.
    assert backend["metadata"]["name"] not in _autoscaler_targets(docs)


def test_backend_stays_single_pod_when_autoscaling_and_replicacount_are_raised():
    """The exact footgun this pins: an operator enables autoscaling to scale
    the worker fleet and bumps replicaCount, and the backend must not move."""
    docs = _render(*STANDARD, "autoscaling.enabled=true", "replicaCount=5", "autoscaling.minReplicas=3")
    backend = _deployment(docs, "backend")

    assert backend["spec"]["replicas"] == 1
    assert backend["metadata"]["name"] not in _autoscaler_targets(docs)


def test_backend_stays_single_pod_with_the_valkey_backplane_too():
    """Scaled mode is the topology an operator reaches for to scale out, so
    the replica pin has to hold there, not only under the defaults."""
    docs = _render(*VALKEY, "autoscaling.enabled=true", "replicaCount=5", "workers.replicaCount=4")
    backend = _deployment(docs, "backend")

    assert backend["spec"]["replicas"] == 1
    assert backend["metadata"]["name"] not in _autoscaler_targets(docs)
    # And the tier that DOES scale actually did.
    assert _deployment(docs, "worker")["spec"]["replicas"] == 4


def test_worker_autoscaling_still_works():
    """The flip side — pinning the backend must not disarm the tier that DOES
    scale horizontally (ADR-15/ADR-16 ingest fleet)."""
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
    """The ingest worker claims `discovered` rows from the Postgres control plane; it
    never reads a Redis list, so a list trigger pins it at minReplicas forever."""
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


# ── ClickHouse Helm Chart Gates ───────────────────────────────────────────────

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
    """Default render without auth.password or auth.existingSecret fails closed."""
    assert "auth.password is required when auth.existingSecret is unset" in _render_clickhouse_error()
    docs = _render_clickhouse("auth.existingSecret=precreated-ch-auth")
    assert not [doc for doc in docs if doc["kind"] == "Secret"]


def test_clickhouse_single_node_default_renders():
    """Single-node default renders StatefulSet, config, secret, service, macros."""
    docs = _render_clickhouse("auth.password=test_password")
    kinds = [doc["kind"] for doc in docs]
    assert "StatefulSet" in kinds
    assert "Service" in kinds
    assert "ConfigMap" in kinds
    assert "Secret" in kinds

    # Default is single-node, 1 shard, 1 replica, no keeper
    sts_docs = [doc for doc in docs if doc["kind"] == "StatefulSet"]
    assert len(sts_docs) == 1
    shard0 = sts_docs[0]
    assert shard0["metadata"]["name"] == "test-release-clickhouse-shard-0"
    assert shard0["spec"]["replicas"] == 1
    vct = shard0["spec"]["volumeClaimTemplates"][0]["spec"]
    assert "storageClassName" not in vct
    assert vct["resources"]["requests"]["storage"] == "100Gi"

    # No keeper resources rendered
    assert not any("keeper" in doc["metadata"]["name"] for doc in docs)

    # ConfigMap contains dedup settings and system-log overrides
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

    # Macros ConfigMap contains single-node macros
    macro_cfg = next(doc for doc in docs if doc["kind"] == "ConfigMap" and "macros" in doc["metadata"]["name"])
    assert "<shard>01</shard>" in macro_cfg["data"]["macros.xml"]
    assert "<replica>01</replica>" in macro_cfg["data"]["macros.xml"]


def test_clickhouse_clustered_2x2_renders_shards_replicas_keeper_macros():
    """2-shard x 2-replica values file renders correct macros, Keeper, and dedup-window settings."""
    docs = _render_clickhouse("auth.password=test_password", "shards=2", "replicas=2", "keeper.enabled=true")

    # 2 ClickHouse StatefulSets (one per shard) each with 2 replicas
    ch_sts = [doc for doc in docs if doc["kind"] == "StatefulSet" and "shard" in doc["metadata"]["name"]]
    assert len(ch_sts) == 2
    for sts in ch_sts:
        assert sts["spec"]["replicas"] == 2

    # Keeper StatefulSet with 3 replicas and Headless Service
    keeper_sts = next(doc for doc in docs if doc["kind"] == "StatefulSet" and "keeper" in doc["metadata"]["name"])
    assert keeper_sts["spec"]["replicas"] == 3
    keeper_vct = keeper_sts["spec"]["volumeClaimTemplates"][0]["spec"]
    assert "storageClassName" not in keeper_vct
    assert keeper_vct["resources"]["requests"]["storage"] == "10Gi"
    assert any(doc["kind"] == "Service" and "keeper" in doc["metadata"]["name"] for doc in docs)

    # Remote servers config references shards and keeper
    main_cfg = next(
        doc
        for doc in docs
        if doc["kind"] == "ConfigMap" and doc["metadata"]["name"] == "test-release-clickhouse-config"
    )
    remote_xml = main_cfg["data"]["remote-servers.xml"]
    assert "test-release-clickhouse-shard-0-0" in remote_xml
    assert "test-release-clickhouse-shard-1-0" in remote_xml
    assert "test-release-clickhouse-keeper-0" in remote_xml

    # Dedup settings present
    dedup_xml = main_cfg["data"]["dedup.xml"]
    assert "<replicated_deduplication_window>10000</replicated_deduplication_window>" in dedup_xml
    assert "<replicated_deduplication_window_seconds>86400</replicated_deduplication_window_seconds>" in dedup_xml

    # Shard macros rendered for shard 0 and shard 1
    macro_cfgs = {
        doc["metadata"]["name"]: doc["data"]["macros.xml"]
        for doc in docs
        if doc["kind"] == "ConfigMap" and "macros" in doc["metadata"]["name"]
    }
    assert "<shard>01</shard>" in macro_cfgs["test-release-clickhouse-shard-0-macros"]
    assert "<shard>02</shard>" in macro_cfgs["test-release-clickhouse-shard-1-macros"]


def test_clickhouse_rejects_invalid_topology():
    """Bad shard/replica combinations fail at helm template."""
    assert "shards must be at least 1" in _render_clickhouse_error("auth.password=test_password", "shards=0")
    assert "replicas must be at least 1" in _render_clickhouse_error("auth.password=test_password", "replicas=0")
    assert "clustering requires keeper.enabled=true" in _render_clickhouse_error(
        "auth.password=test_password", "shards=2", "replicas=2", "keeper.enabled=false"
    )
    assert "keeper.replicas must be at least 1" in _render_clickhouse_error(
        "auth.password=test_password", "keeper.enabled=true", "keeper.replicas=0"
    )


# ── Merged from tests/chart/test_admin_gateway.py ──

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

    # Cache-Control "no-store" must be scoped to @non_static, never unconditional in the global header block.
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
    # The upstream caddy image cannot exec with all capabilities dropped.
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
    # Built, commit-tagged and release-tagged on the same paths as the app images.
    assert ci_pipeline.count("containerName: adminGatewayImage") == 2
    dockerfile = (ROOT / "deploy/admin-gateway/Dockerfile").read_text()
    assert 'test -z "$(getcap /usr/bin/caddy)"' in dockerfile
    assert "USER 1000:1000" in dockerfile


def test_gateway_dockerfile_rewrites_caddy_binary_unconditionally():
    """Replace the binary rather than relying on capability-only layer changes."""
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
        # Upstream caddy:* images set ENV CADDY_VERSION=v<ver>; in Kaniko,
        # base-image ENV shadows same-named ARG in RUN shells ("vv2.11.9").
        assert "CADDY_VERSION" not in dockerfile
        assert "CADDY_IMAGE" not in dockerfile
        assert f"FROM caddy:{version}-builder@" in dockerfile
        assert f"FROM caddy:{version}-alpine@" in dockerfile
        assert not any(line.startswith("FROM ") and "$" in line for line in dockerfile.splitlines())
        assert f"xcaddy build v{version}" in dockerfile
        assert f"caddy version | grep -F v{version}" in dockerfile

    chart = yaml.safe_load((ROOT / "deploy/chart/admin-gateway/Chart.yaml").read_text())
    assert chart["appVersion"] == version
    assert f"image: caddy:{version}-alpine" in (ROOT / "docker-compose.common.yml").read_text()
    assert f"image: caddy-ratelimit:{version}-alpine" in (ROOT / "docker-compose.prod.yml").read_text()
    assert f"image: fla-admin-gateway:{version}" in (ROOT / "docker-compose.admin-mtls.yml").read_text()


# ── App NetworkPolicies & Grafana hardening ──────────────────────────────────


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

    backend_np = netpols["test-release-fastly-log-analytics-backend"]["spec"]
    assert backend_np["podSelector"]["matchLabels"] == {
        "app.kubernetes.io/name": "fastly-log-analytics-backend",
        "app.kubernetes.io/instance": "test-release",
    }
    assert backend_np["policyTypes"] == ["Ingress"]
    assert backend_np["ingress"] == [
        {
            "from": [{"podSelector": {}}],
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
            "from": [{"podSelector": {}}],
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
