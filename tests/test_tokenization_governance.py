import json
from collections import deque
from dataclasses import asdict, replace
from pathlib import Path

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from fabric_shortcut_proxy import config
from fabric_shortcut_proxy.iceberg import state_store
from fabric_shortcut_proxy.observability import (
    audit,
    governance,
    governance_routes,
    logbuffer,
)
from fabric_shortcut_proxy.open_mirror import source as mirror_source
from fabric_shortcut_proxy.open_mirror.config import (
    OpenMirrorTableTarget,
    OpenMirrorTarget,
)
from fabric_shortcut_proxy.open_mirror.state import (
    CommittedCursor,
    PendingBatch,
    PublishState,
)
from fabric_shortcut_proxy.s3 import router as s3
from fabric_shortcut_proxy.security.authorization import User
from fabric_shortcut_proxy.storage import tokenizing_store
from fabric_shortcut_proxy.storage.mounts import Mount


@pytest.fixture(autouse=True)
def isolated_audit(monkeypatch):
    monkeypatch.setattr(config, "ENABLE_AUDIT_LOG", True)
    monkeypatch.setattr(config, "AUDIT_LOG_FILE", "")
    monkeypatch.setattr(audit, "_governance", deque(maxlen=16))
    monkeypatch.setattr(
        audit, "_governance_health", dict.fromkeys(audit._governance_health, 0),
    )
    monkeypatch.setattr(governance, "inventory", list)
    monkeypatch.setattr(audit, "_fh", None)
    monkeypatch.setattr(audit, "_fh_path", "")
    yield
    if audit._fh is not None:
        audit._fh.close()


def _column(name, policy="customers", domain="direct", version=1):
    return config.ColumnDef(
        1, name, "string", source=f"{name}_source", policy_id=policy, policy_version=version,
        transform=config.ColumnTransform("random_token", domain=domain),
    )


def _table(name="safe_orders", source="orders-db", columns=None):
    return config.TableDef(
        name, "dbo.orders", schema=columns or [_column("safe_id")],
        connection_id=source, num_splits=1,
    )


def test_reports_deduplicate_multi_policy_file_and_filter_all_dimensions(monkeypatch):
    orders = _table(columns=[
        _column("first"), _column("second"), _column("third", "billing", "finance"),
    ])
    accounts = _table("safe_accounts", "identity-db", [_column("account", domain="customer")])
    lineage = governance.sql_assignments(orders)
    accounts_lineage = governance.sql_assignments(accounts)
    monkeypatch.setattr(governance, "inventory", lambda: [*lineage, *accounts_lineage])
    generation = governance.opaque_id("a")
    operation = governance.new_operation()
    for _ in range(2):
        governance.record_publication(lineage, generation, operation, rows=4)
    governance.record_publication(accounts_lineage, governance.opaque_id("b"),
                                  governance.new_operation(), rows=2)
    governance.record_publication(lineage, generation, operation, success=False)

    report = governance.report()
    assert report["totals"]["publication_events"] == 2
    assert report["totals"]["publication_rows_measured"] == 6
    assert report["totals"]["failures"] == 1
    assert {row["source_system"] for row in report["by_source_system"]} == {"orders-db", "identity-db"}
    assert {row["domain"] for row in report["by_domain"]} == {"customer", "finance", "direct"}
    filtered = governance.report(policy_id="customers", domain="direct",
                                 source_system="orders-db", dataset="safe_orders")
    assert filtered["totals"]["publication_rows_measured"] == 4
    assert filtered["by_policy"][0]["datasets"] == ["safe_orders"]
    assert {a["dataset_column"] for a in filtered["events"][0]["assignments"]} == {"first", "second"}
    assert governance.report(end=report["events"][0]["ts"])["events"] == []
    assert governance.report(dataset="unseen")["telemetry"]["status"] == "none_observed"


def test_distributed_publications_dedupe_within_each_dataset_not_across_datasets(monkeypatch):
    monkeypatch.setattr(state_store, "_snapshots", {})
    monkeypatch.setattr(state_store, "_history", {})
    for name in ("safe_orders", "safe_accounts"):
        table = _table(name)
        split = state_store.build_table_snapshot(table, "demo", "warehouse/db").splits[0]
        split.generation_id = "shared-generation"
        for _ in range(2):
            governance.record_publication(
                governance.split_assignments(split), governance.split_generation(split),
                governance.opaque_id(str(split.split_index)), rows=2,
            )
    report = governance.report()
    assert report["totals"]["publication_events"] == 2
    assert report["totals"]["publication_rows_measured"] == 4
    assert governance.report(dataset="safe_accounts")["totals"]["publication_events"] == 1


def test_s3_delivers_cached_and_repeated_ranges_without_new_publication(monkeypatch):
    table = _table()
    monkeypatch.setattr(state_store, "_snapshots", {})
    monkeypatch.setattr(state_store, "_history", {})
    snap = state_store.build_table_snapshot(table, config.BUCKET_NAME, "warehouse/db")
    split = snap.splits[0]
    monkeypatch.setattr(s3, "get_split_by_key", lambda key: split)
    monkeypatch.setattr(s3.cache, "get_parquet", lambda key: b"token-data-private")
    monkeypatch.setattr(s3, "_ensure_lazy_materialized", lambda key: _nothing())
    monkeypatch.setattr(config, "TABLE_FORMAT", "iceberg")

    app = FastAPI()
    app.add_middleware(governance.DeliveryAuditMiddleware)

    @app.middleware("http")
    async def inject_verified_identity(request, call_next):
        request.state.identity = "SIGV4-IDENTIFIER"
        return await call_next(request)

    app.include_router(s3.router)
    client = TestClient(app)
    path = f"/{config.BUCKET_NAME}/{split.object_key}"
    headers = {"Range": "bytes=0-2", "X-Request-Id": "do-not-store-client-value"}
    for _ in range(2):
        response = client.get(path, headers=headers)
        assert response.status_code == 206
        assert response.content == b"tok"
    assert client.get(path, headers={"Range": "bytes=1000-2000"}).status_code == 416

    report = governance.report()
    assert report["totals"]["publication_events"] == 0
    assert report["totals"]["delivery_requests"] == 3
    assert report["totals"]["successful_deliveries"] == 2
    assert report["totals"]["delivery_bytes_measured"] == 6
    assert report["telemetry"]["downstream_activity"] == "unobservable"
    assert report["telemetry"]["delivery_collection_time_ms"] > 0
    assert len({event["operation_id"] for event in report["events"]}) == 3
    assert {event["generation"] for event in report["events"]} == {governance.split_generation(split)}
    serialized = json.dumps(report)
    assert "token-data-private" not in serialized
    assert "SIGV4-IDENTIFIER" not in serialized
    assert "do-not-store-client-value" not in serialized


async def _nothing():
    pass


def test_mount_materialization_and_streamed_range_share_generation(tmp_path, monkeypatch):
    monkeypatch.setenv("FSP_TOKENIZING_CACHE_DIR", str(tmp_path))
    mount = Mount(
        "mounted-data", "local", root="dont-export-source-path",
        format="delta", columns=(_column("safe_id"),),
    )
    monkeypatch.setattr(s3, "_mount_for", lambda _bucket: mount)

    def materialize(_mount, table_dir):
        target = Path(table_dir)
        target.mkdir(parents=True)
        (target / "output.parquet").write_bytes(b"simulated-tokenized-payload")
        return table_dir, 7

    monkeypatch.setattr(tokenizing_store, "_materialize", materialize)
    app = FastAPI()
    app.add_middleware(governance.DeliveryAuditMiddleware)
    app.include_router(s3.router)
    client = TestClient(app)
    path = "/mounted-data/output.parquet"
    assert client.get(path, headers={"Range": "bytes=0-2"}).content == b"sim"
    assert client.get(path, headers={"Range": "bytes=5-8"}).content == b"ated"

    report = governance.report(dataset="mount:mounted-data")
    assert report["totals"]["publication_events"] == 1
    assert report["totals"]["publication_rows_measured"] == 7
    assert report["totals"]["delivery_requests"] == 2
    assert report["totals"]["delivery_bytes_measured"] == 7
    assert len({event["generation"] for event in report["events"]}) == 1
    assert "dont-export-source-path" not in json.dumps(report)


def test_lineage_and_cache_keys_survive_reassignment_and_rotation(monkeypatch):
    monkeypatch.setattr(state_store, "_snapshots", {})
    monkeypatch.setattr(state_store, "_history", {})
    column = replace(
        _column("safe_id"),
        transform=config.ColumnTransform("deterministic_hash", key_ref="credential-reference"),
    )
    table = _table(columns=[column])
    original = state_store.build_table_snapshot(table, "demo", "warehouse/db").splits[0]
    table.schema = [replace(
        column, policy_version=2,
        transform=config.ColumnTransform("deterministic_hash", key_ref="rotated-reference"),
    )]
    rotated = state_store.build_table_snapshot(table, "demo", "warehouse/db").splits[0]
    assert original.object_key != rotated.object_key
    table.schema = [replace(column, policy_id="new-policy", policy_version=4)]
    changed = state_store.build_table_snapshot(table, "demo", "warehouse/db").splits[0]
    assert changed.object_key != rotated.object_key
    assert governance.split_assignments(original)[0].policy_id == "customers"
    assert governance.split_assignments(original)[0].policy_version == "1"
    assert governance.split_assignments(original)[0].domain == "safe_id"
    assert governance.split_assignments(rotated)[0].policy_version == "2"
    assert governance.split_assignments(changed)[0].policy_version == "4"


def test_open_mirror_finalization_uses_pending_lineage_not_current_policy(tmp_path, monkeypatch):
    original = OpenMirrorTableTarget(
        "orders", "dbo.orders", "orders_safe", "id", columns=(_column("safe_id"),),
    )
    target = OpenMirrorTarget("fabric-target", "orders-db", "secret-location", tables=(original,))
    lineage = governance.mirror_assignments(target, original)
    changed = replace(original, columns=(_column("safe_id", "replacement", "new-domain", 2),))
    saved = PendingBatch(
        prior=None, next=CommittedCursor(), row_count=3,
        path="orders_safe/0000000001.parquet", content_hash="a" * 64,
        governance_lineage=[asdict(item) for item in lineage],
    )
    monkeypatch.setattr(mirror_source, "save_state", lambda *args: None)
    for _ in range(2):
        state = PublishState(pending=PendingBatch.from_json(saved.to_json()))
        mirror_source._finalize_pending(str(tmp_path), target, changed, state)
    assert governance.report(policy_id="replacement")["events"] == []
    report = governance.report(policy_id="customers")
    assert report["totals"]["publication_events"] == 1
    assert report["totals"]["publication_rows_measured"] == 3
    assert not report["totals"]["delivery_requests"]
    assert report["events"][0]["assignments"][0]["source_system"] == "orders-db"
    assert "secret-location" not in json.dumps(report)


def test_export_is_authorized_and_sanitizes_persisted_events(tmp_path, monkeypatch):
    path = tmp_path / "audit.jsonl"
    monkeypatch.setattr(config, "AUDIT_LOG_FILE", str(path))
    lineage = governance.sql_assignments(_table())
    governance.record_publication(lineage, governance.opaque_id("generation"),
                                  governance.new_operation(), rows=1)
    raw = json.loads(path.read_text())
    raw["source_value"] = "plaintext-do-not-export"
    raw["assignments"][0]["token_value"] = "hidden-do-not-export"
    raw["assignments"][0]["key_material"] = "secret-do-not-export"
    with path.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(raw) + "\n")
    audit._governance.clear()

    users = {
        "reader": User("reader", roles=("viewer",)),
        "governance": User("audit-user", roles=("auditor",)),
    }
    monkeypatch.setattr(governance_routes, "authenticate_request", lambda token, *_: users.get(token))
    app = FastAPI()
    app.include_router(governance_routes.router)
    client = TestClient(app)
    route = "/_config/api/tokenization/governance"
    assert client.get(route).status_code == 401
    assert client.get(route, headers={"X-Admin-Token": "reader"}).status_code == 403
    headers = {"X-Admin-Token": "governance"}
    result = client.get(f"{route}?download=true", headers=headers)
    assert result.status_code == 200
    assert result.headers["Cache-Control"] == "no-store"
    assert "attachment" in result.headers["Content-Disposition"]
    assert result.json()["totals"]["publication_rows_measured"] == 1
    assert result.json()["telemetry"]["audit_file_available"]
    assert "do-not-export" not in result.text
    assert client.get(f"{route}?start=2026-01-01T00:00:00", headers=headers).status_code == 422
    assert "unrecognized-secret" not in client.get(
        f"{route}?dataset=unrecognized-secret", headers=headers,
    ).text


def test_telemetry_health_distinguishes_disabled_collection_and_sink_failure(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "AUDIT_LOG_FILE", str(tmp_path / "missing.jsonl"))
    assert governance.report()["telemetry"]["status"] == "incomplete"
    monkeypatch.setattr(config, "ENABLE_AUDIT_LOG", False)
    assert governance.report()["telemetry"]["status"] == "unavailable"
    monkeypatch.setattr(config, "ENABLE_AUDIT_LOG", True)
    monkeypatch.setattr(config, "AUDIT_LOG_FILE", "configured-path")
    monkeypatch.setattr(audit, "_file_handle", lambda: None)
    governance.record_publication(governance.sql_assignments(_table()), governance.opaque_id("a"),
                                  governance.new_operation(), success=False)
    report = governance.report()
    assert report["telemetry"]["status"] == "incomplete"
    assert report["telemetry"]["sink_failures"] == 1
    assert report["totals"]["failures"] == 1


def test_governance_audit_is_not_copied_to_monitor_logs(monkeypatch):
    monitor = logbuffer.LogRingBuffer(maxlen=5)
    monkeypatch.setattr(logbuffer, "_buffer", monitor)
    render = logbuffer.capture_renderer(lambda _logger, _name, data: data["event"])
    assert render(None, "info", {
        "action": "tokenization_governance", "event": "governance-only",
    }) == "governance-only"
    render(None, "info", {"event": "ordinary application log"})
    assert monitor.tail() == ["ordinary application log"]
