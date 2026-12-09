from __future__ import annotations

import asyncio
import json
from types import SimpleNamespace

import httpx
import pytest
from fastapi import FastAPI, HTTPException, Request

from enterprise.control.admin import create_admin_router
from enterprise.control.contract import AgentHealth, HeartbeatRequest, RegisterRequest
from enterprise.control.lifecycle import MaterializerLifecycle
from enterprise.control.registry import Registry
from fabric_shortcut_proxy import config
from fabric_shortcut_proxy.configbuilder.revision import configuration_revision
from fabric_shortcut_proxy.runtime.artifact_store import MemoryStore
from fabric_shortcut_proxy.runtime.generation import (
    COORDINATOR_KEY,
    RESTART_BARRIER_KEY,
)
from fabric_shortcut_proxy.security.authorization import User


class Supervisor:
    def __init__(self, name, registry):
        self.name = name
        self.registry = registry
        self.is_alive = True
        self.env = {"MATERIALIZE_MODE": "eager"}
        self.calls = []
        self.pid = 100

    async def stop(self):
        self.calls.append("stop")
        self.is_alive = False

    async def start(self):
        self.calls.append("start")
        self.is_alive = True
        self.pid += 1
        register(self.registry, self.name)


def register(registry, name="agent-1"):
    return registry.register(RegisterRequest(
        agent_id=name, host="127.0.0.1", port=9100, os="linux", version="test",
        capabilities=["materializer"],
    ))


@pytest.fixture
def setup_lifecycle(monkeypatch, tmp_path):
    monkeypatch.setenv("FSP_CONFIG_DIR", str(tmp_path))
    monkeypatch.delenv("FSP_AUTHZ_ENFORCE", raising=False)
    monkeypatch.setattr(config, "MANAGER_AUTH_ENABLED", False)
    monkeypatch.setattr(config, "MANAGER_SUPERVISION_MODE", "local")
    monkeypatch.setattr(config, "GENERATION_SOURCE_CONSISTENCY", "best_effort")
    monkeypatch.setattr(config, "AGENT_DRAIN_GRACE_SECONDS", 0)
    reg = Registry(heartbeat_ms=1000)
    register(reg)
    supervisors = [Supervisor("agent-1", reg)]
    store = MemoryStore()
    lifecycle = MaterializerLifecycle(reg, supervisors, store, timeout=1, poll_interval=0.001)

    async def ready(name):
        return True

    monkeypatch.setattr(lifecycle, "_local_ready", ready)
    return lifecycle, reg, supervisors, store


def app_for(lifecycle, registry, *, user=None, token="", trusted_proxies=None, client_host="127.0.0.1"):
    app = FastAPI()

    @app.middleware("http")
    async def identity(request: Request, call_next):
        if user is not None:
            request.state.user = user
        return await call_next(request)

    app.include_router(create_admin_router(registry, [], token=token, lifecycle=lifecycle))
    if trusted_proxies is not None:
        from uvicorn.middleware.proxy_headers import ProxyHeadersMiddleware

        app.add_middleware(ProxyHeadersMiddleware, trusted_hosts=trusted_proxies)
    return httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app, client=(client_host, 12345)), base_url="http://mgr",
    )


def body(action="restart", target="all"):
    return {"action": action, "target": target, "configuration_revision": configuration_revision()}


HEADERS = {"X-FSP-Operation": "materializer-lifecycle"}


async def finish(lifecycle):
    assert lifecycle._task is not None
    await asyncio.wait_for(lifecycle._task, 2)
    return lifecycle.status()


async def acknowledge(registry, name="agent-1", inflight=0):
    while not registry.get(name).commands:
        await asyncio.sleep(0)
    rec = registry.get(name)
    registry.heartbeat(HeartbeatRequest(
        agent_id=name, lease_id=rec.lease_id, health=AgentHealth(inflight=inflight),
    ))


async def test_anonymous_operation_is_denied_even_without_legacy_token(setup_lifecycle):
    lifecycle, reg, _, _ = setup_lifecycle
    async with app_for(lifecycle, reg) as client:
        response = await client.post("/_manager/api/materializers/operations", json=body(), headers=HEADERS)
    assert response.status_code == 401
    assert lifecycle.status() == {}


@pytest.mark.parametrize("role,expected", [("system_administrator", 202), ("viewer", 403)])
async def test_real_operator_middleware_accepts_session_without_admin_token(
    setup_lifecycle, monkeypatch, role, expected,
):
    from fabric_shortcut_proxy.security import identity
    from fabric_shortcut_proxy.security.authorization_middleware import (
        AuthorizationMiddleware,
    )
    from fabric_shortcut_proxy.security.operator_auth import ManagerAuthMiddleware

    lifecycle, reg, _, _ = setup_lifecycle
    monkeypatch.setattr(config, "MANAGER_AUTH_ENABLED", True)
    monkeypatch.setattr(config, "MANAGER_AUTH_PASSWORD", "configured-test-password")
    user = User("session-user", roles=(role,))
    monkeypatch.setattr(
        identity, "identity_provider",
        lambda: SimpleNamespace(resolve_session=lambda token: user if token == "session-cookie" else None),
    )
    app = FastAPI()
    app.include_router(create_admin_router(reg, [], token="unused-breakglass", lifecycle=lifecycle))
    app.add_middleware(AuthorizationMiddleware)
    app.add_middleware(ManagerAuthMiddleware)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://mgr",
        cookies={"fsp_session": "session-cookie"},
    ) as client:
        response = await client.post("/_manager/api/materializers/operations", json=body(), headers=HEADERS)
    assert response.status_code == expected
    if expected == 202:
        await acknowledge(reg)
        assert (await finish(lifecycle))["status"] == "succeeded"


async def test_reader_cannot_use_legacy_token_to_override_session(setup_lifecycle):
    lifecycle, reg, _, _ = setup_lifecycle
    async with app_for(lifecycle, reg, user=User("reader", roles=("viewer",)), token="breakglass") as client:
        response = await client.post(
            "/_manager/api/materializers/operations", json=body(),
            headers={**HEADERS, "X-Admin-Token": "breakglass"},
        )
    assert response.status_code == 403


@pytest.mark.parametrize("identity_source", ["local", "entra", "oidc"])
async def test_admin_session_needs_no_legacy_token(setup_lifecycle, identity_source):
    lifecycle, reg, supervisors, store = setup_lifecycle
    from fabric_shortcut_proxy.security.authorization import entra_subject_id

    tenant = "11111111-1111-1111-1111-111111111111"
    object_id = "22222222-2222-2222-2222-222222222222"
    user = (
        User(entra_subject_id(tenant, object_id), roles=("system_administrator",),
             identity_source="entra", tenant_id=tenant, object_id=object_id)
        if identity_source == "entra" else
        User("operator", roles=("system_administrator",), identity_source=identity_source)
    )
    async with app_for(lifecycle, reg, user=user, token="breakglass") as client:
        response = await client.post("/_manager/api/materializers/operations", json=body(), headers=HEADERS)
        assert response.status_code == 202
        await acknowledge(reg)
        operation = await finish(lifecycle)
    assert operation["status"] == "succeeded"
    assert operation["completed"] == ["agent-1"]
    assert supervisors[0].calls == ["stop", "start"]
    history = json.loads(store.get(f".fsp/admin-operations/{operation['id']}.json"))
    assert history["actor"] == user.user_id
    assert history["configuration_revision"] == body()["configuration_revision"]
    assert history["finished_at"] >= history["started_at"]
    assert "breakglass" not in json.dumps(history)


async def test_explicit_breakglass_header_retained(setup_lifecycle):
    lifecycle, reg, _, _ = setup_lifecycle
    async with app_for(lifecycle, reg, token="breakglass") as client:
        response = await client.post(
            "/_manager/api/materializers/operations", json=body(),
            headers={**HEADERS, "X-Admin-Token": "breakglass"},
        )
    assert response.status_code == 202
    await lifecycle.close()
    assert lifecycle.status()["status"] == "interrupted"


@pytest.mark.parametrize("headers", [
    {},
    {**HEADERS, "Origin": "https://attacker.invalid"},
    {**HEADERS, "Sec-Fetch-Site": "cross-site"},
])
async def test_browser_mutation_protection(setup_lifecycle, headers):
    lifecycle, reg, _, _ = setup_lifecycle
    user = User("operator", roles=("system_administrator",))
    async with app_for(lifecycle, reg, user=user) as client:
        response = await client.post("/_manager/api/materializers/operations", json=body(), headers=headers)
    assert response.status_code in {400, 403}
    assert lifecycle.status() == {}


@pytest.mark.parametrize("peer,origin,fetch_site,expected", [
    ("10.244.2.1", "https://mgr", "same-origin", 202),
    ("192.0.2.1", "https://mgr", "same-origin", 403),
    ("10.244.2.1", "https://attacker.invalid", "same-origin", 403),
    ("10.244.2.1", "http://mgr", "same-origin", 403),
    ("10.244.2.1", "https://mgr", "cross-site", 403),
])
async def test_https_origin_behind_trusted_proxy(
    setup_lifecycle, peer, origin, fetch_site, expected,
):
    lifecycle, reg, _, _ = setup_lifecycle
    async with app_for(
        lifecycle, reg, user=User("operator", roles=("system_administrator",)),
        trusted_proxies="10.244.0.0/16", client_host=peer,
    ) as client:
        response = await client.post(
            "/_manager/api/materializers/operations", json=body(),
            headers={**HEADERS, "Origin": origin, "Sec-Fetch-Site": fetch_site,
                     "X-Forwarded-Proto": "https"},
        )
    assert response.status_code == expected
    if expected == 202:
        await acknowledge(reg)
        assert (await finish(lifecycle))["status"] == "succeeded"
    else:
        assert lifecycle.status() == {}


async def test_stale_revision_and_invalid_scope_do_not_drain(setup_lifecycle):
    lifecycle, reg, _, _ = setup_lifecycle
    with pytest.raises(HTTPException) as stale:
        await lifecycle.start("restart", "all", '"stale"', "operator")
    assert stale.value.status_code == 409
    with pytest.raises(HTTPException) as scope:
        await lifecycle.start("restart", "../../other", configuration_revision(), "operator")
    assert scope.value.status_code == 404
    assert not reg.get("agent-1").draining


async def test_shared_store_prevents_conflicts_across_managers(setup_lifecycle):
    lifecycle, reg, supervisors, store = setup_lifecycle
    other = MaterializerLifecycle(reg, supervisors, store)
    await lifecycle.start("restart", "all", configuration_revision(), "operator")
    with pytest.raises(HTTPException) as conflict:
        await other.start("restart", "all", configuration_revision(), "other")
    assert conflict.value.status_code == 409
    await asyncio.sleep(0)
    await lifecycle.close()


async def test_inflight_work_is_not_stopped_before_completion(setup_lifecycle):
    lifecycle, reg, supervisors, _ = setup_lifecycle
    await lifecycle.start("drain", "all", configuration_revision(), "operator")
    await acknowledge(reg, inflight=1)
    await asyncio.sleep(0.01)
    assert supervisors[0].calls == []
    rec = reg.get("agent-1")
    reg.heartbeat(HeartbeatRequest(
        agent_id="agent-1", lease_id=rec.lease_id, health=AgentHealth(inflight=0),
    ))
    assert (await finish(lifecycle))["status"] == "succeeded"


async def test_missing_acknowledgement_times_out_without_forced_stop(setup_lifecycle):
    lifecycle, _, supervisors, _ = setup_lifecycle
    lifecycle.timeout = 0.02
    await lifecycle.start("restart", "all", configuration_revision(), "operator")
    operation = await finish(lifecycle)
    assert operation["status"] == "failed"
    assert "Timed out" in operation["error"]
    assert supervisors[0].calls == []


async def test_fresh_registration_without_readiness_does_not_complete(setup_lifecycle, monkeypatch):
    lifecycle, reg, _, _ = setup_lifecycle
    lifecycle.timeout = 0.05

    async def not_ready(name):
        return False

    monkeypatch.setattr(lifecycle, "_local_ready", not_ready)
    await lifecycle.start("restart", "all", configuration_revision(), "operator")
    await acknowledge(reg)
    operation = await finish(lifecycle)
    assert operation["status"] == "failed"
    assert operation["completed"] == []


async def test_reregistration_alone_does_not_substitute_for_process_restart(setup_lifecycle):
    lifecycle, reg, supervisors, _ = setup_lifecycle
    await lifecycle.start("restart", "all", configuration_revision(), "operator")
    await acknowledge(reg)
    register(reg)
    assert (await finish(lifecycle))["status"] == "succeeded"
    assert supervisors[0].calls == ["stop", "start"]


async def test_failed_worker_can_be_restarted_but_not_drained(setup_lifecycle):
    lifecycle, reg, supervisors, _ = setup_lifecycle
    reg.remove("agent-1")
    supervisors[0].is_alive = False
    await lifecycle.start("drain", "all", configuration_revision(), "operator")
    assert (await finish(lifecycle))["status"] == "failed"
    await lifecycle.start("restart", "all", configuration_revision(), "operator")
    assert (await finish(lifecycle))["status"] == "succeeded"


async def test_snapshot_restart_sets_barrier_and_preserves_published_data(setup_lifecycle, monkeypatch):
    lifecycle, reg, _, store = setup_lifecycle
    monkeypatch.setattr(config, "GENERATION_SOURCE_CONSISTENCY", "snapshot")
    store.put(COORDINATOR_KEY, b'{"fence": 9}')
    store.put("CURRENT", b"published-image")
    await lifecycle.start("apply_configuration", "all", configuration_revision(), "operator")
    await acknowledge(reg)
    assert json.loads(store.get(RESTART_BARRIER_KEY))["minimum_fence"] == 10
    assert (await finish(lifecycle))["status"] == "succeeded"
    assert store.get("CURRENT") == b"published-image"


async def test_snapshot_individual_restart_is_rejected(setup_lifecycle, monkeypatch):
    lifecycle, reg, supervisors, _ = setup_lifecycle
    monkeypatch.setattr(config, "GENERATION_SOURCE_CONSISTENCY", "snapshot")
    supervisors.append(Supervisor("agent-2", reg))
    with pytest.raises(HTTPException) as conflict:
        await lifecycle.start("restart", "agent-1", configuration_revision(), "operator")
    assert conflict.value.status_code == 409


async def test_preview_lists_restart_bound_settings_and_overrides_without_secrets(setup_lifecycle, monkeypatch):
    lifecycle, _, _, _ = setup_lifecycle
    monkeypatch.setattr(config, "effective_settings", lambda: [
        {"key": "saved_setting", "live": False, "source": "file", "value": 2},
        {"key": "secret", "live": False, "source": "env", "value": "do-not-expose"},
    ])
    preview = await lifecycle.preview()
    assert preview["restart_required"] == ["saved_setting"]
    assert preview["environment_overrides"] == ["secret"]
    assert "do-not-expose" not in json.dumps(preview)


async def test_kubernetes_restart_requires_fresh_identity_and_registration(setup_lifecycle, monkeypatch):
    lifecycle, reg, supervisors, _ = setup_lifecycle
    monkeypatch.setattr(config, "MANAGER_SUPERVISION_MODE", "external")
    reg.remove("agent-1")

    class Kubernetes:
        identity_value = "old-uid:0"
        ready_value = False

        async def targets(self):
            return ["agent-1"]

        async def identity(self, name):
            return self.identity_value

        async def address(self, name):
            return "127.0.0.1"

        async def restart(self, name):
            self.identity_value = "new-uid:0"
            self.ready_value = True
            register(reg, f"site-{name}:9000")

        async def ready(self, name):
            return self.ready_value

    lifecycle.external = Kubernetes()
    await lifecycle.start("restart", "all", configuration_revision(), "operator")
    assert (await finish(lifecycle))["status"] == "succeeded"
    assert supervisors[0].calls == []


async def test_kubernetes_drain_maps_site_prefixed_agent_id_by_verified_pod_address(
    setup_lifecycle, monkeypatch,
):
    lifecycle, reg, _, _ = setup_lifecycle
    monkeypatch.setattr(config, "MANAGER_SUPERVISION_MODE", "external")
    reg.remove("agent-1")
    agent_id = "demo-fsp-materializer-0:9000"
    register(reg, agent_id)

    class Kubernetes:
        uid = "old-uid"

        async def targets(self):
            return ["fsp-materializer-0"]

        async def address(self, name):
            return "127.0.0.1"

        async def identity(self, name):
            return self.uid

        async def restart(self, name):
            self.uid = "new-uid"
            register(reg, agent_id)

        async def ready(self, name):
            return True

    lifecycle.external = Kubernetes()
    preview = await lifecycle.preview()
    assert preview["agent_targets"] == {agent_id: "fsp-materializer-0"}
    await lifecycle.start("drain", "all", configuration_revision(), "operator")
    await acknowledge(reg, name=agent_id)
    operation = await finish(lifecycle)
    assert operation["status"] == "succeeded"
    assert operation["completed"] == ["fsp-materializer-0"]


async def test_configuration_drift_during_restart_is_not_reported_as_applied(setup_lifecycle, monkeypatch):
    lifecycle, reg, _, _ = setup_lifecycle
    await lifecycle.start("apply_configuration", "all", configuration_revision(), "operator")
    await acknowledge(reg, inflight=1)
    monkeypatch.setenv("FSP_TOKENIZATION_KEY_CHANGED", "test-only-value")
    rec = reg.get("agent-1")
    reg.heartbeat(HeartbeatRequest(agent_id="agent-1", lease_id=rec.lease_id))
    assert (await finish(lifecycle))["status"] == "failed"


async def test_apply_refreshes_pinned_child_mode_without_touching_credentials(setup_lifecycle, monkeypatch, tmp_path):
    lifecycle, reg, supervisors, store = setup_lifecycle
    monkeypatch.delenv("MATERIALIZE_MODE", raising=False)
    config.write_config_updates({"materialize_mode": "lazy"})
    credential_path = tmp_path / "credentials.json"
    credential_path.write_bytes(b"test-encrypted-credential-fixture")
    monkeypatch.setattr(config, "CREDENTIAL_STORE_PATH", str(credential_path))
    await lifecycle.start("apply_configuration", "all", configuration_revision(), "operator")
    await acknowledge(reg)
    assert (await finish(lifecycle))["status"] == "succeeded"
    assert supervisors[0].env["MATERIALIZE_MODE"] == "lazy"
    assert credential_path.read_bytes() == b"test-encrypted-credential-fixture"
    operation = lifecycle.status()
    assert b"test-encrypted-credential-fixture" not in store.get(
        f".fsp/admin-operations/{operation['id']}.json",
    )


async def test_worker_key_resolution_failure_is_not_reported_as_ready(setup_lifecycle, monkeypatch):
    lifecycle, reg, supervisors, _ = setup_lifecycle
    reg.remove("agent-1")

    async def fail_start():
        raise ValueError("tokenization key reference unavailable")

    monkeypatch.setattr(supervisors[0], "start", fail_start)
    await lifecycle.start("apply_configuration", "all", configuration_revision(), "operator")
    operation = await finish(lifecycle)
    assert operation["status"] == "failed"
    assert operation["completed"] == []
