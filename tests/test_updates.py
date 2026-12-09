from __future__ import annotations

import hashlib
import json
import time
from dataclasses import replace
from types import SimpleNamespace

import httpx
import pytest
from fastapi import FastAPI, HTTPException, Request

from fabric_shortcut_proxy.runtime.artifact_store import MemoryStore
from fabric_shortcut_proxy.security.authorization import User
from fabric_shortcut_proxy.updates.github import GitHub, GitHubUnavailable
from fabric_shortcut_proxy.updates.releases import Version, validate_manifest
from fabric_shortcut_proxy.updates.router import router
from fabric_shortcut_proxy.updates.service import (
    OPERATION_KEY,
    Settings,
    Updates,
    encode,
)

SHA = "a" * 40


def manifest():
    return {
        "schema_version": 1, "version": "3.2.5", "source_commit": SHA,
        "chart": {"asset": "fabric-shortcut-proxy-3.2.5.tgz", "version": "3.2.5", "sha256": "b" * 64},
        "images": {
            kind: {"repository": f"ghcr.io/andreas-bersgtedt/fabric-shortcut-proxy-{kind}",
                   "digest": "sha256:" + "c" * 64, "version": "3.2.5"}
            for kind in ("python", "cpp")
        },
        "compatibility": {
            "minimum_version": "3.2.4", "configuration_schema": 1,
            "supported_profiles": ["default"], "modules": [], "drivers": [],
            "irreversible_migrations": False, "migrations": "None.",
            "rollback": "Restore the prior chart and immutable images.", "disruption": "Worker maintenance.",
        },
    }


def candidate():
    return {
        "tag": "v3.2.5", "version": "3.2.5", "manifest": manifest(),
        "manifest_sha256": "d" * 64, "block_reasons": [],
        "notes_url": "https://github.com/Andreas-bersgtedt/Fabric-Shortcut-Proxy/releases/tag/v3.2.5",
    }


class Integration:
    def __init__(self):
        self.dispatches = []
        self.failure = None
        self.conclusion = "success"
        self.recovered = False

    async def latest(self, channel):
        return candidate()

    async def source_commit(self, ref):
        return SHA

    async def request(self, method, path, **kwargs):
        if method == "POST":
            self.dispatches.append(kwargs["json"])
            self.identifier = kwargs["json"]["inputs"]["operation_id"]
            if self.failure:
                raise self.failure
            return None
        if "/jobs?" in path:
            return {"jobs": [{"steps": [
                {"name": "Recovery", "conclusion": "success" if self.recovered else "skipped"},
            ]}]}
        run = {"id": 123, "head_sha": SHA, "display_title": f"FSP upgrade {self.identifier}",
               "status": "completed", "conclusion": self.conclusion}
        return {"workflow_runs": [run]} if "/workflows/" in path else run


@pytest.fixture
def updates(monkeypatch, tmp_path):
    from fabric_shortcut_proxy import config

    monkeypatch.setenv("FSP_CONFIG_DIR", str(tmp_path))
    monkeypatch.setenv("FSP_MODULE_PROFILE", "default")
    monkeypatch.setattr(config, "MANAGER_AUTH_ENABLED", True)
    monkeypatch.setattr(config, "MANAGER_AUTH_PASSWORD", "configured-test-password")
    integration = Integration()
    components = [{"name": "manager", "version": "3.2.4", "build": "old", "ready": True}]
    service = Updates(
        MemoryStore(), settings=Settings(
            enabled=True, mode="aks", workflow_ref="refs/heads/approved",
            workflow_sha=SHA, token_file="mounted-secret",
        ), github=integration, components=lambda: components, lifecycle_available=True,
    )
    return service, integration, components


def test_semver_order_and_build_identity():
    ordered = ["1.0.0-alpha", "1.0.0-alpha.1", "1.0.0-alpha.beta", "1.0.0-beta",
               "1.0.0-beta.2", "1.0.0-beta.11", "1.0.0-rc.1", "1.0.0", "1.0.1", "1.10.0"]
    versions = [Version.parse(value) for value in ordered]
    assert versions == sorted(versions)
    assert len({Version.parse("v1.0.0+build1"), Version.parse("1.0.0+build2")}) == 1


@pytest.mark.parametrize("value", ["main", "1.2", "01.2.3", "1.2.3-01", "cpp-v1.2.3", "1.2.3\n"])
def test_nonrelease_versions_are_rejected(value):
    with pytest.raises(ValueError):
        Version.parse(value)


@pytest.mark.parametrize("field,value", [
    ("source_commit", "main"), ("schema_version", 2),
    ("images", {"python": {"repository": "untrusted", "digest": "latest"}}),
    ("compatibility", None),
])
def test_unapproved_manifest_is_rejected(field, value):
    payload = manifest()
    payload[field] = value
    with pytest.raises(ValueError):
        validate_manifest(payload, "v3.2.5")


def release(tag, **extra):
    return {"tag_name": tag, "draft": False, "prerelease": False, "body": "Release notes",
            "assets": [], "published_at": "2026-12-01T00:00:00Z", **extra}


@pytest.mark.parametrize("channel,expected", [("stable", "3.2.5"), ("prerelease", "4.0.0-rc.1")])
async def test_release_channel_and_changelog_fallback(channel, expected):
    transport = httpx.MockTransport(lambda request: httpx.Response(200, json=[
        release("v3.2.5", body=""), release("v4.0.0-rc.1", prerelease=True, body=""),
        release("cpp-v9.0.0"), release("v8.0.0", draft=True),
    ]))
    result = await GitHub(transport=transport).latest(channel)
    assert result["version"] == expected
    assert result["notes_source"] == "repository_changelog"
    assert "/blob/v" in result["notes_url"]
    assert result["block_reasons"]


async def test_attested_manifest_metadata_and_tag_must_match():
    payload = manifest()
    raw = encode(payload)
    digest = hashlib.sha256(raw).hexdigest()

    def respond(request):
        if "/releases/assets/" in request.url.path:
            return httpx.Response(200, content=raw)
        if "/git/ref/" in request.url.path:
            return httpx.Response(200, json={"object": {"type": "commit", "sha": SHA}})
        return httpx.Response(200, json=[release("v3.2.5", assets=[
            {"id": 1, "name": "fsp-upgrade.json", "size": len(raw), "digest": "sha256:" + digest},
            {"name": payload["chart"]["asset"], "digest": "sha256:" + "b" * 64},
        ])])

    result = await GitHub(transport=httpx.MockTransport(respond)).latest("stable")
    assert result["manifest_sha256"] == digest
    assert result["block_reasons"] == []


@pytest.mark.parametrize("status", [403, 429, 503])
async def test_github_errors_are_not_current_version_claims(status, updates):
    service, _, _ = updates
    service._github_override = GitHub(transport=httpx.MockTransport(
        lambda request: httpx.Response(status, json={"message": "unavailable"}),
    ))
    result = await service.check()
    assert result["check"]["state"] == "unavailable"
    assert result["candidate"] is None


async def test_server_error_does_not_prove_dispatch_was_rejected():
    github = GitHub(transport=httpx.MockTransport(lambda request: httpx.Response(503)))
    with pytest.raises(GitHubUnavailable) as exc:
        await github.request("POST", "/actions/workflows/fsp-upgrade.yml/dispatches")
    assert not exc.value.rejected


async def test_offline_is_reported(updates):
    service, _, _ = updates

    def offline(request):
        raise httpx.ConnectError("offline")

    service._github_override = GitHub(transport=httpx.MockTransport(offline))
    assert (await service.check())["check"]["state"] == "unavailable"


@pytest.mark.parametrize("current,state", [
    ("3.2.4", "update_available"), ("3.2.5", "up_to_date"), ("3.3.0", "ahead"), ("unknown", "unknown"),
])
async def test_installed_comparison_is_honest(updates, current, state):
    service, _, components = updates
    components[0]["version"] = current
    assert (await service.check())["check"]["state"] == state


async def start(service):
    reviewed = await service.check()
    return await service.start(reviewed["check"]["id"], "UPDATE 3.2.5", "admin", backup_confirmed=True)


async def test_dispatch_is_explicit_durable_and_excludes_secrets(updates):
    service, integration, _ = updates
    reviewed = await service.check()
    with pytest.raises(HTTPException):
        await service.start(reviewed["check"]["id"], "UPDATE 3.2.5", "admin", backup_confirmed=False)
    assert integration.dispatches == []
    operation = await start(service)
    assert "manifest" not in operation
    assert integration.dispatches[0]["inputs"]["operation_id"] == operation["id"]
    service._save_operation(service.operation(), last_synced_at=time.time())
    with pytest.raises(HTTPException) as exc:
        await start(service)
    assert exc.value.status_code == 409
    restarted = Updates(service.store, settings=service.settings, github=integration,
                        components=service.components, lifecycle_available=True)
    assert (await restarted.status(reconcile=False))["history"][0]["id"] == operation["id"]


@pytest.mark.parametrize("rejected,phase,status", [
    (True, "dispatch_rejected", "failed"), (False, "dispatch_unknown", "queued"),
])
async def test_dispatch_failure_preserves_ambiguous_lock(updates, rejected, phase, status):
    service, integration, _ = updates
    integration.failure = GitHubUnavailable("unavailable", rejected=rejected)
    with pytest.raises(HTTPException):
        await start(service)
    assert service.operation()["phase"] == phase
    assert service.operation()["status"] == status


async def test_release_review_expiry_and_workflow_pin(updates):
    service, _, _ = updates
    reviewed = await service.check()
    service.settings = replace(service.settings, workflow_sha="b" * 40)
    with pytest.raises(HTTPException) as exc:
        await service.start(reviewed["check"]["id"], "UPDATE 3.2.5", "admin", backup_confirmed=True)
    assert exc.value.status_code == 409
    review = service.read(".fsp/upgrades/review.json")[1]
    review["expires_at"] = 0
    service.store.put(".fsp/upgrades/review.json", encode(review))
    with pytest.raises(HTTPException) as exc:
        await service.start(review["id"], "UPDATE 3.2.5", "admin", backup_confirmed=True)
    assert exc.value.status_code == 409


async def test_runner_authentication_prerequisite_is_visible_before_approval(updates, monkeypatch):
    from fabric_shortcut_proxy import config

    service, integration, _ = updates
    monkeypatch.setattr(config, "MANAGER_AUTH_PASSWORD", "")
    reviewed = await service.check()
    assert any("bootstrap credentials" in reason for reason in reviewed["block_reasons"])
    with pytest.raises(HTTPException) as exc:
        await service.start(reviewed["check"]["id"], "UPDATE 3.2.5", "admin", backup_confirmed=True)
    assert exc.value.status_code == 409
    assert integration.dispatches == []


@pytest.mark.parametrize("success,recovered", [(True, False), (False, True), (False, False)])
async def test_completed_deployment_and_recovery_history(updates, success, recovered):
    service, integration, components = updates
    operation = await start(service)
    integration.identifier = operation["id"]
    integration.conclusion = "success" if success else "failure"
    integration.recovered = recovered
    components[0].update(version="3.2.5", build=SHA)
    result = await service.reconcile(service.operation())
    assert result["status"] == ("succeeded" if success else "failed")
    if not success:
        assert ("Recovery completed" in result["rollback"]) == recovered
    assert service.history()[0]["finished_at"]


async def test_completed_workflow_requires_actual_build_and_readiness(updates):
    service, integration, _ = updates
    operation = await start(service)
    integration.identifier = operation["id"]
    waiting = await service.reconcile(service.operation())
    assert waiting["status"] == "waiting_ready"
    waiting["verification_started_at"] = time.time() - 301
    service.store.put(OPERATION_KEY, encode(waiting))
    assert (await service.reconcile(waiting))["status"] == "failed"


@pytest.mark.parametrize("role,status", [(None, 401), ("viewer", 403), ("system_administrator", 200)])
async def test_updates_require_real_administrator(updates, role, status):
    service, _, _ = updates
    app = FastAPI()
    app.state.software_updates = service

    @app.middleware("http")
    async def identity(request: Request, call_next):
        if role:
            request.state.user = User("test", roles=[role])
        return await call_next(request)

    app.include_router(router, prefix="/_config")
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://mgr") as client:
        assert (await client.get("/_config/api/updates")).status_code == status
        if role == "system_administrator":
            denied = await client.post("/_config/api/updates/check", headers={
                "X-FSP-Operation": "software-upgrade", "Origin": "http://attacker",
            })
            assert denied.status_code == 403
            allowed = await client.post("/_config/api/updates/check", headers={
                "X-FSP-Operation": "software-upgrade", "Origin": "http://mgr",
            })
            assert allowed.status_code == 200


@pytest.mark.parametrize("role,expected", [("system_administrator", 200), ("viewer", 403)])
async def test_real_operator_session_can_check_updates_without_admin_token(updates, monkeypatch, role, expected):
    from fabric_shortcut_proxy import config
    from fabric_shortcut_proxy.security import identity
    from fabric_shortcut_proxy.security.authorization_middleware import (
        AuthorizationMiddleware,
    )
    from fabric_shortcut_proxy.security.operator_auth import ManagerAuthMiddleware

    service, _, _ = updates
    monkeypatch.setattr(config, "MANAGER_AUTH_ENABLED", True)
    monkeypatch.setattr(config, "MANAGER_AUTH_PASSWORD", "configured-test-password")
    user = User("session-user", roles=(role,))
    monkeypatch.setattr(identity, "identity_provider", lambda: SimpleNamespace(
        resolve_session=lambda token: user if token == "session-cookie" else None,
    ))
    app = FastAPI()
    app.state.software_updates = service
    app.include_router(router, prefix="/_config")
    app.add_middleware(AuthorizationMiddleware)
    app.add_middleware(ManagerAuthMiddleware)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://mgr",
        cookies={"fsp_session": "session-cookie"},
    ) as client:
        response = await client.post("/_config/api/updates/check", headers={
            "X-FSP-Operation": "software-upgrade", "Origin": "http://mgr",
        })
    assert response.status_code == expected


async def test_upgrade_lock_does_not_expire_into_overlapping_lifecycle(updates):
    from enterprise.control.lifecycle import MaterializerLifecycle
    from enterprise.control.registry import Registry

    service, _, _ = updates
    await start(service)
    operation = service.operation()
    operation["deadline"] = 0
    service.store.put(OPERATION_KEY, encode(operation))
    lifecycle = MaterializerLifecycle(Registry(), [], service.store)
    with pytest.raises(HTTPException) as exc:
        lifecycle.ensure_idle()
    assert exc.value.status_code == 409


@pytest.fixture
def hook(monkeypatch, tmp_path):
    import module_registry
    from fabric_shortcut_proxy import config
    from fabric_shortcut_proxy.runtime import artifact_store
    from fabric_shortcut_proxy.runtime.generation import COORDINATOR_KEY
    from fabric_shortcut_proxy.updates import preflight

    store = MemoryStore()
    identifier = "e" * 32
    operation = {
        "id": identifier, "action": "upgrade", "status": "queued",
        "manifest": manifest(), "release_tag": "v3.2.5", "manifest_sha256": "d" * 64,
        "configuration_revision": "approved",
    }
    store.put(OPERATION_KEY, encode(operation))
    store.put(COORDINATOR_KEY, encode({"fence": 9, "generation_id": "original"}))
    monkeypatch.setattr(artifact_store, "get_default_store", lambda: store)
    monkeypatch.setattr(config, "_config_path", lambda name: str(tmp_path / name))
    monkeypatch.setattr(config, "CREDENTIAL_STORE_PATH", str(tmp_path / "credentials.json"))
    monkeypatch.setattr(config, "GENERATION_SOURCE_CONSISTENCY", "snapshot")
    monkeypatch.setattr(config, "TABLES", [])
    monkeypatch.setattr(config, "MANAGER_AUTH_ENABLED", True)
    monkeypatch.setattr(config, "MANAGER_AUTH_PASSWORD", "configured-test-password")
    monkeypatch.setattr(config, "validate_config", lambda **kwargs: None)
    monkeypatch.setattr(module_registry, "module_status", lambda: {"modules": []})
    monkeypatch.setenv("FSP_MODULE_PROFILE", "default")
    monkeypatch.setenv("FSP_BUILD_COMMIT", SHA)
    from fabric_shortcut_proxy.configbuilder import revision

    monkeypatch.setattr(revision, "configuration_revision", lambda: "approved")
    current = {
        "version": "3.2.4", "build": SHA, "ready": True,
        "unknown_versions": False, "mixed_versions": False,
        "components": [{"name": "manager", "version": "3.2.4"}],
    }
    client = httpx.Client
    transport = httpx.MockTransport(lambda request: httpx.Response(200, json={"current": current}))
    monkeypatch.setattr(httpx, "Client", lambda **kwargs: client(transport=transport, **kwargs))
    return preflight, store, identifier, current, tmp_path


def test_preflight_baseline_is_original_and_cannot_be_recaptured(hook):
    preflight, store, identifier, current, root = hook
    preflight.run("validate", identifier)
    baseline = json.loads(store.get(OPERATION_KEY))
    assert baseline["recovery_baseline"]["version"] == "3.2.4"
    assert baseline["previous_generation_fence"] == 9
    assert preflight.run("validate", identifier)["ok"]
    (root / "config.json").write_text("{}", encoding="utf-8")
    with pytest.raises(RuntimeError, match="baseline changed"):
        preflight.run("validate", identifier)
    assert json.loads(store.get(OPERATION_KEY))["preservation"] == baseline["preservation"]
    current["version"] = "3.2.5"


def test_preflight_checks_runner_bindings_before_mutation(hook):
    preflight, store, identifier, _, _ = hook
    original = store.get(OPERATION_KEY)
    with pytest.raises(RuntimeError, match="differs"):
        preflight.run("validate", identifier, reviewed={"operation_id": identifier, "manifest": {}})
    assert store.get(OPERATION_KEY) == original


def test_recovery_barrier_advances_without_replacing_original_baseline(hook):
    from fabric_shortcut_proxy.runtime.generation import (
        COORDINATOR_KEY,
        RESTART_BARRIER_KEY,
    )

    preflight, store, identifier, _, _ = hook
    preflight.run("validate", identifier)
    preflight.run("barrier", identifier)
    assert json.loads(store.get(RESTART_BARRIER_KEY))["minimum_fence"] == 10
    store.put(COORDINATOR_KEY, encode({"fence": 10, "generation_id": "interrupted-upgrade"}))
    preflight.run("barrier", identifier)
    assert json.loads(store.get(RESTART_BARRIER_KEY))["minimum_fence"] == 11
    assert json.loads(store.get(OPERATION_KEY))["previous_generation_fence"] == 9


@pytest.mark.parametrize("command,version", [("verify", "3.2.5"), ("recover-verify", "3.2.4")])
def test_upgrade_and_recovery_verify_their_own_versions_and_fresh_generation(hook, command, version):
    from fabric_shortcut_proxy.runtime.generation import COORDINATOR_KEY

    preflight, store, identifier, current, _ = hook
    preflight.run("validate", identifier)
    preflight.run("barrier", identifier)
    generation = {"fence": 10, "generation_id": "fresh"}
    store.put(COORDINATOR_KEY, encode(generation))
    store.put("CURRENT", encode(generation))
    current["version"] = version
    current["components"][0]["version"] = version
    operation = json.loads(store.get(OPERATION_KEY))
    reviewed = {key: operation[key] for key in (
        "release_tag", "manifest", "manifest_sha256", "configuration_revision",
    )}
    reviewed["operation_id"] = identifier
    if command == "recover-verify":
        reviewed["recovery"] = {"expected_version": "3.2.4"}
    assert preflight.run(command, identifier, reviewed=reviewed)["ok"]


def test_recovery_cannot_accept_generation_before_latest_barrier(hook, monkeypatch):
    from fabric_shortcut_proxy.runtime.generation import COORDINATOR_KEY

    preflight, store, identifier, _, _ = hook
    preflight.run("validate", identifier)
    preflight.run("barrier", identifier)
    store.put(COORDINATOR_KEY, encode({"fence": 10, "generation_id": "first-attempt"}))
    preflight.run("barrier", identifier)
    store.put("CURRENT", encode({"fence": 10, "generation_id": "first-attempt"}))
    ticks = iter([0, 1, 181])
    monkeypatch.setattr(preflight.time, "monotonic", lambda: next(ticks))
    monkeypatch.setattr(preflight.time, "sleep", lambda seconds: None)
    with pytest.raises(RuntimeError, match="did not converge"):
        preflight.run("recover-verify", identifier)


def test_missing_recovery_baseline_and_changed_keys_fail_closed(hook):
    preflight, store, identifier, _, root = hook
    preflight.run("validate", identifier)
    operation = json.loads(store.get(OPERATION_KEY))
    del operation["recovery_baseline"]
    store.put(OPERATION_KEY, encode(operation))
    with pytest.raises(RuntimeError, match="baseline is unavailable"):
        preflight.run("recover-verify", identifier)
    (root / ".credkey").write_bytes(b"replacement-key")
    with pytest.raises(RuntimeError, match="key files changed"):
        preflight.run("barrier", identifier)
