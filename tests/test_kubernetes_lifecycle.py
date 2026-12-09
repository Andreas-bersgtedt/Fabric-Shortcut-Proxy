from __future__ import annotations

import json
from copy import deepcopy
from pathlib import Path

import httpx
import pytest

from enterprise.control.kubernetes_lifecycle import KubernetesMaterializers


@pytest.fixture
def cluster(monkeypatch):
    statefulset = {
        "metadata": {"name": "fsp-materializer", "namespace": "workers", "uid": "sts-uid"},
        "spec": {"replicas": 3},
    }
    pod = {
        "metadata": {
            "name": "fsp-materializer-1",
            "namespace": "workers",
            "uid": "pod-uid",
            "ownerReferences": [{
                "apiVersion": "apps/v1",
                "kind": "StatefulSet",
                "name": "fsp-materializer",
                "uid": "sts-uid",
                "controller": True,
            }],
        },
        "status": {
            "phase": "Running",
            "conditions": [{"type": "Ready", "status": "True"}],
            "containerStatuses": [
                {"name": "sidecar", "restartCount": 99},
                {"name": "materializer", "restartCount": 2},
            ],
        },
    }
    state = {"token": "token-one", "pod_status": 200, "sts_status": 200}
    requests = []

    def read_token(path, **kwargs):
        assert path == Path("lifecycle-test-token")
        return state["token"]

    monkeypatch.setattr(Path, "read_text", read_token)

    def handle(request):
        requests.append(request)
        assert request.url.host == "kubernetes.default.svc"
        assert request.headers["authorization"] == f'Bearer {state["token"]}'
        if request.url.path == "/apis/apps/v1/namespaces/workers/statefulsets/fsp-materializer":
            return httpx.Response(state["sts_status"], json=deepcopy(statefulset))
        assert request.url.path == "/api/v1/namespaces/workers/pods/fsp-materializer-1"
        if request.method == "DELETE":
            return httpx.Response(200, json={"kind": "Status"})
        return httpx.Response(state["pod_status"], json=deepcopy(pod))

    return statefulset, pod, state, requests, handle


def adapter(client):
    return KubernetesMaterializers(
        "workers", "fsp-materializer", client=client, token_path=Path("lifecycle-test-token")
    )


def test_environment_requires_explicit_opt_in_and_fixed_scope(monkeypatch):
    monkeypatch.delenv("FSP_MATERIALIZER_LIFECYCLE_ENABLED", raising=False)
    assert KubernetesMaterializers.from_environment() is None
    monkeypatch.setenv("FSP_MATERIALIZER_LIFECYCLE_ENABLED", "true")
    assert KubernetesMaterializers.from_environment() is None
    monkeypatch.setenv("FSP_MATERIALIZER_LIFECYCLE_ENABLED", "1")
    monkeypatch.delenv("FSP_MATERIALIZER_NAMESPACE", raising=False)
    with pytest.raises(RuntimeError, match="namespace or StatefulSet"):
        KubernetesMaterializers.from_environment()
    monkeypatch.setenv("FSP_MATERIALIZER_NAMESPACE", "workers")
    monkeypatch.setenv("FSP_MATERIALIZER_STATEFULSET", "fsp-materializer")
    assert isinstance(KubernetesMaterializers.from_environment(), KubernetesMaterializers)


async def test_targets_include_unregistered_or_crashed_pods_without_listing(cluster):
    _, _, state, requests, handle = cluster
    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        lifecycle = adapter(client)
        assert await lifecycle.targets() == [f"fsp-materializer-{i}" for i in range(3)]
        state["token"] = "rotated-token"
        assert len(await lifecycle.targets()) == 3
    assert len(requests) == 2
    assert all("/statefulsets/fsp-materializer" in str(request.url) for request in requests)


@pytest.mark.parametrize("spec", [
    {"replicas": -1}, {"replicas": 1001}, {"replicas": True}, {"replicas": "3"},
    {"replicas": 3, "ordinals": {"start": 1}},
    {"replicas": 3, "ordinals": {"start": False}},
    {"replicas": 3, "ordinals": []},
])
async def test_targets_reject_unbounded_or_unsupported_ordinals(cluster, spec):
    statefulset, _, _, _, handle = cluster
    statefulset["spec"] = spec
    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        with pytest.raises(RuntimeError):
            await adapter(client).targets()


async def test_zero_replicas_is_empty(cluster):
    statefulset, _, _, _, handle = cluster
    statefulset["spec"] = {"replicas": 0, "ordinals": {"start": 0}}
    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        assert await adapter(client).targets() == []


@pytest.mark.parametrize("address", ["10.244.1.12", "fd00::12", ""])
async def test_address_uses_owner_verified_pod_ip(cluster, address):
    _, pod, _, _, handle = cluster
    pod["status"]["podIP"] = address
    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        assert await adapter(client).address("fsp-materializer-1") == address


async def test_address_rejects_malformed_pod_ip(cluster):
    _, pod, _, _, handle = cluster
    pod["status"]["podIP"] = "not-a-pod-address"
    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        with pytest.raises(RuntimeError, match="invalid Pod address"):
            await adapter(client).address("fsp-materializer-1")


async def test_restart_deletes_only_owner_verified_pod_with_uid_precondition(cluster):
    _, _, _, requests, handle = cluster
    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        await adapter(client).restart("fsp-materializer-1")
    assert [request.method for request in requests] == ["GET", "GET", "DELETE"]
    assert json.loads(requests[-1].content) == {
        "apiVersion": "v1", "kind": "DeleteOptions", "gracePeriodSeconds": 30,
        "preconditions": {"uid": "pod-uid"},
    }


@pytest.mark.parametrize("method", ["restart", "ready", "identity"])
@pytest.mark.parametrize("wrong_owner", [
    {"uid": "unrelated"},
    {"name": "another-set"},
    {"kind": "Deployment"},
    {"controller": False},
    {"apiVersion": "v1"},
])
async def test_every_pod_operation_verifies_fixed_statefulset_owner(cluster, method, wrong_owner):
    _, pod, _, requests, handle = cluster
    pod["metadata"]["ownerReferences"][0].update(wrong_owner)
    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        with pytest.raises(RuntimeError, match="owner mismatch"):
            await getattr(adapter(client), method)("fsp-materializer-1")
    assert all(request.method == "GET" for request in requests)


@pytest.mark.parametrize("name", [
    "another-1", "../fsp-materializer-1", "fsp-materializer-01", "fsp-materializer-100000",
    "fsp-materializer-1/../secret", "fsp-materializer-3", "fsp-materializer-1:9000",
])
async def test_names_cannot_escape_pod_scope(cluster, name):
    _, _, _, requests, handle = cluster
    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        with pytest.raises(RuntimeError, match="scope|replicas"):
            await adapter(client).restart(name)
    assert all("/statefulsets/" in str(request.url) for request in requests)


async def test_statefulset_replacement_fails_closed(cluster):
    statefulset, _, _, requests, handle = cluster
    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        lifecycle = adapter(client)
        await lifecycle.targets()
        statefulset["metadata"]["uid"] = "replacement-uid"
        with pytest.raises(RuntimeError, match="was replaced"):
            await lifecycle.restart("fsp-materializer-1")
    assert all(request.method == "GET" for request in requests)


async def test_ready_checks_conditions_phase_and_termination(cluster):
    _, pod, state, _, handle = cluster
    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        lifecycle = adapter(client)
        assert await lifecycle.ready("fsp-materializer-1")
        pod["status"]["conditions"][0]["status"] = "False"
        assert not await lifecycle.ready("fsp-materializer-1")
        pod["status"]["conditions"][0]["status"] = "True"
        pod["status"]["phase"] = "Pending"
        assert not await lifecycle.ready("fsp-materializer-1")
        pod["status"]["phase"] = "Running"
        pod["metadata"]["deletionTimestamp"] = "2026-12-08T00:00:00Z"
        assert not await lifecycle.ready("fsp-materializer-1")
        state["pod_status"] = 404
        assert not await lifecycle.ready("fsp-materializer-1")


@pytest.mark.parametrize("code", [401, 403, 409, 429, 500])
async def test_ready_propagates_http_errors_without_response_secrets(cluster, code):
    _, pod, state, _, handle = cluster
    pod["secret"] = "DO-NOT-EXPOSE"
    state["pod_status"] = code
    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        with pytest.raises(RuntimeError, match=f"HTTP {code}") as error:
            await adapter(client).ready("fsp-materializer-1")
    assert "DO-NOT-EXPOSE" not in str(error.value)
    assert "token-one" not in str(error.value)


async def test_statefulset_errors_are_not_readiness_false(cluster):
    _, _, state, _, handle = cluster
    state["sts_status"] = 404
    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        with pytest.raises(RuntimeError, match="HTTP 404"):
            await adapter(client).ready("fsp-materializer-1")


async def test_identity_detects_container_restart_and_pod_replacement(cluster):
    _, pod, _, _, handle = cluster
    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        lifecycle = adapter(client)
        assert await lifecycle.identity("fsp-materializer-1") == "pod-uid:2"
        pod["status"]["containerStatuses"][1]["restartCount"] = 3
        assert await lifecycle.identity("fsp-materializer-1") == "pod-uid:3"
        pod["metadata"]["uid"] = "replacement-pod"
        assert await lifecycle.identity("fsp-materializer-1") == "replacement-pod:3"
        pod["status"]["containerStatuses"] = []
        assert await lifecycle.identity("fsp-materializer-1") == ""


async def test_identity_is_empty_while_pod_is_absent_and_recovers(cluster):
    _, _, state, _, handle = cluster
    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        lifecycle = adapter(client)
        state["pod_status"] = 404
        assert await lifecycle.identity("fsp-materializer-1") == ""
        state["pod_status"] = 200
        assert await lifecycle.identity("fsp-materializer-1") == "pod-uid:2"


async def test_transport_failures_are_sanitized(cluster):
    def fail(request):
        raise httpx.ConnectError("DO-NOT-EXPOSE token-one", request=request)

    async with httpx.AsyncClient(transport=httpx.MockTransport(fail)) as client:
        with pytest.raises(RuntimeError, match="request or service-account credentials failed") as error:
            await adapter(client).targets()
    assert "DO-NOT-EXPOSE" not in str(error.value)
    assert error.value.__suppress_context__
