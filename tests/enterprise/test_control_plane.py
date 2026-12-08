"""Phase 1 control-plane tests: registry, REST transport, and the Agent link."""
from __future__ import annotations

import asyncio
import time

import httpx
import pytest
from fastapi import FastAPI

from enterprise.control.contract import (
    RegisterRequest, HeartbeatRequest, AgentHealth, TaskResult,
    ControlCommand, Drain, MaterializeTask,
)
from enterprise.control.registry import Registry, LeaseError
from enterprise.control.lease import LeaderLease
from enterprise.control.server import ControlService
from enterprise.control.transport import create_control_router, RestControlClient, StaleLeaseError
from fabric_shortcut_proxy.runtime.artifact_store import MemoryStore


# ---------------------------------------------------------------------------
# Registry (pure)
# ---------------------------------------------------------------------------

def _reg_req(agent_id="a1"):
    return RegisterRequest(agent_id=agent_id, host="127.0.0.1", port=9000,
                           os="linux", version="v", capacity_hint=4)


def test_register_and_heartbeat():
    reg = Registry(heartbeat_ms=2000, miss_limit=3)
    resp = reg.register(_reg_req())
    assert resp.lease_id and resp.heartbeat_ms == 2000
    hb = HeartbeatRequest(agent_id="a1", lease_id=resp.lease_id,
                          health=AgentHealth(inflight=2), serving_tables=["sales"],
                          epochs={"sales": 1})
    cmds = reg.heartbeat(hb)
    assert cmds == []
    rec = reg.get("a1")
    assert rec.serving_tables == ["sales"] and rec.epochs == {"sales": 1}


def test_register_accepts_version_one_and_records_capabilities():
    reg = Registry()
    request = _reg_req("old-agent")
    request.contract_version = "1.0"
    request.capabilities = ["serving", "serving"]

    response = reg.register(request)
    public = reg.get("old-agent").to_public()

    assert response.contract_version == "1.1"
    assert public["capabilities"] == ["serving"]


def test_register_rejects_incompatible_contract_major():
    reg = Registry()
    request = _reg_req()
    request.contract_version = "2.0"

    with pytest.raises(ValueError, match="incompatible control contract"):
        reg.register(request)


def test_stale_lease_raises():
    reg = Registry()
    reg.register(_reg_req())
    with pytest.raises(LeaseError):
        reg.heartbeat(HeartbeatRequest(agent_id="a1", lease_id="wrong"))
    with pytest.raises(LeaseError):
        reg.heartbeat(HeartbeatRequest(agent_id="ghost", lease_id="x"))


def test_command_queue_delivered_on_heartbeat():
    reg = Registry()
    lease = reg.register(_reg_req()).lease_id
    assert reg.queue_command("a1", ControlCommand(kind="drain", drain=Drain(grace_ms=1000)))
    cmds = reg.heartbeat(HeartbeatRequest(agent_id="a1", lease_id=lease))
    assert len(cmds) == 1 and cmds[0].kind == "drain" and cmds[0].drain.grace_ms == 1000
    # consumed — next heartbeat is empty
    assert reg.heartbeat(HeartbeatRequest(agent_id="a1", lease_id=lease)) == []


def test_broadcast_and_dead_detection():
    reg = Registry(heartbeat_ms=1000, miss_limit=3)
    reg.register(_reg_req("a1"))
    reg.register(_reg_req("a2"))
    assert reg.broadcast(ControlCommand(kind="reload")) == 2
    assert reg.dead_agents() == []
    # age a1 past miss_limit * heartbeat without sleeping
    reg.get("a1").last_seen -= 100
    assert reg.dead_agents() == ["a1"]
    assert reg.is_alive("a2") and not reg.is_alive("a1")


# ---------------------------------------------------------------------------
# REST transport (in-process ASGI)
# ---------------------------------------------------------------------------

def _make(registry: Registry, tables=None) -> RestControlClient:
    app = FastAPI()
    app.include_router(create_control_router(ControlService(registry, tables=tables or [])))
    return RestControlClient("http://ctl", transport=httpx.ASGITransport(app=app))


async def test_rest_register_heartbeat_roundtrip():
    reg = Registry(heartbeat_ms=1500)
    client = _make(reg, tables=["sales", "orders"])
    try:
        resp = await client.register(_reg_req())
        assert resp.heartbeat_ms == 1500 and resp.lease_id
        # queue a drain, then heartbeat should return it
        reg.queue_command("a1", ControlCommand(kind="drain", drain=Drain()))
        cmds = await client.heartbeat(HeartbeatRequest(agent_id="a1", lease_id=resp.lease_id))
        assert [c.kind for c in cmds] == ["drain"]
    finally:
        await client.aclose()


async def test_standby_rejects_agent_mutation_with_retryable_response():
    store = MemoryStore()
    started = int(time.time() * 1000)
    stale = LeaderLease(store, "manager-a", ttl_ms=1000)
    assert stale.acquire_or_renew(now_ms=started)
    active = LeaderLease(store, "manager-b", ttl_ms=1000)
    assert active.acquire_or_renew(now_ms=started + 1500)
    app = FastAPI()
    app.include_router(
        create_control_router(
            ControlService(
                Registry(),
                leadership_check=stale.validate,
            )
        )
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://manager",
    ) as client:
        response = await client.post(
            "/control/register",
            json=_reg_req().to_dict(),
        )

    assert response.status_code == 503
    assert response.headers["retry-after"] == "1"
    assert response.json()["error"] == "not_primary"


async def test_rest_stale_lease_maps_to_error():
    reg = Registry()
    client = _make(reg)
    try:
        await client.register(_reg_req())
        with pytest.raises(StaleLeaseError):
            await client.heartbeat(HeartbeatRequest(agent_id="a1", lease_id="nope"))
    finally:
        await client.aclose()


async def test_rest_assignment_snapshot_taskresult():
    reg = Registry()
    client = _make(reg, tables=["sales"])
    try:
        asg = await client.get_assignment("a1")
        assert asg.tables == ["sales"]
        # no snapshot provider in Phase 1 -> 404 -> None
        assert await client.get_snapshot("sales") is None
        ack = await client.report_task_result(TaskResult(
            agent_id="a1", table="sales", epoch=1, split_index=0, ok=True))
        assert ack.ok is True
    finally:
        await client.aclose()


# ---------------------------------------------------------------------------
# Agent link (register + heartbeat loop, drain dispatch)
# ---------------------------------------------------------------------------

async def test_agent_link_registers_and_handles_drain(monkeypatch):
    from enterprise.agent_link import AgentLink
    from fabric_shortcut_proxy import config

    monkeypatch.setattr(config, "AGENT_POOL_ID", "erp")
    monkeypatch.setattr(config, "AGENT_LOCATION", "northeurope")
    reg = Registry(heartbeat_ms=20)
    client = _make(reg, tables=["sales"])
    registered_requests = []
    register = client.register

    async def record_registration(request):
        registered_requests.append(request)
        return await register(request)

    client.register = record_registration
    drained = asyncio.Event()
    link = AgentLink(client=client, agent_id="a1", heartbeat_ms=20,
                     on_drain=lambda: drained.set())
    await link.start()
    try:
        assert reg.get("a1") is not None          # registered
        assert reg.get("a1").capabilities == ["materializer"]
        assert registered_requests[0].pool_id == "erp"
        assert registered_requests[0].location == "northeurope"
        reg.queue_command("a1", ControlCommand(kind="drain", drain=Drain()))
        await asyncio.wait_for(drained.wait(), timeout=2.0)
    finally:
        await link.stop()
        from fabric_shortcut_proxy.runtime.drain import set_draining
        set_draining(False)


async def test_drain_finishes_inflight_materialization_and_rejects_new_work():
    from enterprise.agent_link import AgentLink
    from fabric_shortcut_proxy.runtime.drain import is_draining, set_draining

    drained = asyncio.Event()
    finish = asyncio.Event()
    link = AgentLink(client=_make(Registry()), on_drain=drained.set)
    task = asyncio.create_task(finish.wait())
    link._materialize_tasks["existing"] = task
    try:
        await link._handle_command(ControlCommand(kind="drain", drain=Drain()))
        assert is_draining()
        await asyncio.sleep(0)
        assert not task.cancelled()
        assert not drained.is_set()
        await link._handle_command(ControlCommand(
            kind="materialize", materialize=MaterializeTask(
                task_id="new", table="sales", epoch=1, split_index=0,
                source_table="sales", output_key="sales/0.parquet",
            ),
        ))
        assert "new" not in link._materialize_tasks
        finish.set()
        await asyncio.wait_for(drained.wait(), 1)
    finally:
        await link.stop()
        set_draining(False)


async def test_agent_link_executes_materialize_command(monkeypatch):
    from enterprise.agent_link import AgentLink
    import enterprise.materialize_worker as worker

    reg = Registry(heartbeat_ms=20)
    client = _make(reg, tables=["sales"])
    executed = asyncio.Event()
    execution_count = 0

    async def execute(task, agent_id):
        nonlocal execution_count
        execution_count += 1
        executed.set()
        return TaskResult(
            agent_id=agent_id,
            table=task.table,
            epoch=task.epoch,
            split_index=task.split_index,
            ok=False,
            task_id=task.task_id,
            request_id=task.request_id,
            claim_token=task.claim_token,
            attempt=task.attempt,
            error_code="test",
        )

    monkeypatch.setattr(worker, "execute_task", execute)
    link = AgentLink(client=client, agent_id="a1", heartbeat_ms=20)
    await link.start()
    try:
        command = ControlCommand(
            kind="materialize",
            materialize=MaterializeTask(
                table="sales",
                epoch=1,
                split_index=0,
                source_table="sales",
                output_key="sales/0.parquet",
                task_id="task-1",
                request_id="request-1",
                claim_token="claim-1",
                attempt=1,
            ),
        )
        reg.queue_command("a1", command)
        await asyncio.wait_for(executed.wait(), timeout=2.0)
        await asyncio.sleep(0.05)
        reg.queue_command("a1", command)
        await asyncio.sleep(0.05)
        assert execution_count == 1
    finally:
        await link.stop()
