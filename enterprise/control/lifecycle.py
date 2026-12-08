"""Bounded, durable materializer lifecycle operations."""
from __future__ import annotations

import asyncio
import json
import math
import os
import time
import uuid
from collections.abc import Callable
from typing import Protocol

import httpx
from fastapi import HTTPException

from enterprise.control.contract import ControlCommand, Drain
from enterprise.control.registry import AgentRecord, Registry
from enterprise.control.supervisor import AgentSupervisor
from fabric_shortcut_proxy import config
from fabric_shortcut_proxy.configbuilder.revision import (
    configuration_revision,
    configuration_transaction,
)
from fabric_shortcut_proxy.observability import audit
from fabric_shortcut_proxy.observability.logging import get_logger
from fabric_shortcut_proxy.runtime.artifact_store import ArtifactStore, ObjectNotFound
from fabric_shortcut_proxy.runtime.generation import (
    COORDINATOR_KEY,
    RESTART_BARRIER_KEY,
)

log = get_logger(__name__)
OPERATION_KEY = ".fsp/admin-lifecycle.json"
_ACTIVE = {"queued", "draining", "restarting", "waiting_ready"}


class ExternalMaterializers(Protocol):
    async def targets(self) -> list[str]: ...
    async def restart(self, name: str) -> None: ...
    async def ready(self, name: str) -> bool: ...
    async def identity(self, name: str) -> str: ...
    async def address(self, name: str) -> str: ...


def _encode(value: dict) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()


class MaterializerLifecycle:
    def __init__(
        self,
        registry: Registry,
        supervisors: list[AgentSupervisor],
        store: ArtifactStore,
        *,
        external: ExternalMaterializers | None = None,
        leadership_check: Callable[[], None] | None = None,
        timeout: float = 600,
        poll_interval: float = 0.5,
    ) -> None:
        if not math.isfinite(timeout) or timeout <= 0:
            raise ValueError("materializer lifecycle timeout must be a positive finite number")
        if not math.isfinite(poll_interval) or poll_interval <= 0:
            raise ValueError("materializer lifecycle poll interval must be a positive finite number")
        self.registry = registry
        self.supervisors = supervisors
        self.store = store
        self.external = external
        self.leadership_check = leadership_check
        self.timeout = timeout
        self.poll_interval = poll_interval
        self._task: asyncio.Task | None = None

    def _read(self, key: str) -> tuple[bytes | None, dict]:
        try:
            raw = self.store.get(key)
        except ObjectNotFound:
            return None, {}
        value = json.loads(raw)
        if not isinstance(value, dict):
            raise TypeError("invalid lifecycle record")
        return raw, value

    def status(self) -> dict:
        _, operation = self._read(OPERATION_KEY)
        if (
            operation.get("status") in _ACTIVE and operation.get("action") != "upgrade"
            and time.time() > operation["deadline"]
        ):
            operation = {**operation, "status": "interrupted",
                         "error": "Operation deadline passed. Inspect worker readiness before retrying."}
        return operation

    def ensure_idle(self) -> None:
        if self.status().get("status") in _ACTIVE:
            raise HTTPException(409, "a materializer lifecycle or software upgrade operation is already running")

    async def targets(self) -> list[str]:
        if config.MANAGER_SUPERVISION_MODE == "external":
            return await self.external.targets() if self.external is not None else []
        return [s.name for s in self.supervisors]

    async def _record(self, name: str) -> AgentRecord | None:
        if self.external is None:
            return self.registry.get(name)
        address = await self.external.address(name)
        if not address:
            return None
        candidates = [
            row["agent_id"] for row in self.registry.list_public()
            if row["host"] == address and "materializer" in row.get("capabilities", [])
        ]
        if len(candidates) > 1:
            raise RuntimeError("multiple materializers registered for the Kubernetes Pod address")
        return self.registry.get(candidates[0]) if candidates else None

    async def preview(self) -> dict:
        with configuration_transaction():
            revision = configuration_revision()
            settings = config.effective_settings()
        targets = await self.targets()
        agent_targets = {}
        for name in targets:
            record = await self._record(name)
            if record is not None:
                agent_targets[record.agent_id] = name
        return {
            "targets": targets,
            "agent_targets": agent_targets,
            "configuration_revision": revision,
            "operation": self.status(),
            "snapshot_cohort_required": config.GENERATION_SOURCE_CONSISTENCY == "snapshot",
            "restart_required": [s["key"] for s in settings if not s["live"] and s["source"] == "file"],
            "environment_overrides": [s["key"] for s in settings if s["source"] == "env"],
            "note": (
                "Drain stops new assignments, waits for in-flight materialization, and gracefully recycles. "
                "Restart also recovers stopped workers. Apply saved configuration restarts the entire "
                "materializer cohort. Environment and Helm values require a deployment change; "
                "Manager-only settings still require a Manager restart. Settings show prospective "
                "Manager values, not verified per-worker configuration."
            ),
        }

    async def start(self, action: str, target: str, revision: str, actor: str) -> dict:
        if action not in {"drain", "restart", "apply_configuration"}:
            raise HTTPException(400, "unknown materializer action")
        names = await self.targets()
        if not names:
            raise HTTPException(409, "materializer lifecycle control is not configured")
        if target != "all" and target not in names:
            raise HTTPException(404, "unknown materializer")
        if action == "apply_configuration" and target != "all":
            raise HTTPException(409, "configuration reload requires the complete materializer cohort")
        if config.GENERATION_SOURCE_CONSISTENCY == "snapshot" and len(names) > 1 and target != "all":
            raise HTTPException(409, "snapshot generations require restarting all materializers together")
        selected = names if target == "all" else [target]
        if self.leadership_check:
            self.leadership_check()
        with configuration_transaction():
            if revision != configuration_revision():
                raise HTTPException(409, "configuration changed; review the operation again")
            raw, previous = self._read(OPERATION_KEY)
            self.ensure_idle()
            operation = {
                "id": uuid.uuid4().hex, "action": action, "target": target,
                "targets": selected, "actor": actor, "configuration_revision": revision,
                "started_at": time.time(), "deadline": time.time() + self.timeout + 5,
                "status": "queued", "completed": [], "error": "",
            }
            if not self.store.compare_and_swap(OPERATION_KEY, raw, _encode(operation)):
                raise HTTPException(409, "another lifecycle operation won the lock")
        if previous.get("status") in _ACTIVE:
            self._audit({
                **previous, "status": "interrupted", "finished_at": time.time(),
                "error": "Manager operation expired before completion was recorded.",
            })
        self._audit(operation)
        self._task = asyncio.create_task(self._run(operation), name="materializer-lifecycle")
        return operation

    def _save(self, operation: dict, **updates) -> None:
        if self.leadership_check:
            self.leadership_check()
        raw, current = self._read(OPERATION_KEY)
        if current.get("id") != operation["id"]:
            raise RuntimeError("lifecycle operation lost ownership")
        updated = {**operation, **updates}
        if not self.store.compare_and_swap(OPERATION_KEY, raw, _encode(updated)):
            raise RuntimeError("lifecycle operation lost ownership")
        operation.update(updates)

    def _audit(self, operation: dict) -> None:
        log.info("materializer_lifecycle", **operation)
        audit.record(
            identity=operation["actor"], bucket="-", key=operation["id"],
            backend="materializer", method="POST",
            status=500 if operation["status"] in {"failed", "interrupted"} else 200,
            action=operation["action"],
            reason=json.dumps({key: operation[key] for key in (
                "target", "targets", "configuration_revision", "started_at", "status",
            )}),
        )
        self.store.put(f".fsp/admin-operations/{operation['id']}.json", _encode(operation))

    async def _run(self, operation: dict) -> None:
        try:
            await asyncio.wait_for(self._execute(operation), timeout=self.timeout)
            with configuration_transaction():
                if configuration_revision() != operation["configuration_revision"]:
                    self._save(
                        operation, status="failed", finished_at=time.time(),
                        error="Configuration changed during restart. Review the saved settings and retry.",
                    )
                    return
            self._save(operation, status="succeeded", finished_at=time.time())
        except asyncio.CancelledError:
            self._save(operation, status="interrupted", finished_at=time.time(),
                       error="Manager stopped before the operation completed; verify worker readiness.")
            raise
        except Exception as exc:
            log.exception("materializer_lifecycle_failed", operation_id=operation["id"])
            error = (
                "Timed out waiting for drain, readiness, or re-registration."
                if isinstance(exc, TimeoutError)
                else "Materializer operation failed. Inspect Manager logs using the operation ID."
            )
            # A fenced Manager must not overwrite its successor's operation.
            raw, current = self._read(OPERATION_KEY)
            if current.get("id") == operation["id"]:
                operation.update(status="failed", finished_at=time.time(), error=error)
                self.store.compare_and_swap(OPERATION_KEY, raw, _encode(operation))
        finally:
            self._audit(operation)

    async def _execute(self, operation: dict) -> None:
        names = operation["targets"]
        records = {name: await self._record(name) for name in names}
        if operation["action"] == "drain":
            for record in records.values():
                if record is None or not self.registry.is_alive(record.agent_id):
                    raise RuntimeError("cannot drain unavailable materializers")
        if config.GENERATION_SOURCE_CONSISTENCY == "snapshot":
            _, coordinator = self._read(COORDINATOR_KEY)
            # Followers must not join the old ACTIVE plan if they restart before shard zero.
            self.store.put(RESTART_BARRIER_KEY, _encode({
                "minimum_fence": int(coordinator.get("fence", 0)) + 1,
                "operation_id": operation["id"],
            }))
        old_leases = {
            name: rec.lease_id if rec is not None else None for name, rec in records.items()
        }
        if operation["action"] == "apply_configuration" and not self.external:
            settings = config.effective_settings()
            for supervisor in self.supervisors:
                if supervisor.name not in names or supervisor.env is None:
                    continue
                for setting in settings:
                    env = setting["env"]
                    if (
                        env in supervisor.env and env not in os.environ
                        and setting["source"] == "file"
                        and env in {"SHARD_STRATEGY", "MATERIALIZE_MODE"}
                    ):
                        supervisor.env[env] = str(setting["value"])
        old_identities = {}
        if self.external:
            for name in names:
                old_identities[name] = await self.external.identity(name)
        else:
            old_identities = {s.name: s.pid for s in self.supervisors if s.name in names}
        self._save(operation, status="draining")
        await self._drain(names, records, old_leases, require_all=operation["action"] == "drain")
        self._save(operation, status="restarting")
        # The grace interval also allows data-plane requests to finish.
        await asyncio.sleep(max(0, config.AGENT_DRAIN_GRACE_SECONDS))
        for name in names:
            self._save(operation, current_target=name)
            if self.external:
                if await self.external.identity(name) == old_identities[name]:
                    await self.external.restart(name)
            else:
                supervisor = next(s for s in self.supervisors if s.name == name)
                if supervisor.pid == old_identities[name] or not supervisor.is_alive:
                    await supervisor.stop()
                    await supervisor.start()
        self._save(operation, status="waiting_ready")
        while len(operation["completed"]) < len(names):
            completed = []
            for name in names:
                rec = await self._record(name)
                if rec is None or rec.lease_id == old_leases[name] or rec.draining:
                    continue
                if not self.registry.is_alive(rec.agent_id):
                    continue
                if self.external:
                    ready = await self.external.ready(name)
                    ready = ready and await self.external.identity(name) != old_identities[name]
                else:
                    supervisor = next(s for s in self.supervisors if s.name == name)
                    ready = supervisor.pid != old_identities[name] and await self._local_ready(name)
                if ready:
                    completed.append(name)
            self._save(operation, completed=completed)
            if len(completed) < len(names):
                await asyncio.sleep(self.poll_interval)

    async def quiesce_for_upgrade(self, identifier: str) -> None:
        def check_owner():
            if self.leadership_check:
                self.leadership_check()
            _, operation = self._read(OPERATION_KEY)
            if operation.get("id") != identifier or operation.get("action") != "upgrade" or operation.get("status") not in _ACTIVE:
                raise HTTPException(409, "upgrade no longer owns the maintenance lock")

        check_owner()
        names = await self.targets()
        if not names or self.external is None:
            raise HTTPException(409, "AKS materializer lifecycle control must be enabled for upgrades")
        records = {name: await self._record(name) for name in names}
        leases = {name: rec.lease_id if rec else None for name, rec in records.items()}
        await asyncio.wait_for(
            self._drain(names, records, leases, require_all=True, check_owner=check_owner),
            timeout=self.timeout,
        )

    async def _drain(
        self, names: list[str], records: dict[str, AgentRecord | None],
        old_leases: dict[str, str | None], *, require_all: bool,
        check_owner: Callable[[], None] | None = None,
    ) -> None:
        pending = set()
        for name in names:
            rec = records[name]
            if rec is not None and self.registry.is_alive(rec.agent_id):
                self.registry.queue_command(rec.agent_id, ControlCommand(kind="drain", drain=Drain()))
                pending.add(name)
            elif require_all:
                raise RuntimeError(f"cannot drain unavailable materializer {name}")
        # A fresh heartbeat with no queued drain and zero inflight is an acknowledgement.
        # A changed lease means the graceful exit and replacement already happened.
        while pending:
            if check_owner:
                check_owner()
            for name in list(pending):
                rec = await self._record(name)
                if rec is not None and (
                    rec.lease_id != old_leases[name]
                    or (not rec.commands and rec.health.inflight == 0)
                ):
                    pending.remove(name)
            if pending:
                await asyncio.sleep(self.poll_interval)

    async def _local_ready(self, name: str) -> bool:
        supervisor = next(s for s in self.supervisors if s.name == name)
        if not supervisor.is_alive:
            return False
        rec = self.registry.get(name)
        if rec is None:
            return False
        try:
            async with httpx.AsyncClient(timeout=2, trust_env=False) as client:
                response = await client.get(f"http://127.0.0.1:{rec.port}/readyz")
                return response.status_code == 200
        except httpx.TransportError:
            return False

    async def close(self) -> None:
        if self._task is not None and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
