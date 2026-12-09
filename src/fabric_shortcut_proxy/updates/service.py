"""Durable review, dispatch and reconciliation of approved deployments."""
from __future__ import annotations

import json
import os
import re
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path

from fastapi import HTTPException

from fabric_shortcut_proxy.configbuilder.revision import (
    configuration_revision,
    configuration_transaction,
)
from fabric_shortcut_proxy.observability import audit
from fabric_shortcut_proxy.observability.logging import get_logger
from fabric_shortcut_proxy.runtime.artifact_store import ArtifactStore, ObjectNotFound
from fabric_shortcut_proxy.updates.github import WORKFLOW, GitHub, GitHubUnavailable
from fabric_shortcut_proxy.updates.releases import (
    OFFICIAL_REPOSITORY,
    Version,
    component_version,
)

log = get_logger(__name__)
OPERATION_KEY = ".fsp/admin-lifecycle.json"
REVIEW_KEY = ".fsp/upgrades/review.json"
INDEX_KEY = ".fsp/upgrades/history.json"
ACTIVE = {"queued", "draining", "restarting", "waiting_ready"}
MANUAL_URL = f"https://github.com/{OFFICIAL_REPOSITORY}/blob/main/docs/manual/08-operations.md#software-updates"


def encode(value: dict) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()


@dataclass(frozen=True)
class Settings:
    enabled: bool = False
    mode: str = "standalone"
    channel: str = "stable"
    workflow_ref: str = ""
    workflow_sha: str = ""
    token_file: str = ""
    expected_agents: int = 0

    @classmethod
    def environment(cls) -> Settings:
        return cls(
            enabled=os.environ.get("FSP_UPGRADE_ENABLED", "0") == "1",
            mode=os.environ.get("FSP_UPDATE_DEPLOYMENT_MODE", "standalone"),
            channel=os.environ.get("FSP_UPDATE_CHANNEL", "stable"),
            workflow_ref=os.environ.get("FSP_UPGRADE_WORKFLOW_REF", ""),
            workflow_sha=os.environ.get("FSP_UPGRADE_WORKFLOW_SHA", ""),
            token_file=os.environ.get("FSP_UPGRADE_TOKEN_FILE", ""),
            expected_agents=int(os.environ.get("FSP_UPGRADE_EXPECTED_AGENTS", "0")),
        )

    def token(self) -> str:
        if not self.token_file:
            return ""
        try:
            raw = Path(self.token_file).read_bytes()
        except OSError as exc:
            raise GitHubUnavailable("The approved GitHub integration credential is unavailable.") from exc
        if not raw.strip() or len(raw) > 16_384:
            raise GitHubUnavailable("The approved GitHub integration credential is invalid.")
        return raw.decode("utf-8").strip()

    def limitations(self) -> list[str]:
        reasons = []
        if self.mode != "aks":
            reasons.append(f"Automatic core updates are unsupported in {self.mode} mode; use the manual instructions.")
        if not self.enabled:
            reasons.append("Administrator-triggered deployment is not enabled by the deployment owner.")
        if not self.token_file:
            reasons.append("An Actions-only GitHub credential must be mounted by the deployment owner.")
        if (
            not re.fullmatch(r"refs/(?:heads|tags)/[A-Za-z0-9][A-Za-z0-9._/-]{0,127}", self.workflow_ref)
            or ".." in self.workflow_ref
            or not re.fullmatch(r"[a-f0-9]{40}", self.workflow_sha)
        ):
            reasons.append("The approved deployment workflow ref and immutable commit must be configured.")
        return reasons


class Updates:
    def __init__(
        self, store: ArtifactStore, *, settings: Settings | None = None,
        components: Callable[[], list[dict]] | None = None,
        leadership_check: Callable[[], None] | None = None,
        github: GitHub | None = None,
        lifecycle_available: bool = False,
    ):
        self.store = store
        self.settings = settings or Settings.environment()
        self.components = components or self._local_components
        self.leadership_check = leadership_check
        self._github_override = github
        self.lifecycle_available = lifecycle_available

    def github(self) -> GitHub:
        return self._github_override or GitHub(self.settings.token())

    @staticmethod
    def _local_components() -> list[dict]:
        try:
            installed = version("fabric-shortcut-proxy")
        except PackageNotFoundError:
            installed = "unknown"
        return [{"name": "manager", "version": installed,
                 "build": os.environ.get("FSP_BUILD_COMMIT") or None, "ready": True}]

    def current(self) -> dict:
        components = self.components()
        parsed = []
        unknown = False
        for component in components:
            try:
                parsed.append(component_version(component.get("version") or ""))
            except ValueError:
                unknown = True
        mixed = any(value != parsed[0] for value in parsed[1:]) if parsed else False
        manager = next((row for row in components if row["name"] == "manager"), {})
        return {
            "version": manager.get("version", "unknown"), "build": manager.get("build"),
            "deployment_mode": self.settings.mode, "components": components,
            "mixed_versions": mixed, "unknown_versions": unknown,
            "ready": bool(components) and all(row.get("ready") is True for row in components)
            and len(components) >= self.settings.expected_agents + 1,
        }

    def read(self, key: str) -> tuple[bytes | None, dict]:
        try:
            raw = self.store.get(key)
        except ObjectNotFound:
            return None, {}
        value = json.loads(raw)
        if not isinstance(value, dict):
            raise RuntimeError("invalid persisted update record")  # noqa: TRY004
        return raw, value

    def operation(self) -> dict:
        _, active = self.read(OPERATION_KEY)
        if active.get("action") == "upgrade":
            return active
        _, index = self.read(INDEX_KEY)
        ids = index.get("ids", [])
        return self.read(f".fsp/upgrades/{ids[0]}.json")[1] if ids else {}

    def history(self) -> list[dict]:
        _, index = self.read(INDEX_KEY)
        return [self.read(f".fsp/upgrades/{identifier}.json")[1] for identifier in index.get("ids", [])[:20]]

    def _leader(self) -> None:
        if self.leadership_check:
            self.leadership_check()

    def _save_operation(self, operation: dict, **changes) -> dict:
        self._leader()
        raw, current = self.read(OPERATION_KEY)
        if current.get("id") != operation["id"]:
            raise HTTPException(409, "upgrade operation lost ownership")
        updated = {**current, **changes}
        if not self.store.compare_and_swap(OPERATION_KEY, raw, encode(updated)):
            raise HTTPException(409, "upgrade status changed; refresh to reconcile")
        self.store.put(f".fsp/upgrades/{updated['id']}.json", encode(updated))
        if updated["status"] not in ACTIVE:
            audit.record(
                identity=updated["actor"], bucket="-", key=updated["id"], backend="upgrade",
                method="POST", action="upgrade", status=200 if updated["status"] == "succeeded" else 500,
                reason=json.dumps({key: updated.get(key) for key in (
                    "previous_version", "target_version", "deployment_reference", "status", "rollback",
                )}),
            )
        return updated

    def _blocks(self, candidate: dict | None, current: dict) -> list[str]:
        blocks = self.settings.limitations()
        if self.settings.enabled:
            from fabric_shortcut_proxy import config

            if not config.MANAGER_AUTH_ENABLED or not config.MANAGER_AUTH_PASSWORD:
                blocks.append("The approved runner requires configured Manager bootstrap credentials for its localhost hooks.")
        if self.settings.enabled and not self.lifecycle_available:
            blocks.append("AKS materializer lifecycle control must be enabled before automatic upgrades.")
        if not candidate:
            return blocks + ["Check for an approved release before requesting an upgrade."]
        blocks += candidate["block_reasons"]
        if current["mixed_versions"] or current["unknown_versions"] or not current["ready"]:
            blocks.append("All current component versions and readiness must be known and consistent.")
        try:
            installed, target = Version.parse(current["version"]), Version.parse(candidate["version"])
            if target <= installed:
                blocks.append("Only a newer approved release can be deployed from the portal.")
        except ValueError:
            blocks.append("The installed version cannot be compared safely.")
            installed = None
        manifest = candidate.get("manifest")
        if manifest:
            compatibility = manifest["compatibility"]
            if installed and installed < Version.parse(compatibility["minimum_version"]):
                blocks.append("The installed version is below this release's supported upgrade floor.")
            if compatibility["irreversible_migrations"]:
                blocks.append("Irreversible migrations require a separately approved manual deployment.")
            profile = os.environ.get("FSP_MODULE_PROFILE", "default")
            if profile not in compatibility["supported_profiles"]:
                blocks.append(f"The release does not support the running module profile {profile}.")
        return blocks

    async def status(self, *, reconcile: bool = True) -> dict:
        operation = self.operation()
        sync_error = ""
        if reconcile and operation.get("status") in ACTIVE and time.time() - operation.get("last_synced_at", 0) >= 5:
            try:
                operation = await self.reconcile(operation)
            except GitHubUnavailable as exc:
                sync_error = str(exc)
        _, review = self.read(REVIEW_KEY)
        candidate = review.get("candidate")
        current = self.current()
        # Internal manifest and preservation fingerprints are not browser inputs.
        visible_operation = self._public_operation(operation)
        return {
            "current": current,
            "check": {key: review.get(key) for key in ("state", "checked_at", "channel", "message", "id", "expires_at")},
            "candidate": candidate,
            "block_reasons": self._blocks(candidate, current),
            "manual_url": MANUAL_URL,
            "operation": visible_operation,
            "history": [self._public_operation(row) for row in self.history()],
            "sync_error": sync_error,
        }

    @staticmethod
    def _public_operation(operation: dict) -> dict:
        return {key: value for key, value in operation.items() if key not in {"manifest", "preservation"}}

    async def check(self) -> dict:
        self._leader()
        review = {"id": uuid.uuid4().hex, "checked_at": time.time(),
                  "expires_at": time.time() + 900, "channel": self.settings.channel}
        try:
            candidate = await self.github().latest(self.settings.channel)
            if candidate is None:
                review.update(state="no_release", candidate=None, message="No approved release metadata was found.")
            else:
                try:
                    installed, target = Version.parse(self.current()["version"]), Version.parse(candidate["version"])
                    state = "update_available" if target > installed else "ahead" if target < installed else "up_to_date"
                    message = {
                        "update_available": "A newer approved version is available; review deployment prerequisites.",
                        "ahead": "The running version is newer than the approved channel.",
                        "up_to_date": "No newer approved version was found. This does not certify build provenance.",
                    }[state]
                except ValueError:
                    state, message = "unknown", "Installed version is unknown; comparison is unavailable."
                review.update(state=state, candidate=candidate, message=message)
        except (GitHubUnavailable, ValueError) as exc:
            log.warning("release_discovery_unavailable", reason=str(exc))
            review.update(state="unavailable", candidate=None, message=str(exc))
        self.store.put(REVIEW_KEY, encode(review))
        return await self.status()

    async def start(self, review_id: str, confirmation: str, actor: str, *, backup_confirmed: bool) -> dict:
        self._leader()
        _, review = self.read(REVIEW_KEY)
        if review.get("id") != review_id or time.time() > review.get("expires_at", 0):
            raise HTTPException(409, "release review expired or changed; check for updates again")
        candidate = review.get("candidate")
        blocks = self._blocks(candidate, self.current())
        if blocks:
            raise HTTPException(409, detail={"message": "upgrade prerequisites are not met", "reasons": blocks})
        if confirmation != f"UPDATE {candidate['version']}":
            raise HTTPException(400, "explicit target-version confirmation is required")
        if not backup_confirmed:
            raise HTTPException(400, "backup and recovery prerequisites must be explicitly confirmed")
        github = self.github()
        if await github.source_commit(self.settings.workflow_ref) != self.settings.workflow_sha:
            raise HTTPException(409, "the approved deployment workflow ref moved; deployment owner must review it")
        # Re-fetch the reviewed release bytes before committing to a deployment.
        fresh = await github.latest(self.settings.channel)
        if not fresh or fresh["tag"] != candidate["tag"] or fresh["manifest_sha256"] != candidate["manifest_sha256"]:
            raise HTTPException(409, "release artifacts changed; review the release again")
        with configuration_transaction():
            raw, previous = self.read(OPERATION_KEY)
            if previous.get("status") in ACTIVE and (
                previous.get("action") == "upgrade" or time.time() <= previous.get("deadline", float("inf"))
            ):
                raise HTTPException(409, "another materializer or upgrade operation is running")
            operation = {
                "id": uuid.uuid4().hex, "action": "upgrade", "target": "all",
                "targets": [], "completed": [], "actor": actor,
                "configuration_revision": configuration_revision(),
                "previous_version": self.current()["version"], "previous_build": self.current()["build"],
                "target_version": candidate["version"], "target_build": candidate["manifest"]["source_commit"],
                "release_notes_url": candidate["notes_url"], "release_tag": candidate["tag"],
                "manifest_sha256": candidate["manifest_sha256"], "manifest": candidate["manifest"],
                "started_at": time.time(), "finished_at": None, "deadline": time.time() + 7200,
                "status": "queued", "phase": "dispatching", "deployment_reference": None,
                "workflow_sha": self.settings.workflow_sha, "rollback": None, "error": "",
            }
            if not self.store.compare_and_swap(OPERATION_KEY, raw, encode(operation)):
                raise HTTPException(409, "another operation won the deployment lock")
        self.store.put(f".fsp/upgrades/{operation['id']}.json", encode(operation))
        for _ in range(10):
            raw_index, index = self.read(INDEX_KEY)
            updated = {"ids": [operation["id"], *index.get("ids", [])]}
            if self.store.compare_and_swap(INDEX_KEY, raw_index, encode(updated)):
                break
        else:
            raise RuntimeError("cannot persist upgrade history index; deployment remains locked for recovery")
        audit.record(identity=actor, bucket="-", key=operation["id"], backend="upgrade", method="POST",
                     status=202, action="upgrade", reason=f"approved target {operation['target_version']}")
        try:
            await github.request("POST", f"/actions/workflows/{WORKFLOW}/dispatches", json={
                "ref": self.settings.workflow_ref.removeprefix("refs/heads/").removeprefix("refs/tags/"),
                "inputs": {
                    "operation_id": operation["id"], "release_tag": candidate["tag"],
                    "manifest_sha256": candidate["manifest_sha256"],
                    "configuration_revision": operation["configuration_revision"],
                },
            })
        except GitHubUnavailable as exc:
            if exc.rejected:
                self._save_operation(
                    operation, status="failed", phase="dispatch_rejected", finished_at=time.time(),
                    error="GitHub rejected the deployment request; no deployment was accepted.",
                )
                raise HTTPException(503, "GitHub rejected the approved deployment request") from exc
            # A timeout can follow an accepted dispatch. Never unlock and launch twice.
            self._save_operation(operation, phase="dispatch_unknown",
                                 error="Dispatch outcome is unknown. Refresh to reconcile; do not retry deployment.")
            raise HTTPException(503, "deployment dispatch outcome is unknown; the durable lock was retained")
        return self._public_operation(self._save_operation(operation, phase="preflight", error=""))

    async def reconcile(self, operation: dict) -> dict:
        self._leader()
        github = self.github()
        if operation.get("run_id"):
            run = await github.request("GET", f"/actions/runs/{operation['run_id']}")
        else:
            started = datetime.fromtimestamp(operation["started_at"] - 60, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
            matches = []
            for page in range(1, 11):
                runs = await github.request(
                    "GET", f"/actions/workflows/{WORKFLOW}/runs?event=workflow_dispatch"
                    f"&created=%3E%3D{started}&per_page=100&page={page}",
                )
                if (
                    not isinstance(runs, dict) or not isinstance(runs.get("workflow_runs"), list)
                    or any(not isinstance(row, dict) for row in runs["workflow_runs"])
                ):
                    raise GitHubUnavailable("GitHub deployment run metadata is unavailable.")
                matches.extend(row for row in runs["workflow_runs"]
                               if row.get("display_title") == f"FSP upgrade {operation['id']}"
                               and row.get("head_sha") == operation["workflow_sha"])
                if len(runs["workflow_runs"]) < 100:
                    break
            else:
                raise GitHubUnavailable("Deployment lookup exceeded its bounded history; operator recovery is required.")
            if len(matches) > 1:
                raise GitHubUnavailable("Multiple deployment runs matched; operator recovery is required.")
            if not matches:
                return self._save_operation(
                    operation, last_synced_at=time.time(),
                    error="Waiting for the approved deployment run. The operation remains locked.",
                )
            run = matches[0]
        if (
            not isinstance(run, dict) or type(run.get("id")) is not int
            or run.get("head_sha") != operation["workflow_sha"]
            or run.get("display_title") != f"FSP upgrade {operation['id']}"
        ):
            raise GitHubUnavailable("Deployment run does not match the approved workflow commit and operation.")
        updates = {
            "run_id": run["id"],
            "deployment_reference": f"https://github.com/{OFFICIAL_REPOSITORY}/actions/runs/{run['id']}",
            "last_synced_at": time.time(), "error": "",
        }
        jobs = await github.request("GET", f"/actions/runs/{run['id']}/jobs?per_page=100")
        if not isinstance(jobs, dict) or not isinstance(jobs.get("jobs"), list):
            raise GitHubUnavailable("GitHub deployment progress metadata is unavailable.")
        steps = [step for job in jobs["jobs"] for step in job.get("steps", [])]
        current_step = next((step.get("name", "") for step in steps if step.get("status") == "in_progress"), "")
        phase = (
            "verifying" if current_step == "Health verification" else
            "deployment" if current_step == "Deployment" else
            "recovery" if current_step == "Recovery" else "preflight"
        )
        updates.update(phase=phase, status="waiting_ready" if phase == "verifying" else "restarting")
        if run.get("status") == "completed":
            if run.get("conclusion") == "success":
                current = self.current()
                matches = current["ready"] and not current["unknown_versions"] and current["build"] == operation["target_build"] and all(
                    component_version(row["version"]) == Version.parse(operation["target_version"])
                    for row in current["components"]
                )
                if matches:
                    updates.update(status="succeeded", phase="completed", finished_at=time.time())
                else:
                    verification_started = operation.get("verification_started_at", time.time())
                    updates.update(status="waiting_ready", phase="verifying",
                                   verification_started_at=verification_started,
                                   error="Deployment completed; waiting for all target component versions and readiness.")
                    if time.time() - verification_started > 300:
                        updates.update(status="failed", phase="failed", finished_at=time.time(),
                                       error="Completed deployment did not converge to the approved build, versions and readiness; manual recovery is required.")
            else:
                recovered = any(step.get("name") == "Recovery" and step.get("conclusion") == "success" for step in steps)
                updates.update(
                    status="failed", phase="failed", finished_at=time.time(),
                    error=f"Deployment ended with {run.get('conclusion', 'unknown outcome')}; inspect the deployment reference.",
                    rollback="Recovery completed; inspect the deployment record." if recovered else
                    "Rollback is not verified; manual recovery may be required.",
                )
        return self._save_operation(operation, **updates)
