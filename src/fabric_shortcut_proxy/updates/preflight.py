"""Fixed deployment hooks invoked by the approved runner inside Manager."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import sys
import time
from pathlib import Path


def preservation() -> dict[str, str]:
    from fabric_shortcut_proxy import config
    from fabric_shortcut_proxy.security.authorization import default_user_directory_path
    from fabric_shortcut_proxy.security.credential_store import _default_store_path

    root = Path(config._config_path(""))
    credentials = Path(config.CREDENTIAL_STORE_PATH or _default_store_path())
    paths = {
        *root.glob("config*.json"), root / "users.json", credentials, credentials.parent / ".credkey",
        Path(default_user_directory_path()), Path(os.environ.get("FSP_IDENTITY_FILE", "identities.json")),
    }
    return {
        str(path): hashlib.sha256(path.read_bytes()).hexdigest() if path.is_file() else "absent"
        for path in sorted(paths)
    }


def run(command: str, identifier: str, *, reviewed: dict | None = None) -> dict:
    import httpx
    from sqlalchemy.engine import make_url

    from fabric_shortcut_proxy import config
    from fabric_shortcut_proxy.configbuilder.revision import configuration_revision
    from fabric_shortcut_proxy.runtime.artifact_store import (
        ObjectNotFound,
        get_default_store,
    )
    from fabric_shortcut_proxy.runtime.generation import (
        COORDINATOR_KEY,
        RESTART_BARRIER_KEY,
    )
    from fabric_shortcut_proxy.updates.releases import (
        Version,
        component_version,
        validate_manifest,
    )
    from fabric_shortcut_proxy.updates.service import ACTIVE, OPERATION_KEY, encode

    if not re.fullmatch(r"[a-f0-9]{32}", identifier):
        raise ValueError("invalid upgrade operation identifier")
    store = get_default_store()
    raw = store.get(OPERATION_KEY)
    operation = json.loads(raw)
    if (
        operation.get("id") != identifier or operation.get("action") != "upgrade"
        or operation.get("status") not in ACTIVE
    ):
        raise RuntimeError("upgrade does not own the durable maintenance lock")
    if reviewed is not None and (
        reviewed.get("operation_id") != identifier or any(
            reviewed.get(field) != operation.get(field)
            for field in ("release_tag", "manifest_sha256", "configuration_revision", "manifest")
        )
    ):
        raise RuntimeError("runner request differs from the durable approved operation")
    recovery = reviewed.get("recovery") if reviewed else None
    manifest = validate_manifest(operation["manifest"], operation["release_tag"])
    if configuration_revision() != operation["configuration_revision"]:
        raise RuntimeError("saved configuration changed after upgrade approval")

    base = f"http://127.0.0.1:{config.CONTROL_PORT}"

    def login(client):
        if not config.MANAGER_AUTH_ENABLED or not config.MANAGER_AUTH_PASSWORD:
            raise RuntimeError("approved runner requires Manager bootstrap credentials for localhost hooks")
        response = client.post("/_config/api/authorization/login", json={
            "user_id": config.MANAGER_AUTH_USERNAME, "password": config.MANAGER_AUTH_PASSWORD,
        })
        response.raise_for_status()

    if command == "validate":
        from module_registry import module_status

        compatibility = manifest["compatibility"]
        if compatibility["irreversible_migrations"]:
            raise RuntimeError("automatic upgrade cannot apply irreversible migrations")
        if os.environ.get("FSP_MODULE_PROFILE", "default") not in compatibility["supported_profiles"]:
            raise RuntimeError("target release does not support the running module profile")
        required = {
            row["id"] for row in module_status()["modules"]
            if row["required"] or row["desired"] or row["effective_enabled"]
        }
        if required - set(compatibility["modules"]):
            raise RuntimeError("target image lacks modules required by the live configuration")
        drivers = {make_url(config.effective_db_url(table.connection_id)).get_backend_name()
                   for table in config.TABLES if table.enabled}
        if drivers - set(compatibility["drivers"]):
            raise RuntimeError("target image lacks source drivers required by the live configuration")
        try:
            config.validate_config(operator_bind_host=config.CONTROL_HOST)
        except ValueError:
            raise RuntimeError("live configuration or required credential/tokenization keys failed validation") from None
        fingerprints = preservation()
        with httpx.Client(base_url=base, trust_env=False, timeout=30) as client:
            login(client)
            response = client.get("/_config/api/updates")
            response.raise_for_status()
            installed = response.json()["current"]
        if not installed["ready"] or installed["mixed_versions"] or installed["unknown_versions"]:
            raise RuntimeError("upgrade requires a healthy version-consistent baseline")
        baseline = {
            "version": installed["version"], "source_commit": installed["build"],
            "component_versions": sorted(str(component_version(row["version"])) for row in installed["components"]),
        }
        if operation.get("preservation"):
            if operation["preservation"] != fingerprints or operation.get("recovery_baseline") != baseline:
                raise RuntimeError("upgrade baseline changed; refusing to replace the approved recovery baseline")
            return {"ok": True, "configuration_and_keys_valid": True}
        operation["preservation"] = fingerprints
        operation["recovery_baseline"] = baseline
        try:
            current = json.loads(store.get(COORDINATOR_KEY))
        except ObjectNotFound:
            if config.GENERATION_SOURCE_CONSISTENCY == "snapshot":
                raise RuntimeError("snapshot generation state is missing; upgrade is unsafe") from None
            current = {}
        operation["previous_generation_fence"] = current.get("fence", 0)
        baseline_fields = {key: operation[key] for key in (
            "preservation", "recovery_baseline", "previous_generation_fence",
        )}
        for _ in range(3):
            raw = store.get(OPERATION_KEY)
            latest = json.loads(raw)
            if latest.get("id") != identifier or latest.get("status") not in ACTIVE:
                raise RuntimeError("upgrade ownership changed during preflight")
            if latest.get("preservation"):
                if any(latest.get(key) != value for key, value in baseline_fields.items()):
                    raise RuntimeError("recovery baseline changed during preflight")
                return {"ok": True, "configuration_and_keys_valid": True}
            operation = {**latest, **baseline_fields}
            if store.compare_and_swap(OPERATION_KEY, raw, encode(operation)):
                break
        else:
            raise RuntimeError("upgrade state changed during preflight; retry the validation step")
        store.put(f".fsp/upgrades/{identifier}.json", encode(operation))
        return {"ok": True, "configuration_and_keys_valid": True}

    if not operation.get("preservation") or preservation() != operation["preservation"]:
        raise RuntimeError("configuration, credentials, or key files changed during upgrade")
    if command == "barrier":
        if config.GENERATION_SOURCE_CONSISTENCY != "snapshot":
            return {"ok": True, "fresh_generation_required": False, "mode": config.GENERATION_SOURCE_CONSISTENCY}
        coordinator = json.loads(store.get(COORDINATOR_KEY))
        store.put(RESTART_BARRIER_KEY, encode({
            "minimum_fence": int(coordinator["fence"]) + 1, "operation_id": identifier,
        }))
        return {"ok": True, "fresh_generation_required": True}

    with httpx.Client(base_url=base, trust_env=False, timeout=660) as client:
        login(client)
        if command == "quiesce":
            response = client.post(
                "/_config/api/updates/quiesce", json={"operation_id": identifier},
                headers={"X-FSP-Operation": "software-upgrade", "Origin": base},
            )
            response.raise_for_status()
            return {"ok": True, "materializers_drained": True}
        if command not in {"verify", "recover-verify"}:
            raise ValueError("unsupported upgrade hook")
        baseline = operation.get("recovery_baseline")
        if command == "recover-verify" and not baseline:
            raise RuntimeError("original application recovery baseline is unavailable")
        expected_version = manifest["version"] if command == "verify" else baseline["version"]
        expected_build = manifest["source_commit"] if command == "verify" else baseline["source_commit"]
        if recovery and component_version(recovery.get("expected_version", "")) != component_version(expected_version):
            raise RuntimeError("runner recovery version differs from the original application baseline")
        if os.environ.get("FSP_BUILD_COMMIT") != expected_build:
            raise RuntimeError("running Manager build does not match the approved source commit")
        deadline = time.monotonic() + 180
        while time.monotonic() < deadline:
            response = client.get("/_config/api/updates")
            response.raise_for_status()
            current = response.json()["current"]
            if current["ready"] and not current["unknown_versions"] and all(
                component_version(row["version"]) == Version.parse(expected_version)
                for row in current["components"]
            ):
                if command == "recover-verify" and sorted(
                    str(component_version(row["version"])) for row in current["components"]
                ) != baseline["component_versions"]:
                    time.sleep(2)
                    continue
                if client.get("/readyz").status_code != 200:
                    raise RuntimeError("Manager is not ready after deployment")
                if config.GENERATION_SOURCE_CONSISTENCY == "snapshot":
                    try:
                        coordinator = json.loads(store.get(COORDINATOR_KEY))
                        published = json.loads(store.get("CURRENT"))
                        barrier = json.loads(store.get(RESTART_BARRIER_KEY))
                    except ObjectNotFound:
                        time.sleep(2)
                        continue
                    if (
                        coordinator["fence"] <= operation.get("previous_generation_fence", 0)
                        or barrier.get("operation_id") != identifier
                        or coordinator["fence"] < barrier["minimum_fence"]
                        or published["generation_id"] != coordinator["generation_id"]
                        or published["fence"] != coordinator["fence"]
                    ):
                        time.sleep(2)
                        continue
                return {"ok": True, "all_component_versions_and_readiness_verified": True}
            time.sleep(2)
        raise RuntimeError("target component versions or readiness did not converge")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("validate", "quiesce", "barrier", "verify", "recover-verify"))
    parser.add_argument("--operation-id", required=True)
    args = parser.parse_args()
    request_bytes = sys.stdin.buffer.read(2_097_153)
    if len(request_bytes) > 2_097_152:
        raise RuntimeError("runner approval input exceeds the limit")
    reviewed = json.loads(request_bytes)
    if not isinstance(reviewed, dict):
        raise ValueError("runner approval input must be an object")  # noqa: TRY004
    # Refuse to let hydration generate a replacement key for an existing cache.
    from fabric_shortcut_proxy.security.credential_store import (
        _default_store_path,
        hydrate_environment,
    )

    credentials = Path(_default_store_path())
    if credentials.is_file() and not os.environ.get("FSP_CRED_KEY") and not (credentials.parent / ".credkey").is_file():
        raise RuntimeError("credential encryption key is unavailable; refusing deployment")
    from fabric_shortcut_proxy.security.keyvault import hydrate_from_keyvault

    hydrate_from_keyvault()
    hydrate_environment()
    result = run(args.command, args.operation_id, reviewed=reviewed)
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
