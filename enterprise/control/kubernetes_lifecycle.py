from __future__ import annotations

import ipaddress

# ruff: noqa: TRY004 -- Malformed API responses use the lifecycle RuntimeError contract.
import os
import re
import ssl
from pathlib import Path
from typing import Any

import httpx

_NAME = re.compile(r"[a-z0-9](?:[-a-z0-9]*[a-z0-9])?")
_UID = re.compile(r"[A-Za-z0-9][A-Za-z0-9-]{0,127}")
_SERVICE_ACCOUNT = Path("/var/run/secrets/kubernetes.io/serviceaccount")
_MAX_REPLICAS = 1000


class KubernetesMaterializers:
    """Namespaced, fixed-StatefulSet lifecycle access; never lists cluster Pods."""

    def __init__(
        self,
        namespace: str,
        statefulset: str,
        *,
        client: httpx.AsyncClient | None = None,
        token_path: Path = _SERVICE_ACCOUNT / "token",
        ca_path: Path = _SERVICE_ACCOUNT / "ca.crt",
    ) -> None:
        if not self._valid_name(namespace, 63) or not self._valid_name(statefulset, 57):
            raise RuntimeError("Kubernetes lifecycle namespace or StatefulSet name is invalid")
        self.namespace = namespace
        self.statefulset = statefulset
        self._client = client
        self._token_path = token_path
        self._ca_path = ca_path
        self._statefulset_uid: str | None = None

    @classmethod
    def from_environment(cls) -> KubernetesMaterializers | None:
        if os.environ.get("FSP_MATERIALIZER_LIFECYCLE_ENABLED") != "1":
            return None
        return cls(
            os.environ.get("FSP_MATERIALIZER_NAMESPACE", ""),
            os.environ.get("FSP_MATERIALIZER_STATEFULSET", ""),
        )

    @staticmethod
    def _valid_name(name: str, limit: int) -> bool:
        return isinstance(name, str) and len(name) <= limit and _NAME.fullmatch(name) is not None

    async def _request(
        self, method: str, path: str, *, missing_ok: bool = False, body: dict | None = None
    ) -> dict[str, Any] | None:
        try:
            # Projected service-account tokens rotate while the Manager is running.
            token = self._token_path.read_text(encoding="utf-8").strip()
            if not token or any(char.isspace() for char in token):
                raise ValueError
            kwargs: dict[str, Any] = {
                "headers": {"Authorization": f"Bearer {token}"},
                "timeout": 10.0,
                "follow_redirects": False,
            }
            if body is not None:
                kwargs["json"] = body
            url = f"https://kubernetes.default.svc{path}"
            if self._client is not None:
                response = await self._client.request(method, url, **kwargs)
            else:
                context = ssl.create_default_context(cafile=str(self._ca_path))
                async with httpx.AsyncClient(verify=context, trust_env=False) as client:
                    response = await client.request(method, url, **kwargs)
        except (OSError, UnicodeError, ValueError, httpx.HTTPError):
            raise RuntimeError("Kubernetes lifecycle request or service-account credentials failed") from None
        if response.status_code == 404 and missing_ok:
            return None
        if not 200 <= response.status_code < 300:
            raise RuntimeError(f"Kubernetes lifecycle {method} failed (HTTP {response.status_code})")
        try:
            data = response.json()
        except ValueError:
            raise RuntimeError("Kubernetes lifecycle returned invalid JSON") from None
        if not isinstance(data, dict):
            raise RuntimeError("Kubernetes lifecycle returned an invalid object")
        return data

    async def targets(self) -> list[str]:
        data = await self._request(
            "GET", f"/apis/apps/v1/namespaces/{self.namespace}/statefulsets/{self.statefulset}"
        )
        assert data is not None
        metadata = data.get("metadata")
        spec = data.get("spec")
        if not isinstance(metadata, dict) or not isinstance(spec, dict):
            raise RuntimeError("Kubernetes lifecycle returned an invalid StatefulSet")
        uid = metadata.get("uid")
        if (
            metadata.get("name") != self.statefulset
            or metadata.get("namespace") != self.namespace
            or not isinstance(uid, str)
            or not _UID.fullmatch(uid)
        ):
            raise RuntimeError("Kubernetes lifecycle StatefulSet identity mismatch")
        if self._statefulset_uid is not None and uid != self._statefulset_uid:
            raise RuntimeError("Kubernetes lifecycle StatefulSet was replaced")
        replicas = spec.get("replicas", 1)
        ordinals = spec.get("ordinals", {})
        if not isinstance(ordinals, dict):
            raise RuntimeError("Kubernetes lifecycle StatefulSet ordinals are invalid")
        start = ordinals.get("start", 0)
        # Helm grants exact zero-based Pod resourceNames, not a wildcard.
        if type(start) is not int or start != 0:
            raise RuntimeError("Kubernetes lifecycle requires StatefulSet ordinal start zero")
        if type(replicas) is not int or not 0 <= replicas <= _MAX_REPLICAS:
            raise RuntimeError("Kubernetes lifecycle StatefulSet replica count is invalid")
        self._statefulset_uid = uid
        return [f"{self.statefulset}-{index}" for index in range(replicas)]

    async def _pod(self, name: str, *, missing_ok: bool = False) -> dict[str, Any] | None:
        if (
            not self._valid_name(name, 63)
            or not re.fullmatch(re.escape(self.statefulset) + r"-(0|[1-9][0-9]{0,3})", name)
        ):
            raise RuntimeError("Kubernetes lifecycle Pod name is outside the configured scope")
        if name not in await self.targets():
            raise RuntimeError("Kubernetes lifecycle Pod is outside the configured replicas")
        pod = await self._request(
            "GET", f"/api/v1/namespaces/{self.namespace}/pods/{name}", missing_ok=missing_ok
        )
        if pod is None:
            return None
        metadata = pod.get("metadata")
        if not isinstance(metadata, dict):
            raise RuntimeError("Kubernetes lifecycle returned an invalid Pod")
        uid = metadata.get("uid")
        owners = metadata.get("ownerReferences", [])
        if (
            metadata.get("name") != name
            or metadata.get("namespace") != self.namespace
            or not isinstance(uid, str)
            or not _UID.fullmatch(uid)
            or not isinstance(owners, list)
            or not any(
                isinstance(owner, dict)
                and owner.get("apiVersion") == "apps/v1"
                and owner.get("kind") == "StatefulSet"
                and owner.get("name") == self.statefulset
                and owner.get("uid") == self._statefulset_uid
                and owner.get("controller") is True
                for owner in owners
            )
        ):
            raise RuntimeError("Kubernetes lifecycle Pod identity or StatefulSet owner mismatch")
        return pod

    async def restart(self, name: str) -> None:
        pod = await self._pod(name)
        assert pod is not None
        await self._request(
            "DELETE",
            f"/api/v1/namespaces/{self.namespace}/pods/{name}",
            body={
                "apiVersion": "v1",
                "kind": "DeleteOptions",
                "gracePeriodSeconds": 30,
                "preconditions": {"uid": pod["metadata"]["uid"]},
            },
        )

    async def ready(self, name: str) -> bool:
        pod = await self._pod(name, missing_ok=True)
        if pod is None or pod["metadata"].get("deletionTimestamp"):
            return False
        status = pod.get("status", {})
        if not isinstance(status, dict):
            raise RuntimeError("Kubernetes lifecycle returned an invalid Pod status")
        conditions = status.get("conditions", [])
        if not isinstance(conditions, list):
            raise RuntimeError("Kubernetes lifecycle returned invalid Pod conditions")
        return status.get("phase") == "Running" and any(
            isinstance(condition, dict)
            and condition.get("type") == "Ready"
            and condition.get("status") == "True"
            for condition in conditions
        )

    async def identity(self, name: str) -> str:
        pod = await self._pod(name, missing_ok=True)
        if pod is None:
            return ""
        status = pod.get("status", {})
        if not isinstance(status, dict):
            raise RuntimeError("Kubernetes lifecycle returned an invalid Pod status")
        statuses = status.get("containerStatuses", [])
        if isinstance(statuses, list):
            for container in statuses:
                if isinstance(container, dict) and container.get("name") == "materializer":
                    count = container.get("restartCount")
                    if type(count) is int and 0 <= count <= 2**31 - 1:
                        return f'{pod["metadata"]["uid"]}:{count}'
                    raise RuntimeError("Kubernetes lifecycle materializer container identity is unavailable")

            return ""
        raise RuntimeError("Kubernetes lifecycle materializer container identity is unavailable")

    async def address(self, name: str) -> str:
        pod = await self._pod(name, missing_ok=True)
        if pod is None:
            return ""
        status = pod.get("status", {})
        if not isinstance(status, dict):
            raise RuntimeError("Kubernetes lifecycle returned an invalid Pod status")
        address = status.get("podIP", "")
        if not address:
            return ""
        try:
            return str(ipaddress.ip_address(address))
        except ValueError:
            raise RuntimeError("Kubernetes lifecycle returned an invalid Pod address") from None
