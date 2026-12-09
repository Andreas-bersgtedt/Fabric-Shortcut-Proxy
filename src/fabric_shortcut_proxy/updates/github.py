"""Bounded GitHub access. Deployment credentials never go to asset CDNs."""
from __future__ import annotations

import hashlib
import json
import re
from urllib.parse import quote, urlsplit

import httpx

from fabric_shortcut_proxy.updates.releases import (
    MANIFEST_ASSET,
    OFFICIAL_REPOSITORY,
    Version,
    validate_manifest,
)

API = f"https://api.github.com/repos/{OFFICIAL_REPOSITORY}"
WORKFLOW = "fsp-upgrade.yml"


class GitHubUnavailable(RuntimeError):
    def __init__(self, message: str, *, rejected: bool = False):
        super().__init__(message)
        self.rejected = rejected


class GitHub:
    def __init__(self, token: str = "", *, transport: httpx.AsyncBaseTransport | None = None):
        self.token = token
        self.transport = transport

    async def request(self, method: str, path: str, **kwargs) -> object:
        headers = {
            "Accept": "application/vnd.github+json", "X-GitHub-Api-Version": "2022-11-28",
            "User-Agent": "Fabric-Shortcut-Proxy-updates",
        }
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        try:
            async with httpx.AsyncClient(
                timeout=15, trust_env=False, transport=self.transport, follow_redirects=False,
            ) as client:
                response = await client.request(method, API + path, headers=headers, **kwargs)
        except httpx.TransportError as exc:
            raise GitHubUnavailable("GitHub is unreachable; update availability is unknown.") from exc
        if response.status_code in {403, 429}:
            raise GitHubUnavailable(
                "GitHub denied or rate-limited the request; update availability is unknown.", rejected=True,
            )
        if response.status_code >= 400:
            raise GitHubUnavailable(
                f"GitHub returned HTTP {response.status_code}; inspect the approved integration.",
                rejected=response.status_code < 500,
            )
        if response.status_code == 204:
            return None
        try:
            return response.json()
        except ValueError as exc:
            raise GitHubUnavailable("GitHub returned invalid metadata.") from exc

    async def _manifest(self, asset: dict) -> tuple[dict, str]:
        asset_id = asset.get("id")
        if type(asset_id) is not int or type(asset.get("size")) is not int or not 0 < asset["size"] <= 1_048_576:
            raise ValueError("upgrade manifest asset metadata is invalid or too large")
        headers = {"Accept": "application/octet-stream", "User-Agent": "Fabric-Shortcut-Proxy-updates"}
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        url = API + f"/releases/assets/{asset_id}"
        try:
            async with httpx.AsyncClient(
                timeout=15, trust_env=False, transport=self.transport, follow_redirects=False,
            ) as client:
                for _ in range(3):
                    async with client.stream("GET", url, headers=headers) as response:
                        if response.status_code in {301, 302, 307, 308}:
                            location = response.headers.get("location", "")
                            parts = urlsplit(location)
                            if (
                                parts.scheme != "https" or parts.username or parts.password
                                or parts.port not in {None, 443}
                                or parts.hostname not in {
                                    "release-assets.githubusercontent.com", "objects.githubusercontent.com",
                                    "github.com",
                                }
                            ):
                                raise ValueError("untrusted release asset redirect")
                            url = location
                            headers.pop("Authorization", None)
                            continue
                        if response.status_code != 200:
                            raise GitHubUnavailable(f"Release artifact returned HTTP {response.status_code}.")
                        chunks = bytearray()
                        async for chunk in response.aiter_bytes():
                            chunks.extend(chunk)
                            if len(chunks) > 1_048_576:
                                raise ValueError("upgrade manifest exceeds the size limit")
                        raw = bytes(chunks)
                        digest = hashlib.sha256(raw).hexdigest()
                        if asset.get("digest") != "sha256:" + digest:
                            raise ValueError("manifest SHA-256 does not match GitHub release metadata")
                        return json.loads(raw), digest
        except httpx.TransportError as exc:
            raise GitHubUnavailable("Release artifacts are unreachable.") from exc
        raise GitHubUnavailable("Too many release artifact redirects.")

    async def source_commit(self, ref: str) -> str:
        if not re.fullmatch(r"refs/(?:heads|tags)/[A-Za-z0-9][A-Za-z0-9._/-]{0,127}", ref) or ".." in ref:
            raise ValueError("invalid pinned workflow/release ref")
        value = await self.request("GET", "/git/ref/" + quote(ref.removeprefix("refs/"), safe="/"))
        for _ in range(4):
            if not isinstance(value, dict) or not isinstance(value.get("object"), dict):
                raise GitHubUnavailable("GitHub did not resolve the approved ref.")
            obj = value["object"]
            if not re.fullmatch(r"[a-f0-9]{40}", str(obj.get("sha", ""))):
                raise GitHubUnavailable("GitHub returned an invalid source commit.")
            if obj.get("type") == "commit":
                return obj["sha"]
            if obj.get("type") != "tag":
                break
            value = await self.request("GET", "/git/tags/" + obj["sha"])
        raise GitHubUnavailable("Release tag does not resolve to a commit.")

    async def latest(self, channel: str) -> dict | None:
        if channel not in {"stable", "prerelease"}:
            raise ValueError("update channel must be stable or prerelease")
        candidates = []
        for page in range(1, 4):
            releases = await self.request("GET", f"/releases?per_page=100&page={page}")
            if not isinstance(releases, list):
                raise GitHubUnavailable("GitHub release metadata is not a list.")
            for release in releases:
                if not isinstance(release, dict) or release.get("draft"):
                    continue
                try:
                    version = Version.parse(release.get("tag_name", ""))
                except ValueError:
                    continue
                if channel == "stable" and (release.get("prerelease") or version.prerelease):
                    continue
                candidates.append((version, release))
            if len(releases) < 100:
                break
        else:
            raise GitHubUnavailable("Release discovery exceeded its bounded history; availability is unknown.")
        if not candidates:
            return None
        _, release = max(candidates, key=lambda row: row[0])
        tag = release["tag_name"]
        tag_path = quote(tag, safe="")
        notes = release.get("body") or ""
        if not isinstance(notes, str) or len(notes) > 262_144:
            raise GitHubUnavailable("Release notes metadata is invalid.")
        candidate = {
            "version": str(Version.parse(tag)), "tag": tag, "published_at": release.get("published_at"),
            "release_url": f"https://github.com/{OFFICIAL_REPOSITORY}/releases/tag/{tag_path}",
            "notes": notes,
            "notes_source": "github_release" if notes.strip() else "repository_changelog",
            "notes_url": (
                f"https://github.com/{OFFICIAL_REPOSITORY}/releases/tag/{tag_path}"
                if notes.strip() else
                f"https://github.com/{OFFICIAL_REPOSITORY}/blob/{tag_path}/docs/CHANGELOG.md"
            ),
            "manifest": None, "manifest_sha256": None, "block_reasons": [],
        }
        assets = release.get("assets", [])
        if not isinstance(assets, list) or any(not isinstance(asset, dict) for asset in assets):
            raise GitHubUnavailable("GitHub release asset metadata is invalid.")
        manifests = [asset for asset in assets if isinstance(asset, dict) and asset.get("name") == MANIFEST_ASSET]
        if len(manifests) != 1:
            candidate["block_reasons"].append("Release has no unique approved fsp-upgrade.json artifact.")
            return candidate
        try:
            payload, digest = await self._manifest(manifests[0])
            manifest = validate_manifest(payload, tag)
            chart_assets = [asset for asset in assets if asset.get("name") == manifest["chart"]["asset"]]
            if len(chart_assets) != 1 or chart_assets[0].get("digest") != "sha256:" + manifest["chart"]["sha256"]:
                raise ValueError("release chart is missing or its SHA-256 differs")
            if await self.source_commit("refs/tags/" + tag) != manifest["source_commit"]:
                raise ValueError("release tag and manifest source commit differ")
            candidate.update(manifest=manifest, manifest_sha256=digest)
        except (ValueError, GitHubUnavailable) as exc:
            candidate["block_reasons"].append(str(exc))
        return candidate
