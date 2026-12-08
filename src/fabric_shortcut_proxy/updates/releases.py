"""Official release contract and SemVer precedence."""
from __future__ import annotations

import re
from dataclasses import dataclass
from functools import total_ordering

OFFICIAL_REPOSITORY = "Andreas-bersgtedt/Fabric-Shortcut-Proxy"
MANIFEST_ASSET = "fsp-upgrade.json"
_SEMVER = re.compile(
    r"v?(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)"
    r"(?:-([0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*))?"
    r"(?:\+([0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*))?"
)


@total_ordering
@dataclass(frozen=True, eq=False)
class Version:
    major: int
    minor: int
    patch: int
    prerelease: tuple[str, ...] = ()
    build: str = ""

    @classmethod
    def parse(cls, value: str) -> Version:
        match = _SEMVER.fullmatch(value) if isinstance(value, str) and len(value) <= 128 else None
        if match is None:
            raise ValueError("version must be a semantic version")
        major, minor, patch, pre, build = match.groups()
        identifiers = tuple(pre.split(".")) if pre else ()
        if any(part.isdecimal() and len(part) > 1 and part.startswith("0") for part in identifiers):
            raise ValueError("numeric prerelease identifiers cannot have leading zeroes")
        return cls(int(major), int(minor), int(patch), identifiers, build or "")

    def __str__(self) -> str:
        text = f"{self.major}.{self.minor}.{self.patch}"
        if self.prerelease:
            text += "-" + ".".join(self.prerelease)
        if self.build:
            text += "+" + self.build
        return text

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, Version):
            return NotImplemented
        return (self.major, self.minor, self.patch, self.prerelease) == (
            other.major, other.minor, other.patch, other.prerelease,
        )

    def __hash__(self) -> int:
        return hash((self.major, self.minor, self.patch, self.prerelease))

    def __lt__(self, other: object) -> bool:
        if not isinstance(other, Version):
            return NotImplemented
        release, candidate = (self.major, self.minor, self.patch), (other.major, other.minor, other.patch)
        if release != candidate:
            return release < candidate
        if not self.prerelease or not other.prerelease:
            return bool(self.prerelease) and not other.prerelease
        for left, right in zip(self.prerelease, other.prerelease):
            if left == right:
                continue
            if left.isdecimal() and right.isdecimal():
                return int(left) < int(right)
            if left.isdecimal() != right.isdecimal():
                return left.isdecimal()
            return left < right
        return len(self.prerelease) < len(other.prerelease)


def component_version(value: str) -> Version:
    return Version.parse(value.removeprefix("cpp-"))


def validate_manifest(payload: object, tag: str) -> dict:
    if not isinstance(payload, dict) or type(payload.get("schema_version")) is not int:
        raise ValueError("upgrade manifest must declare schema_version 1")
    if payload["schema_version"] != 1:
        raise ValueError("unsupported upgrade manifest schema")
    version = str(Version.parse(payload.get("version", "")))
    if version != str(Version.parse(tag)):
        raise ValueError("release and manifest versions differ")
    if not re.fullmatch(r"[a-f0-9]{40}", str(payload.get("source_commit", ""))):
        raise ValueError("manifest must pin the source commit")
    chart = payload.get("chart")
    if (
        not isinstance(chart, dict)
        or chart.get("version") != version
        or chart.get("asset") != f"fabric-shortcut-proxy-{version}.tgz"
        or not re.fullmatch(r"[a-f0-9]{64}", str(chart.get("sha256", "")))
    ):
        raise ValueError("manifest must pin a compatible chart asset and SHA-256")
    images = payload.get("images")
    if not isinstance(images, dict) or set(images) != {"python", "cpp"}:
        raise ValueError("manifest must pin both Python and C++ images")
    for kind, image in images.items():
        expected = f"ghcr.io/andreas-bersgtedt/fabric-shortcut-proxy-{kind}"
        if (
            not isinstance(image, dict) or image.get("repository") != expected
            or image.get("version") != version
            or not re.fullmatch(r"sha256:[a-f0-9]{64}", str(image.get("digest", "")))
        ):
            raise ValueError(f"manifest must pin the official {kind} image digest and version")
    compatibility = payload.get("compatibility")
    if not isinstance(compatibility, dict):
        raise ValueError("release compatibility declaration is required")  # noqa: TRY004
    if Version.parse(compatibility.get("minimum_version", "")) > Version.parse(version):
        raise ValueError("minimum supported version exceeds the target")
    if type(compatibility.get("configuration_schema")) is not int or compatibility["configuration_schema"] != 1:
        raise ValueError("unsupported configuration schema")
    if type(compatibility.get("irreversible_migrations")) is not bool:
        raise ValueError("release must declare whether migrations are irreversible")
    for field in ("supported_profiles", "modules", "drivers"):
        entries = compatibility.get(field)
        if (
            not isinstance(entries, list) or len(entries) > 200
            or any(not isinstance(item, str) or not re.fullmatch(r"[A-Za-z0-9_.-]{1,100}", item) for item in entries)
        ):
            raise ValueError(f"invalid release compatibility {field}")
    for field in ("migrations", "rollback", "disruption"):
        text = compatibility.get(field)
        if not isinstance(text, str) or not text.strip() or len(text) > 8192:
            raise ValueError(f"release must explain {field}")
    return payload
