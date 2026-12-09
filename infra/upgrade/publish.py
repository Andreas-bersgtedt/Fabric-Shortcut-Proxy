"""Release build gates and deterministic manifest assembly; never deploys."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import subprocess
import tomllib
from pathlib import Path

import yaml
from runner import OFFICIAL_REPOSITORY, SEMVER, version_key

EXTRAS = (
    "drivers,oidc,agent-entra,entra,reidentification,credentials,s3proxy,s3-artifacts,"
    "gcs-artifacts,gcsproxy,azureblob,keyvault,onelake,objectstore"
)


def checked(argv):
    return subprocess.check_output(argv, text=True).strip()


def prepare(tag, commit):
    version = tag.removeprefix("v")
    if not SEMVER.fullmatch(version) or not re.fullmatch(r"[a-f0-9]{40}", commit):
        raise ValueError("A SemVer tag and full source commit are required")
    if checked(["git", "rev-parse", "HEAD"]) != commit:
        raise ValueError("Checkout does not match release source")
    if checked(["git", "rev-parse", f"refs/tags/{tag}^{{commit}}"]) != commit:
        raise ValueError("Tag does not match release source")
    package = tomllib.loads(Path("pyproject.toml").read_text(encoding="utf-8"))
    chart = yaml.safe_load(Path("deploy/helm/fabric-shortcut-proxy/Chart.yaml").read_text())
    values = yaml.safe_load(Path("deploy/helm/fabric-shortcut-proxy/values.yaml").read_text())
    cpp = re.search(r'APP_VERSION\s*=\s*"cpp-([^"]+)"', Path("agent-cpp/agent.cpp").read_text())
    if (package["project"]["version"] != version
            or chart["version"] != version or chart["appVersion"] != version
            or chart["name"] != "fabric-shortcut-proxy"
            or not cpp or cpp[1] != version
            or any(values["images"][kind]["tag"] != version for kind in ("python", "cpp"))):
        raise ValueError("Tag, package, chart, image defaults and C++ source version must match")
    compatibility = json.loads(Path("infra/upgrade/release.json").read_text())
    if (compatibility["irreversible_migrations"] is not False
            or version_key(compatibility["minimum_version"]) > version_key(version)):
        raise ValueError("Release does not meet the supported upgrade-base contract")
    optional = package["project"]["optional-dependencies"]
    if not set(EXTRAS.split(",")) <= optional.keys():
        raise ValueError("Enterprise build extras are absent")
    return version


def manifest(tag, commit, python_digest, cpp_digest):
    from fabric_shortcut_proxy.updates.releases import validate_manifest

    version = prepare(tag, commit)
    images = {}
    for kind, digest in (("python", python_digest), ("cpp", cpp_digest)):
        if not re.fullmatch(r"sha256:[a-f0-9]{64}", digest):
            raise ValueError("A registry content digest is required")
        images[kind] = {
            "repository": f"ghcr.io/andreas-bersgtedt/fabric-shortcut-proxy-{kind}",
            "digest": digest, "version": version,
        }
    chart_name = f"fabric-shortcut-proxy-{version}.tgz"
    compatibility = json.loads(Path("infra/upgrade/release.json").read_text())
    inventory = json.loads(Path("dist/image-capabilities.json").read_text())
    if (inventory["profile"] not in compatibility["supported_profiles"]
            or sorted(compatibility["modules"]) != inventory["modules"]
            or sorted(compatibility["drivers"]) != inventory["drivers"]):
        raise ValueError("Reviewed compatibility differs from the built image inventory")
    compatibility["modules"] = inventory["modules"]
    compatibility["drivers"] = inventory["drivers"]
    payload = {
        "schema_version": 1, "version": version, "source_commit": commit,
        "chart": {
            "asset": chart_name, "version": version,
            "sha256": hashlib.sha256((Path("dist") / chart_name).read_bytes()).hexdigest(),
        },
        "images": images,
        "compatibility": compatibility,
    }
    validate_manifest(payload, tag)
    Path("dist/fsp-upgrade.json").write_text(
        json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8",
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=("prepare", "manifest", "publish"))
    args = parser.parse_args()
    if os.environ.get("GITHUB_REPOSITORY") != OFFICIAL_REPOSITORY:
        raise ValueError("Publishing is restricted to the official repository")
    tag = os.environ["RELEASE_TAG"]
    commit = os.environ["SOURCE_COMMIT"]
    version = prepare(tag, commit)
    if args.phase == "prepare":
        with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as output:
            output.write(f"version={version}\nextras={EXTRAS}\n")
    elif args.phase == "manifest":
        manifest(tag, commit, os.environ["PYTHON_DIGEST"], os.environ["CPP_DIGEST"])
    else:
        # Refuse overwrites. Existing release contents are never silently replaced.
        prerelease = ["--prerelease"] if "-" in version.split("+", 1)[0] else []
        subprocess.run([
            "gh", "release", "create", tag, "--repo", OFFICIAL_REPOSITORY,
            "--verify-tag", "--title", f"Fabric Shortcut Proxy {version}",
            "--generate-notes", *prerelease, "dist/fsp-upgrade.json",
            f"dist/fabric-shortcut-proxy-{version}.tgz",
        ], check=True)


if __name__ == "__main__":
    main()
