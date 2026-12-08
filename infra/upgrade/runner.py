"""Approved, namespace-scoped, image-only Helm upgrades. No shell execution."""

from __future__ import annotations

import argparse
import copy
import hashlib
import json
import os
import re
import subprocess
import sys
import time
import uuid
from pathlib import Path

import yaml

OFFICIAL_REPOSITORY = "Andreas-bersgtedt/Fabric-Shortcut-Proxy"
SIGNER = f"{OFFICIAL_REPOSITORY}/.github/workflows/fsp-release.yml"
SEMVER = re.compile(
    r"(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)"
    r"(?:-((?:0|[1-9]\d*|\d*[A-Za-z-][0-9A-Za-z-]*)(?:\."
    r"(?:0|[1-9]\d*|\d*[A-Za-z-][0-9A-Za-z-]*))*))?"
    r"(?:\+([0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*))?"
)
LABEL = "app.kubernetes.io/part-of=fabric-shortcut-proxy"
TIMEOUT = "600s"
PYTHON_CONTAINERS = {"manager", "materializer", "catalog", "serving", "seed-user-directory"}
NAMESPACED_KINDS = {
    "Deployment", "StatefulSet", "ConfigMap", "Secret", "ServiceAccount", "Role",
    "RoleBinding", "Service", "PersistentVolumeClaim", "Ingress", "NetworkPolicy",
    "HorizontalPodAutoscaler", "PodDisruptionBudget", "Job", "Certificate",
}


class UpgradeError(RuntimeError):
    pass


OPERATIONAL_ERRORS = (UpgradeError, OSError, subprocess.TimeoutExpired, json.JSONDecodeError)


def version_key(value):
    match = SEMVER.fullmatch(value)
    if not match:
        raise UpgradeError("Version is not strict SemVer")
    major, minor, patch, pre, _ = match.groups()
    identifiers = tuple(
        (0, int(part)) if part.isdigit() else (1, part)
        for part in (pre or "").split(".")
    )
    return int(major), int(minor), int(patch), (1,) if pre is None else (0, identifiers)


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def fingerprint(value):
    return sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode())


def run(argv, *, stdin=None):
    result = subprocess.run(
        argv, input=stdin, capture_output=True, text=True, check=False,
        timeout=1200, shell=False,
    )
    if result.returncode:
        # Helm/kubectl errors can contain rendered credentials. Never echo their output.
        raise UpgradeError(f"{argv[0]} {argv[1]} failed (exit {result.returncode})")
    return result.stdout


def json_run(argv, **kwargs):
    return json.loads(run(argv, **kwargs))


def validate_environment(env):
    operation = env.get("FSP_OPERATION_ID", "")
    try:
        parsed = uuid.UUID(operation)
    except ValueError as exc:
        raise UpgradeError("operation_id must be UUID hex") from exc
    if operation not in (parsed.hex, str(parsed)):
        raise UpgradeError("operation_id must be lowercase UUID hex")
    tag = env.get("FSP_RELEASE_TAG", "")
    if not SEMVER.fullmatch(tag.removeprefix("v")):
        raise UpgradeError("release_tag must be strict SemVer with optional v prefix")
    if not re.fullmatch(r"[a-f0-9]{64}", env.get("FSP_MANIFEST_SHA256", "")):
        raise UpgradeError("manifest_sha256 must be lowercase SHA-256")
    for key in ("FSP_NAMESPACE", "FSP_HELM_RELEASE"):
        value = env.get(key, "")
        maximum = 53 if key == "FSP_HELM_RELEASE" else 63
        if len(value) > maximum or not re.fullmatch(r"[a-z0-9](?:[a-z0-9-]*[a-z0-9])?", value):
            raise UpgradeError(f"{key} must be a protected DNS label")
    revision = env.get("FSP_CONFIGURATION_REVISION", "")
    if not revision or len(revision) > 200 or not re.fullmatch(r"[A-Za-z0-9_.:-]+", revision):
        raise UpgradeError("configuration_revision is missing or malformed")


def normalized_resource(resource):
    resource = copy.deepcopy(resource)

    def clean(value):
        if isinstance(value, dict):
            value.pop("helm.sh/chart", None)
            for child in value.values():
                clean(child)
        elif isinstance(value, list):
            for child in value:
                clean(child)

    clean(resource)
    if resource["kind"] in ("Deployment", "StatefulSet"):
        resource["spec"].pop("replicas", None)
        pod = resource["spec"]["template"]["spec"]
        for container in pod.get("containers", []) + pod.get("initContainers", []):
            if container["name"] in PYTHON_CONTAINERS | {"agent"}:
                container["image"] = "<release-image>"
    return resource


def resources(document):
    result = {}
    for resource in yaml.safe_load_all(document):
        if resource:
            metadata = resource["metadata"]
            key = (resource["kind"], metadata.get("namespace", ""), metadata["name"])
            if key in result:
                raise UpgradeError("Duplicate chart resource")
            result[key] = resource
    return result


class Runner:
    def __init__(self, env=None):
        self.env = dict(os.environ if env is None else env)
        validate_environment(self.env)
        self.operation = self.env["FSP_OPERATION_ID"]
        self.tag = self.env["FSP_RELEASE_TAG"]
        self.namespace = self.env["FSP_NAMESPACE"]
        self.release = self.env["FSP_HELM_RELEASE"]
        self.directory = Path.cwd() / ".fsp-upgrade" / self.operation
        self.state_path = self.directory / "state.json"
        self.state = {}

    def kubectl(self, *args, **kwargs):
        return run(["kubectl", "--namespace", self.namespace, *args], **kwargs)

    def get(self, kind, *args):
        return json.loads(self.kubectl("get", kind, *args, "-o", "json"))

    def helm(self, *args, **kwargs):
        return run(["helm", *args, "--namespace", self.namespace], **kwargs)

    def save(self):
        self.directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        path = self.directory / "state.new"
        path.write_text(json.dumps(self.state, sort_keys=True), encoding="utf-8")
        path.chmod(0o600)
        path.replace(self.state_path)

    def load(self):
        self.state = json.loads(self.state_path.read_text(encoding="utf-8"))
        if self.state["binding"] != self.binding():
            raise UpgradeError("State does not match approved workflow inputs")
        manifest_bytes = (self.directory / "fsp-upgrade.json").read_bytes()
        if sha256(manifest_bytes) != self.env["FSP_MANIFEST_SHA256"]:
            raise UpgradeError("Reviewed manifest changed after preflight")
        self.manifest = json.loads(manifest_bytes)
        self.chart = self.directory / self.manifest["chart"]["asset"]
        if sha256(self.chart.read_bytes()) != self.manifest["chart"]["sha256"]:
            raise UpgradeError("Chart changed after preflight")

    def binding(self):
        return {key: self.env[key] for key in (
            "FSP_OPERATION_ID", "FSP_RELEASE_TAG", "FSP_MANIFEST_SHA256",
            "FSP_CONFIGURATION_REVISION", "FSP_NAMESPACE", "FSP_HELM_RELEASE",
        )}

    def attest(self, subject):
        output = json_run([
            "gh", "attestation", "verify", str(subject), "--repo", OFFICIAL_REPOSITORY,
            "--hostname", "github.com",
            "--signer-workflow", SIGNER, "--source-ref", f"refs/tags/{self.tag}",
            "--source-digest", self.manifest["source_commit"],
            "--deny-self-hosted-runners", "--format", "json",
        ])
        if not isinstance(output, list) or not output:
            raise UpgradeError("Artifact has no verified provenance")

    def download(self):
        from fabric_shortcut_proxy.updates.releases import validate_manifest

        release = json_run([
            "gh", "release", "view", self.tag, "--repo", f"github.com/{OFFICIAL_REPOSITORY}",
            "--json", "tagName,isDraft,assets",
        ])
        if release["isDraft"] or release["tagName"] != self.tag:
            raise UpgradeError("Release is not published under the reviewed tag")
        self.directory.mkdir(mode=0o700, parents=True, exist_ok=False)

        def asset(name):
            if sum(item["name"] == name for item in release["assets"]) != 1:
                raise UpgradeError("Required official release asset is absent or ambiguous")
            run(["gh", "release", "download", self.tag, "--repo", f"github.com/{OFFICIAL_REPOSITORY}",
                 "--pattern", name, "--dir", str(self.directory)])
            return self.directory / name

        raw = asset("fsp-upgrade.json").read_bytes()
        if sha256(raw) != self.env["FSP_MANIFEST_SHA256"]:
            raise UpgradeError("Manifest does not match reviewed SHA-256")
        try:
            self.manifest = validate_manifest(json.loads(raw), self.tag)
        except ValueError as exc:
            raise UpgradeError("Official manifest validation failed") from exc
        source = json_run(["gh", "api", "--hostname", "github.com",
                           f"repos/{OFFICIAL_REPOSITORY}/commits/{self.tag}"])
        if source["sha"] != self.manifest["source_commit"]:
            raise UpgradeError("Release tag does not resolve to manifest source commit")
        self.attest(self.directory / "fsp-upgrade.json")
        self.chart = asset(self.manifest["chart"]["asset"])
        if sha256(self.chart.read_bytes()) != self.manifest["chart"]["sha256"]:
            raise UpgradeError("Chart SHA-256 mismatch")
        self.attest(self.chart)
        for image in self.manifest["images"].values():
            self.attest(f"oci://{image['repository']}@{image['digest']}")
        chart = yaml.safe_load(self.helm("show", "chart", str(self.chart)))
        version = self.manifest["version"].removeprefix("v")
        if (chart["name"] != "fabric-shortcut-proxy"
                or chart["version"] != version or chart["appVersion"] != version):
            raise UpgradeError("Chart/package/release versions do not match")
        if self.manifest["compatibility"]["irreversible_migrations"] is not False:
            raise UpgradeError("Irreversible migrations are not supported")

    def hook(self, command):
        context = {
            "operation_id": self.operation, "release_tag": self.tag,
            "manifest_sha256": self.env["FSP_MANIFEST_SHA256"],
            "configuration_revision": self.env["FSP_CONFIGURATION_REVISION"],
            "manifest": self.manifest,
        }
        if command == "recover-verify":
            context["recovery"] = {
                "expected_version": self.state["installed_version"],
                "helm_revision": self.state["revision"],
                "materializer_replicas": self.state["replicas"],
            }
        self.kubectl(
            "exec", "-i", "deployment/fsp-manager", "--",
            "python", "-m", "fabric_shortcut_proxy.updates.preflight", command,
            "--operation-id", self.operation, stdin=json.dumps(context),
        )

    def history(self):
        history = json.loads(self.helm("history", self.release, "-o", "json"))
        current = max(history, key=lambda item: int(item["revision"]))
        if current["status"] != "deployed":
            raise UpgradeError("Helm release must have a deployed latest revision")
        return current

    def values(self):
        return json.loads(self.helm("get", "values", self.release, "--all", "-o", "json"))

    def overrides(self):
        result = []
        for kind in ("python", "cpp"):
            for key in ("repository", "digest"):
                result += ["--set-string", f"images.{kind}.{key}={self.manifest['images'][kind][key]}"]
        return result

    def snapshot(self):
        result = {}
        for kind in ("persistentvolumeclaims", "secrets", "configmaps", "serviceaccounts"):
            for item in self.get(kind)["items"]:
                metadata = item["metadata"]
                if kind == "secrets" and item.get("type") == "helm.sh/release.v1":
                    continue
                if kind == "configmaps" and metadata["name"] == "kube-root-ca.crt":
                    continue
                key = f"{kind}/{metadata['name']}"
                result[key] = fingerprint({
                    "uid": metadata["uid"], "spec": item.get("spec"),
                    "data": item.get("data"), "binaryData": item.get("binaryData"),
                    "type": item.get("type"), "immutable": item.get("immutable"),
                    "annotations": metadata.get("annotations", {}),
                    "secrets": item.get("secrets"),
                    "imagePullSecrets": item.get("imagePullSecrets"),
                })
        for kind in ("deployments", "statefulsets"):
            for item in self.get(kind, "-l", LABEL)["items"]:
                result[f"{kind}/{item['metadata']['name']}"] = fingerprint({
                    "uid": item["metadata"]["uid"],
                    "pod": normalized_resource(item)["spec"]["template"],
                })
        return result

    def workload_images(self):
        result = {}
        for kind in ("deployments", "statefulsets"):
            for item in self.get(kind, "-l", LABEL)["items"]:
                pod = item["spec"]["template"]["spec"]
                result[f"{kind}/{item['metadata']['name']}"] = {
                    container["name"]: container["image"]
                    for container in pod.get("containers", []) + pod.get("initContainers", [])
                }
        return result

    def check_chart(self, values):
        previous = resources(self.helm("get", "manifest", self.release))
        rendered = resources(self.helm(
            "template", self.release, str(self.chart), "--is-upgrade",
            "--values", "-", *self.overrides(), stdin=json.dumps(values),
        ))
        if previous.keys() != rendered.keys():
            raise UpgradeError("Image-only upgrade cannot add or remove chart resources")
        for key in previous:
            if normalized_resource(previous[key]) != normalized_resource(rendered[key]):
                raise UpgradeError(f"Chart changes non-image configuration: {key[0]}/{key[2]}")
            namespace = key[1]
            if namespace and namespace != self.namespace:
                raise UpgradeError("Chart resource escapes protected namespace")
            if key[0] not in NAMESPACED_KINDS:
                raise UpgradeError("Release contains an unsupported or cluster-scoped resource")
            if key[0] in ("Deployment", "StatefulSet"):
                pod = rendered[key]["spec"]["template"]["spec"]
                for container in pod.get("containers", []) + pod.get("initContainers", []):
                    if container["name"] in PYTHON_CONTAINERS | {"agent"}:
                        kind = "cpp" if container["name"] == "agent" else "python"
                        image = self.manifest["images"][kind]
                        if container["image"] != f"{image['repository']}@{image['digest']}":
                            raise UpgradeError("Rendered chart does not use approved image digests")

    def preflight(self):
        self.download()
        current = self.history()
        target = self.manifest["version"].removeprefix("v")
        installed = current["app_version"]
        if version_key(target) <= version_key(installed):
            raise UpgradeError("Same-version upgrades and downgrades are not allowed")
        minimum = self.manifest["compatibility"]["minimum_version"].removeprefix("v")
        if version_key(installed) < version_key(minimum):
            raise UpgradeError("Installed version is below the release compatibility minimum")
        values = self.values()
        if values["namespace"]["name"] != self.namespace or values["namespace"]["create"]:
            raise UpgradeError("Existing release must use a pre-created protected namespace")
        if values["materializer"].get("autoscaling", {}).get("enabled"):
            raise UpgradeError("Disable materializer autoscaling before a controlled upgrade")
        replicas = self.get("statefulset", "fsp-materializer")["spec"]["replicas"]
        if replicas != values["materializer"]["replicas"] or replicas < 1:
            raise UpgradeError("Materializer replica drift or zero replicas; reconcile before upgrade")
        saved = json.loads(self.helm("get", "values", self.release, "-o", "json")) or {}
        self.check_chart(saved)
        self.hook("validate")
        self.state = {
            "binding": self.binding(), "revision": int(current["revision"]),
            "installed_version": installed,
            "replicas": replicas, "values_hash": fingerprint(values),
            "snapshot": self.snapshot(), "mutation_started": False,
            "previous_images": self.workload_images(),
            "helm_attempted": False, "verified": False, "recovered": False,
        }
        self.save()

    def deploy(self):
        self.load()
        if self.state["mutation_started"]:
            raise UpgradeError("Deployment phase cannot be replayed")
        if (int(self.history()["revision"]) != self.state["revision"]
                or fingerprint(self.values()) != self.state["values_hash"]
                or self.snapshot() != self.state["snapshot"]
                or self.workload_images() != self.state["previous_images"]
                or self.get("statefulset", "fsp-materializer")["spec"]["replicas"]
                != self.state["replicas"]):
            raise UpgradeError("Deployment changed after preflight")
        self.hook("validate")
        # Persist before quiescing: failures in drain/scale/wait also need recovery.
        self.state["mutation_started"] = True
        self.save()
        self.hook("quiesce")
        self.scale(0)
        self.wait_materializers_stopped()
        self.hook("barrier")
        self.state["helm_attempted"] = True
        self.save()
        self.helm(
            "upgrade", self.release, str(self.chart), "--reset-then-reuse-values",
            *self.overrides(), "--no-hooks", "--atomic", "--wait", "--wait-for-jobs", "--timeout", TIMEOUT,
        )
        # Helm restores the saved desired count. Never manufacture values from examples.
        if self.get("statefulset", "fsp-materializer")["spec"]["replicas"] != self.state["replicas"]:
            raise UpgradeError("Helm did not restore original materializer replicas")

    def wait_materializers_stopped(self):
        deadline = time.monotonic() + 600
        while self.get("pods", "-l", "app.kubernetes.io/name=fsp-materializer")["items"]:
            if time.monotonic() >= deadline:
                raise UpgradeError("Materializer pods did not terminate")
            time.sleep(2)

    def ready(self, *, recovery=False):
        baseline = self.state["previous_images"]
        if self.workload_images().keys() != baseline.keys():
            raise UpgradeError("Workload inventory changed")

        def expected_image(key, name):
            if recovery or name == "nginx":
                return baseline[key][name]
            image = self.manifest["images"]["cpp" if name == "agent" else "python"]
            return f"{image['repository']}@{image['digest']}"

        for kind in ("deployments", "statefulsets"):
            for item in self.get(kind, "-l", LABEL)["items"]:
                name = item["metadata"]["name"]
                self.kubectl("rollout", "status", f"{kind}/{name}", "--timeout", TIMEOUT)
                item = self.get(kind, name)
                pod = item["spec"]["template"]["spec"]
                key = f"{kind}/{name}"
                for container in pod.get("containers", []) + pod.get("initContainers", []):
                    if container["image"] != expected_image(key, container["name"]):
                        raise UpgradeError(f"Workload image mismatch: {name}")
                pods = self.get("pods", "-l", f"app.kubernetes.io/name={name}")["items"]
                desired = item["spec"].get("replicas", 1)
                if len(pods) != desired:
                    raise UpgradeError(f"Workload pod count mismatch: {name}")
                for child in pods:
                    statuses = child.get("status", {}).get("containerStatuses", [])
                    if child.get("metadata", {}).get("deletionTimestamp") or not statuses:
                        raise UpgradeError(f"Workload pod is not ready: {name}")
                    if not all(status["ready"] for status in statuses):
                        raise UpgradeError(f"Workload container is not ready: {name}")
                    if {status["name"] for status in statuses} != {
                        container["name"] for container in child["spec"]["containers"]
                    }:
                        raise UpgradeError(f"Workload container status is incomplete: {name}")
                    for container in child["spec"]["containers"]:
                        if container["image"] != expected_image(key, container["name"]):
                            raise UpgradeError(f"Running pod image mismatch: {name}")

    def verify(self):
        self.load()
        if not self.state["helm_attempted"] or self.state["recovered"]:
            raise UpgradeError("No deployment is awaiting verification")
        if self.get("statefulset", "fsp-materializer")["spec"]["replicas"] != self.state["replicas"]:
            raise UpgradeError("Materializer replica count changed during verification")
        self.ready()
        if self.snapshot() != self.state["snapshot"]:
            raise UpgradeError("UID/PVC/Secret/identity/configuration preservation check failed")
        self.hook("verify")
        self.state["verified"] = True
        self.save()

    def scale(self, replicas):
        self.kubectl("scale", "statefulset/fsp-materializer", f"--replicas={replicas}")

    def recover(self):
        self.load()
        if not self.state["mutation_started"] or self.state["verified"] or self.state["recovered"]:
            return False
        errors = []
        self.state["recovery_freshness_barrier"] = False
        self.state["recovered"] = False
        self.save()
        try:
            # A failed drain or atomic rollout can leave workers at either version.
            # Establish a new barrier while no materializer pods exist.
            self.hook("quiesce")
            self.scale(0)
            self.wait_materializers_stopped()
            self.hook("barrier")
            self.state["recovery_freshness_barrier"] = True
            self.save()
        except OPERATIONAL_ERRORS:
            errors.append("Recovery drain/generation barrier failed")
        if self.state["helm_attempted"]:
            try:
                # --atomic may already have rolled back; explicit rollback pins the known revision.
                self.helm("rollback", self.release, str(self.state["revision"]),
                          "--no-hooks", "--wait", "--wait-for-jobs", "--timeout", TIMEOUT)
                if self.workload_images() != self.state["previous_images"]:
                    raise UpgradeError("Rollback did not restore previous images")
            except OPERATIONAL_ERRORS:
                errors.append("Helm rollback failed")
        try:
            self.scale(self.state["replicas"])
            if self.get("statefulset", "fsp-materializer")["spec"]["replicas"] != self.state["replicas"]:
                raise UpgradeError("Replica restoration did not persist")
        except OPERATIONAL_ERRORS:
            errors.append("Materializer replica restoration failed")
        try:
            self.ready(recovery=True)
        except OPERATIONAL_ERRORS:
            errors.append("Restored workload readiness/image verification failed")
        try:
            if self.snapshot() != self.state["snapshot"]:
                errors.append("Preservation check failed after recovery")
        except OPERATIONAL_ERRORS:
            errors.append("Preservation check unavailable after recovery")
        try:
            # Target-version verification is not sufficient after restoring the base.
            self.hook("recover-verify")
        except OPERATIONAL_ERRORS:
            errors.append("Recovery configuration/key/fleet/freshness verification failed")
        self.state["recovery_errors"] = errors
        self.state["recovered"] = not errors
        self.save()
        if errors:
            raise UpgradeError("; ".join(errors))
        return True


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=("preflight", "deploy", "verify", "recover"))
    args = parser.parse_args(argv)
    try:
        runner = Runner()
        if args.phase == "recover" and not runner.state_path.exists():
            raise UpgradeError("No persisted baseline; automatic recovery cannot be verified")
        result = getattr(runner, args.phase)()
        if args.phase == "recover" and result is False:
            print("Upgrade recovery skipped; no new recovery was performed")
            return 0
    except (*OPERATIONAL_ERRORS, yaml.YAMLError) as exc:
        # Do not expose subprocess output, Helm values, app responses, or secrets.
        message = str(exc) if isinstance(exc, UpgradeError) else type(exc).__name__
        print(f"Upgrade {args.phase} failed: {message}", file=sys.stderr)
        return 1
    print(f"Upgrade {args.phase} completed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
