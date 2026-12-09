"""Subprocess-level coverage for the scoped upgrade and release gates."""

import copy
import importlib.util
import json
import shutil
import subprocess
import threading
import tomllib
import uuid
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location("fsp_upgrade_runner", ROOT / "infra/upgrade/runner.py")
runner = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(runner)


def manifest():
    return {
        "schema_version": 1, "version": "3.2.6", "source_commit": "a" * 40,
        "chart": {"asset": "fabric-shortcut-proxy-3.2.6.tgz",
                  "sha256": runner.sha256(b"chart"), "version": "3.2.6"},
        "images": {
            kind: {"repository": f"ghcr.io/andreas-bersgtedt/fabric-shortcut-proxy-{kind}",
                   "digest": "sha256:" + digit * 64, "version": "3.2.6"}
            for kind, digit in (("python", "b"), ("cpp", "c"))
        },
        "compatibility": {
            "minimum_version": "3.2.5", "configuration_schema": 1,
            "supported_profiles": ["enterprise"], "modules": ["credentials"],
            "drivers": ["sqlite"], "irreversible_migrations": False,
            "migrations": "None", "rollback": "Helm rollback", "disruption": "Rolling restart",
        },
    }


def workload(kind, name, container, replicas):
    return {
        "apiVersion": "apps/v1", "kind": kind,
        "metadata": {"name": name, "namespace": "fsp",
                     "labels": {"app.kubernetes.io/part-of": "fabric-shortcut-proxy"}},
        "spec": {
            "replicas": replicas,
            "template": {
                "metadata": {"labels": {"app.kubernetes.io/name": name}},
                "spec": {"serviceAccountName": "fsp-workload",
                         "containers": [{"name": container, "image": f"legacy/{container}:3.2.5",
                                         "envFrom": [{"secretRef": {"name": "fsp-source"}}]}]},
            },
        },
    }


class Cluster:
    def __init__(self):
        self.payload = manifest()
        self.calls = []
        self.current_version = "3.2.5"
        self.revision = 8
        self.values = {
            "namespace": {"name": "fsp", "create": False},
            "materializer": {"replicas": 2, "autoscaling": {"enabled": False}},
            "sourceSecret": {"name": "fsp-source"},
            "workloadIdentity": {"enabled": True, "clientId": "preserve-me"},
            "images": {kind: {"repository": f"legacy/{kind}", "tag": "3.2.5", "digest": ""}
                       for kind in ("python", "cpp")},
        }
        self.old = [
            workload("Deployment", "fsp-manager", "manager", 1),
            workload("Deployment", "fsp-cpp-agent", "agent", 1),
            workload("StatefulSet", "fsp-materializer", "materializer", 2),
        ]
        self.live = copy.deepcopy(self.old)
        self.fixed = {
            "persistentvolumeclaims": [
                {"kind": "PersistentVolumeClaim", "metadata": {"name": "fsp-artifacts", "uid": "pvc"},
                 "spec": {"volumeName": "existing-volume", "storageClassName": "retain"}}],
            "secrets": [
                {"metadata": {"name": "fsp-source", "uid": "secret"},
                 "type": "Opaque", "data": {"credential": "not-logged"}},
                {"metadata": {"name": "sh.helm.release.v1.fsp.v8", "uid": "helm"},
                 "type": "helm.sh/release.v1", "data": {"release": "revision"}}],
            "configmaps": [{"metadata": {"name": "fsp-common", "uid": "config"},
                            "data": {"unchanged": "yes"}}],
            "serviceaccounts": [{"metadata": {
                "name": "fsp-workload", "uid": "identity",
                "annotations": {"azure.workload.identity/client-id": "preserve-me"}}}],
        }
        self.fail = None
        self.no_attestations = False
        self.bad_chart_version = False
        self.bad_render = False
        self.bad_rollout = False
        self.rollback_failed = False
        self.baseline_captured = False
        self.configuration_keys_preserved = True
        self.barrier_generation = 0
        self.fleet_generation = 0
        self.stale_snapshot = False
        self.unready_workload = None
        self.replica_restore_drift = False

    def approved_bytes(self):
        return json.dumps(self.payload).encode()

    def desired(self):
        return next(item for item in self.live if item["kind"] == "StatefulSet")["spec"]["replicas"]

    def target(self):
        result = copy.deepcopy(self.old)
        for item in result:
            for container in item["spec"]["template"]["spec"]["containers"]:
                kind = "cpp" if container["name"] == "agent" else "python"
                image = self.payload["images"][kind]
                container["image"] = f"{image['repository']}@{image['digest']}"
        if self.bad_render:
            result[0]["spec"]["template"]["spec"]["serviceAccountName"] = "changed-identity"
        return result

    def execute(self, argv, **kwargs):
        assert kwargs["shell"] is False
        self.calls.append((argv, kwargs))
        failure = False
        output = ""
        if argv[0] == "gh":
            if argv[1:3] == ["release", "view"]:
                output = {"tagName": "v3.2.6", "isDraft": False, "assets": [
                    {"name": "fsp-upgrade.json"}, {"name": self.payload["chart"]["asset"]},
                ]}
            elif argv[1:3] == ["release", "download"]:
                name = argv[argv.index("--pattern") + 1]
                directory = Path(argv[argv.index("--dir") + 1])
                (directory / name).write_bytes(self.approved_bytes() if name.endswith(".json") else b"chart")
            elif argv[1] == "api":
                output = {"sha": "a" * 40}
            else:
                failure = self.fail == "attest"
                output = [] if self.no_attestations else [{"verificationResult": {"verified": True}}]
        elif argv[0] == "helm":
            args = argv[1:-2]
            command = args[0]
            if args[:2] == ["show", "chart"]:
                output = yaml.safe_dump({
                    "name": "fabric-shortcut-proxy", "version": "0.0.0" if self.bad_chart_version else "3.2.6",
                    "appVersion": "3.2.6",
                })
            elif command == "history":
                output = [{"revision": self.revision, "status": "deployed",
                           "app_version": self.current_version}]
            elif args[:2] == ["get", "values"]:
                output = self.values
            elif args[:2] == ["get", "manifest"]:
                output = yaml.safe_dump_all(self.old)
            elif command == "template":
                output = yaml.safe_dump_all(self.target())
            elif command == "upgrade":
                failure = self.fail == "upgrade"
                if not failure:
                    self.live = self.target()
                    self.revision += 1
                    self.current_version = self.payload["version"]
                    self.fleet_generation = self.barrier_generation
            elif command == "rollback":
                failure = self.rollback_failed
                if not failure:
                    self.live = copy.deepcopy(self.old)
                    self.current_version = "3.2.5"
                    if not self.stale_snapshot:
                        self.fleet_generation = self.barrier_generation
            else:
                raise AssertionError(argv)
        elif argv[0] == "kubectl":
            assert argv[1:3] == ["--namespace", "fsp"]
            args = argv[3:]
            if args[0] == "exec":
                command = args[-3]
                context = json.loads(kwargs["input"])
                assert context["configuration_revision"] == "config-7"
                failure = self.fail == command
                if command == "validate" and not failure:
                    self.baseline_captured = True
                elif command == "barrier" and not failure:
                    assert self.desired() == 0
                    self.barrier_generation += 1
                elif command == "recover-verify" and not failure:
                    failure = not (
                        self.baseline_captured and self.configuration_keys_preserved
                        and self.current_version == context["recovery"]["expected_version"]
                        and self.fleet_generation == self.barrier_generation > 0
                    )
            elif args[0] == "scale":
                replicas = int(args[-1].split("=")[1])
                actual = 1 if replicas > 0 and self.replica_restore_drift else replicas
                next(item for item in self.live if item["kind"] == "StatefulSet")["spec"]["replicas"] = actual
                if actual > 0 and not self.stale_snapshot:
                    self.fleet_generation = self.barrier_generation
                failure = self.fail == "scale" and replicas == 0
            elif args[:2] == ["rollout", "status"]:
                failure = self.bad_rollout
            elif args[0] == "get":
                kind = args[1]
                if kind in self.fixed:
                    output = {"items": self.fixed[kind]}
                elif kind == "pods":
                    failure = self.fail == "pods"
                    label = args[args.index("-l") + 1]
                    name = label.split("=")[1]
                    item = next(item for item in self.live if item["metadata"]["name"] == name)
                    output = {"items": [
                        {"metadata": {"name": f"{name}-{index}"},
                         "spec": item["spec"]["template"]["spec"],
                         "status": {"containerStatuses": [
                             {"name": container["name"], "ready": name != self.unready_workload}
                             for container in item["spec"]["template"]["spec"]["containers"]
                         ]}}
                        for index in range(item["spec"]["replicas"])
                    ]}
                else:
                    items = [
                        dict(copy.deepcopy(item), metadata={**item["metadata"], "uid": item["metadata"]["name"]})
                        for item in self.live
                        if item["kind"].lower() in (kind, kind.removesuffix("s"))
                    ]
                    if len(args) > 2 and not args[2].startswith("-"):
                        items = [item for item in items if item["metadata"]["name"] == args[2]]
                    output = items[0] if "-l" not in args else {"items": items}
            else:
                raise AssertionError(argv)
        else:
            raise AssertionError(argv)
        if not isinstance(output, str):
            output = json.dumps(output)
        return subprocess.CompletedProcess(argv, 1 if failure else 0, stdout=output, stderr="SECRET")

    def mutations(self):
        return [argv for argv, _ in self.calls if
                (argv[0] == "helm" and argv[1] in ("upgrade", "rollback"))
                or (argv[0] == "kubectl" and argv[3] == "scale")
                or (argv[0] == "kubectl" and argv[3] == "exec" and argv[-3] != "validate")]


@pytest.fixture
def cluster(monkeypatch):
    # Keep test state in the repository, not the machine's shared temporary directory.
    directory = ROOT / f".upgrade-runner-test-{uuid.uuid4().hex}"
    directory.mkdir(parents=True)
    monkeypatch.chdir(directory)
    model = Cluster()
    monkeypatch.setattr(runner.subprocess, "run", model.execute)
    monkeypatch.setattr(runner.time, "sleep", lambda _: None)
    replace = Path.replace

    def replace_after_indexer_releases_file(path, target):
        for attempt in range(100):
            try:
                return replace(path, target)
            except PermissionError:
                if attempt == 99:
                    raise
                threading.Event().wait(0.05)

    # Windows workspace indexing can briefly hold the closed state file open.
    monkeypatch.setattr(Path, "replace", replace_after_indexer_releases_file)
    yield model
    monkeypatch.chdir(ROOT)
    for attempt in range(100):
        try:
            shutil.rmtree(directory)
            break
        except PermissionError:
            if attempt == 99:
                raise
            threading.Event().wait(0.05)


def instance(cluster, **changes):
    env = {
        "FSP_OPERATION_ID": "0123456789abcdef0123456789abcdef", "FSP_RELEASE_TAG": "v3.2.6",
        "FSP_MANIFEST_SHA256": runner.sha256(cluster.approved_bytes()),
        "FSP_CONFIGURATION_REVISION": "config-7", "FSP_NAMESPACE": "fsp", "FSP_HELM_RELEASE": "fsp",
    }
    return runner.Runner({**env, **changes})


@pytest.mark.parametrize("failure", [
    "hash", "provenance", "absent-provenance", "chart-hash", "chart-version", "source",
    "manifest-version", "same-version", "downgrade", "minimum-version", "identity",
    "irreversible", "profile", "replica-drift", "autoscaling",
])
def test_preflight_rejects_before_mutation(cluster, failure):
    changes = {}
    if failure == "hash":
        changes["FSP_MANIFEST_SHA256"] = "0" * 64
    elif failure == "provenance":
        cluster.fail = "attest"
    elif failure == "absent-provenance":
        cluster.no_attestations = True
    elif failure == "chart-hash":
        cluster.payload["chart"]["sha256"] = "0" * 64
    elif failure == "chart-version":
        cluster.bad_chart_version = True
    elif failure == "source":
        cluster.payload["source_commit"] = "d" * 40
    elif failure == "manifest-version":
        cluster.payload["images"]["cpp"]["version"] = "3.2.4"
    elif failure == "same-version":
        cluster.current_version = "3.2.6"
    elif failure == "downgrade":
        cluster.current_version = "3.3.0"
    elif failure == "minimum-version":
        cluster.current_version = "3.2.4"
    elif failure == "identity":
        cluster.bad_render = True
    elif failure == "irreversible":
        cluster.payload["compatibility"]["irreversible_migrations"] = True
    elif failure == "profile":
        cluster.fail = "validate"
    elif failure == "replica-drift":
        cluster.values["materializer"]["replicas"] = 3
    elif failure == "autoscaling":
        cluster.values["materializer"]["autoscaling"]["enabled"] = True
    with pytest.raises((runner.UpgradeError, ValueError)):
        instance(cluster, **changes).preflight()
    assert not cluster.mutations()


def test_success_preserves_values_identity_and_pinned_images(cluster):
    upgrade = instance(cluster)
    original = copy.deepcopy(cluster.values)
    upgrade.preflight()
    upgrade.deploy()
    upgrade.verify()
    assert upgrade.state["verified"] is True
    assert cluster.values == original
    assert cluster.desired() == 2
    command = next(argv for argv, _ in cluster.calls if argv[:2] == ["helm", "upgrade"])
    assert "--reset-then-reuse-values" in command
    assert "--atomic" in command
    assert "--values" not in command and "--reuse-values" not in command
    overrides = [command[index + 1] for index, value in enumerate(command) if value == "--set-string"]
    assert sorted(overrides) == sorted(
        f"images.{kind}.{key}={cluster.payload['images'][kind][key]}"
        for kind in ("python", "cpp") for key in ("repository", "digest")
    )
    phases = [argv[-3] for argv, _ in cluster.calls if argv[0] == "kubectl" and argv[3] == "exec"]
    assert phases == ["validate", "validate", "quiesce", "barrier", "verify"]
    attestations = [argv for argv, _ in cluster.calls if argv[:3] == ["gh", "attestation", "verify"]]
    assert len(attestations) == 4
    assert all("--source-ref" in argv and "--source-digest" in argv and
               "--signer-workflow" in argv and "--deny-self-hosted-runners" in argv
               for argv in attestations)
    barrier = next(index for index, (argv, _) in enumerate(cluster.calls)
                   if argv[0] == "kubectl" and argv[-3] == "barrier")
    assert any(argv[0] == "kubectl" and "--replicas=0" in argv
               for argv, _ in cluster.calls[:barrier])
    assert not any(word in ("uninstall", "--force", "delete") for argv, _ in cluster.calls for word in argv)


@pytest.mark.parametrize("phase", ["quiesce", "scale", "pods", "barrier", "upgrade", "verify"])
def test_failures_restore_replicas_and_rollback_when_helm_attempted(cluster, phase):
    upgrade = instance(cluster)
    upgrade.preflight()
    cluster.fail = phase
    with pytest.raises(runner.UpgradeError):
        upgrade.deploy()
        upgrade.verify()
    cluster.fail = None
    upgrade.recover()
    assert cluster.desired() == 2
    assert upgrade.state["recovered"] is True
    assert upgrade.state["verified"] is False
    assert upgrade.state["recovery_freshness_barrier"] is True
    assert cluster.fleet_generation == cluster.barrier_generation > 0
    checks = [(argv, options) for argv, options in cluster.calls
              if argv[0] == "kubectl" and argv[3] == "exec" and argv[-3] == "recover-verify"]
    assert len(checks) == 1
    assert json.loads(checks[0][1]["input"])["recovery"]["expected_version"] == "3.2.5"
    rollbacks = [argv for argv, _ in cluster.calls if argv[:2] == ["helm", "rollback"]]
    assert bool(rollbacks) == (phase in ("upgrade", "verify"))
    if rollbacks:
        assert rollbacks[0][3] == "8"


def test_rollback_failure_is_not_reported_as_success(cluster):
    upgrade = instance(cluster)
    upgrade.preflight()
    cluster.fail = "upgrade"
    with pytest.raises(runner.UpgradeError):
        upgrade.deploy()
    cluster.rollback_failed = True
    with pytest.raises(runner.UpgradeError, match="rollback failed"):
        upgrade.recover()
    assert cluster.desired() == 2
    assert upgrade.state["recovered"] is False
    assert upgrade.state["recovery_errors"] == ["Helm rollback failed"]


@pytest.mark.parametrize("failure", [
    OSError("sensitive diagnostic"),
    subprocess.TimeoutExpired(["kubectl", "sensitive argument"], 600),
    json.JSONDecodeError("sensitive diagnostic", "sensitive document", 0),
])
def test_expected_operational_failures_preserve_best_effort_replica_restoration(cluster, monkeypatch, failure):
    upgrade = instance(cluster)
    upgrade.preflight()
    cluster.fail = "upgrade"
    with pytest.raises(runner.UpgradeError):
        upgrade.deploy()
    hook = upgrade.hook

    def unavailable_drain(command):
        if command == "quiesce":
            raise failure
        hook(command)

    monkeypatch.setattr(upgrade, "hook", unavailable_drain)
    with pytest.raises(runner.UpgradeError, match="Recovery drain/generation barrier failed") as error:
        upgrade.recover()
    assert cluster.desired() == 2
    assert upgrade.state["recovered"] is False
    assert "sensitive" not in str(error.value)
    assert any(argv[:2] == ["helm", "rollback"] for argv, _ in cluster.calls)


def test_unexpected_programming_exceptions_are_not_hidden_by_recovery_or_cli(cluster, monkeypatch):
    upgrade = instance(cluster)
    upgrade.preflight()
    cluster.fail = "upgrade"
    with pytest.raises(runner.UpgradeError):
        upgrade.deploy()

    def programming_error(command):
        raise RuntimeError("Unexpected programming defect")

    monkeypatch.setattr(upgrade, "hook", programming_error)
    monkeypatch.setattr(runner, "Runner", lambda: upgrade)
    with pytest.raises(RuntimeError, match="Unexpected programming defect"):
        runner.main(["recover"])


@pytest.mark.parametrize("mismatch", ["image", "ready", "pvc", "secret", "identity"])
def test_health_mismatch_fails_and_attempts_recovery(cluster, mismatch):
    upgrade = instance(cluster)
    upgrade.preflight()
    upgrade.deploy()
    if mismatch == "image":
        cluster.live[0]["spec"]["template"]["spec"]["containers"][0]["image"] = "unreviewed:latest"
    elif mismatch == "ready":
        cluster.bad_rollout = True
    elif mismatch == "pvc":
        cluster.fixed["persistentvolumeclaims"][0]["metadata"]["uid"] = "replaced"
    elif mismatch == "secret":
        cluster.fixed["secrets"][0]["data"]["credential"] = "changed"
    else:
        cluster.fixed["serviceaccounts"][0]["metadata"]["annotations"]["azure.workload.identity/client-id"] = "changed"
    with pytest.raises(runner.UpgradeError):
        upgrade.verify()
    cluster.bad_rollout = False
    if mismatch in ("pvc", "secret", "identity"):
        with pytest.raises(runner.UpgradeError, match="Preservation"):
            upgrade.recover()
    else:
        upgrade.recover()
    assert any(argv[:2] == ["helm", "rollback"] for argv, _ in cluster.calls)


def test_values_drift_after_preflight_does_not_quiesce(cluster):
    upgrade = instance(cluster)
    upgrade.preflight()
    cluster.values["workloadIdentity"]["clientId"] = "changed"
    with pytest.raises(runner.UpgradeError, match="changed after preflight"):
        upgrade.deploy()
    assert not cluster.mutations()


@pytest.mark.parametrize("failure", ["manager-readiness", "keys", "freshness", "baseline", "barrier", "replicas"])
def test_recovery_never_claims_success_without_full_baseline_and_freshness_checks(cluster, failure):
    upgrade = instance(cluster)
    upgrade.preflight()
    cluster.fail = "upgrade"
    with pytest.raises(runner.UpgradeError):
        upgrade.deploy()
    cluster.fail = None
    if failure == "manager-readiness":
        cluster.unready_workload = "fsp-manager"
    elif failure == "keys":
        cluster.configuration_keys_preserved = False
    elif failure == "freshness":
        cluster.stale_snapshot = True
    elif failure == "baseline":
        cluster.baseline_captured = False
    elif failure == "barrier":
        cluster.fail = "barrier"
    elif failure == "replicas":
        cluster.replica_restore_drift = True
    with pytest.raises(runner.UpgradeError):
        upgrade.recover()
    assert upgrade.state["recovered"] is False
    assert upgrade.state["recovery_errors"]
    if failure == "freshness":
        assert cluster.fleet_generation < cluster.barrier_generation
    if failure != "replicas":
        assert cluster.desired() == 2


@pytest.mark.parametrize("failure", ["validate", "snapshot"])
def test_failure_before_persisted_baseline_is_nonmutating_and_cannot_claim_recovery(
    cluster, monkeypatch, capsys, failure,
):
    upgrade = instance(cluster)
    if failure == "validate":
        cluster.fail = "validate"
    else:
        def unavailable():
            raise runner.UpgradeError("Baseline capture unavailable")
        monkeypatch.setattr(upgrade, "snapshot", unavailable)
    with pytest.raises(runner.UpgradeError):
        upgrade.preflight()
    assert not upgrade.state_path.exists()
    assert not cluster.mutations()
    for key, value in upgrade.env.items():
        monkeypatch.setenv(key, value)
    assert runner.main(["recover"]) == 1
    assert "No persisted baseline" in capsys.readouterr().err
    assert not cluster.mutations()


def test_image_drift_after_baseline_cannot_start_deployment(cluster):
    upgrade = instance(cluster)
    upgrade.preflight()
    cluster.live[0]["spec"]["template"]["spec"]["containers"][0]["image"] = "unreviewed:latest"
    with pytest.raises(runner.UpgradeError, match="changed after preflight"):
        upgrade.deploy()
    assert not cluster.mutations()


@pytest.mark.parametrize("field,value", [
    ("FSP_NAMESPACE", "other; kubectl delete"), ("FSP_NAMESPACE", "../other"),
    ("FSP_HELM_RELEASE", "--all"), ("FSP_OPERATION_ID", "../../state"),
    ("FSP_RELEASE_TAG", "https://evil/release"), ("FSP_RELEASE_TAG", "v03.2.6"),
    ("FSP_RELEASE_TAG", "v3.2.6-01"), ("FSP_MANIFEST_SHA256", "$(curl evil)"),
    ("FSP_CONFIGURATION_REVISION", "x\nrun: evil"),
])
def test_rejects_untrusted_inputs_without_subprocess(cluster, field, value):
    with pytest.raises(runner.UpgradeError):
        instance(cluster, **{field: value})
    assert not cluster.calls


def test_semver_ordering_and_build_metadata_do_not_enable_downgrade():
    ordered = ["1.0.0-alpha", "1.0.0-alpha.1", "1.0.0-beta.2", "1.0.0-beta.11", "1.0.0-rc.1", "1.0.0"]
    assert sorted(ordered[::2] + ordered[1::2], key=runner.version_key) == ordered
    assert runner.version_key("1.0.0+build.2") == runner.version_key("1.0.0+build.1")


def test_workflow_structure_preserves_approval_and_fixed_destination():
    workflow = yaml.load((ROOT / ".github/workflows/fsp-upgrade.yml").read_text(), Loader=yaml.BaseLoader)
    dispatch = workflow["on"]["workflow_dispatch"]
    assert set(dispatch["inputs"]) == {
        "operation_id", "release_tag", "manifest_sha256", "configuration_revision",
    }
    assert workflow["run-name"] == "FSP upgrade ${{ inputs.operation_id }}"
    job = workflow["jobs"]["upgrade"]
    assert job["environment"] == "fsp-upgrade"
    assert job["runs-on"] == ["self-hosted", "linux", "fsp-upgrade"]
    assert workflow["permissions"] == {"contents": "read"}
    assert workflow["concurrency"]["cancel-in-progress"] == "false"
    for step in job["steps"]:
        if "run" in step:
            assert "${{ inputs." not in step["run"]
    release = yaml.load((ROOT / ".github/workflows/fsp-release.yml").read_text(), Loader=yaml.BaseLoader)
    assert set(release["on"]) == {"push"}
    assert release["on"]["push"]["tags"] == ["v*"]
    assert release["jobs"]["release"]["environment"] == "fsp-release"


def test_publisher_accepts_aligned_release_metadata(monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT / "infra/upgrade"))
    spec = importlib.util.spec_from_file_location("fsp_release_metadata", ROOT / "infra/upgrade/publish.py")
    publisher = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(publisher)
    monkeypatch.setattr(publisher, "checked", lambda _: "a" * 40)
    version = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))["project"]["version"]
    assert publisher.prepare(f"v{version}", "a" * 40) == version


def test_publisher_rejects_source_or_version_mismatch_before_build(monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT / "infra/upgrade"))
    spec = importlib.util.spec_from_file_location("fsp_upgrade_publish", ROOT / "infra/upgrade/publish.py")
    publisher = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(publisher)
    monkeypatch.setattr(publisher, "checked", lambda _: "a" * 40)
    with pytest.raises(ValueError, match="must match"):
        publisher.prepare("v99.1.0", "a" * 40)
    with pytest.raises(ValueError, match="Checkout"):
        publisher.prepare("v99.1.0", "b" * 40)


def test_publisher_assembles_validated_manifest_from_chart_and_registry_digests(cluster, monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT / "infra/upgrade"))
    spec = importlib.util.spec_from_file_location("fsp_manifest_publish", ROOT / "infra/upgrade/publish.py")
    publisher = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(publisher)
    monkeypatch.setattr(publisher, "prepare", lambda tag, commit: "3.2.6")
    Path("dist").mkdir()
    Path("dist/fabric-shortcut-proxy-3.2.6.tgz").write_bytes(b"chart")
    Path("infra/upgrade").mkdir(parents=True)
    Path("infra/upgrade/release.json").write_text(json.dumps(cluster.payload["compatibility"]))
    Path("dist/image-capabilities.json").write_text(json.dumps({
        "profile": "enterprise", "modules": ["credentials"], "drivers": ["sqlite"],
    }))
    publisher.manifest("v3.2.6", "a" * 40, "sha256:" + "b" * 64, "sha256:" + "c" * 64)
    assert json.loads(Path("dist/fsp-upgrade.json").read_text()) == cluster.payload
    with pytest.raises(ValueError, match="digest"):
        publisher.manifest("v3.2.6", "a" * 40, "mutable:tag", "sha256:" + "c" * 64)
    Path("dist/image-capabilities.json").write_text(json.dumps({
        "profile": "enterprise", "modules": ["credentials"], "drivers": ["missing-driver"],
    }))
    with pytest.raises(ValueError, match="inventory"):
        publisher.manifest("v3.2.6", "a" * 40, "sha256:" + "b" * 64, "sha256:" + "c" * 64)


@pytest.mark.parametrize("mismatch", [None, "profile", "modules", "drivers"])
def test_image_inventory_uses_actual_profile_modules_and_imported_drivers(cluster, monkeypatch, mismatch):
    spec = importlib.util.spec_from_file_location("fsp_verify_images", ROOT / "infra/upgrade/verify_images.py")
    verifier = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(verifier)
    inventory = {"profile": "enterprise", "modules": ["credentials"], "drivers": ["sqlite"]}
    compatibility = copy.deepcopy(cluster.payload["compatibility"])
    compatibility["supported_profiles"] = ["default", "enterprise"]
    if mismatch == "profile":
        inventory["profile"] = "custom-unreviewed"
    elif mismatch:
        inventory[mismatch] = []
    Path("infra/upgrade").mkdir(parents=True)
    Path("infra/upgrade/release.json").write_text(json.dumps(compatibility))
    monkeypatch.setenv("EXPECTED_VERSION", "3.2.6")
    monkeypatch.setenv("SOURCE_COMMIT", "a" * 40)

    def candidate_output(argv, **kwargs):
        assert argv[:3] == ["docker", "run", "--rm"]
        if argv[-1] == "--version":
            return "cpp-3.2.6\n"
        return "FSP_CAPABILITIES=" + json.dumps(inventory) + "\n"

    monkeypatch.setattr(verifier.subprocess, "check_output", candidate_output)
    if mismatch:
        with pytest.raises(ValueError):
            verifier.main()
        assert not Path("dist/image-capabilities.json").exists()
    else:
        verifier.main()
        assert json.loads(Path("dist/image-capabilities.json").read_text()) == inventory
