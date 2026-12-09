from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
CHART = ROOT / "deploy" / "helm" / "fabric-shortcut-proxy"
EXAMPLE_VALUES = CHART / "values-enterprise-demo.example.yaml"
HELM = shutil.which("helm")


pytestmark = pytest.mark.skipif(HELM is None, reason="Helm is not installed")


def _helm(*arguments: str, expect_success: bool = True) -> subprocess.CompletedProcess[str]:
    assert HELM is not None
    result = subprocess.run(
        [HELM, *arguments],
        cwd=ROOT,
        env=os.environ.copy(),
        capture_output=True,
        text=True,
        check=False,
    )
    if expect_success:
        assert result.returncode == 0, result.stdout + result.stderr
    return result


def _render(*extra_arguments: str) -> str:
    return _helm(
        "template",
        "fsp",
        str(CHART),
        "--namespace",
        "fabric-shortcut-proxy",
        *extra_arguments,
    ).stdout


def _kind_counts(rendered: str) -> dict[str, int]:
    counts: dict[str, int] = {}
    for kind in re.findall(r"^kind:\s+(\S+)\s*$", rendered, re.MULTILINE):
        counts[kind] = counts.get(kind, 0) + 1
    return counts


def _workload_names(rendered: str) -> set[str]:
    return set(
        re.findall(
            r"(?m)^kind: (?:Deployment|StatefulSet)\nmetadata:\n  name: (\S+)$",
            rendered,
        )
    )


def _network_policy_names(rendered: str) -> set[str]:
    return set(
        re.findall(
            r"(?ms)^kind: NetworkPolicy\nmetadata:\n  name: (\S+)$",
            rendered,
        )
    )


def test_materializer_lifecycle_is_disabled_by_default() -> None:
    rendered = _render()
    assert "fsp-manager-lifecycle" not in rendered
    assert "FSP_MATERIALIZER_LIFECYCLE_ENABLED" not in rendered
    assert "kind: Role\n" not in rendered


def test_software_upgrade_is_disabled_by_default() -> None:
    rendered = _render()
    assert "FSP_UPGRADE_ENABLED" not in rendered
    assert "upgrade-github-token" not in rendered
    assert "name: FSP_UPDATE_DEPLOYMENT_MODE" in rendered


def test_software_upgrade_requires_explicit_deployment_prerequisites() -> None:
    result = _helm("template", "fsp", str(CHART), "--set", "manager.upgrade.enabled=true",
                   expect_success=False)
    assert result.returncode != 0
    assert "manager.upgrade requires" in result.stderr


def test_software_upgrade_mounts_existing_secret_only_into_manager() -> None:
    rendered = _render(
        "--set", "manager.upgrade.enabled=true",
        "--set", "cppAgent.autoscaling.enabled=false",
        "--set-string", "manager.configBuilderEnabled=1",
        "--set", "manager.materializerLifecycle.enabled=true",
        "--set-string", "materializer.credentialStoreEnabled=1",
        "--set-string", "manager.upgrade.workflowRef=refs/heads/approved",
        "--set-string", "manager.upgrade.workflowSha=" + "a" * 40,
        "--set-string", "manager.upgrade.githubSecretName=approved-actions-token",
    )
    manager = next(document for document in rendered.split("---")
                   if "kind: Deployment\n" in document and "\n  name: fsp-manager\n" in document)
    assert "secretName: approved-actions-token" in manager
    assert "name: FSP_UPGRADE_ENABLED" in manager
    assert "readOnly: true" in manager
    for document in rendered.split("---"):
        if document != manager:
            assert "approved-actions-token" not in document
            assert "name: FSP_UPGRADE_TOKEN_FILE" not in document


def test_materializer_lifecycle_scopes_rbac_to_fixed_names_and_manager_account() -> None:
    rendered = _render(
        "--set", "manager.materializerLifecycle.enabled=true",
        "--set-string", "materializer.credentialStoreEnabled=1",
        "--set", "materializer.replicas=2",
        "--set", "namespace.name=lifecycle-workers",
    )
    role = rendered.split("kind: Role\n", 1)[1].split("---", 1)[0]
    assert 'resourceNames: ["fsp-materializer"]' in role
    assert 'verbs: ["get"]' in role
    assert 'verbs: ["get", "delete"]' in role
    assert '- "fsp-materializer-0"' in role
    assert '- "fsp-materializer-1"' in role
    assert "fsp-materializer-2" not in role
    assert '["list"]' not in role
    assert "*" not in role
    binding = rendered.split("kind: RoleBinding\n", 1)[1].split("---", 1)[0]
    assert "name: fsp-manager-lifecycle" in binding
    assert "namespace: lifecycle-workers" in binding
    manager = next(
        document for document in rendered.split("---")
        if "kind: Deployment\n" in document and "\n  name: fsp-manager\n" in document
    )
    assert "serviceAccountName: fsp-manager-lifecycle" in manager
    assert 'name: FSP_MATERIALIZER_LIFECYCLE_ENABLED\n              value: "1"' in manager
    assert 'name: FSP_MATERIALIZER_NAMESPACE\n              value: "lifecycle-workers"' in manager
    assert 'name: FSP_MATERIALIZER_STATEFULSET\n              value: "fsp-materializer"' in manager
    assert 'name: FSP_MATERIALIZER_LIFECYCLE_TIMEOUT_SECONDS\n              value: "600"' in manager
    materializer = rendered.split("kind: StatefulSet\n", 1)[1].split("---", 1)[0]
    assert "serviceAccountName: default" in materializer


def test_materializer_lifecycle_preserves_workload_identity_and_pull_secrets() -> None:
    rendered = _render(
        "--set", "manager.materializerLifecycle.enabled=true",
        "--set-string", "materializer.credentialStoreEnabled=1",
        "--set", "workloadIdentity.enabled=true",
        "--set", "workloadIdentity.clientId=manager-cloud-identity",
        "--set", "images.pullSecrets[0]=registry-auth",
    )
    account = rendered.split("name: fsp-manager-lifecycle", 1)[1].split("---", 1)[0]
    assert 'azure.workload.identity/client-id: "manager-cloud-identity"' in account
    assert 'imagePullSecrets:\n  - name: "registry-auth"' in account
    materializer = rendered.split("kind: StatefulSet\n", 1)[1].split("---", 1)[0]
    assert "serviceAccountName: fsp-workload" in materializer


@pytest.mark.parametrize(("setting", "message"), [
    ("materializer.credentialStoreEnabled=0", "credentialStoreEnabled=1"),
    ("materializer.autoscaling.enabled=true", "fixed replica count"),
    ("materializer.enabled=false", "materializer.enabled=true"),
    ("manager.enabled=false", "manager.enabled=true"),
    ("workloadIdentity.serviceAccountName=fsp-manager-lifecycle,workloadIdentity.enabled=true,workloadIdentity.clientId=test",
     "dedicated manager ServiceAccount"),
    ("materializer.replicas=0", r"replicas.*(?:Must be greater than or equal to 1|minimum: got 0, want 1)"),
    ("materializer.replicas=1001", "replicas between 1 and 1000"),
    ("manager.materializerLifecycle.timeoutSeconds=0",
     r"timeoutSeconds.*(?:Must be greater than or equal to 1|minimum: got 0, want 1)"),
])
def test_materializer_lifecycle_rejects_unsafe_configuration(setting: str, message: str) -> None:
    result = _helm(
        "template", "fsp", str(CHART),
        "--set", "manager.materializerLifecycle.enabled=true",
        "--set", "materializer.credentialStoreEnabled=1",
        "--set", "fsp.materializeMode=lazy",
        "--set", setting,
        expect_success=False,
    )
    assert result.returncode != 0
    assert re.search(message, result.stderr)


def test_chart_lints_with_enterprise_example() -> None:
    _helm("lint", str(CHART), "-f", str(EXAMPLE_VALUES))


@pytest.mark.parametrize("trusted_proxies", ["127.0.0.1", "10.244.0.0/16"])
def test_manager_renders_trusted_proxy_configuration(trusted_proxies: str) -> None:
    rendered = _render("--set-string", f"manager.forwardedAllowIps={trusted_proxies}")
    assert len(re.findall(r"^\s+- name: FORWARDED_ALLOW_IPS$", rendered, re.MULTILINE)) == 1
    assert re.search(
        rf'name: FORWARDED_ALLOW_IPS\s+value: "{re.escape(trusted_proxies)}"', rendered,
    )


def test_manager_binds_operator_artifact_profile() -> None:
    rendered = _render("--set", "manager.artifactStoreProfile=eu-published")
    assert 'name: FSP_ARTIFACT_STORE_PROFILE\n              value: "eu-published"' in rendered


def test_split_row_and_compressed_byte_targets_render() -> None:
    rendered = _render(
        "--set-string", "fsp.splitTargetRows=250000",
        "--set-string", "fsp.splitTargetBytes=134217728",
        "--set-string", "fsp.splitEstimatedBytesPerRow=96",
    )

    assert 'SPLIT_TARGET_ROWS: "250000"' in rendered
    assert 'SPLIT_TARGET_BYTES: "134217728"' in rendered
    assert 'SPLIT_ESTIMATED_BYTES_PER_ROW: "96"' in rendered


def test_manager_renders_signed_policy_bundle_and_public_key() -> None:
    rendered = _render(
        "--set", "manager.policyBundle.enabled=true",
        "--set", "manager.policyBundle.url=https://policy.example.test/placement.json",
        "--set", "manager.policyBundle.publicKeySecretName=fsp-policy-key",
        "--set", "manager.policyBundle.keyId=global-2026",
    )

    assert "name: FSP_POLICY_BUNDLE_URL" in rendered
    assert 'value: "https://policy.example.test/placement.json"' in rendered
    assert "name: FSP_POLICY_BUNDLE_PUBLIC_KEY_FILE" in rendered
    assert "name: policy-bundle-public-key" in rendered
    assert "secretName: fsp-policy-key" in rendered
    assert "key: public-key.pem" in rendered
    assert "path: public-key.pem" in rendered


def test_manager_renders_private_azure_policy_bundle() -> None:
    rendered = _render(
        "--set", "manager.policyBundle.enabled=true",
        "--set",
        (
            "manager.policyBundle.azure.accountUrl="
            "https://catalog.blob.core.windows.net"
        ),
        "--set", "manager.policyBundle.azure.container=catalog",
        "--set",
        "manager.policyBundle.azure.blobName=policies/phase5.json",
        "--set",
        "manager.policyBundle.publicKeySecretName=fsp-policy-key",
    )

    assert "name: FSP_POLICY_BUNDLE_ACCOUNT_URL" in rendered
    assert "https://catalog.blob.core.windows.net" in rendered
    assert "name: FSP_POLICY_BUNDLE_CONTAINER" in rendered
    assert 'value: "catalog"' in rendered
    assert "name: FSP_POLICY_BUNDLE_BLOB_NAME" in rendered
    assert 'value: "policies/phase5.json"' in rendered
    assert "name: FSP_POLICY_BUNDLE_URL" not in rendered


def test_manager_rejects_multiple_policy_bundle_sources() -> None:
    result = _helm(
        "template",
        "fsp",
        str(CHART),
        "--set", "manager.policyBundle.enabled=true",
        "--set",
        "manager.policyBundle.url=https://policy.example.test/bundle.json",
        "--set",
        (
            "manager.policyBundle.azure.accountUrl="
            "https://catalog.blob.core.windows.net"
        ),
        expect_success=False,
    )

    assert "requires exactly one of url or azure.accountUrl" in result.stderr


def test_manager_renders_operator_supplied_egress_pricing() -> None:
    rendered = _render(
        "--set-json",
        (
            'manager.egressPricing={"currency":"USD","rates":'
            '{"azure:swedencentral->azure:northeurope":0.02}}'
        ),
    )

    assert "name: FSP_EGRESS_PRICING" in rendered
    assert "azure:swedencentral-\\\\u003eazure:northeurope" in rendered
    assert '\\"currency\\":\\"USD\\"' in rendered


def test_signed_manager_does_not_receive_static_placement_policy() -> None:
    rendered = _render(
        "--set", "manager.policyBundle.enabled=true",
        "--set",
        "manager.policyBundle.url=https://policy.example.test/bundle.json",
        "--set",
        "manager.policyBundle.publicKeySecretName=fsp-policy-key",
        "--set",
        "manager.agentPlacementConfig.pools[0].pool_id=pool-a",
    )

    manager = next(
        document
        for document in rendered.split("\n---")
        if "# Source: fabric-shortcut-proxy/templates/manager.yaml"
        in document
        and "kind: Deployment" in document
    )
    assert (
        'name: AGENT_PLACEMENT_CONFIG\n              value: "{}"'
        in manager
    )
    assert '"pool_id":"pool-a"' not in manager


def test_federation_renders_catalog_and_regional_manager_identity() -> None:
    rendered = _render(
        "--set", "federation.enabled=true",
        "--set", "federation.deployCatalog=true",
        "--set", "federation.managerId=manager-swc",
        "--set", "federation.managerLocation=azure:swedencentral",
        "--set", "federation.catalog.artifactStoreAccountUrl=https://catalog.blob.core.windows.net",
        "--set", "manager.artifactStoreProfile=swc-published",
    )
    assert "name: fsp-global-catalog" in rendered
    assert "python\n            - -m\n            - enterprise.catalog" in rendered
    assert 'name: FSP_REGIONAL_MANAGER_ID\n              value: "manager-swc"' in rendered
    assert 'name: FSP_CATALOG_OWNER_LEASE_MS\n              value: "60000"' in rendered
    assert 'name: FSP_CATALOG_STORE_CONTAINER\n              value: "catalog"' in rendered


@pytest.mark.parametrize(
    ("profile", "settings"),
    [
        ("aws", {"bucket": "aws-replica", "prefix": "fsp", "region": "eu-west-1"}),
        ("gcp", {"bucket": "gcp-replica", "prefix": "fsp"}),
        ("azure", {"account_url": "https://replica.blob.core.windows.net", "container_name": "published"}),
    ],
)
def test_manager_accepts_declared_replica_store_settings(profile, settings) -> None:
    import yaml

    replicas = {profile: settings}
    rendered = _render(
        "--show-only", "templates/manager.yaml",
        "--set", "federation.enabled=true",
        "--set", "federation.managerId=manager-swc",
        "--set", "federation.managerLocation=azure:swedencentral",
        "--set", "federation.catalog.artifactStoreAccountUrl=https://catalog.blob.core.windows.net",
        "--set-json", f"federation.replicaStores={json.dumps(replicas)}",
    )
    deployment = next(item for item in yaml.safe_load_all(rendered) if item["kind"] == "Deployment")
    environment = deployment["spec"]["template"]["spec"]["containers"][0]["env"]
    value = next(item["value"] for item in environment if item["name"] == "FSP_FEDERATION_REPLICA_STORES")
    assert json.loads(value) == replicas


@pytest.mark.parametrize(
    "settings",
    [
        {"bucket": "s3://user:password@bucket"},
        {"bucket": "replica-bucket", "access_key": "not-a-real-secret"},
        {"bucket": "replica-bucket", "account_url": "https://example.test"},
    ],
)
def test_manager_rejects_invalid_cloud_replica_settings(settings) -> None:
    result = _helm(
        "template", "fsp", str(CHART),
        "--set-json", f"federation.replicaStores={json.dumps({'replica': settings})}",
        expect_success=False,
    )
    assert result.returncode != 0


def test_manager_replica_upload_spool_is_opt_in_and_bounded() -> None:
    import yaml

    def manager_pod(rendered: str) -> dict:
        deployment = next(
            item for item in yaml.safe_load_all(rendered)
            if item["kind"] == "Deployment"
        )
        return deployment["spec"]["template"]["spec"]

    default = manager_pod(_render("--show-only", "templates/manager.yaml"))
    default_manager = default["containers"][0]
    assert all(item["name"] != "TMPDIR" for item in default_manager["env"])
    assert all(item["name"] != "replica-upload-spool" for item in default["volumes"])

    configured = manager_pod(_render(
        "--show-only", "templates/manager.yaml",
        "--set", "federation.enabled=true",
        "--set", "federation.managerId=manager-swc",
        "--set", "federation.managerLocation=azure:swedencentral",
        "--set", "federation.catalog.artifactStoreAccountUrl=https://catalog.blob.core.windows.net",
        "--set", "federation.replicaStores.aws.bucket=replica-bucket",
        "--set", "federation.replicaUploadSpool.enabled=true",
        "--set", "federation.replicaUploadSpool.sizeLimit=20Gi",
    ))
    manager = configured["containers"][0]
    assert manager["securityContext"]["readOnlyRootFilesystem"] is True
    assert configured["securityContext"]["fsGroup"] == 10001
    assert [item for item in manager["env"] if item["name"] == "TMPDIR"] == [{
        "name": "TMPDIR", "value": "/run/fsp-replica-spool",
    }]
    assert next(item for item in manager["volumeMounts"] if item["name"] == "replica-upload-spool") == {
        "name": "replica-upload-spool", "mountPath": "/run/fsp-replica-spool",
    }
    assert next(item for item in configured["volumes"] if item["name"] == "replica-upload-spool") == {
        "name": "replica-upload-spool", "emptyDir": {"sizeLimit": "20Gi"},
    }


def test_gcp_adc_mount_is_opt_in_and_isolated() -> None:
    import yaml

    def pod_for(template: str) -> dict:
        rendered = _render("--show-only", template)
        workload = next(
            item for item in yaml.safe_load_all(rendered)
            if item["kind"] in {"Deployment", "StatefulSet"}
        )
        return workload["spec"]["template"]["spec"]

    default_manager = pod_for("templates/manager.yaml")
    assert all(item["name"] != "gcp-adc" for item in default_manager["volumes"])

    configured = pod_for("templates/manager.yaml")
    assert all(item["name"] != "gcp-adc" for item in configured["volumes"])

    rendered = _render(
        "--show-only", "templates/manager.yaml",
        "--set", "gcp.enabled=true",
        "--set", "gcp.workloadIdentityProvider=aks",
        "--set", "gcp.credentialsConfigMap=fsp180-gcp-adc",
        "--set", "gcp.tokenAudience=//iam.googleapis.com/projects/419012772842/locations/global/workloadIdentityPools/fsp180uat/providers/aks-sweden",
        "--set", "gcp.project=project-86992797-5864-4dd6-901",
        "--set", "gcp.bucket=fsp180-uat-test",
        "--set", "gcp.dataset=fsp180uat",
        "--set", "gcp.location=US",
    )
    workload = next(
        item for item in yaml.safe_load_all(rendered)
        if item["kind"] == "Deployment"
    )
    pod = workload["spec"]["template"]["spec"]
    container = pod["containers"][0]
    env = {
        item["name"]: item["value"]
        for item in container["env"]
        if "value" in item
    }
    assert env["GOOGLE_APPLICATION_CREDENTIALS"] == "/var/run/secrets/gcp/credentials.json"
    assert env["GCP_PROJECT"] == "project-86992797-5864-4dd6-901"
    assert env["GCS_BUCKET"] == "fsp180-uat-test"
    assert env["BIGQUERY_DATASET"] == "fsp180uat"
    assert env["BIGQUERY_LOCATION"] == "US"
    assert next(item for item in container["volumeMounts"] if item["name"] == "gcp-adc")["mountPath"] == "/var/run/secrets/gcp"
    assert next(item for item in pod["volumes"] if item["name"] == "gcp-adc")["configMap"]["name"] == "fsp180-gcp-adc"
    token = next(item for item in pod["volumes"] if item["name"] == "gcp-aks-token")
    source = token["projected"]["sources"][0]["serviceAccountToken"]
    assert source["audience"].startswith("//iam.googleapis.com/projects/")


def test_gke_metadata_credentials_render_without_adc_mounts() -> None:
    import yaml

    rendered = _render(
        "--show-only", "templates/manager.yaml",
        "--set", "gcp.enabled=true",
        "--set", "gcp.workloadIdentityProvider=gke",
        "--set", "gcp.serviceAccountEmail=fsp182-gke@project.test.iam.gserviceaccount.com",
        "--set", "gcp.project=project.test",
        "--set", "gcp.bucket=fsp182-gke-gcs",
    )
    workload = next(
        item for item in yaml.safe_load_all(rendered)
        if item["kind"] == "Deployment"
    )
    pod = workload["spec"]["template"]["spec"]
    container = pod["containers"][0]
    env = {item["name"]: item.get("value", "") for item in container["env"]}
    assert "GOOGLE_APPLICATION_CREDENTIALS" not in env
    assert env["GCP_PROJECT"] == "project.test"
    assert env["GCS_BUCKET"] == "fsp182-gke-gcs"
    assert all(item["name"] != "gcp-adc" for item in pod["volumes"])
    assert all(item["name"] != "gcp-adc" for item in container["volumeMounts"])

    service_account = _render(
        "--show-only", "templates/service-account.yaml",
        "--set", "workloadIdentity.enabled=true",
        "--set", "workloadIdentity.serviceAccountName=fsp182-manager",
        "--set", "gcp.enabled=true",
        "--set", "gcp.workloadIdentityProvider=gke",
        "--set", "gcp.serviceAccountEmail=fsp182-gke@project.test.iam.gserviceaccount.com",
    )
    account = next(
        item for item in yaml.safe_load_all(service_account)
        if item["kind"] == "ServiceAccount"
    )
    assert account["metadata"]["annotations"] == {
        "iam.gke.io/gcp-service-account":
            "fsp182-gke@project.test.iam.gserviceaccount.com",
    }


def test_gcs_catalog_and_replica_settings_render_for_gke() -> None:
    import yaml

    rendered = _render(
        "--show-only", "templates/manager.yaml",
        "--set", "federation.enabled=true",
        "--set", "federation.managerId=manager-gke",
        "--set", "federation.managerLocation=gcp:europe-west1",
        "--set", "federation.catalog.gcsBucket=fsp182-gke-gcs",
        "--set", "federation.catalog.gcsPrefix=catalog",
        "--set", "manager.artifactStoreProfile=gcp-replica",
        "--set-json",
        (
            'federation.replicaStores='
            '{"gcp-replica":{"bucket":"fsp182-gke-gcs","prefix":"fsp-replica"}}'
        ),
    )
    deployment = next(
        item for item in yaml.safe_load_all(rendered)
        if item["kind"] == "Deployment"
    )
    env = {
        item["name"]: item["value"]
        for item in deployment["spec"]["template"]["spec"]["containers"][0]["env"]
        if "value" in item
    }
    assert env["FSP_CATALOG_STORE_GCS_BUCKET"] == "fsp182-gke-gcs"
    assert env["FSP_CATALOG_STORE_GCS_PREFIX"] == "catalog"
    assert "FSP_CATALOG_STORE_ACCOUNT_URL" not in env
    assert json.loads(env["FSP_FEDERATION_REPLICA_STORES"]) == {
        "gcp-replica": {
            "bucket": "fsp182-gke-gcs",
            "prefix": "fsp-replica",
        },
    }


def test_manager_replica_upload_spool_requires_a_size_limit() -> None:
    result = _helm(
        "template", "fsp", str(CHART),
        "--set", "federation.replicaUploadSpool.enabled=true",
        expect_success=False,
    )
    assert result.returncode != 0
    assert "federation.replicaUploadSpool.sizeLimit is required" in result.stderr


@pytest.mark.parametrize("size", ["0", "0Gi", "-1Gi", "1K", "invalid"])
def test_manager_replica_upload_spool_rejects_invalid_size_limits(size: str) -> None:
    result = _helm(
        "template", "fsp", str(CHART),
        "--set", "federation.replicaUploadSpool.enabled=true",
        "--set-string", f"federation.replicaUploadSpool.sizeLimit={size}",
        expect_success=False,
    )
    assert result.returncode != 0


def test_regional_serving_renders_read_only_identity_and_no_source_secret() -> None:
    rendered = _render(
        "--set", "federation.regionalServing.enabled=true",
        "--set", "federation.regionalServing.endpointId=neu",
        "--set", "federation.regionalServing.storageProfile=neu-replica",
        "--set", "federation.regionalServing.buckets.sales=source::sales",
        "--set", "federation.regionalServing.serviceAccountName=regional-reader",
        "--set", "federation.regionalServing.clientId=00000000-0000-0000-0000-000000000001",
        "--set", "federation.regionalServing.readerSecretName=reader-sigv4",
        "--set", "federation.regionalServing.artifactStoreAccountUrl=https://replica.blob.core.windows.net",
        "--set", "federation.regionalServing.artifactStoreContainer=published",
        "--set", "federation.catalog.artifactStoreAccountUrl=https://catalog.blob.core.windows.net",
        "--set", "networkPolicy.enabled=true",
    )
    section = "\n".join(
        document for document in rendered.split("\n---")
        if "# Source: fabric-shortcut-proxy/templates/regional-serving.yaml" in document
    )
    assert "enterprise.regional_serving" in section
    assert "kind: ServiceAccount" in section
    assert 'azure.workload.identity/client-id: "00000000-0000-0000-0000-000000000001"' in section
    assert "serviceAccountName: regional-reader" in section
    assert "name: reader-sigv4" in section
    assert "name: fsp-source" not in section
    assert "name: FSP_REGIONAL_SERVING_ENDPOINT_ID" in section
    assert "name: ARTIFACT_STORE_ACCOUNT_URL" in section
    assert "name: FSP_REGIONAL_SERVING_CLOUD_STORE" not in section
    assert "readOnlyRootFilesystem: true" in section
    assert "fsp-regional-serving" in _network_policy_names(rendered)


@pytest.mark.parametrize(
    ("store", "annotations"),
    [
        (
            {"bucket": "aws-replica", "prefix": "fsp", "region": "eu-west-1"},
            {"eks.amazonaws.com/role-arn": "arn:aws:iam::123456789012:role/reader"},
        ),
        (
            {"bucket": "gcp-replica", "prefix": "fsp"},
            {"iam.gke.io/gcp-service-account": "reader@example.iam.gserviceaccount.com"},
        ),
    ],
)
def test_regional_cloud_serving_renders_store_and_workload_identity(store, annotations) -> None:
    import yaml

    rendered = _render(
        "--show-only", "templates/regional-serving.yaml",
        "--set", "federation.regionalServing.enabled=true",
        "--set", "federation.regionalServing.endpointId=regional",
        "--set", "federation.regionalServing.storageProfile=replica",
        "--set", "federation.regionalServing.buckets.sales=source::sales",
        "--set", "federation.regionalServing.serviceAccountName=regional-reader",
        "--set", "federation.regionalServing.clientId=00000000-0000-0000-0000-000000000001",
        "--set", "federation.regionalServing.readerSecretName=reader-sigv4",
        "--set", "federation.catalog.artifactStoreAccountUrl=https://catalog.blob.core.windows.net",
        "--set", "workloadIdentity.enabled=true",
        "--set", "workloadIdentity.clientId=00000000-0000-0000-0000-000000000002",
        "--set-json", f"federation.regionalServing.cloudStore={json.dumps(store)}",
        "--set-json", f"federation.regionalServing.serviceAccountAnnotations={json.dumps(annotations)}",
    )
    documents = [item for item in yaml.safe_load_all(rendered) if item]
    account = next(item for item in documents if item["kind"] == "ServiceAccount")
    assert account["metadata"]["annotations"] == {
        "azure.workload.identity/client-id": "00000000-0000-0000-0000-000000000001",
        **annotations,
    }
    deployment = next(item for item in documents if item["kind"] == "Deployment")
    pod = deployment["spec"]["template"]
    assert pod["metadata"]["labels"]["azure.workload.identity/use"] == "true"
    container = pod["spec"]["containers"][0]
    environment = {item["name"]: item["value"] for item in container["env"] if "value" in item}
    assert json.loads(environment["FSP_REGIONAL_SERVING_CLOUD_STORE"]) == store
    assert environment["FSP_CATALOG_STORE_ACCOUNT_URL"] == "https://catalog.blob.core.windows.net"
    assert environment["FSP_CATALOG_STORE_AUTH_MODE"] == "workload_identity"
    assert "ARTIFACT_STORE_ACCOUNT_URL" not in environment
    assert container["securityContext"]["readOnlyRootFilesystem"] is True
    assert {"secretRef": {"name": "reader-sigv4"}} in container["envFrom"]
    assert "fsp-source" not in rendered


@pytest.mark.parametrize(
    "store",
    [
        {"prefix": "fsp"},
        {"bucket": "replica", "access_key": "not-a-real-secret"},
        {"bucket": "s3://user:password@bucket"},
    ],
)
def test_regional_cloud_serving_rejects_invalid_store_settings(store) -> None:
    result = _helm(
        "template", "fsp", str(CHART),
        "--set-json", f"federation.regionalServing.cloudStore={json.dumps(store)}",
        expect_success=False,
    )
    assert result.returncode != 0


def test_regional_cloud_serving_rejects_mixed_store_configuration() -> None:
    result = _helm(
        "template", "fsp", str(CHART),
        "--set", "federation.regionalServing.enabled=true",
        "--set", "federation.regionalServing.buckets.sales=source::sales",
        "--set", "federation.regionalServing.artifactStoreAccountUrl=https://replica.blob.core.windows.net",
        "--set", "federation.regionalServing.cloudStore.bucket=replica",
        expect_success=False,
    )
    assert "cannot combine cloudStore with Azure artifact store settings" in result.stderr


def test_regional_cloud_serving_requires_catalog_workload_identity() -> None:
    result = _helm(
        "template", "fsp", str(CHART),
        "--set", "federation.regionalServing.enabled=true",
        "--set", "federation.regionalServing.endpointId=regional",
        "--set", "federation.regionalServing.storageProfile=replica",
        "--set", "federation.regionalServing.buckets.sales=source::sales",
        "--set", "federation.regionalServing.serviceAccountName=regional-reader",
        "--set", "federation.regionalServing.clientId=00000000-0000-0000-0000-000000000001",
        "--set", "federation.regionalServing.readerSecretName=reader-sigv4",
        "--set", "federation.catalog.artifactStoreAccountUrl=https://catalog.blob.core.windows.net",
        "--set", "federation.regionalServing.cloudStore.bucket=replica",
        expect_success=False,
    )
    assert "cloud regional serving requires workloadIdentity.enabled=true" in result.stderr


def test_regional_serving_rejects_conflicting_azure_identity_annotations() -> None:
    annotations = {"azure.workload.identity/client-id": "different-client"}
    result = _helm(
        "template", "fsp", str(CHART),
        "--set", "federation.regionalServing.enabled=true",
        "--set", "federation.regionalServing.buckets.sales=source::sales",
        "--set-json", f"federation.regionalServing.serviceAccountAnnotations={json.dumps(annotations)}",
        expect_success=False,
    )
    assert "use federation.regionalServing.clientId" in result.stderr


def test_regional_serving_rejects_unassigned_buckets() -> None:
    result = _helm("template", "fsp", str(CHART), "--set",
                   "federation.regionalServing.enabled=true", expect_success=False)
    assert "federation.regionalServing.buckets is required" in result.stderr


def test_regional_serving_tls_ingress_is_scoped_to_reader_service() -> None:
    rendered = _render(
        "--set", "federation.regionalServing.enabled=true",
        "--set", "federation.regionalServing.endpointId=primary",
        "--set", "federation.regionalServing.storageProfile=published",
        "--set", "federation.regionalServing.buckets.sales=source::sales",
        "--set", "federation.regionalServing.serviceAccountName=regional-reader",
        "--set", "federation.regionalServing.clientId=00000000-0000-0000-0000-000000000001",
        "--set", "federation.regionalServing.readerSecretName=reader-sigv4",
        "--set", "federation.regionalServing.artifactStoreAccountUrl=https://published.blob.core.windows.net",
        "--set", "federation.regionalServing.artifactStoreContainer=published",
        "--set", "federation.catalog.artifactStoreAccountUrl=https://catalog.blob.core.windows.net",
        "--set", "federation.regionalServing.ingress.enabled=true",
        "--set", "federation.regionalServing.ingress.hostname=regional.example.test",
        "--set", "networkPolicy.enabled=true",
    )
    assert "name: fsp-regional-serving-tls" in rendered
    assert 'host: "regional.example.test"' in rendered
    assert "name: fsp-regional-serving\n                port:\n                  name: s3" in rendered
    assert "name: fsp-acme-http-solver" in rendered
    assert 'acme.cert-manager.io/http01-solver: "true"' in rendered
    assert "port: 8089" in rendered


def test_base_render_contains_core_fleet_only() -> None:
    rendered = _render()
    counts = _kind_counts(rendered)

    assert sum(counts.values()) == 12
    assert counts["Deployment"] == 2
    assert counts["StatefulSet"] == 1
    assert counts["Service"] == 3
    assert "Ingress" not in counts
    assert "PersistentVolume" not in counts
    assert "name: AGENT_AUTH_MODE" in rendered
    assert 'value: "required"' in rendered
    assert len(re.findall(r"^\s+- name: AGENT_TOKEN$", rendered, re.MULTILINE)) == 3
    assert len(
        re.findall(r"^\s+- name: AGENT_TOKEN_PREVIOUS$", rendered, re.MULTILINE)
    ) == 1
    assert len(
        re.findall(
            r"^\s+- name: AGENT_TOKEN_PREVIOUS_VALID_UNTIL$", rendered, re.MULTILINE
        )
    ) == 1
    assert "key: AGENT_TOKEN" in rendered
    assert "name: S3_AUTH_MODE" in rendered
    assert 'value: "trusted-upstream"' in rendered
    assert "name: S3_ACCESS_KEY_ID" in rendered
    assert "name: S3_SECRET_ACCESS_KEY" in rendered
    assert "MANAGER_AUTH_USERNAME" not in rendered
    assert "MANAGER_AUTH_PASSWORD" not in rendered
    assert "replace-with-at-least-32-random-bytes" not in rendered


def test_entra_render_uses_workload_identity_without_agent_secrets() -> None:
    rendered = _render(
        "--set", "agentAuth.mode=entra",
        "--set", "cppAgent.enabled=false",
        "--set", "workloadIdentity.enabled=true",
        "--set", "workloadIdentity.clientId=33333333-3333-4333-8333-333333333333",
        "--set", "agentAuth.entra.tenantId=11111111-1111-4111-8111-111111111111",
        "--set", "agentAuth.entra.audience=22222222-2222-4222-8222-222222222222",
    )
    assert 'AGENT_AUTH_MODE: "entra"' in rendered
    assert 'AGENT_ENTRA_SCOPE: "api://22222222-2222-4222-8222-222222222222/.default"' in rendered
    assert "name: AGENT_TOKEN" not in rendered
    assert "name: AGENT_IDENTITY_TOKENS" not in rendered
    assert "key: AGENT_TOKEN" not in rendered
    assert 'azure.workload.identity/use: "true"' in rendered


def test_mtls_agent_fallback_renders_ca_and_ingress_verification() -> None:
    fingerprint = "a" * 64
    rendered = _render(
        "--set", "agentAuth.mtls.enabled=true",
        "--set", "agentAuth.mtls.caSecretName=fsp-agent-ca",
        "--set-string", f"agentAuth.mtls.identities.{fingerprint}=hybrid-site-01",
        "--set", "agentControlIngress.enabled=true",
        "--set", "agentControlIngress.host=control.example.com",
    )
    assert "name: AGENT_MTLS_IDENTITIES" in rendered
    assert "name: AGENT_MTLS_CA_FILE" in rendered
    assert "secretName: fsp-agent-ca" in rendered
    assert (
        'nginx.ingress.kubernetes.io/auth-tls-secret: '
        '"fabric-shortcut-proxy/fsp-agent-ca"' in rendered
    )
    assert 'nginx.ingress.kubernetes.io/auth-tls-verify-client: "optional"' in rendered
    assert (
        'nginx.ingress.kubernetes.io/auth-tls-pass-certificate-to-upstream: "true"'
        in rendered
    )


@pytest.mark.parametrize(
    "arguments",
    [
        ["--set", "agentAuth.mode=entra"],
        [
            "--set", "agentAuth.mode=entra",
            "--set", "workloadIdentity.enabled=true",
            "--set", "workloadIdentity.clientId=33333333-3333-4333-8333-333333333333",
        ],
    ],
)
def test_entra_chart_rejects_unsupported_identity_configuration(arguments) -> None:
    result = _helm("template", "fsp", str(CHART), *arguments, expect_success=False)
    assert result.returncode != 0
    assert "agentAuth.mode=entra" in result.stderr


def test_enterprise_render_contains_complete_demo() -> None:
    rendered = _render("-f", str(EXAMPLE_VALUES))
    counts = _kind_counts(rendered)

    assert sum(counts.values()) == 27
    assert counts["Deployment"] == 3
    assert counts["Service"] == 6
    assert counts["PersistentVolume"] == 2
    assert counts["Ingress"] == 2
    assert counts["Certificate"] == 1
    assert counts["ClusterIssuer"] == 1
    assert 'S3_BUCKET: "fsp-demo"' in rendered
    assert 'S3_BUCKET: "fabric-iceberg-poc"' not in rendered
    assert "TOKENIZATION_POLICY_FILE: /config/config.tokenization.json" in rendered


@pytest.mark.parametrize(
    ("values_file", "expected_workloads", "expected_network_policies"),
    [
        (
            "values-manager.yaml",
            {"fsp-manager"},
            {
                "fsp-default-deny",
                "fsp-allow-dns",
                "fsp-manager-ingress",
                "fsp-manager-egress",
            },
        ),
        (
            "values-serving-agents.yaml",
            {"fsp-cpp-agent"},
            {
                "fsp-default-deny",
                "fsp-allow-dns",
                "fsp-serving-agent-ingress",
                "fsp-serving-agent-egress",
            },
        ),
        (
            "values-remote-materializer.yaml",
            {"fsp-materializer"},
            {
                "fsp-default-deny",
                "fsp-allow-dns",
                "fsp-materializer-ingress",
                "fsp-materializer-egress",
            },
        ),
    ],
)
def test_role_profiles_render_only_their_workloads(
    values_file: str,
    expected_workloads: set[str],
    expected_network_policies: set[str],
) -> None:
    rendered = _render("-f", str(CHART / values_file))

    assert _workload_names(rendered) == expected_workloads
    assert _network_policy_names(rendered) == expected_network_policies


def test_cpp_sigv4_mode_renders_secret_references_and_prefixes() -> None:
    rendered = _render(
        "--set",
        "cppAgent.s3AuthMode=sigv4",
        "--set-string",
        "cppAgent.s3AllowedPrefixes=tenant/;shared/",
    )
    assert 'value: "sigv4"' in rendered
    assert "name: fsp-cpp-s3-auth" in rendered
    assert "key: S3_ACCESS_KEY_ID" in rendered
    assert "key: S3_SECRET_ACCESS_KEY" in rendered
    assert 'value: "tenant/;shared/"' in rendered


def test_materializer_autoscaling_renders_elastic_membership_hpa() -> None:
    rendered = _render(
        "--set",
        "materializer.autoscaling.enabled=true",
        "--set",
        "fsp.materializeMode=lazy",
    )
    assert "kind: HorizontalPodAutoscaler" in rendered
    assert "name: fsp-materializer" in rendered
    assert 'GENERATION_MEMBERSHIP_POLICY: "elastic"' in rendered


def test_materializer_autoscaling_requires_lazy_elastic_queue() -> None:
    eager = _helm(
        "template",
        "fsp",
        str(CHART),
        "--set",
        "materializer.autoscaling.enabled=true",
        expect_success=False,
    )
    assert eager.returncode != 0
    assert "requires fsp.materializeMode=lazy" in eager.stderr

    fixed = _helm(
        "template",
        "fsp",
        str(CHART),
        "--set",
        "materializer.autoscaling.enabled=true",
        "--set",
        "fsp.materializeMode=lazy",
        "--set",
        "fsp.generationMembershipPolicy=fixed",
        expect_success=False,
    )
    assert fixed.returncode != 0
    assert "requires fsp.generationMembershipPolicy=elastic" in fixed.stderr


@pytest.mark.parametrize(
    ("nginx_enabled", "tls_enabled"),
    [(True, False), (False, True)],
)
def test_nginx_and_tls_must_be_enabled_together(
    nginx_enabled: bool,
    tls_enabled: bool,
) -> None:
    result = _helm(
        "template",
        "fsp",
        str(CHART),
        "--set",
        f"nginx.enabled={str(nginx_enabled).lower()}",
        "--set",
        f"tls.enabled={str(tls_enabled).lower()}",
        expect_success=False,
    )

    assert result.returncode != 0
    assert "nginx.enabled and tls.enabled must be enabled or disabled together" in result.stderr


def test_nginx_requires_materializer_workload() -> None:
    result = _helm(
        "template",
        "fsp",
        str(CHART),
        "--set",
        "nginx.enabled=true",
        "--set",
        "tls.enabled=true",
        "--set",
        "tls.hostname=fsp.example.com",
        "--set",
        "materializer.enabled=false",
        expect_success=False,
    )

    assert result.returncode != 0
    assert "nginx.enabled requires materializer.enabled=true" in result.stderr


@pytest.mark.parametrize(
    ("subnet", "ip_address", "expected_message"),
    [
        ("", "10.240.4.100", "nginx.privateService.subnet is required"),
        ("snet-aks-app", "", "nginx.privateService.ipAddress is required"),
    ],
)
def test_enabled_private_service_requires_azure_network_values(
    subnet: str,
    ip_address: str,
    expected_message: str,
) -> None:
    result = _helm(
        "template",
        "fsp",
        str(CHART),
        "--set",
        "nginx.enabled=true",
        "--set",
        "tls.enabled=true",
        "--set",
        "tls.hostname=fsp.example.com",
        "--set",
        f"nginx.privateService.subnet={subnet}",
        "--set",
        f"nginx.privateService.ipAddress={ip_address}",
        expect_success=False,
    )

    assert result.returncode != 0
    assert expected_message in result.stderr


@pytest.mark.parametrize("enabled", [False, True])
def test_manager_registration_ingress_is_opt_in_and_exact(enabled: bool) -> None:
    rendered = _render(
        "--show-only", "templates/tls-ingress.yaml",
        "-f", str(EXAMPLE_VALUES),
        "--set", f"tls.ingress.managerApiEnabled={str(enabled).lower()}",
    )
    import yaml

    documents = list(yaml.safe_load_all(rendered))
    ingress = next(item for item in documents if item["metadata"]["name"] == "fsp-config-public")
    paths = ingress["spec"]["rules"][0]["http"]["paths"]
    manager_paths = {"/healthz", "/readyz", "/openapi.json", "/agents", "/control/work-queue"}
    assert {item["path"] for item in paths} == (
        {"/_config", "/_manager", "/_monitor"} | (manager_paths if enabled else set())
    )
    for item in paths:
        assert item["backend"]["service"] == {"name": "fsp-manager", "port": {"name": "control"}}
        assert item["pathType"] == ("Exact" if item["path"] in manager_paths else "Prefix")
    s3 = next(item for item in documents if item["metadata"]["name"] == "fsp-nginx-public")
    assert s3["spec"]["rules"][0]["http"]["paths"] == [{
        "path": "/", "pathType": "Prefix",
        "backend": {"service": {"name": "fsp-nginx-public", "port": {"name": "https"}}},
    }]


def test_manager_startup_probe_preserves_runtime_health_checks() -> None:
    import yaml

    rendered = _render("--show-only", "templates/manager.yaml", "-f", str(EXAMPLE_VALUES))
    deployment = next(
        item for item in yaml.safe_load_all(rendered)
        if item["kind"] == "Deployment"
    )
    manager = next(
        item for item in deployment["spec"]["template"]["spec"]["containers"]
        if item["name"] == "manager"
    )
    startup = manager["startupProbe"]
    assert startup["httpGet"] == {"path": "/healthz", "port": "control"}
    assert startup["periodSeconds"] * startup["failureThreshold"] == 300
    assert startup["timeoutSeconds"] == 5
    for name, period in (("readinessProbe", 5), ("livenessProbe", 10)):
        assert manager[name]["httpGet"] == startup["httpGet"]
        assert manager[name]["periodSeconds"] == period


def test_control_ingress_prefix_preserves_agent_route_allowlist() -> None:
    rendered = _render(
        "--show-only", "templates/agent-control-ingress.yaml",
        "--set", "agentControlIngress.enabled=true",
        "--set", "agentControlIngress.host=control.example.com",
        "--set", "agentControlIngress.pathPrefix=/phase3",
    )
    paths = re.findall(r'^\s+- path: "([^"]+)"$', rendered, re.MULTILINE)
    assert len(paths) == 7
    assert 'nginx.ingress.kubernetes.io/rewrite-target: "$1"' in rendered
    for route in (
        "/readyz", "/control/register", "/control/heartbeat", "/control/task-result",
        "/control/materialize", "/control/assignment/site-a-agent",
        "/control/snapshot/customer",
    ):
        matches = [
            match for path in paths
            if (match := re.fullmatch(path, "/phase3" + route))
        ]
        assert len(matches) == 1
        assert matches[0].group(1) == route
    for route in (
        "/control/work-queue", "/_manager/api/fleet",
        "/control/register/extra", "/control/register-forged",
        "/control/heartbeat/../work-queue",
    ):
        assert not any(re.fullmatch(path, "/phase3" + route) for path in paths)


@pytest.mark.parametrize("prefix", ["/phase3/", "/phase3(.*)", "phase3"])
def test_control_ingress_rejects_invalid_path_prefix(prefix: str) -> None:
    result = _helm(
        "template", "fsp", str(CHART),
        "--set-string", f"agentControlIngress.pathPrefix={prefix}",
        expect_success=False,
    )
    assert result.returncode != 0
    assert "pathPrefix" in result.stderr


def test_azure_files_supports_isolated_volume_names_and_subpaths() -> None:
    rendered = _render(
        "-f", str(EXAMPLE_VALUES),
        "--set", "storage.azureFiles.artifacts.pvName=phase3-artifacts-pv",
        "--set", "storage.azureFiles.managerConfig.pvName=phase3-config-pv",
        "--set", "storage.azureFiles.artifacts.subPath=phase3/artifacts",
        "--set", "storage.azureFiles.managerConfig.subPath=phase3/config",
    )
    assert "name: phase3-artifacts-pv" in rendered
    assert "volumeName: phase3-artifacts-pv" in rendered
    assert "name: phase3-config-pv" in rendered
    assert "volumeName: phase3-config-pv" in rendered
    assert rendered.count('subPath: "phase3/artifacts"') == 2
    assert rendered.count('subPath: "phase3/config"') == 2


def test_artifact_pvc_access_modes_are_configurable() -> None:
    import yaml

    rendered = _render(
        "--show-only", "templates/storage.yaml",
        "--set", "storage.artifacts.size=10Gi",
        "--set", "storage.artifacts.storageClassName=standard-rwo",
        "--set-json", 'storage.artifacts.accessModes=["ReadWriteOnce"]',
    )
    pvc = next(
        item for item in yaml.safe_load_all(rendered)
        if item["kind"] == "PersistentVolumeClaim"
    )
    assert pvc["spec"]["accessModes"] == ["ReadWriteOnce"]
    assert pvc["spec"]["storageClassName"] == "standard-rwo"


def test_materializer_pool_token_can_differ_from_manager_shared_token() -> None:
    rendered = _render(
        "--show-only", "templates/materializer.yaml",
        "--set", "materializer.agentAuthSecretName=site-a-pool-auth",
    )
    assert "name: site-a-pool-auth" in rendered
    assert "name: fsp-agent-auth" not in rendered
