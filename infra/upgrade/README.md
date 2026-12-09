# Approved AKS upgrades

`runner.py` has four fixed phases: `preflight`, `deploy`, `verify`, and
`recover`. It accepts no commands, URLs, contexts, namespaces, release names,
or filesystem paths as CLI options. Inputs come from the workflow environment:
`FSP_OPERATION_ID`, `FSP_RELEASE_TAG`, `FSP_MANIFEST_SHA256`,
`FSP_CONFIGURATION_REVISION`, `FSP_NAMESPACE`, and `FSP_HELM_RELEASE`.
Only the last two are protected GitHub Environment variables.

## Deployment prerequisites

Configure the `fsp-upgrade` GitHub Environment with required reviewers,
deployment-branch restrictions allowing only protected `main`, and the protected
destination variables. The application must dispatch the official
`fsp-upgrade.yml` at its configured approved ref and independently pin that
workflow commit SHA. Do not approve arbitrary main commits as software releases.
Run names are exactly `FSP upgrade <operation_id>`.

The `[self-hosted, linux, fsp-upgrade]` runner needs private AKS connectivity,
Python 3.11+ with PyYAML, GitHub CLI with attestation verification and
`--source-ref`/`--source-digest` support, Helm 3.17+, and kubectl.
Authenticate GHCR pulls and verification if package visibility requires it.
The workflow token has only `contents:read`; official artifacts and attestations
must be readable with that token. No Azure login runs in this workflow.

Pre-create the namespace. The installed Helm release must record
`namespace.create=false`, `namespace.name` equal to `FSP_NAMESPACE`, and have no
cluster-scoped resources in its stored manifest. Provision PVs, cluster issuers,
and any other cluster-scoped infrastructure separately. The Manager and
materializer names must be `fsp-manager` and `fsp-materializer`. Disable
materializer HPA and reconcile desired replicas with saved Helm values first.
Manager upgrade hooks must already exist in the installed base image.

The installed release must also enable the upgrade prerequisites explicitly:

```yaml
manager:
  upgrade:
    enabled: true
  configBuilderEnabled: "1"
  materializerLifecycle:
    enabled: true
materializer:
  credentialStoreEnabled: "1"
  autoscaling:
    enabled: false
cppAgent:
  autoscaling:
    enabled: false
```

The chart enables C++ autoscaling by default; disable it before reviewing an
upgrade. Apply these prerequisites separately, then review the resulting
configuration revision. The image-only upgrade does not change these values.

Runner Kubernetes credentials are for one namespace, not subscription or
cluster administration. Grant:

* get/list/watch on chart resources, workloads, pods, PVCs, configuration,
  service accounts, services, ingresses, network policies, PDBs, HPAs and Jobs;
* the namespaced create/update/patch/delete verbs Helm needs to reconcile the
  installed chart, including Helm release-storage Secrets;
* patch on deployments/statefulsets and their scale subresources, plus
  create on `pods/exec` for the Manager hook.

Use an isolated namespace: the preservation check reads and hashes non-Helm
Secrets, ConfigMaps, PVCs and service accounts there. It never logs their data
or persists their plaintext. Helm revision Secrets are excluded because Helm
must create new revisions. No delete, uninstall, force-replace, PVC replacement,
context switching, or cluster-wide operation is issued by the runner. Do not
grant the web application these deployment credentials or unrestricted Azure
permissions.

## Verification and recovery

Official release assets are downloaded only from
`Andreas-bersgtedt/Fabric-Shortcut-Proxy`. The manifest bytes must match the
reviewed SHA-256. Manifest, chart and both OCI digests require GitHub provenance
from the official `fsp-release.yml`, the exact tag ref and source commit, and a
GitHub-hosted builder. Missing attestations fail before mutation.

The runner allows only forward SemVer image-only upgrades. It compares old and
new rendered resource inventories and rejects non-image configuration changes.
Existing *saved user values* are used when rendering the new defaults, matching
Helm's `--reset-then-reuse-values` behavior. The upgrade itself passes only the
two image repositories and digests, never example values or credentials.

The Manager hook is invoked through `kubectl exec -i deployment/fsp-manager --
python -m fabric_shortcut_proxy.updates.preflight <command> --operation-id <id>`.
Commands are `validate`, `quiesce`, `barrier`, `verify`, and `recover-verify`.
Each receives bounded JSON on stdin containing `operation_id`, `release_tag`,
`manifest_sha256`, `configuration_revision`, and `manifest`. Every command
checks all five bindings against the durable operation, which remains the
authority. Hooks must never print credentials. `validate` checks module IDs,
driver flavor IDs and current
profile against the manifest. `verify` must check configuration fingerprints,
public APIs, generation readiness and fleet component versions.

`recover-verify` is required on the installed base and the candidate image.
It must fail closed if the stored pre-upgrade application baseline is absent.
It verifies public APIs, the *restored base* fleet version, configuration/key
preservation against that stored baseline, and artifact/snapshot freshness
against the latest recovery generation barrier. Never capture a new baseline
during recovery or treat the reviewed target version as the restored version.
The stdin object includes `recovery: {expected_version, helm_revision,
materializer_replicas}` for correlation; the stored operation remains the
authority. The hook accepts `recovery.expected_version` only when it matches the
stored installed-version baseline; Helm revision and replica count are runner
correlation hints, not replacement baseline values.
`quiesce` and `barrier` must be safely repeatable for the same active operation,
including after a partially successful target rollout. No irreversible
application change or baseline overwrite is allowed during `validate`.
The first successful validation captures `recovery_baseline` once from the
installed build and live cohort; repeated validation compares rather than
recaptures it. Recovery verifies baseline build/cohort/fingerprints and requires
CURRENT's generation fence to be at least the latest barrier's minimum fence,
with CURRENT matching the ready coordinator generation.

The runner records the original Helm revision, replicas, value hash and resource
fingerprints under `.fsp-upgrade/<operation_id>`. After quiescence it scales
materializers to zero, waits for all their pods to disappear, writes the
generation barrier through the Manager hook, and runs an atomic Helm upgrade.
All relevant workloads must roll out with exact approved digest references.
UIDs, PVC specifications, Secrets, identities and non-image pod configuration
must remain unchanged.

Failures after quiescence, including failures *before* Helm, attempt another
drain, stop workers, and establish a fresh recovery generation barrier. If Helm
was attempted, recovery explicitly rolls back to the recorded revision even if
`--atomic` already attempted recovery. It restores the original replica count,
checks every managed Deployment/StatefulSet and running pod for readiness and
original image references, checks infrastructure fingerprints, and calls
`recover-verify`. Missing application baseline, stale snapshots, key/config
changes, drain/barrier failures, or any unavailable verification leave
`recovered=false` and fail the Recovery step. Restoration is still attempted
after a barrier or rollback error, but is never described as verified recovery.
A recovered failed run stays failed. A failure before persisted baseline capture
issues no deployment mutations; a manual recovery request without that baseline
fails instead of claiming success.
Runner loss, forced cancellation or loss of cluster access can prevent recovery;
the application must retain its shared upgrade lock until an operator reconciles
the outcome. Re-run only the recovery phase with the original protected inputs
and persisted state, not the deployment phase.

## Publishing

`fsp-release.yml` runs only for official `v*` tag pushes and uses a separate
`fsp-release` approval Environment. Protect tag creation and require release
reviewers. It does not publish on main pushes or manual arbitrary refs.
`publish.py prepare` rejects mismatched package/chart/default image/C++ source
versions and tag/commit mismatches. Built Python and C++ runtime versions are
checked before pushing candidates.

The enterprise Python image installs all catalog modules, all source drivers,
SQL Server ODBC, enterprise Manager, OIDC/Entra and cloud artifact extras.
The workflow selects the official candidate's default profile with the build
argument `FSP_MODULE_PROFILE=enterprise`. The Dockerfile should persist this
parameter with `ENV FSP_MODULE_PROFILE=${FSP_MODULE_PROFILE}`, not hardcode a
profile globally. Existing pod/chart environment overrides are preserved by the
upgrade. A deployment's effective profile must be in the reviewed
`supported_profiles`; the runner must never rewrite it to pass compatibility.
The publisher requires the candidate image's own default profile to be declared,
but allows other reviewed supported profiles. Do not list untested profile names.
The source SHA is persisted in `FSP_BUILD_COMMIT`.
Both images receive OCI revision/version/source labels.
`verify_images.py` verifies imports, ODBC presence, runtime versions and the
declared installed module IDs and driver flavor IDs. Driver inventory comes
from successful imports of each driver/plugin, not the capability matrix alone.
The actual inventory is written to `dist/image-capabilities.json`; manifest
assembly reads those module IDs and installed-driver flavor IDs and requires
them to match the reviewed declaration. No services are started.

`release.json` is the reviewed compatibility declaration, not a discovery
endpoint. Its minimum base is **3.2.5**, the first release containing
the shared-lock/preflight hooks. Legacy 3.2.4 installations need a separately
approved bootstrap to that base; this runner cannot retrofit hooks into them.
Package, chart, image defaults and the C++ runtime are aligned to 3.2.5.
Build and verify matching images before publishing. Do not lower the minimum
to advertise legacy upgrade support. Bootstrap 3.2.5 manually before using the
runner for a later approved release.

The release attaches `fsp-upgrade.json` (schema 1) and the hashed
`fabric-shortcut-proxy-<version>.tgz`. It attests both files and both pushed image
digests from the tag's source commit. The manifest contains canonical version,
source commit, pinned chart and image digests, and the reviewed compatibility
object. Existing releases are never overwritten. No release assets or images
have been published by adding these files.
