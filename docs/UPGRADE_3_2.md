# Upgrade to 3.2

Version 3.2.5 adds administrator-session materializer lifecycle controls and
official GitHub release checks with opt-in approved AKS deployments. It aligns
the C++ runtime with the Python release version. It retains the 3.2.0 operator
API contract, 3.2.2 GKE/GCS support, 3.2.3 Azure Databricks Pro SQL Warehouse
support, and 3.2.4 read-only BigQuery support and fixes. AWS and shared
cross-cloud failover remain separate work.

## Before upgrading

- Back up the configuration and encrypted credential store using the
  [backup guidance](BACKUP_RESTORE.md). Keep the images and chart from the
  version you are upgrading from available for rollback.
- Upgrade Lite and Enterprise together. Enterprise 3.2.5 requires exactly
  `fabric-shortcut-proxy==3.2.5`. Roll out matching Manager, Python
  materializer, catalog, and regional-reader images.
- The chart defaults to Python and C++ image tags `3.2.5`. Publish and verify
  those images before deploying, or configure the intended immutable image
  digests. The C++ serving Agent now reports `cpp-3.2.5` so approved releases
  can verify a version-consistent fleet.
- Quiesce configuration writes during a mixed-version rollout. The 3.1.0
  runtime does not enforce the new revision contract or cooperate with its
  writer lock.

## Databricks

The Lite package requires SQLAlchemy 2.0.x for Databricks connector
compatibility. Choose an explicit, unique, non-null integer split key.
Modulo splits now include negative keys; refresh existing Databricks tables
that use modulo splits and can contain negative keys to republish those rows.
`/readyz` and Config Builder describe the fallback costs, including whole-split
fetches. See the [Databricks live gate and split sizing guidance](SOURCE_CAPABILITIES.md#databricks-live-exit-gate-189).

## BigQuery

BigQuery is supported for read-only source access. Install the `bigquery` extra,
configure the GCP project and dataset, and authenticate with ADC or workload
identity. Choose an explicit integer split key. BigQuery has synchronous
execution and fetches each complete split result before Parquet generation; it
does not provide primary-key reflection, bounded-memory streaming, or a
production per-query billed-bytes setting. Apply project-level billing controls.
See the [BigQuery live gate and capability limits](SOURCE_CAPABILITIES.md#bigquery-live-exit-gate-194).

## Helm Manager

Keep `manager.modulePackagesDir` on writable config storage. If you enabled
`federation.replicaUploadSpool`, verify that the rendered Manager has one
`TMPDIR` entry pointing at `/run/fsp-replica-spool`. The module installer uses a
separate temporary directory under the package target.

## Operator API changes

### Administrator controls and manual bootstrap

Version 3.2.5 adds administrator-session materializer drain/restart/apply and
official GitHub release checks. On AKS, enable the namespaced lifecycle role
and encrypted credential-store support before using the materializer controls.
Behind HTTPS ingress, configure only the trusted proxy addresses for forwarded
headers. See [operations](manual/08-operations.md#apply-configuration-without-restarting-the-cluster).

Automatic deployment remains opt-in and requires attested release assets,
protected CI, and an installed base with upgrade hooks. The approved runner's
minimum base is 3.2.5. Bootstrap older installations manually with reviewed,
matching chart and image digests before using the portal for a later release.
An older `cpp-1.0.0` image still blocks a version-consistent fleet; upgrading the
Manager alone does not resolve it. Preparing 3.2.5 does not certify a complete
automatic-upgrade path. See
[software updates](manual/08-operations.md#software-updates).

### Configuration and error contracts

Configuration reads return an `ETag`. Native save and apply requests can pass
it in `If-Match` to reject stale writes; native requests without that header
remain unconditional. Typed source/table requests must send
`X-FSP-Configuration-Contract: 3.1.0` and the last ETag for writes. The header
identifies the typed contract, not the package version.

Catalog, Manager, and Config Builder operator errors now use
`application/problem+json` and expose a stable code and correlation ID. Client
parsers must accept the new content type and body. In particular, request
validation details and server-error details can be replaced to avoid exposing
submitted values. Agent control, S3, health, and HTML protocols are unchanged.
See the [Config Builder guide](CONFIG_BUILDER_GUIDE.md) for routes and limits.

## S3/GCS beta

The catalog and primary publication store remain on Azure. The beta adds
opt-in S3/GCS data-plane replicas and regional readers; it does not make
S3/GCS a Manager control store. Use non-production data and configure cloud
identity, network access, and a suitable Manager upload spool. The
[beta gate and limitations](FEDERATED_ARTIFACTS.md#cross-cloud-beta-release-gate)
do not replace live-provider, identity, Fabric-read, residency, or failover
acceptance for production support.

The default Python image does not include Enterprise or the S3/GCS extras.
Build and verify the [cloud-enabled image](../deploy/helm/fabric-shortcut-proxy/README.md#prerequisites)
before configuring the beta workloads.

## Rollback

Stop configuration writes, roll back the chart and matching images together,
and verify readiness and the previous source and regional reads. Configuration
saved by 3.2.5 is not automatically reverted; verify it against the rollback
version or restore the pre-upgrade backup before resuming writes. Do not assume
that a 3.1.0 client enforces `If-Match`.
