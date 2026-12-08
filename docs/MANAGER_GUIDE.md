# Manager Guide

The Enterprise Manager supervises Agents, reports fleet health, serves the
operator console, and hosts the Config Builder and Monitor. Start it with
`Manager.ps1` on Windows or `Manager.sh` on Linux/macOS. The control plane uses
port `9200` by default; Agents serve the S3 data plane from port `9000` upward.

Open `/_manager` on the Manager control-plane URL. Configure
`MANAGER_AUTH_ENABLED=1` and a non-empty Manager password before exposing this
surface beyond a local network.

## 1. Read the fleet view

The **Fleet** view shows whether the Manager is ready, the number of live and
registered Agents, gateway state, fleet memory, and each Agent's process state.

![Manager fleet view](images/manager-fleet.png)

Each Agent row lists its port, shard assignment, restart count, heartbeat age,
current and peak memory, and the tables it serves. An Agent is live when the
Manager has an active process and recent heartbeat. A registered external Agent
can be alive even when the Manager did not start its process.

Use the fleet view before changing configuration, restarting an Agent, or
opening the Fabric shortcut. Check that every expected Agent is registered and
that its heartbeat age is near the configured `HEARTBEAT_MS` interval.

## 2. Monitor runtime health

Select **Monitor** to inspect fleet health, table status, request activity, and
operational alerts. The Manager aggregates its own state and Agent heartbeats;
it does not expose database credentials or token keys.

![Manager monitor view](images/manager-monitor.png)

Use Monitor after a deployment, source change, or Open Mirroring publish. A
quarantined table identifies a source or validation failure without taking down
healthy tables. Use the reported error, `/readyz`, and Agent logs to repair the
source before forcing a retry or restart.

## 3. Watch memory trends

Select **Show memory trends** in Fleet to graph the retained memory samples for
each Agent.

![Manager memory trends](images/manager-memory-trends.png)

`MEMORY_ALERT_THRESHOLD_MB` defaults to `800`; `MEMORY_RESTART_THRESHOLD_MB`
defaults to `1200`. The Manager records `MEMORY_HISTORY_SAMPLES` measurements
per Agent. Investigate sustained growth before an Agent reaches its restart
threshold. For proxy-side Arrow tokenization fallback, begin with one fallback
materialization per Agent and `STREAM_BATCH_ROWS=100000` or lower.

## 4. Control Agents safely

The Manager console presents the following lifecycle actions for each local
Agent:

| Action | Use | Result |
| --- | --- | --- |
| Start | A supervised Agent is stopped | Starts the configured Agent process |
| Stop | Planned maintenance or diagnostics | Stops the Agent; the Manager no longer serves its data-plane port |
| Restart | Clear a materializer failure or recover a stopped worker | Drains available workers, recycles processes or configured AKS pods, and waits for readiness and fresh registration |
| Drain | Finish current materialization before a graceful recycle | Stops new assignments, returns `503` from readiness, finishes accepted materialization tasks, then allows the request-drain grace interval before recycling |
| Forget | Remove a dead external registration | Available only when the Agent no longer has a live heartbeat |

Use **Apply saved configuration** after saving source, table, column-policy, or
tokenization changes. This restarts the complete materializer cohort rather than
restarting StatefulSet ordinals in descending order. In snapshot mode, a durable
minimum-generation fence prevents followers from joining the previous table plan,
even when followers restart before shard zero. Individual operations remain available
outside multi-worker snapshot mode; otherwise select the complete cohort.

The confirmation shows exact targets, a configuration revision, saved restart-bound
settings, and environment overrides. The saved-settings list is not a diff against
every worker's active configuration. **System** shows prospective effective values
and their source. Environment values win over saved JSON; changing a Secret,
ConfigMap, listener, shard count, artifact-store location, or other deployment-owned
setting requires the corresponding deployment or Manager change. Worker restarts
cannot change a pod's environment. Do not use **Shutdown Manager + all Agents** as
a routine configuration apply.

A signed-in local, OIDC, or Entra user with `system.admin` needs no `ADMIN_TOKEN`.
Non-administrators cannot run operations. Session mutations require the same origin;
the operations API also requires a non-simple `X-FSP-Operation` header. The legacy
`X-Admin-Token` header remains an explicit break-glass option for scripts when the
deployment's outer operator authentication also permits the request. Do not put
tokens in browser URLs. The older per-Agent restart/drain and rolling-restart APIs
return 409 for managed materializers; use the tracked operations API instead.

When TLS terminates at a reverse proxy, preserve the public `Host` header and set
`X-Forwarded-Proto` to the external request scheme. Configure `FORWARDED_ALLOW_IPS`
with the trusted proxy IPs or CIDRs; Helm exposes this as
`manager.forwardedAllowIps` (default `127.0.0.1`). Without that trust, Manager sees
HTTP behind an HTTPS ingress and rejects browser actions with
`same-origin operator request required`. Trust only controlled proxy networks,
restrict access to Manager, and do not use `*` to bypass this check. Changing the
Helm value rolls the Manager; it does not require restarting materializers.

Progress distinguishes queued, draining, restarting, waiting-ready, succeeded,
failed, and interrupted operations. Success requires fresh process/container
identity, registration, and readiness, not just command submission. Missing drain
acknowledgements or ongoing work cause a timeout without force-killing that work.
Recovering stopped workers does not require a live registration. Changing saved
configuration during an operation prevents it being reported as successfully applied.

Only one materializer operation can hold the artifact-store CAS lock. The current
record survives Manager restarts; an interrupted Manager's unfinished operation
blocks a retry until its deadline expires. Inspect readiness before retrying.
Actor, scope, configuration revision, timestamps, and outcome are retained under
`.fsp/admin-operations/` in the artifact store and emitted to structured logs
(also to the standard audit sink when enabled). Operations never delete saved
configuration, credential files, selected modules, PVCs, or `CURRENT`; separate
serving agents retain the last published image until a replacement is published.
A local deployment serving through the materializer processes has a maintenance
window while the whole cohort is restarting.

### AKS lifecycle opt-in

Set these Helm values for portal-controlled materializer operations:

```yaml
manager:
  materializerLifecycle:
    enabled: true
    timeoutSeconds: 600
materializer:
  credentialStoreEnabled: "1"
```

The chart creates a dedicated Manager lifecycle service account, a namespaced
Role, and a RoleBinding. Permissions are limited to reading the named materializer
StatefulSet and reading/deleting its enumerated pods. There is no pod listing,
exec, deployment patching, secret access, or cluster-wide role. UID ownership
checks and delete preconditions prevent operations on unrelated or replaced pods.
The Manager matches registered materializers to verified pod IPs, not agent-ID
spelling; default `pod-name:9000` and site-prefixed IDs are supported.
Autoscaling is rejected with this opt-in: change replicas through Helm so the
exact pod-name permissions remain synchronized.

The dedicated account is named `<release>-manager-lifecycle`. If using Azure
Workload Identity or GKE Workload Identity, create the matching federated/IAM
binding for this account before enabling it; copying annotations does not create
external identity bindings. Restrictive NetworkPolicies must permit Manager
egress to the Kubernetes API. Workers still need access to their source credentials
and tokenization keys; the read-only credential-store mount is not replaced or
weakened by lifecycle controls.

Without this opt-in, externally supervised lifecycle controls report unavailable.
No arbitrary workload, namespace, or shell command can be supplied from the UI.

### Operations API

1. `GET /_manager/api/materializers` returns targets, the current operation,
   configuration revision, and restart/override information.
2. `POST /_manager/api/materializers/operations` starts an operation with 202:

   ```json
   {"action":"apply_configuration","target":"all","configuration_revision":"\"<revision>\""}
   ```

   Send `Content-Type: application/json` and
   `X-FSP-Operation: materializer-lifecycle` with normal operator authentication.
   Actions are `drain`, `restart`, and `apply_configuration`; a single target must
   exactly match a name from the preview. Configuration application requires `all`.
3. `GET /_manager/api/materializers/operation` reconnects to durable progress.

A stale revision or conflicting operation returns 409. An accepted operation can
later fail; poll status and inspect the operation ID in Manager logs.

## 5. Choose supervision and gateway modes

`MANAGER_SUPERVISION_MODE=local` is the default. The Manager starts child Agent
processes and restarts them after transient failures. Use
`MANAGER_SUPERVISION_MODE=external` when Kubernetes, systemd, or another
orchestrator owns Agent lifecycle. External Agents must register with the
Manager and advertise a routable host.

Set `ENABLE_GATEWAY=1` to run the built-in round-robin S3 gateway in front of
the Agent fleet. Point Fabric at the gateway instead of an individual Agent.
For an external load balancer, follow [EXTERNAL_LB_RUNBOOK.md](EXTERNAL_LB_RUNBOOK.md).

In HA mode, one Manager holds a compare-and-swap leader lease and supervises
the fleet. Standbys publish presence heartbeats and remain available for health
checks. Their mutating control endpoints return retryable `503` responses until
takeover.

The supported guarantee is lease-based active/passive over a shared local, NFS
or SMB artifact directory with atomic exclusive file creation and atomic
rename. Each takeover increments a fencing term. Registry, pending command,
drain and rolling-restart state is committed in the fenced lease record.
Materialization requests, tasks, results and published snapshots remain in the
durable work queue. Accepted durable work has an RPO of zero; an HTTP request
in flight during takeover can fail and must be retried.

Takeover occurs after `LEADER_LEASE_TTL_MS` plus at most one
`LEADER_LEASE_RENEW_MS` polling interval. `GET /healthz` and `GET /readyz`
report the leader owner, fence, lease age, remaining TTL, Manager presence and
degraded reasons. HA is degraded when the shared store is unavailable, the
lease is missing or expired, or no healthy standby has reported within two
lease TTLs.

This mode does not provide Raft consensus. Deploy the shared directory on
storage that meets the required atomic filesystem semantics, and use one
stable Manager service address so Agents retry the new leader without
configuration changes.

Open Mirroring scheduling runs only on a fully activated primary. The scheduler
checks the live Manager fence before target, table, landing-zone and cursor
mutations, and is cancelled before primary step-down completes.

### Control contract and materialization queue

Manager and Agent registration uses control contract 1.1. Version 1.0 Agents remain
compatible during the migration window. Agents advertise `materializer` or `serving`
capabilities so queue scheduling does not send source-query work to serving-only Agents.

The durable queue is enabled by default. `POST /control/materialize` creates or reuses a
request in the shared artifact store, Python materializer Agents run the split queries,
and the Manager verifies each Parquet object before publishing the snapshot. C++ Agents
keep the existing request shape and remain serving-only.

Check `GET /control/work-queue` for state counts and oldest queued age. Cancel a request
with `POST /control/work-queue/requests/{request_id}/cancel`. Retry a failed task with
`POST /control/work-queue/tasks/{task_id}/retry`.

Set `MATERIALIZATION_WORK_QUEUE=0` and restart the Manager to use the direct compatibility
path during the migration window. This stops queue dispatch without deleting queue records
or published objects.

See [CONTROL_WORK_QUEUE.md](CONTROL_WORK_QUEUE.md) for task states, ownership fields,
result codes, security rules, and compatibility behavior.

## 6. Use the Config UI

Select **Config UI** to manage sources, tables, Open Mirroring targets,
tokenization policies, credentials, and saved settings. The Manager hosts this
at `/_config`; changes to source URLs, Agent count, ports, TLS, materialization
mode, or Manager authentication require a Manager restart.

See [CONFIG_BUILDER_GUIDE.md](CONFIG_BUILDER_GUIDE.md) for screen-by-screen
configuration instructions. Return to Fleet after an apply or restart and check
that all expected Agents register and serve the correct tables.

### Software release checks and approved deployments

System Administrators can use **Config UI > Operational > System > Software
updates** to check official GitHub releases. The panel shows the installed
version/build, deployment mode, component versions, release publication date,
release notes, and durable deployment history. A missing component version,
mixed fleet, offline GitHub, or absent release artifact blocks automatic
deployment rather than proving the installation is current.

The default `stable` channel ignores prereleases. Set
`manager.upgrade.channel=prerelease` to include them. Comparison uses semantic
version precedence, not GitHub publication order or new commits on `main`.
Empty release notes link to the changelog at the selected release tag, explicitly
labelled as a repository fallback.

Release discovery works without deployment privileges. Automatic deployment
supports only the fixed-replica AKS Helm topology with lifecycle control enabled.
Standalone, local-supervised, Docker, and other Kubernetes installations use
the [manual deployment instructions](../infra/fsp-demo/README.md).

Before enabling Update, the deployment owner must:

1. Manually bootstrap a hook-capable base installation and shared artifact store.
   The installed Manager must contain `fabric_shortcut_proxy.updates.preflight`;
   a version number alone does not establish this.
   The fixed localhost hooks also require configured Manager bootstrap
   administrator credentials inside the Manager. Entra-only installations
   without those credentials must use manual deployment; portal initiation
   itself continues to use the signed-in administrator session.
2. Publish an official semantic-version release with `fsp-upgrade.json`, compatible
   chart, immutable Python/C++ images, and verified GitHub build attestations.
   Older releases without this contract remain viewable but not deployable.
3. Configure the protected GitHub Environment `fsp-upgrade`, required reviewers,
   and a Linux self-hosted runner labelled `fsp-upgrade`. Give that runner private
   AKS access and namespace-scoped deployment credentials. Set `FSP_NAMESPACE`
   and `FSP_HELM_RELEASE` in the protected environment, never in browser inputs.
4. Mount an existing Kubernetes Secret containing a repository-scoped GitHub
   credential with Contents read and Actions write permissions into Manager only.
   The web application receives no additional Kubernetes upgrade permission.
5. Pin the reviewed deployment workflow ref and its full commit SHA:

```yaml
manager:
  materializerLifecycle:
    enabled: true
  configBuilderEnabled: "1"
  upgrade:
    enabled: true
    channel: stable
    workflowRef: refs/heads/approved-upgrades
    workflowSha: "<40-character reviewed commit SHA>"
    githubSecretName: fsp-upgrade-github
    githubTokenKey: token
materializer:
  credentialStoreEnabled: "1"
cppAgent:
  autoscaling:
    enabled: false
```

The approved workflow must exist on the repository default branch for GitHub
dispatch. A moved workflow ref requires deployment-owner review and a new pinned
SHA. See the [runner and publication setup](../infra/upgrade/README.md) for tooling,
permissions, release contract, and recovery details. Do not put credentials in
Helm values or commit them.

An administrator reviews release notes, compatibility, expected disruption,
migrations, and rollback limitations, confirms a recoverable backup, and types
`UPDATE <version>`. Reviews expire after 15 minutes. The API re-fetches the
release and verifies the workflow pin before dispatch. The protected deployment
job validates provenance, modules/drivers, configuration and keys, drains
materializers, establishes a snapshot generation barrier, and upgrades the chart
with immutable images while preserving live values and persistent data.

The shared artifact-store maintenance lock prevents overlapping lifecycle or
upgrade operations and survives Manager/browser restarts. Progress links to the
GitHub run; success requires the approved Manager build, all target component
versions and readiness, and runner verification of actual images and preserved
configuration. History retains actor, versions/builds, release notes, timestamps,
deployment reference, outcome, and recovery state without storing credentials.

If dispatch times out, the outcome is unknown: the lock remains held to prevent
duplicate deployment. Refresh status and inspect the protected workflow before
operator recovery. An unverified or missing workflow is not evidence that no
deployment ran. Do not delete the lock while a job could still mutate the
installation. Automatic upgrades reject irreversible migrations; backups and
compatibility review are still required for reversible releases. Helm rollback
does not undo source-system changes, key rotation, or incompatible data changes.

### Software updates API

- `GET /_config/api/updates`: installed state, reviewed release, operation/history.
- `POST /_config/api/updates/check`: refresh official release metadata.
- `POST /_config/api/updates/operations`: approve a reviewed release with
  `review_id`, `confirmation`, and `backup_confirmed=true`.

All endpoints require an authenticated `system.admin` operator. Mutations also
require same-origin protection and `X-FSP-Operation: software-upgrade`; a legacy
admin token alone is not accepted. The fixed `/quiesce` hook is for the approved
runner's authenticated in-pod preflight, not arbitrary deployment commands.

## 7. Operational checks

1. Confirm `/_manager` reports every expected Agent as alive and registered.
2. Confirm Agent-auth audit records report `active`, not `compatibility`, and
   investigate `missing`, `malformed`, `invalid`, `expired`, or
   `misconfigured` reason codes.
3. Confirm `/healthz` returns `200`; use `/readyz` to confirm the source and
   table snapshots are ready.
4. Confirm `/control/work-queue` reports `scheduler_running=true` on the primary
   Manager when queued materialization is enabled.
5. Review Monitor for quarantined tables, restart counts, and memory alerts.
6. Before a rolling restart, confirm a second Agent or a maintenance window is
   available for every table.
7. After a source or mirror change, use Config Builder **Check health** before
   publishing and inspect the resulting background job.

## 8. Upgrade and rotate Agent credentials

For an existing Basic-authenticated fleet, upgrade in this order:

1. Start the upgraded Manager with `AGENT_AUTH_MODE=compatibility` and a new
   active `AGENT_TOKEN`.
2. Add that active token to Python and C++ Agent secret sources. Remove
   `MANAGER_AUTH_USERNAME` and `MANAGER_AUTH_PASSWORD` from Agent workloads.
3. Roll Agents and verify registration, heartbeats, claims, and task results.
4. Confirm Agent-auth audit records use the `active` source.
5. Set `AGENT_AUTH_MODE=required`, restart Manager, and retain operator Basic or
   Entra settings on Manager only.

Compatibility mode exists for one release. For rollback during that window, set
the Manager back to `compatibility`; keep the active token configured and do not
change operator credentials.

For routine rotation, set the new token as `AGENT_TOKEN`, the old token as
`AGENT_TOKEN_PREVIOUS`, and an absolute Unix UTC deadline in
`AGENT_TOKEN_PREVIOUS_VALID_UNTIL`. Restart or refresh Manager, then roll Agents
with only the new token. Verify every Agent uses the active source. After the
deadline, confirm the old token returns `401`, then remove the previous token and
deadline. A Manager restart does not extend the deadline.

For deployment topology and service setup, see [Chapter 8: Operations](manual/08-operations.md)
and [Enterprise_Deployment_guide.md](Enterprise_Deployment_guide.md).
