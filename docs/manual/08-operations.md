# Chapter 8: Operations

This chapter covers running the service day to day: starting it, the operational endpoints,
monitoring, managing freshness, scaling the fleet, and troubleshooting. It builds on the
Manager/Agent model from chapter 3.

## 8.1 Running the service

- **Lite:** `python main.py` runs a single agent on port 9000.
- **Enterprise:** `Manager.ps1` / `Manager.sh` start the Manager (control plane, port 9200)
  and one or more supervised agents (data plane, port 9000 and up). See chapter 4 for the
  launcher flags.
- **Enterprise AKS:** Kubernetes runs the Manager, materializer StatefulSet, C++ serving
  Deployment, and nginx proxy as the `fsp` Helm release. `Start-FspDemo.ps1` starts Azure
  dependencies; `Deploy-FspDemo.ps1` installs or upgrades workloads.

Run under a dedicated low-privilege account. On Linux, wrap the launcher in a systemd unit
(see [installation/Linux_Deployment.md](../installation/Linux_Deployment.md)); on Windows,
run it as a service under a gMSA or local service account
([installation/Windows_Deployment.md](../installation/Windows_Deployment.md)).

### Check the installed version

On Linux, use the same Python environment that runs the Manager or Agent:

```bash
python -c "from importlib.metadata import version; print(version('fabric-shortcut-proxy'))"
```

In the Config Builder, a System Administrator can open **Operational > System >
Software updates** to inspect the running version, build commit, deployment mode,
and component versions. For containers, also record the deployed image digest.
A package version alone does not identify the source commit or prove image provenance.

### AKS stop/start and endpoint durability

Stopping an AKS cluster stops the nodes and causes a service outage. Starting the same cluster
does not normally delete Kubernetes Services or their Azure LoadBalancer frontends, so the
internal Agent endpoint should return after the Agent pods become ready. During startup, wait
for `/readyz` and Service endpoints before testing Fabric.

Deleting and recreating the `LoadBalancer` Service is different. Azure can assign a new private
frontend IP, leaving a manually configured gateway or DNS record pointed at the old address.
Use a private DNS hostname for the Fabric endpoint. The enterprise Helm values pin
`fsp-nginx-private` to a private application-subnet IP on port 443. Never use a pod IP or
ClusterIP as the gateway endpoint.

After a cluster restart or Service change, verify:

```bash
kubectl -n fabric-shortcut-proxy get svc fsp-nginx-private -o wide
kubectl -n fabric-shortcut-proxy get endpointslice \
  -l kubernetes.io/service-name=fsp-nginx-private -o wide
curl -fsS https://<agent-private-fqdn>/healthz
```

### Helm release operations

Run the supported upgrade path from the repository root:

```powershell
./infra/fsp-demo/Deploy-FspDemo.ps1 -WhatIf
./infra/fsp-demo/Deploy-FspDemo.ps1
```

Inspect history or roll back through private AKS Run Command:

```powershell
az aks command invoke --resource-group <resource-group> --name <aks-name> `
  --command "helm history fsp -n fabric-shortcut-proxy"
az aks command invoke --resource-group <resource-group> --name <aks-name> `
  --command "helm rollback fsp <revision> -n fabric-shortcut-proxy --wait --timeout 15m"
```

The Namespace, PVs, and PVCs use Helm's keep policy. A Helm uninstall or rollback must not be
treated as infrastructure or data cleanup. See the
[migration guide](../HELM_MIGRATION_GUIDE.md).

### Apply configuration without restarting the cluster

Sign in as a System Administrator, save changes, then open **Operational >
System > Open materializer controls**. Use **Apply saved configuration** to
restart the complete materializer cohort. No legacy admin token is required
for an authenticated administrator.

The confirmation lists targets, configuration revision, saved restart-bound
settings, and environment overrides. Drain stops new assignments, waits for
accepted materialization work, then gracefully recycles. Restart can also
recover stopped workers. Applying configuration uses a generation barrier so
snapshot followers cannot rejoin the previous table plan.

Wait for **succeeded**, which requires new process/container identity, readiness,
and re-registration. If the operation fails or is interrupted, inspect its ID
in Manager logs before retrying. One operation runs at a time. Do not force a
second restart while the first is waiting for in-flight work.

On AKS, enable `manager.materializerLifecycle.enabled=true` and
`materializer.credentialStoreEnabled="1"` through Helm first. This grants the
dedicated Manager service account access only to the configured materializer
StatefulSet/pod names. Configure its workload-identity federation/IAM binding
and Kubernetes API network access before enabling it. Autoscaling is not
supported with the exact-name lifecycle role; change replicas through Helm.

The operation does not delete PVCs, modules, saved configuration, secrets, or
the active published snapshot. Serving agents keep the previous image until a
replacement is published. Environment/Helm settings cannot be changed by
restarting a worker; Manager-only changes still require a Manager restart.
See [Manager lifecycle controls](../MANAGER_GUIDE.md#4-control-agents-safely)
for the API, failure states, and audit records.

### Software updates

Sign in as a **System Administrator** and open **Operational > System > Software
updates**. The panel shows the running version/build, deployment mode, and
component versions. **Check for updates** reads official GitHub releases, not
new commits on `main`. Stable releases are the default; a deployment owner can
explicitly enable the prerelease channel.

Review the candidate's publication date and release notes before selecting
Update. An empty release body uses a labelled link to the repository changelog
at that release tag. Offline/rate-limited GitHub and missing release artifacts
are reported as unavailable or blocked, not as confirmation that FSP is current.

Automatic Update is opt-in and supports the fixed-replica AKS Helm deployment
only. Other installation modes show the
[manual deployment instructions](../../infra/fsp-demo/README.md). The deployment
owner must first bootstrap a Manager with upgrade hooks, publish compatible
attested images/chart and `fsp-upgrade.json`, configure a protected GitHub
deployment environment and scoped runner, and pin the approved workflow commit.
See [setup and permissions](../MANAGER_GUIDE.md#software-release-checks-and-approved-deployments)
and the [runner contract](../../infra/upgrade/README.md). Existing releases without
approved deployment artifacts cannot be installed from the portal.

#### Upgrading from 3.2.4

Version **3.2.5** introduces these lifecycle and software-update controls.
The `3.2.4` release published on 2026-12-01 has no approved upgrade manifest
and does not include the upgrade hooks.

The approved deployment runner requires **3.2.5** as its minimum installed base.
Bootstrap legacy 3.2.4 installations manually with the reviewed 3.2.5 chart and
matching images before using the portal for a later approved release. The C++
runtime now reports `cpp-3.2.5`; an old `cpp-1.0.0` image still produces a
mixed-version blocker even if every pod is Ready. Deploy a verified matching
image rather than relabelling an old one.
See the [publishing prerequisites](../../infra/upgrade/README.md#publishing).

Before approving:

1. Read compatibility, module/driver requirements, migration notes, expected
   disruption, and rollback limitations.
2. Back up configuration, encrypted credentials and their key, user directory,
   and persistent artifact data. Confirm you can restore them.
3. Acknowledge the backup, type the displayed `UPDATE <version>`, and select
   **Update**. The reviewed release expires after 15 minutes.
4. Follow the durable operation and GitHub deployment link through preflight,
   deployment, and verification. Reopening System resumes progress and history.

The deployment drains materializers and starts a fresh snapshot generation
before reporting all target versions/build and readiness verified. It preserves
live Helm values, secrets, workload identity, configuration, and PVC data.
Materialization pauses during replacement; serving availability still depends
on the existing healthy serving replicas. Do not start another maintenance
operation or restart the cluster while an update is active.

A failed or ambiguous deployment is not a successful update. If dispatch outcome
is unknown, refresh and inspect the protected GitHub run; the shared maintenance
lock stays held to prevent duplicates. Recovery status distinguishes verified
recovery from manual intervention. Do not clear the lock until the deployment
owner proves no job can still mutate the installation. Irreversible migrations
require a separate manual deployment; Helm rollback does not restore changed
source data or recover lost keys.

## 8.2 Operational endpoints

| Endpoint | Method | Purpose |
|---|---|---|
| `/healthz` | GET | Liveness; 200 while the process is up |
| `/readyz` | GET | Readiness; 200 when the snapshot is built and the source DB is reachable, else 503 |
| `/_manager/api/materializers` | GET | Materializer targets, configuration revision, restart-bound settings, and environment overrides |
| `/_manager/api/materializers/operations` | POST | Start an administrator-authorized drain, restart, or saved-configuration application |
| `/_manager/api/materializers/operation` | GET | Read the durable current lifecycle operation and its outcome |
| `/_config/api/updates` | GET | Read administrator-only running versions, reviewed release, deployment blockers, and upgrade history |
| `/_config/api/updates/check` | POST | Check official GitHub releases and review compatibility and release notes |
| `/_config/api/updates/operations` | POST | Approve a reviewed upgrade; requires configured deployment integration and explicit confirmation |
| `/metrics` | GET | Prometheus text exposition: request counts, bytes served, cache hit/miss, SQL latency |
| `/_admin/stats` | GET | JSON metrics snapshot plus cache occupancy |
| `/_admin/timeline?table=` | GET | Per-table Fabric read timeline: proxy time vs Fabric-side gaps |
| `/_admin/trace?table=&kind=&status=` | GET | Raw request log, newest first (for example `?status=404`) |
| `/_admin/trace/reset` | POST | Clear the trace buffer before a fresh Fabric run |
| `/_admin/objects?table=` | GET | Declared vs cached size per served object (pinpoints size-drift 404s) |
| `/_admin/schemas?table=` | GET | Resolved logical types per column, with risky-type flags |
| `/_admin/refresh` | POST | Re-read the source and publish a new snapshot |
| `/_admin/gc` | POST | Run retention garbage collection now |
| `/_admin/publish-image` | POST | Publish a complete serving image (data + metadata) |
| `/_config/api/open-mirror/health` | POST | Run read-only dependency checks for an edited Open Mirror target |
| `/_config/api/open-mirror/publish` | POST | Start an on-demand Open Mirroring background job |
| `/_config/api/open-mirror/publish/jobs/latest` | GET | Read the latest Open Mirroring job and per-target status |
| `/_config/api/backup` | POST | Download a password-encrypted portable backup |
| `/_config/api/restore` | POST | Restore a multipart backup upload; restart required |

The config builder (`/_config`) and the monitor (`/_monitor`) are served on the Manager
control plane, or on the agent's own port in Lite mode. In the enterprise edition the admin
console is at `/_manager`.

For a screen-by-screen guide to fleet status, memory trends, Agent lifecycle actions,
and rolling restarts, see [MANAGER_GUIDE.md](../MANAGER_GUIDE.md).

## 8.3 Monitoring

Enable the read-only monitor with `ENABLE_MONITOR=1`. In Enterprise, open the
authenticated `/_manager` console and select **Monitor**. Lite mode opens
`/_monitor/`. The dashboard shows
per-table read and request stats, Fabric-side gaps, per-request query lag (Fabric → SQL →
Parquet → out), current snapshot and version per table, cache occupancy including pinned
splits, process and SQL metrics, active cluster alerts, and health history over a
selectable 1-hour, 5-hour, or 24-hour window.

For a metrics pipeline, scrape `/metrics`. The request timeline (`REQUEST_TRACE=1`, on by
default) powers `/_admin/timeline` and the monitor. Use `/_admin/objects` to diagnose
size-drift 404s and `/_admin/schemas` to check resolved column types before wiring a
shortcut.

## 8.4 Managing freshness

Auto-refresh is off by default. Turn it on and pick a strategy (chapter 2):

```powershell
$env:AUTO_REFRESH = "1"
$env:REFRESH_STRATEGY = "auto"        # auto | dialect_probe | content_hash | ttl | manual
$env:REFRESH_POLL_SECONDS = "600"
```

- `auto` uses a cheap dialect change probe and falls back to a full content hash when
  `REFRESH_ALLOW_FULL_PULL=1`.
- `dialect_probe` uses only the dialect-specific change probe.
- `content_hash` publishes only when the materialized content hash changes.
- `ttl` refreshes on a fixed interval.
- `manual` publishes only on `POST /_admin/refresh`.

To publish on demand instead of on a timer, `POST /_admin/refresh`. Note that random
tokenization is incompatible with content-based refresh and the proxy rejects that
combination at startup.

## 8.5 Open Mirror publishing

The Manager publishes targets from `config.open_mirror.json` on a schedule when
`OPEN_MIRROR_PUBLISH=1`. The interval is controlled by `OPEN_MIRROR_INTERVAL_SECONDS`; a
target can also be published on demand from the Config Builder with **Publish now** or **Dry run**.
On-demand requests return a job id immediately. The UI polls that job and shows per-target and
per-table status, so navigation does not interrupt publishing. Only one on-demand job runs at a
time, and the latest status remains queryable while the Manager process remains up.

Use **Check health** before the first publish or after changing a source credential, schema, or
Fabric target. It checks the target currently shown in the editor, even before it is saved, and
reports configuration, Manager credential freshness, source query access, table key/watermark
columns, Fabric mirroring status, and landing-zone listing access independently. The check is
read-only: it does not start Fabric mirroring, read source rows, write OneLake files, or advance
publication state. A warning identifies a condition that may need attention, such as a saved
credential awaiting Manager restart, a nullable or string watermark, or a mirror that is not
`Running`; an error or blocked result must be resolved before publishing.

Before reading a OneLake target's source tables, the Manager checks the mirrored database status.
When `self_healing` is enabled, it calls Fabric's mirroring start operation for `Initialized`,
`Paused`, or `Stopped`, then waits for `Running` within
`OPEN_MIRROR_PREFLIGHT_TIMEOUT_SECONDS`. `OPEN_MIRROR_START_COOLDOWN_SECONDS` prevents repeated
start attempts for the same target. This operation does not start or resume Fabric capacity.

Use watermark tracking for source-incremental upserts. Use snapshot tracking when delete detection
is required; it is a full-source scan. The state directory contains the committed cursor and
pending-file recovery metadata. Back it up with the landing-zone file indexes.

To force an operator-approved full load for one table, call:

```bash
curl -X POST http://localhost:9200/_config/api/open-mirror/reset \
  -H 'Content-Type: application/json' \
  -d '{"target_id":"fabric-sales","table":"sales","confirm":true}'
```

The reset endpoint requires all three fields. It preserves invalid state until this explicit
action, so a corrupt or unreadable state file never becomes an accidental full load.

If no data reaches Fabric, check the cycle in this order:

1. `open_mirror_cycle` with `replication_unavailable=1` means Fabric preflight failed before a
  source query. Check the Manager identity's Fabric permissions and mirrored database status.
2. `open_mirror_table_failed` with `pages_read=0` means source reflection or the first query
  failed. The message includes the final database-driver error after retries.
3. A missing table state file means no batch committed. A state file whose
  `published_rows_total` increases confirms that OneLake writes completed and were verified.
4. Large first pages can exceed driver timeouts or delay shutdown. Set `OPEN_MIRROR_MAX_ROWS` to
  a bounded value and use a non-null, monotonic watermark supported by a source index.

Restart the Manager after changing a saved source credential. Restarting only supervised Agents
does not refresh the Manager process that owns scheduled and on-demand Open Mirror jobs.

For tokenized Open Mirror targets, use the dedicated
[Open Mirror tokenization UAT](../TOKENIZATION_OPEN_MIRROR_UAT.md) before production use.
It covers deterministic tokens, omitted watermark controls, encrypted state, random-token
pending recovery, and key rotation.

## 8.6 Caching

Generated Parquet is cached in memory, and optionally on disk for warm restarts:

```powershell
$env:PARQUET_DISK_CACHE = "1"
$env:PARQUET_DISK_CACHE_DIR = "./.parquet_cache"
```

Snapshot splits are pinned (`PIN_MATERIALIZED_SPLITS=1`, default) so their data files stay
byte-identical while the snapshot is current, which prevents size-drift read failures. Cache
sizing and TTLs (`parquet_cache_max_bytes`, `metadata_cache_ttl`, `parquet_cache_ttl`) are
live settings that can change without a restart.

## 8.7 Scaling the fleet

The enterprise edition scales horizontally by running more agents behind the Manager.

- Set the agent count with `-AgentCount <n>` (or `AGENT_COUNT`). Agents are interchangeable
  because they serve from the shared artifact store.
- Enable the built-in round-robin gateway with `-Gateway` to front the fleet behind one
  Fabric-facing endpoint. Point the shortcut at the gateway.
- For production, you can front the agents with an external L7 load balancer instead; see
  [EXTERNAL_LB_RUNBOOK.md](../EXTERNAL_LB_RUNBOOK.md).
- Size-weighted split assignment (`shard_strategy=weighted`) balances large tables across
  agents.

Each agent idles near 300 MB, alerts at 800 MB, and auto-restarts at 1200 MB by default. The
supervisor restarts crashed agents with backoff and will not crash-loop on a permanent
configuration error; it emits a clear, redacted message instead. The scale design is in
[SCALE_ARCHITECTURE_PLAN.md](../SCALE_ARCHITECTURE_PLAN.md).

## 8.8 Materialization and data size

Understanding when data is read matters most for large tables. By default
(`MATERIALIZE_MODE=eager`) the proxy materializes each split at startup: it runs the split's
SQL and encodes the result as Parquet before serving begins. Iceberg and Delta manifests must
declare accurate row counts and file sizes; readers, including OneLake's Iceberg-to-Delta
virtualization, use the declared size to locate the Parquet footer. The `lazy` and `virtual`
modes (below) defer this per table instead of doing it all at startup.

What this means for, say, a 1 TB source table:

- **The first cold start reads the whole table once** and writes it as Parquet to the durable
  store. It is not re-queried from the database on every Fabric read; Fabric streams the
  already-materialized bytes on demand (ranged reads).
- **The stored footprint is Parquet-encoded, not raw 1 TB.** Parquet is columnar and
  compressed, so the on-disk size is materially smaller than the raw source, though still
  proportional to it.
- **Memory stays bounded.** With `STREAMING_PARQUET=1` each split materializes in row batches
  (`STREAM_BATCH_ROWS`, default 50,000) instead of loading whole into RAM; concurrency is
  capped by `MAX_CONCURRENT_GENERATIONS` and `SOURCE_MAX_CONCURRENCY` (0 means no source-query
  cap); the in-memory Parquet cache is capped by
  `PARQUET_CACHE_MAX_BYTES`. Durable bytes live on disk in the artifact store, not RAM.
- **Warm restarts skip regeneration.** With `PIN_MATERIALIZED_SPLITS=1` (default) and
  artifact-store serving, a restart serves the materialized splits from disk with no SQL and
  no re-read of the source.
- **A cluster divides the seed.** Each agent materializes only its shard of splits
  (`AGENT_SHARD_COUNT`); `shard_strategy=weighted` balances by bytes, not just count. So N
  agents each seed roughly `1 TB / N`, and non-owner agents wait for the owning shard to
  publish rather than re-reading the source.

Sizing guidance for large tables:

- Budget artifact-store or disk-cache space near the Parquet-encoded size, and keep
  `PIN_MATERIALIZED_SPLITS=1` with artifact-store serving so restarts do not re-read.
- Enable `STREAMING_PARQUET=1` to bound memory during the initial materialization.
- Keep range split planning (default) so each split scans only its key slice instead of the
  full table, and shard across agents to parallelize the seed.
- For a skewed key, set `split_balance=count` so each split holds ~equal rows (no straggler
  split). On SQL Server / PostgreSQL the boundaries come from the optimizer's statistics
  histogram with no data scan; elsewhere from `NTILE`, optionally capped by `split_sample_rows`.
- In `eager` mode expect a real cold-start cost. To avoid seeding tables no one reads, use
  `lazy` or `virtual` (below).
- Prefer a cheap change probe (`REFRESH_STRATEGY=auto` or `dialect_probe`) or `ttl` over
  `content_hash` for auto-refresh, because content hashing re-materializes the table to
  detect change.

### Arrow fallback capacity

`TOKENIZATION_FALLBACK=arrow` is an explicit exception for a source dialect that
cannot tokenize natively. It processes the selected source values in proxy memory
before Parquet encoding. On the Linux UAT host, deterministic-token fallback processed
250,000 rows in 1.841 seconds at 135,831 rows per second and added 112.3 MiB RSS.

Start production fallback at `STREAM_BATCH_ROWS=100000` or lower and one fallback
materialization per Agent. Monitor Agent RSS, source-query latency, and materialization
duration. Set `TOKENIZATION_FALLBACK=none` and restart if an Agent crosses its memory
restart threshold or source reads exceed their table timeout.

### Materialization modes (`MATERIALIZE_MODE`)

`MATERIALIZE_MODE` chooses **when** splits are built. It is restart-required.

- **`eager`** (default): build and pin every split at startup. Lowest read latency; the cold
  start reads the whole table; best for live/mutating sources.
- **`lazy`**: build a table's splits on the first read of that table, then pin them. Unread
  tables cost nothing at startup, so it suits large catalogs where consumers read a subset.
  Works for Iceberg and Delta; a multi-agent fleet needs a shared artifact store so shards
  serve byte-identical splits. The C++ serving agent participates via the Manager: on a store
  miss it asks the Manager (`POST /control/materialize`) to enqueue the table. Python
  materializer Agents query the source and write the splits. The Manager verifies the stored
  Parquet objects, publishes the metadata, and returns to the C++ Agent.
- **`virtual`**: build a table's splits on first read to learn their sizes, then keep **zero
  bytes at rest** — each split is regenerated deterministically on demand. It suits
  **immutable / append-only / snapshot-isolated** sources where the rows are stable between
  reads (Parquet output is byte-reproducible for a fixed library version). A determinism
  self-check fails closed if a split does not regenerate byte-identically, so a mutating
  source is caught rather than served with drift. Because regeneration is deterministic,
  multi-agent `virtual` is consistent without a shared store.

`lazy` and `virtual` are incompatible with auto-refresh and serving-image publishing. Set the
mode in the config builder (Global Settings) or `config.performance.json`.

## 8.9 High availability

Enable Manager HA with `-Ha` to use fenced active/passive failover over the
shared artifact store. Only a fully recovered primary supervises agents and
accepts mutations. A standby reports its presence and returns retryable `503`
responses until takeover. Health reports the owner, fence, lease age, remaining
TTL and healthy standby count. Roll agents with health-gated restarts
(`rolling_restart_health_timeout`).

### Durable materialization queue

`MATERIALIZATION_WORK_QUEUE=1` is the default. Queue requests, split tasks, claims, results,
and published manifests are stored under `_control/work-queue/v1` in the shared artifact
store. A Manager restart does not discard accepted work.

Check `GET /control/work-queue` on the Manager for queue state and scheduler ownership. The
primary reports `scheduler_running=true`; a standby reports a null scheduler. Manager
`/metrics` includes request, event, and result counters with the
`materialization_queue_` prefix.

Cancel a request:

```text
POST /control/work-queue/requests/{request_id}/cancel
```

Retry one failed task:

```text
POST /control/work-queue/tasks/{task_id}/retry
```

The Manager rejects stale claims after Agent lease changes, leadership takeover, or
generation replacement. `WORK_QUEUE_RETENTION_SECONDS` controls terminal queue-record
retention and defaults to 604,800 seconds. Retention does not remove published manifests or
data objects.

SQL Server snapshot transactions are owner-only. The scheduler uses the shard index from
Agent registration and sends those tasks only to the transaction owner. PostgreSQL exported
snapshots can run on each Agent that joined the generation.

For rollback during the 1.0 compatibility window, set
`MATERIALIZATION_WORK_QUEUE=0` and restart the Manager. The direct Manager query path resumes;
durable queue records remain available for diagnosis.

## 8.10 Agent supervision

`MANAGER_SUPERVISION_MODE=local` is the default: the Manager starts and restarts its
Agent child processes. Set `MANAGER_SUPERVISION_MODE=external` only when Kubernetes or
another orchestrator owns the Agent lifecycle; the Manager then accepts registered Agents
but does not spawn them.

### Source-read consistency contract

`GENERATION_SOURCE_CONSISTENCY` controls source reads for one published table generation.
It does not change the atomic serving-image activation described in the scale architecture.

Current runtime:

- `best_effort` is supported for every source;
- `snapshot` is supported for SQL Server and PostgreSQL;
- unsupported sources and mode combinations fail configuration validation.

`best_effort` allows planning and split queries to run on independent connections at
different times. It is suitable for static tables, append-only tables with an external
write fence, or materialization during a controlled quiet period. It does not guarantee
that concurrent source inserts, updates, deletes, or key changes produce one point-in-time
table image.

The `snapshot` contract is per table:

> Row-count planning, range planning, and every split query used for one table generation
> observe one source read point.

It is not an atomic snapshot across multiple tables or databases.

Phase 1 support:

| Source | Eager | Lazy | Virtual | Mechanism |
|---|---:|---:|---:|---|
| SQL Server | Yes | Yes | No | One owned `SNAPSHOT` transaction and connection per table |
| PostgreSQL | Yes | Yes | No | Exported snapshot imported by worker transactions |
| Other sources | No | No | No | Fail closed until a source provider is implemented |

Lazy snapshot mode acquires and plans the read point at process startup, then holds it until
the complete table is materialized on first access. If the table is not read before
`SNAPSHOT_MAX_LIFETIME_SECONDS`, the first read fails closed and requires a process restart
to acquire a new generation. Transaction-bound snapshot providers do not support virtual
mode because an evicted split cannot reopen the expired transaction read point.

Snapshot mode will fail before publication when:

- the source has no registered provider;
- SQL Server snapshot isolation is disabled;
- a worker cannot join the PostgreSQL exported snapshot;
- the read point expires or its owner is lost;
- the materialization mode cannot retain or reopen the read point.

The runtime must not fall back from `snapshot` to `best_effort`. A failed snapshot
generation must not update `CURRENT`.

`AUTO_REFRESH=1` is not supported with snapshot mode in this phase. Each refresh requires
a new read-point lifecycle and will be enabled only after refresh publication uses the same
plan and fencing rules.

SQL Server prerequisite:

```sql
ALTER DATABASE [your_database] SET ALLOW_SNAPSHOT_ISOLATION ON;
```

Long-running SQL Server snapshot transactions retain row versions in `tempdb`. Long-running
PostgreSQL exported snapshots retain an old `xmin` horizon and can delay vacuum cleanup.
Monitor snapshot age and keep `SNAPSHOT_MAX_LIFETIME_SECONDS` below the source's operational
limit. The default is 3,600 seconds.

Changing an existing multi-shard fleet between `best_effort` and `snapshot` requires a
coordinated materializer restart. Do not use an ordinal StatefulSet rolling update for this
mode change: the first new worker would see the old active generation, while shard 0 would
still run the previous mode.

```bash
kubectl -n fabric-shortcut-proxy scale statefulset/fsp-materializer --replicas=0
kubectl -n fabric-shortcut-proxy wait \
  --for=delete pod -l app.kubernetes.io/name=fsp-materializer --timeout=300s
kubectl -n fabric-shortcut-proxy scale statefulset/fsp-materializer --replicas=<count>
kubectl -n fabric-shortcut-proxy rollout status \
  statefulset/fsp-materializer --timeout=1200s
```

Ordinary image updates that keep the same consistency mode can continue to use the normal
rolling strategy.

An Agent sends a heartbeat every `HEARTBEAT_MS` (2,000 by default). The Manager marks it
dead after `HEARTBEAT_MISS_LIMIT` misses (3 by default). `AGENT_RESTART_BACKOFF_SECONDS`
and `AGENT_MAX_RAPID_RESTARTS` control the respawn delay and crash-loop cutoff. A
non-owning Agent waits `MATERIALIZE_WAIT_SECONDS` (30 by default) for its owner to publish
a split to the shared store.

## 8.11 Retention

Enable the retention garbage collector with `-RetentionGc` to prune orphaned Parquet splits
on a timer (`retention_gc_interval_seconds`), or trigger it once with `POST /_admin/gc`.

## 8.12 Troubleshooting

| Symptom | Likely cause | First check |
|---|---|---|
| `/readyz` returns 503 | Source unreachable or snapshot not built | Connection string, driver, DB reachability, startup logs |
| Fabric shows a 403 | SigV4 mismatch or unauthorized key | Access key, secret, per-key ACL for the bucket/prefix |
| Fabric read fails with a size mismatch | Split size drift | `/_admin/objects?table=`; keep `PIN_MATERIALIZED_SPLITS=1` |
| A table refuses to start or rows appear truncated | A split exceeds its effective row cap, or a validation error | Check the startup log and split plan; account for skew and adjust the effective cap or plan |
| Change-probe-unavailable warning | Source has no cheap probe | Set `REFRESH_ALLOW_FULL_PULL=1` or use `ttl` |
| A view fails to plan | No primary key detected | Set `key_column` for the view |
| Tokenized table fails at startup | Missing key, unsupported dialect, or refresh conflict | Read the redacted error; see chapter 7 |
| Open Mirror table stops after a restart | State is missing, corrupt, unreadable, or incompatible | Inspect `OPEN_MIRROR_STATE_DIR`; use the explicit reset endpoint only after review |
| Open Mirror preflight does not start mirroring | Target is not a OneLake target, self-healing is disabled, or Fabric identifiers are missing | Check `landing_zone_root`, `workspace_id`, `mirrored_database_id`, and `self_healing` |

## 8.13 Backup and restore

Create and restore portable `.fspbackup` archives in the Config Builder **Security** area. The
archive includes split configuration, local credential-store records, scoped access keys, and
Open Mirroring state. It does not include source data, generated artifacts or caches, logs,
environment-only secrets, external TLS files, or remote Key Vault contents.

Before restore, take a destination backup and stop Open Mirroring publishing. Upload the archive,
enter its password, and review the returned counts. Restore is transactional, but the running
process does not reload every restored setting. Restart the Manager, then verify sources, table
mappings, access-key scopes, and mirror status before resuming publishing. The complete procedure
and API examples are in [BACKUP_RESTORE.md](../BACKUP_RESTORE.md).

Launcher and host issues are covered in
[LINUX_MANAGER_TROUBLESHOOTING.md](../LINUX_MANAGER_TROUBLESHOOTING.md) and the deployment
guides. Oracle and Databricks operational specifics are in
[ORACLE_DATABRICKS_OPERATOR_RUNBOOK.md](../ORACLE_DATABRICKS_OPERATOR_RUNBOOK.md).

## 8.14 Next

Continue to [Chapter 9: Reference](09-reference.md) for the settings groups, dialect matrix,
path formats, and launcher flags.
