# Changelog

All notable changes to the Fabric Shortcut Proxy are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [3.2.5] - 2026-12-08

### Added

- Added System Administrator session controls to drain, restart, and apply saved
  configuration to materializers without a legacy admin token
  ([#199](https://github.com/Andreas-bersgtedt/Fabric-Shortcut-Proxy/issues/199)).
  AKS uses a namespaced, exact-name lifecycle role and coordinated generation barriers.
- Added official GitHub release checks, release-note links, reviewed approvals,
  durable maintenance history, and opt-in AKS deployment integration
  ([#200](https://github.com/Andreas-bersgtedt/Fabric-Shortcut-Proxy/issues/200)).
  Deployment requires approved, attested images/chart and a protected CI runner;
  discovery alone does not enable Update.

### Changed

- Aligned Lite, Enterprise, Manager, Python Agent, Helm chart/image defaults,
  and C++ runtime versions to 3.2.5. The C++ runtime now reports `cpp-3.2.5`
  for full-fleet release verification; its read-only serving scope is unchanged.

### Fixed

- Resolved registered materializer IDs to their actual Kubernetes pod names
  before lifecycle operations.
- Honored explicitly trusted forwarded proxies when checking the origin of
  administrator requests behind HTTPS ingress.

### Validation

- Passed 323 release-metadata, documentation, update-service, deployment-runner,
  lifecycle, proxy, generation, fleet-version, and Helm regression tests.
- Built the Windows C++ Agent and verified `--version` reports `cpp-3.2.5`.
- Deployed the maintenance implementation before the 3.2.5 version alignment
  to the AKS demo: all nine pods were
  Ready, a fresh snapshot generation was ACTIVE and published, and 18 live HTTPS
  checks passed. Saved configuration, credentials, encryption keys, live Helm
  settings other than the intended Python image, and PVC identities were preserved.
- Automatic release deployment was not exercised. The published `3.2.4` release
  has no approved upgrade manifest; CI setup is still required. The unchanged
  demo C++ image still reports `cpp-1.0.0` and produces a mixed-version blocker
  until replaced with a verified matching image. This is not validation of the
  final 3.2.5 images.
  The approved runner's minimum base remains 3.2.5; see
  [publishing prerequisites](../infra/upgrade/README.md#publishing).

## [3.2.4] - 2026-12-01

### Changed

- Promoted BigQuery from beta to supported after the
  [#194 live exit gate](SOURCE_CAPABILITIES.md#bigquery-live-exit-gate-194).
  BigQuery still requires an explicit integer split key and fetches each full
  split result before Parquet generation.

### Fixed

- Normalized BigQuery modulo results so negative integer keys are assigned to a
  split instead of being omitted.
- Filtered nested BigQuery field paths from top-level schema reflection and
  quote explicit nested expressions as path segments.
- Included BigQuery support status and capability gaps in `/readyz`.

### Validation

- Passed the isolated BigQuery live gate in `us-central1`: discovery, range and
  modulo coverage, negative key, date bounds, refresh after mutations, signed
  S3 list/HEAD/full/range reads, timeout and reconnect. The run executed 34
  queries under a 100-query cap and a 10 MiB billed-bytes ceiling per query,
  and verified one-row and billed-bytes rejection limits.

## [3.2.3] - 2026-12-01

### Added

- Added opt-in Helm initialization for the Manager's Entra user and group
  mappings without overwriting an existing directory file.

### Changed

- Marked Azure Databricks Pro SQL Warehouse supported after the
  [#189 live gate](SOURCE_CAPABILITIES.md#databricks-live-exit-gate-189).
  Config Builder and readiness report the capability gaps and fallback costs.
  The source still requires an explicit integer split key and fetches each
  complete split result before yielding batches.

### Fixed

- Restricted SQLAlchemy to 2.0.x because 2.1's compiled result handler rejects
  Databricks SQL connector rows during reflection and query execution.
- Used positive modulo for Databricks splits so negative keys are included.
- Fixed Databricks identifier quoting for the Config Builder's exact row-count
  fallback.
- Fixed the Config Builder module selector so a stale desired profile does not
  hide effectively enabled modules. In Helm, the Manager installs packages into
  a writable target and keeps pip's temporary files separate from the bounded
  replica-upload spool.
- Fixed the Azure demo deployment to attach the application subnet's NSG
  before provisioning AKS.

### Validation

- Added the Databricks live exit gate for discovery, split planning, native
  tokenization, refresh after source mutations, query deadline and reconnect,
  and signed S3 reads over a TCP listener.

## [3.2.2] - 2026-11-21

### Added

- Added GKE GCS federation configuration for Google Cloud Workload Identity,
  GCS catalog and replica stores, and GCS-backed regional readers.
- Added Helm coverage for GKE service-account annotations, GCS catalog and
  replica environment settings, regional-reader cloud-store settings, and
  configurable PVC access modes.
- Recorded live GKE/GCS evidence for a zonal `europe-west1-b` proof:
  Workload Identity, catalog and replica reads, SigV4 GET/HEAD/Range, negative
  IAM and prefix isolation, and reader Pod restart.
- Recorded live Microsoft Fabric OneLake evidence: a GCS HMAC connection and
  shortcut returned HTTP 201, OneLake HEAD returned 200, Range returned 206,
  and a complete 2,809-byte Parquet fixture parsed into 8 rows and 7 columns.

### Changed

- Updated release documentation and package metadata to describe the GCP
  GKE/GCS capability as delivered under issue #182.
- Recorded `£0.00` GCP console cost for 1-20 November 2026 against the trial
  credit and the temporary proof cleanup.

### Fixed

- Added optional Google SDK exception handling for Lite and Enterprise CI
  environments without GCP dependencies.

## [3.2.1] - 2026-11-19

### Added

- Added GCS mount and Delta/Iceberg reader support using Application Default
  Credentials or explicit anonymous public-bucket access.
- Added Google BigQuery as a beta SQL source with ADC/workload identity,
  project/dataset/location configuration, explicit split-key selection, and
  opt-in live capability and GCS conformance gates.

### Fixed

- Fixed GCS immutable-object conflict handling for SDK HTTP 412 responses.
- Made optional GCP live-gate imports safe in Lite CI environments.
- Recorded issue #144 GCS live shared-conformance, mount, replication, and
  regional-serving evidence.

## [3.2.0] - 2026-11-18

### Added

- Added opt-in typed source and table configuration reads and persisted writes,
  using encrypted credential-store references. Typed writes require an exact
  `If-Match` revision and report restart-required changes; see
  [the Config Builder guide](CONFIG_BUILDER_GUIDE.md).
- Added opt-in Helm ingress for the exact Manager registration and observation
  routes, and a Manager startup probe with a five-minute initialization budget.
- Added opt-in S3/GCS replication and regional readers as a
  [beta capability](FEDERATED_ARTIFACTS.md#cross-cloud-beta-release-gate)
  with an Azure control plane for non-production evaluation. Live-provider
  conformance is available as an opt-in suite and remains required for
  production support.
- Added an opt-in, size-limited Helm Manager upload spool for cloud replicas.
- Added Helm configuration for S3/GCS regional readers and their workload
  identity annotations.

### Changed

- Catalog, Manager, and Config Builder operator errors now use Problem Details
  and correlation IDs. Clients must accept the new content type and error body;
  validation details can be redacted. OpenAPI includes the error and revision
  headers.
- Native configuration reads return an ETag. Native save and apply requests can
  use `If-Match` to reject stale writes; callers without it remain unconditional.
- Native saves can switch between a database URL and a credential reference.
  An explicitly empty table registry persists and is accepted at startup.
- Azure replica profiles without an explicit auth mode now use managed identity,
  as documented.
- Cloud artifact uploads now fail if an explicitly configured `TMPDIR` is
  unavailable instead of using a different temporary directory.

### Fixed

- Excluded common local credential stores, environment files, databases, and
  generated artifact data from the container build context.

## [3.1.0]: 2026-10-13

### Added

- Added the Azure multi-region federation runtime: metadata-only global
  catalog, fenced regional ownership, verified replica advertisement,
  regional S3-compatible readers, workload identities, private storage, and
  planned failover/failback support.
- Added the Azure-IaaS hybrid-site installer with Entra workload identity,
  container-scoped staging access, private DNS/network preflight, and an
  independently verified mTLS fallback.
- Added signed, versioned placement policy bundles with private Azure Blob
  delivery, Ed25519 verification, monotonic revisions, and persistent
  last-known-good operation during global-layer outages.
- Added tenant boundaries across pools, sources, stores, datasets, durable
  tasks, catalog records, serving endpoints, and audit export.
- Added measured cross-boundary byte reports with optional operator-supplied
  per-GiB pricing, plus N/N-1 Agent release enforcement and ordered rollout
  rings.
- Added reusable topology and artifact-throughput benchmark runners and
  published central/distributed results for `SalesLT.Customer` and the
  10-million-row `dbo.PBICleanedAuditlogs` source.

### Changed

- Queued Parquet materialization now writes to a bounded local spool and
  streams once to immutable object storage while computing size, SHA-256, and
  S3-compatible MD5. Complete output bytes are not retained in Agent memory.
- Azure Blob, S3, and GCS publication verification now uses object size and
  SHA-256 properties instead of full-object reads; bounded generation
  manifests remain content-verified.
- Split planning can enforce row and compressed-byte targets together.
  Scheduler limits now cover a complete source connection and each
  materializer pool, with active/limit Prometheus gauges.
- The supported Azure acceptance topology now includes two AKS regions,
  regional HTTPS endpoints used by Fabric shortcuts, geo-redundant catalog
  storage, verified replication, and the simulated hybrid site.

### Fixed

- Fixed Azure conditional writes and bounded reads, catalog peering deployment
  naming, regional root bucket listing, and hybrid installer shell/identity
  preflight defects found during live acceptance.
- Prevented recursive generation staging paths during repeated publication and
  tolerated bounded transient Blob read lag during queue write verification.
- Preserved upgrade compatibility for Helm releases created before mTLS,
  policy bundles, and egress pricing values existed.
- Made replication egress accounting durable before catalog advertisement and
  classified retryable private-Blob failures as signed-policy source outages.

### Validation

- Completed planned catalog failover/failback with the catalog hash preserved,
  Sweden-to-North-Europe ownership and region-loss drills, replica disconnect
  and alert recovery, tenant/version negative checks, signed-policy global
  outage recovery, and exact Fabric reads through both regional shortcuts.
- Passed the final local regression with 1,585 tests and 53 skips. The merged
  CI matrix passed Lite, Enterprise, cloud-store, Helm/Bicep, PyIceberg, C++,
  and Kind hybrid-fleet gates.

## [3.0.1]: 2026-10-06

### Changed

- Promoted Apache Impala from preview to supported for the tested CDP 7.1.7 /
  Impala 3.4 runtime. The exit gates covered dedicated LDAP authentication,
  TLS hostname verification, Ranger least privilege, type and NULL
  preservation, one-million-row skew, three coordinators, execution timeout,
  source mutation, coordinator and network recovery, exact materialization,
  bounded memory, unchanged-refresh deduplication, and S3 list, HEAD, range,
  full GET, ETag, and SHA-256 checks.
- Ran the final authenticated Python 3.12 gate set three consecutive times
  without failure. Broader Impala version claims remain out of scope until
  equivalent evidence is recorded.

## [3.0.0]: 2026-10-06

### Changed

- Established 3.0 as the supported compatibility baseline for the Lite,
  Enterprise, Manager, Agent, Helm, and operational surfaces delivered through
  2.10.0. Existing 2.10.0 configuration and artifact layouts remain supported;
  package and image versions must be upgraded together.
- Promoted the independent C++ serving Agent to stable `1.0.0` after its
  isolated AKS SigV4 deployment passed four hours of sustained verified GET
  load, termination/restart recovery, and zero-error integrity gates.
- Retained Databricks, Redshift, and Teradata at beta and Impala at preview.
  Issue #94 remains open for additional live-source, recovery, timeout, and
  scale evidence; 3.0.0 does not promote those dialects to supported.
- Validated an atomic Helm upgrade from the deployed 2.10 baseline to 3.0.0,
  rollback to 2.10, and forward recovery to 3.0.0 on AKS. Manager health,
  materializer readiness, C++ serving readiness, immutable image digests, and
  an MSSQL-backed S3 object listing passed after the final rollout.

## [2.10.0]: 2026-10-04

### Added

- Added durable fixed or elastic generation membership for issue #96. Elastic
  mode admits live materializers, fences departed or re-registered workers,
  reassigns only unfinished claims, weights load by capacity, and exposes
  membership version, worker fences, progress and reassignment counts.
- Added optional Python materializer HPA resources to Kubernetes and Helm.
  Kubernetes deployments use elastic membership; standalone deployments retain
  fixed membership by default.
- Refreshed current feature status, limitations, issue links, storage backend
  comments, architecture labels and release comparison checks for issue #97.
- Added fenced active/passive Manager HA for issue #95. Lease and Manager-state
  writes use shared-store compare-and-swap; Agent leases, pending commands,
  drain state and rolling-restart progress survive takeover.
- Added Manager presence and degraded HA reporting, retryable standby control
  responses, Manager fence fields on durable queue records, cross-process
  election tests, and encrypted backup/restore for Manager HA state.
- Added source capability reasons, fallbacks, costs, explicit Databricks/Impala
  split-key selection, opt-in five-source live gates, and Arrow fallback
  structured logging/monitoring for issue #94.
- Classified Databricks, Redshift and Teradata as beta and added an executable
  beta release gate that locks their conservative capability claims. Impala
  remains preview; beta status does not claim live-source certification.
- Recorded Oracle Free Lite 26ai (3 passing gates) and Apache Impala 4.5.0
  (4 passing checks) local fixture evidence, the Oracle non-system tablespace
  prerequisite, and pending cloud, fault-recovery, timeout, and scale checks.
  Issue #94 remains open; no beta dialect was promoted to supported.
- Prepared the independent C++ serving Agent `1.0.0-rc.1` candidate with
  mandatory built-binary Linux SigV4/parity tests, concurrent authentication
  benchmark evidence, and a scoped stable-release checklist.
- Added inbound SigV4 verification to the C++ serving Agent, explicit
  `trusted-upstream` mode for gateway deployments, and optional object-prefix
  restrictions.
- Added active Agent-token wiring to the installer, Helm chart, and Kubernetes
  manifests. New deployments use required mode; rotation keeps the previous token
  and deadline on Manager only.
- Added upgrade, rotation, rollback, and Agent-token incident procedures for the
  one-release compatibility window.
- Added the durable Manager materialization queue for issue #90. Requests, tasks,
  claim ownership, results, and published snapshots persist in the shared artifact store.
- Added materializer capability scheduling, Agent-side split execution, claim renewal,
  bounded retries, leadership fencing, generation cancellation, retention, queue metrics,
  and operator cancel and retry endpoints.
- Added active task IDs to Agent heartbeats. Claims are renewed only after the Agent
  confirms execution, allowing a lost heartbeat command to expire and retry.
- Added explicit audit events for operator queue cancellation and retry actions.
- Added 10-minute Manager and C++ queue deadlines for owner-only snapshot tables whose
  splits run sequentially.
- Wired the Helm C++ Agent to the Manager and materialization mode, disabled serving-image
  enforcement for lazy queue objects, and added the Nginx data-plane client label.
- Added Agent shard identity to registration so SQL Server snapshot tasks stay on the
  Agent that owns the transaction. PostgreSQL tasks remain schedulable on joined Agents.
- Added a queue-backed `POST /control/materialize` adapter for C++ Agent store misses.
  The request body remains `{"key": "<object key>"}`.
- Added the `fabric-shortcut-proxy` Helm chart at application/chart version `2.9.3`, including
  a values schema, digest-pinned images, retained storage policy, and render tests.
- Added parameterized enterprise-demo Bicep, sanitized local-input examples, and
  `Deploy-FspDemo.ps1` for atomic Helm upgrades through private AKS Run Command.
- Added a Helm migration guide, enterprise deployment architecture diagrams, and Helm-first
  guidance across the README, FAQs, user manual, runbooks, and repository skills.

### Changed

- Updated Lite, Enterprise, Manager, Agent, Helm chart, and default image
  versions to 2.10.0.
- Python SigV4 verification now uses the raw encoded request path, preserving
  encoded object-key characters such as `%2F` during signature checks.
- Manager `get_snapshot` now reads verified durable publications. Task results are accepted
  only after size, SHA-256, and Parquet row-count checks.
- Python Agents advertise `materializer`; C++ Agents advertise `serving`. The scheduler
  excludes dead, draining, serving-only, and at-capacity Agents.
- Retired the ignored enterprise-demo Kustomize overlay as the production AKS release
  definition. Local Kind and focused validation overlays remain development tooling.
- Narrowed demo ignore rules to local environment inputs and generated Bicep output; reusable
  infrastructure, chart, scripts, examples, and documentation are visible to Git.

## [2.9.6]: 2026-09-28

### Added

- Added explicit **Edit** and **Validate** actions for saved database sources. Editing restores
  non-secret connection fields, while validation uses the Manager's effective stored credential.
- Added **Validate** and **Edit columns** actions to configured tables, including tables that use
  an inferred schema and previously had no mapping editor after reload.
- Added a visible per-table validation result and automatic Parquet-safe output names for
  reflected columns. Spaces and punctuation become underscores, leading numbers are prefixed,
  and collisions receive deterministic numeric suffixes.

### Changed

- Table metadata validation now merges reflected columns with saved output names and
  tokenization settings instead of replacing the configured mapping.
- Updated package, Manager, Agent, and Helm release versions to 2.9.6.

### Fixed

- Fixed Parquet generation for `decimal.Decimal` values under stale binary schemas by using a
  deterministic fixed-point UTF-8 byte representation. Reflected decimal columns continue to
  use their declared precision and scale.
- Fixed stale string schemas reaching the generic Arrow cast fallback for `decimal.Decimal`
  values. Decimal-to-string conversion now uses the canonical fixed-point representation
  directly and records an informational normalization event instead of a cast warning.
- Added bounded retries for streaming source queries when the connection fails before the
  first row batch. Failures after rows are emitted still stop immediately to prevent duplicate
  Parquet rows.
- Fixed the table apply readiness gate so validating an unchanged saved source is sufficient
  before adding a table. Operators no longer need to open and resave that source first.

## [2.9.5]: 2026-09-24

### Fixed

- Fixed the Arrow tokenization fallback so columns whose transform is natively pushed
  down into the source SQL (e.g. MSSQL `random_token` via `CONVERT(varchar(36),
  NEWID())`) are treated as resolved passthrough instead of being re-tokenized
  client-side against a source column name the SQL query no longer returns. This
  previously raised `TokenizerError` on every materialization of any table with a
  natively-tokenized column (e.g. `SalesLT.Product.Weight`), 500ing the table entirely.
- Added a config validation error rejecting `random_token` transforms combined with
  `MATERIALIZE_MODE=virtual`: virtual mode requires byte-identical split regeneration,
  which a random token (a new value on every run, by design) can never satisfy. The
  config builder UI now removes `Random token` from the column policy selection when
  materialize mode is `virtual`, leaving Keep / Deterministic token / Remove.

## [2.9.3]: 2026-09-18

### Fixed

- Preserved literal S3 object-key identity for trailing-slash requests instead
  of aliasing `file/` to `file`. This restores Fabric metadata expansion, row
  retrieval, and Direct Lake report rendering.
- Restored S3 prefix `HEAD` semantics for virtual Delta log directories,
  returned empty `ListObjectsV2` pages for absent optional Delta metadata, and
  completed pagination fields used by Fabric metadata expansion.

## [2.9.2]: 2026-09-16

### Fixed

- Restored Manager-to-Agent monitor scrapes by honoring the shared internal
  monitor token and enabling the Agent monitor router in external deployments.
- Restored consistent Delta split ETags across Manager, Agent, and S3 responses.
- Added the missing runtime dependencies required by the enterprise Manager,
  including `httpx` and `psutil`.
- Made the Manager monitor charts responsive and compact, with CPU, memory,
  disk, and network trends displayed side by side where space allows.

## [2.9.1]: 2026-09-11

### Added

- Config Builder exposes restart-bound OIDC issuer, audience, user-claim, and
  optional JWKS settings under Operator identity. Settings search also matches
  environment-variable names such as `FSP_OIDC_ISSUER`.

### Security

- SigV4 rejects malformed timestamps, credential-scope date mismatches, and
  requests outside a 15-minute clock-skew window. The verifier can also require
  and validate the signed SHA-256 of an actual request body for future writeback.
- HTTP-configured S3 process credentials are rejected before persistence or client
  construction. The Config Builder no longer accepts executable commands for S3 auth.
- Mount test and schema inspection routes require the dedicated
  `storage.mount.inspect` permission instead of generic `config.write`.
- Custom S3 and Azure mount-test endpoints must match
  `MOUNT_TEST_HOST_ALLOWLIST`; malformed URLs and embedded credentials are
  rejected before credential resolution or SDK construction.
- Mount test and schema inspection requests have per-identity rolling-minute and
  process concurrency limits. Allowed, failed, rate-limited, and authorization-denied
  outcomes emit audit events without request bodies or provider output.
- Standalone and Manager operator routes share the Basic/session/OIDC boundary and
  named RBAC map. Disabled or incomplete operator auth returns 503, and S3 SigV4
  credentials no longer authorize operator routes.

### Fixed

- Closed Direct Lake issue #11: S3 `HEAD` and `GET` responses now include consistent
  ETags, RFC 1123 `Last-Modified` headers, and canonicalize Fabric's trailing-slash
  object probes. Verified with a portal-created Direct Lake semantic model.

## [2.9.0]: 2026-09-09

### Added

- An optional, disabled-by-default audited re-identification module for durable
  SHA-256 tokens across SQL Server, PostgreSQL, Oracle, and Databricks SQL.
- Config Builder controls for the module profile, restart-bound enablement,
  secret-free lookup mappings, required Auditor role, quotas, and audit status.
- Bounded source-side equality lookup with durable audit-before-response and
  redacted request metadata.

### Security

- Only the `auditor` role receives `tokenization.reidentify`.
- Raw tokens, clear-text values, SQL, bind values, keys, and credentials are
  excluded from re-identification audit events and ordinary failure responses.
- An unavailable durable audit sink fails closed before a clear-text response.

## [2.8.0]: 2026-09-08

### Added

- OIDC operator authentication maps verified bearer-token subjects to centrally
  managed user rights. Azure Entra issuer and discovery handling supports v1
  issuer URLs with a trailing slash.
- Central named tokenization policies select durable or random token behavior
  without placing algorithms, keys, domains, or normalization in table config.
- Function- and context-based user rights, revocable local sessions, and
  permission-aware Manager and Config Builder controls.

### Changed

- Tokenization UAT now includes completed live PostgreSQL 17, Oracle Free 23c,
  and Databricks SQL Warehouse validation, plus Arrow fallback capacity and
  rollout guardrails.
- Tokenization backend selection is explicit: native SQL first, then an opt-in
  Arrow fallback, otherwise fail closed.

## [2.7.1]: 2026-09-04

### Added
- Controlled module-management visibility and desired-profile handling for the Manager and Config Builder.
- A single-flight, allowlist-only installer flow with redacted operation state and explicit restart requirement.
- Docker metadata labeling for module profiles to support immutable AKS image-based deployment workflows.

### Changed
- Lite, Enterprise, Manager, and Agent version metadata now report `2.7.1`.
- The module-management plan moves deployment dependency selection into a persisted desired profile rather than implicit app-wide installation.

### Fixed
- Local module-profile artifacts remain generated state only and are not treated as repository-tracked deployment config.

## [2.7.0]: 2026-09-02

### Added

- Enterprise AKS deployment guidance now documents the private Manager, OPDG,
  Key Vault, Open Mirror, private DNS, and data-plane endpoint pattern with
  Mermaid diagrams and placeholder-only commands.
- The Config Builder System tab now includes a password-protected Manager restart
  control. It requires the current Manager admin password and lets Kubernetes or
  the service supervisor start the Manager again.
- The Manager Fleet view now shows externally registered AKS agents, including
  runtime, edition, operating system, version, serving tables, heartbeat age, and
  memory reported by the agent heartbeat.
- Fleet operators can forget dead external agent records without restarting the
  Manager. The endpoint refuses to remove agents that still have a live heartbeat.
- PowerShell and Bash helpers can inject the Azure service-principal client secret
  into the AKS Manager without writing the secret to a config file.
- The Config Builder Open Mirror editor now saves target and per-table cleanup retention values.
- Open Mirror targets now have a read-only **Check health** action that validates configuration,
  runtime credential freshness, source connectivity, table control columns, Fabric mirroring
  status, and landing-zone access before publication.
- The Manager Monitor now includes a Data File Manager for Open Mirror cleanup. It inspects
  Fabric's `_FilesReadyToDelete` folders, applies per-target or per-table retention, defaults to
  dry-run inspection, and deletes only eligible processed folders after explicit confirmation.

### Changed

- The Python container image installs the `postgres`, `azureblob`, `keyvault`, and
  `onelake` extras by default. SQL Server images can also install Microsoft ODBC
  Driver 18 with the `FSP_INSTALL_MSSQL_ODBC` build argument.
- Manager launchers now use a new dependency stamp for the driver, object-store,
  Azure Blob, Key Vault, and OneLake dependency set, so existing virtual
  environments reinstall when needed.
- Manager configuration, connection configuration, system configuration, and Open
  Mirror target loading now honor `FSP_CONFIG_DIR`, so AKS deployments can mount
  writable configuration at `/config` while keeping the application image read-only.
- Open Mirror state is stored under the Manager config volume in Kubernetes through
  `OPEN_MIRROR_STATE_DIR=/config/.open_mirror_state`.
- Lite, Enterprise, Manager, and Agent version metadata now report `2.7.0`.

### Fixed

- Manager Monitor and cluster health now include externally registered agents when
  the Manager runs in Kubernetes external supervision mode.
- Open Mirror targets saved under `FSP_CONFIG_DIR` are visible to the Manager after
  restart, and optional landing-zone row counting no longer turns OneLake listing
  errors into a dashboard failure.
- SQL Server `odbc_connect` URLs now derive canonical S3 path segments from the
  ODBC `Server` and `Database` fields instead of falling back to `local/default`.
- Manager readiness probes use `/healthz`, avoiding false negatives when `/readyz`
  is waiting for registered agents.

## [2.6.0]: 2026-08-27

### Added
- The Config Builder Security area can create and restore portable `.fspbackup` archives.
  Backups use scrypt and AES-256-GCM and include split configuration, encrypted-store records,
  scoped access keys, and Open Mirroring recovery state. Restored secrets are re-encrypted for
  the destination host.
- Open Mirroring key columns are selected from reflected source columns and support composite
  keys. The optional watermark is selected from the same reflected schema.
- On-demand Open Mirroring publishes now run as background jobs with per-target and per-table
  status that remains available while the operator navigates within the Config Builder.

### Changed
- The Config Builder now presents task-focused Sources, Tables, Security, and Open Mirroring
  workflows and applies changes directly to the split configuration files.
- Connection and table removal is persisted immediately, including an explicitly empty table
  registry, so removed items do not return after navigation or reload.
- `cryptography` and `python-multipart` are core dependencies for encrypted backup creation and
  multipart restore uploads.
- Lite, Enterprise, Manager, and Agent version metadata now report `2.6.0`.

### Fixed
- Open Mirror scheduler limits, including per-cycle page and row caps, now persist to
  `config.system.json` when saved through the Config Builder.
- Source retry failures retain the final database-driver error, and SQL Server connection
  attempts use the configured query timeout at the ODBC driver boundary.
- Credential-save responses now distinguish restarted Agents from the Manager process that owns
  Open Mirror jobs, so the UI reports the required Manager restart.
- Tokenization selectors now reflect their actual saved state and refresh validation as soon as
  a key is selected.

## [2.5.3]: 2026-08-24

### C++ serving agent
- The C++ serving agent now enforces bucket routing, rejects traversal and malformed request
  inputs, uses bounded worker concurrency, and supports Linux build and smoke-test validation.
- C++ ListObjectsV2 now supports pagination, delimiter prefixes, continuation-token validation,
  and a persisted sorted object index with configurable periodic refresh.

### Performance
- Large-store listing now reads pages from the persisted index instead of walking and sorting the
  filesystem for every request.

## [2.5.2]: 2026-08-20

### Security
- Manager operator, configuration, monitoring, Agent registration, and control routes
  now fail closed behind HTTP Basic authentication when Manager auth is enabled.
- Agent administrative and configuration routes no longer bypass SigV4, which is enabled
  by default. Missing S3 credentials now stop startup instead of silently exposing the API.
- Agent registration validates ports and restricts bind and advertised hosts to the configured
  `AGENT_HOST_ALLOWLIST`, reducing gateway target injection and SSRF risk.
- Cross-origin browser access is disabled by default and requires explicit
  `CORS_ALLOWED_ORIGINS` entries.

### Changed
- Release metadata and runtime API version strings now report `2.5.2`.
- The installer stores Manager, Agent, and S3 secrets in the protected environment file or
  configured Key Vault backend. Admin password reset accepts a hidden, confirmed password.

## [2.5.1]: 2026-08-19

### Added
- Open Mirror watermark tables now use version 2 state with a composite watermark and key
  cursor, drain multiple pages per cycle, and commit each page after its numbered Parquet file
  exists.
- The Manager checks Fabric mirroring before source extraction. It can start `Initialized`,
  `Paused`, or `Stopped` mirroring with its existing Entra credential, then polls with bounded
  retries and a per-target cooldown.

### Fixed
- Corrupt, unreadable, and unsupported Open Mirror state now stops the table instead of starting
  a full load. Empty initial reads persist `initialized=true`.
- Pending file metadata closes the upload-to-cursor crash window. Restart finalizes an existing
  pending file or retries a missing file at the reserved path.
- CI no longer selects the systemd state directory on GitHub Actions runners. Tests isolate their
  state directory under the test temporary directory.

### Changed
- Publish results now report strategy, reason, cursors, pages, scanned rows, published rows,
  state status and path, query mode, and recovery action. Table reset requires a named target,
  named table, and explicit confirmation.
- Both distributions and their runtime API and agent version metadata now report `2.5.1`.

## [2.5.0]: 2026-08-13

### Added
- **Open Mirroring publisher (`open_mirror` package).** The proxy can now push a source table
  into a Microsoft Fabric **Open Mirroring** landing zone, alongside the existing
  shortcut/virtualization path. Targets live in `config.open_mirror.json` and each binds to an
  **existing source connection** (from `config.connection.json`) — the source database engine
  and connector selection are unchanged; only the sink is new.
  - **Landing-zone writer** conforming to the [landing-zone format](https://learn.microsoft.com/fabric/mirroring/open-mirroring-landing-zone-format):
    per-table folders (optionally under a `<schema>.schema` folder), a `_metadata.json` with
    `keyColumns`, an optional database-level `_partnerEvents.json`, and monotonically numbered
    20-digit Parquet data files.
  - **Incremental change stream.** A local, gitignored snapshot store (kept outside the landing
    zone) diffs the source each cycle to emit `__rowMarker__` **insert/update/delete** rows.
    Retry-safe: the snapshot advances only after the change file is durably written.
  - **Source watermark mode.** A table may declare a monotonic `watermark_column`
    (id/timestamp/rowversion); incremental cycles then read only `WHERE wm > :last ORDER BY wm`
    (per dialect, bounded) and publish **upserts** (`__rowMarker__=4`), storing the last
    watermark (type-tagged so it survives restart). Efficient for large tables; deletes are not
    visible to a watermark query (leave it blank for the full snapshot diff).
  - **OneLake (ADLS Gen2) backend** authenticated with the proxy's **own Entra identity** — the
    same service principal / managed identity / default credential already used for Key Vault
    (issue #16). Local/UNC staging paths are also supported. Azure SDK is the optional `onelake`
    extra.
  - **Runtime trigger.** A background publish loop on the Manager (`OPEN_MIRROR_PUBLISH`, with
    `OPEN_MIRROR_INTERVAL_SECONDS` / `OPEN_MIRROR_MODE` / `OPEN_MIRROR_MAX_ROWS` /
    `OPEN_MIRROR_STATE_DIR`), plus on-demand **Publish now** / **Dry run** in the config builder.
    Per-table failures are quarantined; a table removed from config has its landing-zone folder
    dropped (add/drop reconciliation).
  - **Config-builder Open Mirror tab.** A dedicated tab (separate from the source Connection tab)
    to bind a target to a connection, **pick source tables** from the connection with
    auto-detected key columns, set an optional watermark column, and **browse Fabric workspaces
    and mirrored databases** (via the proxy identity) so the OneLake landing-zone root is filled
    in automatically — no URL pasting.
- **Manager launchers install the `onelake` extra.** `Manager.sh` and `Manager.ps1` now install
  `azure-storage-file-datalake` + `azure-identity` and bump the dependency stamp so existing
  `.venv`s auto-reinstall on next launch.

### Fixed
- **Config builder — settings now reflect saved values.** The Advanced "All Settings" panel
  prefills each field with its current effective value (env / file) instead of always showing
  the built-in default, so persisted overrides no longer look "not sticky" after a reload.
- **Open Mirroring targets may bind to an already-configured connection**, not only connections
  re-sent in the same save payload.

### Changed
- Both distributions and their runtime API / agent version metadata now report `2.5.0`.

## [2.4.0]: 2026-08-11

### Added
- **SPN + Windows authentication for the SQL Server source connector (issue #19).** The MS
  SQL connector now supports, alongside SQL logins: **Windows Authentication** (Integrated
  Security via `Trusted_Connection=yes` — the Manager/agent process identity; Kerberos on
  Linux) and an **Entra ID service principal** (`Authentication=ActiveDirectoryServicePrincipal`
  over an encrypted channel, with the client id/secret as UID/PWD; needs ODBC Driver 18 or
  17.4+). The Config Builder gains an **Authentication** selector (SQL Server only) that swaps
  the credential inputs per method; the SPN secret is encrypted in the Manager credential
  store (and mirrored to Key Vault when write-back is on). SQL Login stays the default and is
  unchanged; connection Test/validation and clear auth-failure errors apply to all three.
- **Reuse the proxy's own Entra identity for SQL Server (issue #19).** A fourth SQL Server
  auth option, **Entra ID — reuse the proxy identity**, authenticates with the identity the
  proxy already uses for Key Vault (issue #16) — no separate credentials. It maps the proxy's
  `auth_mode` onto the ODBC keyword: `service_principal` -> `ActiveDirectoryServicePrincipal`
  (the configured `azure_client_id` + `AZURE_CLIENT_SECRET`), `managed_identity` ->
  `ActiveDirectoryManagedIdentity`, else `ActiveDirectoryDefault`. Grant that identity a SQL
  login + read access on the source. Validated end-to-end against Azure SQL Database.

### Changed
- Both distributions and their runtime API / agent version metadata now report `2.4.0`.

## [2.3.0]: 2026-08-11

### Added
- **Entra ID identity + Azure Key Vault credential store (issue #16).** The proxy can now
  take its **own** outbound Azure identity through Entra ID and use **Azure Key Vault** as a
  central, RBAC-audited credential source — with an optional **write-back** mode that makes
  the vault the authoritative store while the encrypted local store becomes a cache.
  - **Identity modes** (`AUTH_MODE`): `default` (DefaultAzureCredential — managed identity /
    environment / CLI), `managed_identity`, or `service_principal`. A service-principal
    client secret is read only from `AZURE_CLIENT_SECRET` (environment), never a config file.
    Built through one shared `azure-identity` credential and reused by both Key Vault and
    Azure storage mounts.
  - **Read-through source** (`KEYVAULT_URI`): on a local cache miss the encrypted store
    resolves the secret from Key Vault and caches it, so the DB URL, mount credentials, S3
    secret, admin token, and Manager password can live in the vault. A background loop
    re-pulls on `KEYVAULT_REFRESH_SECONDS` (default 300).
  - **Cache-first, never a hard dependency.** A Key Vault / Azure / network outage falls
    back to the local encrypted cache; `KEYVAULT_CACHE_TTL=0` (default) never expires it, so
    an offline or air-gapped deployment runs entirely from the local store. `REQUIRE_KEYVAULT=1`
    opts into failing fast on a cold start with no cache.
  - **Write-back — the vault as authoritative store** (`KEYVAULT_WRITE_BACK`, default off).
    The Manager also persists **every** operator-saved credential into Key Vault: DB URLs,
    mount credentials, the S3 secret / admin token / Manager password, and per-key S3
    **access keys with their full ACL scope** (allowed buckets/prefixes, permissions,
    enabled). Deleting a credential soft-deletes its vault secret. A rebuilt Manager or a
    fresh agent re-populates entirely from the vault. **Fail-soft** — a Key Vault write
    failure never blocks the local save. Needs **Key Vault Secrets Officer** on the Manager
    identity; agents stay read-only **Key Vault Secrets User**.
  - **Secret-name convention:** `db-url` / `db-url-<id>`, `s3-secret-access-key`,
    `admin-token`, `manager-auth-password`, `access-key-<id>`, and mount secrets by id
    (override per deployment).
  - **Observability:** an advisory `key_vault` block in `/readyz`, a Key Vault status card in
    the monitor and admin console, and a config-builder **Entra ID & Key Vault** panel with a
    live **Test** button (`GET /_config/api/keyvault`, `POST /_config/api/keyvault/test`).
  - New optional `keyvault` extra (`azure-keyvault-secrets`, `azure-identity`); the Manager
    launchers install it by default.

### Changed
- Both distributions and their runtime API / agent version metadata now report `2.3.0`.

## [2.2.0]: 2026-08-10

### Added
- **Resilient agent startup — table quarantine + background retry.** A warehouse
  table whose source is unreachable/misconfigured is now **quarantined** (logged,
  excluded from the served set) instead of exiting `EX_CONFIG (78)` and taking every
  healthy table **and every storage-proxy mount** down with it. The agent comes up
  serving all healthy tables + mounts, and a background loop retries quarantined
  tables (default every 60s, `TABLE_RETRY_SECONDS`) so they self-heal when the source
  recovers. Per-table `enabled` flag in `config.tables.json` to disable a table
  manually. New `QUARANTINE_FAILED_TABLES` (default on; set false for the legacy
  fail-fast). Quarantined tables surface in `/readyz` and `GET /_admin/quarantine`.
- **Object Store Tokenizer (issue #12).** Mounts that point at an existing Delta
  Lake or Apache Iceberg table can now serve a **tokenized copy**: the proxy reads
  the source, applies per-column policies in memory (deterministic keyed SHA-256
  token, random UUID token, or drop), and serves a masked Delta table over the S3
  endpoint — so PII never reaches Fabric. Contained entirely in the storage mount
  path; the SQL→Iceberg/Delta engine is untouched. Readers: Delta (delta-rs) on
  `local`, `s3`, and `azure` (ADLS Gen2 / Blob — account key, SAS, connection
  string, or service principal), Iceberg (pyiceberg) on `local`, behind the
  optional `[objectstore]` extra. Tokenized output is materialized to a byte-stable cache keyed by policy
  hash + a one-way key fingerprint (key rotation invalidates it). Config Builder
  gains a per-mount "Tokenize this table" editor with schema inspection and the
  Keep / Deterministic / Random / Remove column controls, and the format +
  tokenizer capability is surfaced in `/readyz` and the monitor summary. An
  `output_format` mount option (`delta` default, `auto` = mirror source, or
  experimental `iceberg`) selects the served table format.
  **Note:** unlike SQL pushdown, this path reads source plaintext into the proxy to
  mask it (object stores have no engine to push down to); it is never written to
  config or served.
- **Targeted S3 access diagnostics for Direct Lake (issue #11).** New
  `S3_ACCESS_LOG` flag (default on) emits structured `s3_object_response` logs for
  ranged reads and `_delta_log` commits (key, kind, status, requested/resolved
  range, bytes served, ETag), `s3_list_delta_log` for the commits a reader
  discovers, and `delta_log_commit_missing` when an expected `NN.json` commit is
  absent. The `upn claim is not present` trace line is a benign app-only-token log,
  not the root cause.
- **Preinstalled source-driver bundle.** The standard Windows and Linux Manager
  bootstraps now install PostgreSQL, Oracle, Redshift, Teradata, and Impala Python
  drivers through the aggregate `[drivers]` extra, plus the object-store tokenizer
  readers (delta-rs + pyiceberg) through `[objectstore]`. Individual extras remain
  available for minimal installs. Redshift, Teradata, and Impala live workload validation is complete.
- **Expanded source platforms (preview): Amazon Redshift, Teradata, and Apache Impala
  (issue #9).** Optional extras `[redshift]`, `[teradata]`, and `[impala]`; SQLAlchemy
  URL and default-port registration (5439 / 1025 / 21050); per-flavor split-query
  dialects (Redshift `%`/`LIMIT`, Teradata `MOD` with `QUALIFY` row caps, Impala
  backtick/`LIMIT`); conservative capability flags (sync-threadpool execution; no
  tokenization, statistics histogram, fast row estimate, or freshness probe); Config
  Builder source entries with capability-driven token controls; and source flavor plus
  execution mode in `/readyz` and the monitor summary. Nested or composite reflected
  types (SUPER, VARIANT, ARRAY/MAP/STRUCT, PERIOD) fail closed instead of stringifying.
  Live source-driver validation is complete for Redshift, Teradata, and Impala.

### Changed
- **Per-table `enabled` control in the Config Builder.** Each table row carries an
  "on" checkbox and each source group an "enabled" checkbox that cascades to its
  tables; disabling persists as `enabled: false` in `config.tables.json`.
- Both distributions and their runtime API / agent version metadata now report
  `2.2.0`.

## [2.1.1]: 2026-08-05

### Added
- **PostgreSQL, Oracle, and Databricks SQL tokenization pushdown.** Deterministic
  SHA-256 and random token policies now render each engine's native SQL:
  `digest`/`gen_random_uuid` (requires `pgcrypto`), `STANDARD_HASH`/`SYS_GUID`, and
  `sha2`/`uuid`. Startup validation and the Config Builder gate token policies on
  the per-dialect capability matrix, so all four supported engines expose Keep,
  Deterministic token, Random token, and Remove.
- `TOKENIZATION_MULTI_DIALECT_UAT.md` runbook with engine-specific setup, token
  format expectations, and negative checks.

### Changed
- Token bind parameters use portable `fsp_token_*` names (letter-prefixed) so
  named binds work across Oracle and the other drivers. Both `fsp_token_*` and the
  legacy `__token_*` names are redacted from logs.
- Runtime API and agent version metadata now report `2.1.1`.

### Fixed
- Databricks range-split queries now use `LIMIT` instead of the unsupported
  SQL Server `TOP` syntax.

## [2.1.0]: 2026-08-05

### Added
- **SQL Server tokenization pushdown.** Column policies can produce deterministic
  SHA-256 tokens with `HASHBYTES`, random UUID tokens with `NEWID`, or omit source
  columns before data leaves SQL Server. Deterministic tokens support equality
  joins, grouping, and distinct operations without exposing plaintext values.
- **Config Builder policy controls.** Reflected columns can be marked Keep,
  Deterministic token, Random token, or Remove. Existing explicit schemas and
  transformations survive Config Builder reloads and apply operations.
- Source/output column aliases, environment-backed token key references,
  normalization modes (`none`, `trim`, `trim_lower`), and per-dialect capability
  reporting.

### Changed
- **Split into two distributions.** The single-node core continues to ship as
  `fabric-shortcut-proxy` (Lite); the scale-out cluster code moves into a new
  `enterprise/` package published as `fabric-shortcut-proxy-enterprise`, pinned to
  the matching core version. The Manager control plane, agent link, retention GC,
  and the external-LB renderer now live in the enterprise package. A Lite-only
  install runs the standalone proxy unchanged; the cluster hooks in `main.py` import
  the enterprise package lazily and report a clear install hint when it is absent.
  - Lite: `pip install fabric-shortcut-proxy`, then `python main.py`.
  - Cluster: install both (`pip install -e . -e ./enterprise` for a dev checkout),
    then `python -m enterprise.manager`.
  - CI splits into a Lite suite (core only, enterprise excluded) and an Enterprise
    suite; a new import-contract test fails if the Lite core imports the enterprise
    surface.
- Both distributions and their runtime API/agent version metadata now report
  `2.1.0`.

### Security
- Token key values are resolved only from `FSP_TOKENIZATION_KEY_*` environment
  variables. Table configuration stores non-secret key references.
- Token bind parameters are redacted from structured logs, and SQLAlchemy hides
  parameter values in exception output.
- Unsupported dialects, missing token keys, transformed split keys, malformed
  policy schemas, and random-token/content-hash refresh conflicts fail closed.

### Validation
- Fabric UAT confirmed deterministic tokens remain stable after rematerialization
  with the same key and retain matching `GROUP BY` values and counts across reads.

## [2.0.0]: 2026-07-30

Major release. Headlined by the **secured storage proxy**: the same S3 front door
can now serve *existing* files/objects as read-only byte passthrough, **alongside**
the database→Iceberg/Delta path, plus multi-connection sources, an encrypted
credential store, and per-key authorization / TLS / audit.

### Added
- **Storage proxy, secured file/object passthrough (Phases 1–4).** An additive
  mount table (`config.mounts.json`): a bucket with a mount streams bytes straight
  from its backend; every other bucket resolves through Iceberg/Delta unchanged.
  - `local` backend, a filesystem path (an OS-mounted **NFS/SMB** share); streamed
    ranged reads and a one-level (non-recursive) folder browse.
  - `s3` backend, native **S3 / MinIO / S3-compatible** buckets with ranged
    streaming and internal list pagination (`pip install '.[s3proxy]'`).
  - `azure` backend, native **Azure Blob / ADLS Gen2** containers, flat blob and
    hierarchical namespace (`pip install '.[azureblob]'`).
  - Config-builder **Storage** tab: per-backend mount editor with a live *Test*
    probe; mounted buckets are advertised in `ListBuckets`.
- **Proxy access keys + per-key authorization.** Scoped SigV4 access keys (allowed
  buckets/prefixes, read-only) stored encrypted; managed via the Storage → *Access
  keys* panel and `/_config/api/access-keys` (create returns the secret once;
  rotate/delete supported).
- **Outbound credential mediation.** Upstream S3/Azure secrets are held encrypted
  and resolved by id, never exposed to clients or written to `config.mounts.json`.
  Broad auth-mode coverage, S3: static, session, assume_role, web_identity,
  profile, sso, instance, process, anonymous; Azure: connection_string,
  account_key, sas, aad_client_secret, managed_identity, default, anonymous.
- **Encrypted Manager credential store** (DPAPI on Windows, Fernet elsewhere) that
  survives restarts and hydrates `DB_URL` / `DB_URL_<ID>`; also holds access keys.
- **Multi-connection / multi-dialect source support** across the config builder and
  monitor.
- **Size-weighted split assignment** (`shard_strategy=weighted`).
- **TLS termination at the proxy** (`TLS_CERT_FILE` / `TLS_KEY_FILE`) for both the
  agent and the Manager control plane.
- **Audit logging** of every mounted-object access (`ENABLE_AUDIT_LOG`,
  `AUDIT_LOG_FILE`, recent events at `GET /_config/api/audit`).
- Optional dependency extras: `s3proxy`, `azureblob`, `credentials`, `postgres`,
  `oracle`.

### Changed
- SigV4 verification resolves the signing secret by the presented **access-key id**
  (multi-key) and returns the authenticated identity; the legacy single key remains
  an implicit wildcard until the first scoped key is created.
- Mounted buckets require authentication even when `REQUIRE_SIGV4=0`
  (`ENFORCE_MOUNT_AUTH`, default on), a secured mount is never served anonymously.
- `ListObjectsV2` XML now carries pagination fields (`MaxKeys`, `IsTruncated`,
  `NextContinuationToken`).
- Documentation: README architecture diagram + Storage Proxy section; `SECURITY.md`
  storage-proxy security; `CONFIGURATION.md` §14; Roadmap and FAQ updated.
- Version bumped `1.0.0 → 2.0.0`.

### Fixed
- Folder browse uses a one-level directory listing instead of a recursive walk
  (no hang on large shares).
- Mounted buckets are advertised in `ListBuckets` (`GET /`).
- Monitor dashboard is available in the authenticated Manager console
  (`/_manager` operator console tab), with selectable cluster health history.
- Supervisor no longer crash-loops on permanent source-DB configuration errors;
  startup emits a clear, redacted message when a source DB connection fails.
- Config builder: prevents duplicate table names and undefined-connection
  references, and mirrors the live config authoritatively.

### Security
- Removed a hardcoded DB credential; added credential scrubbing and startup
  validation.
- The config builder never writes DB passwords into config files (inline DB
  credentials are opt-in); a masked (`***`) DB URL is never stored, hydrated, or
  emitted as a credential.
- Every mount key is normalized and rejects `..` traversal, confined to the mount
  `prefix` subtree, across all backends (OWASP A01/A03).

## [1.0.0]: 2026-07-25

Initial release, the proof-of-concept virtualization gateway that makes relational
data appear as shortcut-readable table objects in Microsoft Fabric.

### Added
- S3-compatible endpoint (`GET` / `HEAD` / `ListObjectsV2`, ranged reads, S3-style
  XML and error bodies) fronting a relational source.
- Iceberg v2 metadata virtualization (`metadata.json` + Avro manifest list/files +
  `version-hint.text`).
- Native **Delta** output mode (`TABLE_FORMAT=delta`, `_delta_log`) with no
  Iceberg→Delta conversion on Fabric's side.
- SQL pushdown → on-demand **Parquet** generation (PyArrow) via a parameterized,
  bounded, retrying async executor.
- Deterministic **content-addressed splits**, snapshot/version lineage, and split
  pinning (byte-identical snapshot data files).
- Data freshness / **auto-refresh** (dialect probe / content-hash / TTL strategies).
- In-memory LRU plus optional on-disk Parquet cache for warm restarts.
- Multi-table serving under canonical paths
  (`db/<server>/<database>/<schema>/<object>`) with legacy aliases.
- Auto-schema **reflection** from the source; SQL dialects: SQLite, PostgreSQL,
  SQL Server.
- Opt-in AWS **SigV4** verification (`REQUIRE_SIGV4`).
- Observability: `/healthz`, `/readyz`, `/metrics`, `/_admin`, a Fabric
  request-timeline trace, and per-request query-lag stats.
- Config-builder UI (`/_config`) and a read-only monitoring dashboard (`/_monitor`).
- **Manager/Agent** control plane: table/snapshot registry, agent supervisor,
  gateway round-robin, heartbeats, leader-lease HA, rolling restart, retention GC.

[Unreleased]: https://github.com/Andreas-bersgtedt/Fabric-Shortcut-Proxy/compare/v3.2.5...HEAD
[3.2.5]: https://github.com/Andreas-bersgtedt/Fabric-Shortcut-Proxy/compare/3.2.4...v3.2.5
[3.2.4]: https://github.com/Andreas-bersgtedt/Fabric-Shortcut-Proxy/compare/3.2.3...3.2.4
[3.2.3]: https://github.com/Andreas-bersgtedt/Fabric-Shortcut-Proxy/compare/3.2.2...3.2.3
[3.2.2]: https://github.com/Andreas-bersgtedt/Fabric-Shortcut-Proxy/compare/3.2.1...3.2.2
[3.2.1]: https://github.com/Andreas-bersgtedt/Fabric-Shortcut-Proxy/compare/3.2.0...3.2.1
[3.2.0]: https://github.com/Andreas-bersgtedt/Fabric-Shortcut-Proxy/compare/3.1.0...3.2.0
[3.1.0]: https://github.com/Andreas-bersgtedt/Fabric-Shortcut-Proxy/compare/3.0.1...3.1.0
[3.0.1]: https://github.com/Andreas-bersgtedt/Fabric-Shortcut-Proxy/compare/3.0.0...3.0.1
[3.0.0]: https://github.com/Andreas-bersgtedt/Fabric-Shortcut-Proxy/compare/2.10.0...3.0.0
[2.10.0]: https://github.com/Andreas-bersgtedt/Fabric-Shortcut-Proxy/compare/2.9.6...2.10.0
[2.9.6]: https://github.com/Andreas-bersgtedt/Fabric-Shortcut-Proxy/compare/2.9.5...2.9.6
[2.9.5]: https://github.com/Andreas-bersgtedt/Fabric-Shortcut-Proxy/compare/2.9.4...2.9.5
[2.9.4]: https://github.com/Andreas-bersgtedt/Fabric-Shortcut-Proxy/compare/2.9.3...2.9.4
[2.9.3]: https://github.com/Andreas-bersgtedt/Fabric-Shortcut-Proxy/compare/2.9.2...2.9.3
[2.9.2]: https://github.com/Andreas-bersgtedt/Fabric-Shortcut-Proxy/compare/2.9.1...2.9.2
[2.9.1]: https://github.com/Andreas-bersgtedt/Fabric-Shortcut-Proxy/compare/2.9.0...2.9.1
[2.8.0]: https://github.com/Andreas-bersgtedt/Fabric-Shortcut-Proxy/compare/2.7.1...2.8.0
[2.7.0]: https://github.com/Andreas-bersgtedt/Fabric-Shortcut-Proxy/compare/2.6.0...2.7.0
[2.6.0]: https://github.com/Andreas-bersgtedt/Fabric-Shortcut-Proxy/compare/2.5.3...2.6.0
[2.5.3]: https://github.com/Andreas-bersgtedt/Fabric-Shortcut-Proxy/compare/2.5.2...2.5.3
[2.5.2]: https://github.com/Andreas-bersgtedt/Fabric-Shortcut-Proxy/compare/2.5.1...2.5.2
[2.5.1]: https://github.com/Andreas-bersgtedt/Fabric-Shortcut-Proxy/compare/2.5.0...2.5.1
[2.5.0]: https://github.com/Andreas-bersgtedt/Fabric-Shortcut-Proxy/compare/2.4.0...2.5.0
[2.4.0]: https://github.com/Andreas-bersgtedt/Fabric-Shortcut-Proxy/compare/2.3.0...2.4.0
[2.3.0]: https://github.com/Andreas-bersgtedt/Fabric-Shortcut-Proxy/compare/2.2.0...2.3.0
[2.2.0]: https://github.com/Andreas-bersgtedt/Fabric-Shortcut-Proxy/compare/2.1.1...2.2.0
[2.1.1]: https://github.com/Andreas-bersgtedt/Fabric-Shortcut-Proxy/compare/2.1.0...2.1.1
[2.1.0]: https://github.com/Andreas-bersgtedt/Fabric-Shortcut-Proxy/compare/2.0.0...2.1.0
[2.0.0]: https://github.com/Andreas-bersgtedt/Fabric-Shortcut-Proxy/compare/1.0.0...2.0.0
[1.0.0]: https://github.com/Andreas-bersgtedt/Fabric-Shortcut-Proxy/releases/tag/1.0.0
