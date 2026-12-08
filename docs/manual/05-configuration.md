# Chapter 5: Configuration

This chapter is the working guide to pointing the proxy at a source and registering the
tables it serves. It covers the settings model, the config files, the table registry, the
config builder, and multi-connection sources. The complete PostgreSQL and SQL Server
reference, plus connection formats for Oracle, Databricks SQL, Amazon Redshift,
Teradata, and Apache Impala, is in
[CONFIGURATION.md](../CONFIGURATION.md); the settings registry in `config.py` is the source
of truth for every key.

## 5.1 The settings model

Settings resolve with this precedence, highest first:

1. **Environment variable** (for example `DB_URL`, `PORT`, `KEY_COLUMN`).
2. **External JSON file** (`config.system.json`, `config.connection.json`, and the table
  registry in `config.tables.json`).
3. **Built-in default** from `config.py`.

An environment variable always overrides the same key in a JSON file, which overrides the
default. This lets you keep structure in files and inject secrets from the environment.

Settings are grouped into these categories (the order used by the config builder and the
settings catalog): Connection, S3 endpoint, Server, Splits & query, Caching, Robustness,
Admin & observability, Iceberg (advanced), Data freshness, Cluster (scale), Other. Chapter
9 lists the notable keys per group.

Some settings can change in the running process without a restart (splits, caching, some
observability). Structural settings (connection string, port, bucket, HA, control plane)
always require a restart. Chapter 9 marks which are live.

## 5.2 The config files

Configuration is split by concern so secrets and structure stay separated. Each file has a
committed `*.example.json` template; the real files are gitignored.

| File | Holds | Template |
|---|---|---|
| `config.system.json` | S3 endpoint, server, ports, feature flags, cluster settings | `config/examples/config.system.example.json` |
| `config.connection.json` | Connection string and query/robustness settings | `config/examples/config.connection.example.json` |
| `config.performance.json` | Split planning, query, cache, and materialization settings | `config/examples/config.performance.example.json` |
| `config.freshness.json` | Refresh strategy, cadence, and full-pull policy | `config/examples/config.freshness.example.json` |
| `config.tables.json` | The table registry | `config/examples/config.tables.example.json` |
| `config.mounts.json` | Storage-proxy mount table (references credential ids, not secrets) | `config/examples/config.mounts.example.json` |
| `config.open_mirror.json` | Open Mirroring targets and table policies | `config/examples/config.open_mirror.example.json` |

Copy a template, edit it, and place the real `config.*.json` file next to `main.py`, or set
`FSP_CONFIG_DIR` to the mounted directory that contains the files:

```powershell
Copy-Item config/examples/config.connection.example.json config.connection.json
Copy-Item config/examples/config.tables.example.json config.tables.json
```

Never commit a file that contains a connection string or key. The live `config.*.json` files
are gitignored; only their `*.example.json` templates are tracked.

## 5.3 Connecting to a source

The connection string selects the SQL dialect from its scheme prefix. You do not choose a
dialect separately.

```
postgresql+asyncpg://user:pass@host:5432/dbname
mssql+aioodbc://user:pass@host:1433/dbname?driver=ODBC+Driver+18+for+SQL+Server&Encrypt=yes&TrustServerCertificate=no
oracle+oracledb://user:pass@host:1521/service
databricks://token:<pat>@<host>?http_path=/sql/1.0/warehouses/<id>
```

Set it as an environment variable or in `config.connection.json`:

```powershell
$env:DB_URL = "mssql+aioodbc://appreader:secret@sql-host:1433/salesdb?driver=ODBC+Driver+18+for+SQL+Server&Encrypt=yes&TrustServerCertificate=no"
```

Install the matching driver first (chapter 4, §4.4). SQL Server also needs the OS ODBC
Driver 18. For production, the SQL Server certificate must be trusted by the proxy host
and match the hostname in the URL.

## 5.4 The key column

The key column is the one thing you choose per table.

- Set it, and it becomes the split key; its presence enables automatic schema reflection.
- Leave it unset to use a reflected primary key or a non-null integer column where
  the source supports inference. Databricks and Impala require an explicit key.
- Normal table startup requires an integer (`int` or `long`) key. Although the
  lower-level planner supports temporal and row-number strategies, startup rejects
  date, timestamp, and string keys.
- Views usually have no primary key. Always set a key column for a view.

You do not write a column schema by hand. The proxy reflects the source columns at startup
and maps them to Iceberg types. The full type-mapping table is in
[CONFIGURATION.md §3.3](../CONFIGURATION.md).

## 5.5 A single table

A single table needs only environment variables:

```powershell
$env:DB_URL = "postgresql+asyncpg://appuser:secret@pg-host:5432/salesdb"
$env:DB_SOURCE_TABLE = "public.orders"
$env:KEY_COLUMN = "order_id"
$env:NUM_SPLITS = "8"
python main.py
```

## 5.6 The table registry (multiple tables)

Multiple tables are cleanest in `config.tables.json`, with no Python editing. Each entry
points at a source table and a key column; the schema is reflected.

```jsonc
{
  "tables": [
    { "name": "orders",    "source_table": "public.orders",    "key_column": "order_id" },
    { "name": "customers", "source_table": "public.customers", "key_column": "customer_id", "num_splits": 4 }
  ]
}
```

Per-table fields you will use most:

| Field | Meaning |
|---|---|
| `name` | The object name in the served path |
| `source_table` | Schema-qualified source table or view |
| `key_column` | Split key (required for views) |
| `num_splits` | Split count used when dynamic planning is disabled or row estimation fails |
| `split_strategy` | `modulo`, `range`, `date`, or `auto` (else the global default); normal startup currently requires an integer key |
| `split_target_rows` | Target rows per split for this table; a value above the row cap also raises the cap for this table |
| `split_balance` | `span` (equal key/time width) or `count` (equal rows per split) for this table |
| `split_sample_rows` | Cap rows fed into `count` quantile planning for this table (0 = full scan) |
| `schema` | Optional explicit column list; omit a column to remove it from output |
| `connection` | Bind this table to a named connection; `connection_id` is also accepted (see §5.8) |

To use a fixed count in the native table registry, set both `split_target_rows`
and `split_target_bytes` to `0` for the table and set `num_splits`. Otherwise, a
successful estimate can replace the configured count. The opt-in typed contract
does not support zero-valued table targets; see the
[Config Builder guide](../CONFIG_BUILDER_GUIDE.md).

Table names must be unique. At startup, tables referring to undefined connections are
skipped with a warning so the Config Builder remains accessible; an unexpected empty
runtime registry still fails validation. Re-add the missing source and reassign the
table before publishing it.

## 5.7 The config builder

Enable the browser Config Builder to manage the split configuration without editing each file.
It reflects tables, auto-detects key columns, edits per-column policies, and applies changes to
the owning `config.*.json` file and encrypted credential store.

```powershell
$env:ENABLE_CONFIG_BUILDER = "1"
.\Manager.ps1 -SkipInstall
# open http://localhost:9200/_config/   (Manager control plane)
# standalone python main.py: http://localhost:9000/_config/
```

Use **Sources** for connections and mount credentials, **Tables** for the served registry and
tokenization policies, **Security** for scoped access keys and encrypted backup/restore, and
**Open Mirroring** for replication targets. Connection and table removal is persisted
immediately. Applying an empty table selection writes an empty registry, so deleted entries do
not return on bootstrap or reload.

Each saved database source has **Edit** and **Validate** actions. Edit restores non-secret
settings; Validate checks the effective Manager credential without returning it to the browser.
Configured database tables also have **Validate** and **Edit columns** actions. Validation loads
an inferred schema when necessary and merges reflected columns with existing output names and
tokenization policies.

The builder is off by default and accepts database credentials, so run it on a private surface
only. It preserves existing explicit schemas and transforms across reloads and apply operations.
See chapter 7 for credential and backup protections.

For a task-by-task guide with screenshots of Sources, Tables, Mirroring, Security,
and System, see [CONFIG_BUILDER_GUIDE.md](../CONFIG_BUILDER_GUIDE.md).

### File system, S3, GCS, and ADLS storage sources

Open **Sources > Files & object storage** to expose existing files through
FSP's S3 endpoint. These are read-only mounts, separate from database tables.
Hover over fields for definitions; the root/prefix explanations below the inputs
show the selected backend's meaning.

1. Enable the storage proxy and select **Add storage source**.
2. Set **Bucket** to the S3 alias Fabric/clients will request, for example
   `crosscloud`. It is not necessarily the upstream bucket name, does not create
   a cloud bucket, and must differ from the database warehouse bucket.
3. Select **Backend** and configure the actual source:

   | Backend | Root field | Connection and access |
   |---|---|---|
   | `local` | **Root path**: existing directory on the FSP host or inside its container, e.g. `/mnt/share` or a Windows UNC path. | Mount NFS/SMB in the OS first. The FSP service user needs list/read access. A path on the browser computer is not used. |
   | `s3` | **Upstream bucket**: bucket name only, e.g. `reports-bucket`, without `s3://` or a folder. | **Endpoint** is the upstream S3 API base URL for MinIO/compatible services; blank uses AWS S3. **Region** is the signing region, with SDK configuration used when blank. |
   | `gcs` | **Upstream bucket**: Google Cloud Storage bucket name only, without `gs://`, folder, or project ID. | **Authentication** uses ADC/workload identity available to the FSP process, or anonymous access for public data. No GCS key is saved by this editor. |
   | `azure` | **Container**: Blob container name, also called a filesystem in ADLS Gen2. | **Storage account** is the account name; **Account URL** is a Blob service URL without container/SAS. Use `blob.core.windows.net`, not `dfs` or `abfss`, even for ADLS Gen2. |

4. Optionally set **Prefix** to a relative source subdirectory, such as
   `reports/`. FSP prepends it to source reads and removes it from client-visible
   keys. Blank exposes the whole root. Do not enter a full URL, wildcard, or `..`.
5. Configure upstream authentication, test, and select **Save source**. Use
   **Save all storage sources** to persist staged changes and the enable switch.
   Restart the serving process to apply changes.

For example, a client reading `s3://crosscloud/file.parquet` at FSP with Prefix
`reports/` accesses:

- Local Root path `/mnt/share`: `/mnt/share/reports/file.parquet`.
- S3 Upstream bucket `reports-bucket`: `s3://reports-bucket/reports/file.parquet`.
- GCS Upstream bucket `reports-bucket`: `gs://reports-bucket/reports/file.parquet`.
- Azure account `mystorageacct`, Container `data`:
  `https://mystorageacct.blob.core.windows.net/data/reports/file.parquet`.

The client does **not** include the source prefix again.

**S3 connection options:** Addressing style chooses path or virtual-hosted
placement. Blank uses path-style for a custom endpoint, otherwise SDK automatic
selection. Signature version controls upstream signing (normally
SigV4). Verify TLS is blank for SDK verification, a CA bundle path inside the
FSP runtime for a private CA, or `false` to disable verification (unsafe for
production). FIPS and dual-stack select supported upstream AWS endpoint variants,
not FSP listener settings.

**S3 credentials:** choose Stored credential, Instance role/default provider
chain, or Anonymous (public data only). Credential id names an encrypted
Manager secret, not an access key. Stored Auth type accepts static access/secret
keys, temporary keys plus STS Session token, AssumeRole (Role ARN, optional
External id/Session name), Web identity (Role ARN and token-file path), or an
AWS/SSO Profile available to the FSP service user. Supplied temporary keys expire;
use a role mode for automatic refresh. Profiles/token paths on the browser
computer are not used.

**Azure credentials:** choose a stored credential, runtime DefaultAzureCredential,
managed identity, or anonymous public access. Stored Auth type supports Account
key, SAS token (query token only), Connection string, service principal, managed
identity, or workload identity. A service principal needs Tenant id, application
Client id (not object ID), and Client secret value (not secret ID). Managed identity
uses an optional user-assigned Client id; blank selects system-assigned identity.
Workload identity needs tenant/client IDs and a projected Federated token file
inside FSP's runtime. All identities need source data read/list authorization.

Azure Endpoint suffix defaults to `blob.core.windows.net` and combines with
Storage account; an explicit Account URL overrides it. A stored Connection string
supplies its own endpoint and takes precedence over these fields. Container is
always separate.

Upstream credentials are not the S3 keys clients use to authenticate to FSP.
Reusing a saved Credential id does not require re-entering secrets. The editor
stores new S3/Azure secrets encrypted, not in the mount configuration.
Read-only prevents writes/deletes through FSP, not through other source clients.
See the [complete storage field reference](../CONFIGURATION.md#14-storage-proxy-mounted-buckets-files--object-stores)
for JSON keys and the [Config Builder guide](../CONFIG_BUILDER_GUIDE.md#file-and-object-storage-field-meanings)
for the editor workflow.

## 5.8 Multi-connection sources

A single deployment can serve tables from more than one source. Define named connections
and bind each table to one with `connection` (or `connection_id`). The default connection is `default` (the
top-level `DB_URL`). Each connection can use a different dialect, so one proxy can front a
SQL Server and a PostgreSQL source at once. The config builder manages connections in the
UI; the encrypted credential store (chapter 7) holds each connection's secret and hydrates
`DB_URL_<ID>` at startup.

## 5.9 Output format

`TABLE_FORMAT` selects the published format from the same query path:

- `iceberg` — `metadata.json`, Avro manifests, `version-hint.text`.
- `delta` — native `_delta_log` that Fabric reads directly with no conversion.

Delta is often preferred for Fabric. See [DELTA_FORMAT.md](../DELTA_FORMAT.md) for the
commit model and type mapping.

## 5.10 Materialization mode

`MATERIALIZE_MODE` chooses when the proxy builds split Parquet (restart-required):

- `eager` (default) — build all splits at startup; lowest read latency; best for
  live/mutating sources.
- `lazy` — build a table's splits on first read, then pin them; unread tables cost nothing at
  startup. Works cluster-wide (a multi-agent fleet needs a shared artifact store) and for the
  C++ serving agent (Manager-mediated).
- `virtual` — build on first read to learn sizes, then keep zero bytes at rest and regenerate
  each split deterministically on demand; for immutable / snapshot-isolated sources only, with
  a determinism self-check that fails closed on drift.

`lazy` and `virtual` are incompatible with auto-refresh. Full behavior and sizing guidance are
in [Chapter 8, §8.8](08-operations.md).

## 5.11 Open Mirroring targets

Open Mirror publishing is configured separately from the shortcut table registry. Copy
[config.open_mirror.example.json](../../config/examples/config.open_mirror.example.json) to
`config.open_mirror.json`, then set the source connection, Fabric mirrored database identifiers,
landing-zone root, and tables to publish.

Each table uses one of these strategies:

- `watermark_column` present: source-incremental upserts ordered by the watermark and key columns.
  This does not detect deletes or rows whose watermark is not greater than the committed cursor.
- `watermark_column` omitted: a full-source snapshot scan with local row-hash diffing. This detects
  inserts, updates, and deletes, but reads the source table on every cycle.
- `mode: "initial"`: an explicit full load. Invocation mode takes precedence over table mode,
  which takes precedence over `OPEN_MIRROR_MODE`.

A watermark must be non-null and increase when a source row changes. Timestamp or sequence
columns are typical choices; descriptive text is not. The publisher orders rows by the watermark
and key columns, so the source should have an index that supports that order for large tables.
Start a large initial load with `OPEN_MIRROR_MAX_ROWS` set to a bounded page size such as 10,000,
plus `OPEN_MIRROR_MAX_PAGES_PER_CYCLE` or `OPEN_MIRROR_MAX_ROWS_PER_CYCLE` when each scheduler
cycle must have a fixed source-load budget.

The Manager stores cursor and recovery state outside the landing zone. Set
`OPEN_MIRROR_STATE_DIR` explicitly for a service installation, or create the Linux service
directory before startup. Missing state permits the first load; corrupt or unreadable state stops
the table until an operator uses the explicit reset endpoint.

For OneLake targets, the Manager checks mirroring before source extraction. With
`self_healing: true` (the default), it uses the existing proxy Entra identity to start mirroring
when Fabric reports `Initialized`, `Paused`, or `Stopped`, then waits for `Running`. This starts
the mirrored database operation only; it does not start Fabric capacity.

Set `fabric_retention_days` on a target to reconcile Fabric's mirrored-database
`retentionInDays` setting before publishing. The value must be between 1 and 30 days.
This is separate from `cleanup_retention_days`, which controls deletion of processed
landing-zone files. The Manager uses its existing Fabric identity and preserves the rest of
the mirrored-database definition when it changes this value.

Saving a source credential with **Apply** restarts supervised Agents. Restart the Manager as
well before using that credential from Manager-hosted Open Mirror jobs.

The Manager Monitor includes a Data File Manager for processed landing-zone files. Set
`cleanup_retention_days` on a target to choose how long files remain in Fabric's
`_FilesReadyToDelete` folder. A table-level value overrides the target value. The default is
seven days. Inspect is always a dry run. Delete eligible files requires explicit confirmation and
deletes each file in `_FilesReadyToDelete` after that file passes the retention period.
Newer files and files without a usable timestamp remain in place. The ready folder is
removed only after all of its files have been deleted. Active table files and the current
sequence file are not selected. The Manager deletes eligible files individually and removes
the ready directory only when no files remain. It reports a failure if that empty-directory
cleanup cannot be verified.

The Config Builder's **Open Mirroring** area exposes the same policy. Set the target retention in days,
or leave a table override blank to inherit it. Saving writes both values to
`config.open_mirror.json`; restart the Manager for the scheduler to use a changed policy.

Key columns and the optional watermark are selected from the reflected source schema. Select
more than one key column for a composite key, or choose **No watermark** for snapshot tracking.
The control-column choices update tokenization validation immediately.

**Publish now** and **Dry run** start background jobs instead of holding the browser request open.
The Config Builder polls the job and shows per-target and per-table progress. The latest job can
be recovered after navigating to another area of the UI while the Manager process remains up.

## 5.12 Validation

The proxy validates configuration at startup and reports problems such as unknown dialects,
missing token keys, transformed split keys, malformed policy schemas, duplicate table names,
and incompatible refresh/tokenization combinations. Tables with undefined connections are
skipped as described in §5.6. Fix the reported problem and restart. A masked (`***`)
connection string is never stored, hydrated, or treated as a credential.

## 5.13 Next

Continue to [Chapter 6: Connecting Microsoft Fabric](06-connectivity.md) to wire a shortcut
to the tables you just registered.
