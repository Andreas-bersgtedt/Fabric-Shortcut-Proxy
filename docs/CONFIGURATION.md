# Configuration Manual: Sources and Runtime Settings

Working, end-to-end configuration for pointing the Fabric Shortcut Proxy at a real
**PostgreSQL**, **Microsoft SQL Server**, **Oracle**, **Databricks SQL**,
**Amazon Redshift**, **Teradata**, or **Apache Impala** source, in single-table
or multi-table deployments. Driver-specific requirements and connection formats
are listed in the source-dialect reference below.

You do **not** hand-write a column schema. Point the proxy at a **table/view
name** and a **key column**; the Iceberg schema is **reflected from the source
database automatically** at startup.

Grounded in [config.py](../src/fabric_shortcut_proxy/config.py), [db/executor.py](../src/fabric_shortcut_proxy/db/executor.py) (reflection),
and [planner/dialects.py](../src/fabric_shortcut_proxy/planner/dialects.py).

---

## 1. How configuration works

Settings resolve with this precedence (highest wins):

1. **Environment variable**
2. **External JSON file** (`config.system.json`, `config.connection.json`,
   `config.performance.json`, `config.freshness.json`, `config.tables.json`,
   `config.mounts.json`, or `config.open_mirror.json`)
3. Built-in default

| Surface | What it controls | How to set it |
| --- | --- | --- |
| **Environment variables** | Connection string, source table, **key column**, bucket, port, splits, flags | `DB_URL`, `DB_SOURCE_TABLE`, `KEY_COLUMN`, … |
| **Split `config.*.json` files** | Settings grouped by concern plus the full `tables` registry: no Python edits | Copy the matching `config.*.example.json` template |
| **`config.py` → `TABLES`** | Code-level table defaults for local development | Edit [config.py](../src/fabric_shortcut_proxy/config.py) |

At startup the proxy:
1. Reads `DB_URL` and auto-selects the SQL **dialect** from its scheme.
2. For every table, **reflects the source columns** and maps them to Iceberg
   types (or uses your explicit schema, if you provided one).
3. Resolves the **split key column** (explicit `KEY_COLUMN`, else the primary key
   where supported). Databricks and Impala require an explicit `key_column`
   because PK reflection is unavailable; the planner rejects inferred keys.
4. Materializes split Parquet files and serves them under canonical paths
  `db/<server>/<database>/<schema>/<object>/…`.

> A **single table** needs only environment variables. **Multiple tables** are
> cleanest via `config.tables.json` plus `config.connection.json` (no Python editing at all).

See the [SQL source capability matrix](SOURCE_CAPABILITIES.md) for per-dialect
status, missing-feature reasons/fallbacks/costs, the lack of bounded-memory
streaming for synchronous sources, and opt-in live integration gates.
Databricks is supported for the tested Azure Databricks Pro SQL Warehouse
scope, and Impala is supported for CDP 7.1.7 / Impala 3.4. Redshift and Teradata
remain beta.

### 1.1 Using split config files (recommended for multi-table)

Copy the templates and edit the generated files. Connections, tables, and runtime settings
are JSON-driven and schema-free:

```jsonc
// config.connection.json
{
  "connection": {
    "db_url": "postgresql+asyncpg://appuser:secret@pg-host:5432/salesdb"
  }
}
```

```jsonc
// config.performance.json
{
  "performance": {
    "num_splits": 8
  }
}
```

```jsonc
// config.system.json
{
  "system": {
    "require_sigv4": false
  }
}
```

```jsonc
// config.tables.json
{
  "tables": [
    { "name": "orders",    "source_table": "public.orders",    "key_column": "order_id" },
    { "name": "customers", "source_table": "public.customers", "key_column": "customer_id", "num_splits": 4 }
  ]
}
```

```powershell
.\Manager.ps1 -SkipInstall        # split config files are picked up automatically (Windows)
# Linux/macOS:
bash ./Manager.sh --skip-install
# or point at a directory of mounted config files:
$env:FSP_CONFIG_DIR = "C:\deploy\fsp-config"; .\Manager.ps1 -SkipInstall
```

The real `config.*.json` files are gitignored. Environment
variables still override individual keys, e.g. `$env:DB_URL=…` wins over the
file's `db_url`. Full key list is in §8; per-table fields in §5.2.

### 1.2 Manage split configuration in the browser (`ENABLE_CONFIG_BUILDER`)

Enable the **Config Builder** to manage the split configuration files from one UI:

```powershell
$env:ENABLE_CONFIG_BUILDER = "1"
.\Manager.ps1 -SkipInstall
# open http://localhost:9200/_config/   # Manager control-plane surface
```

If you run standalone `python main.py` (no Manager), use `http://localhost:9000/_config/`.

Use **Sources** to create and test connections, **Tables** to reflect and apply tables and
column policies, **Open Mirroring** to configure and publish targets, and **Security** to
manage credentials, access keys, and encrypted backups. Changes are written to the matching
`config.*.json` files and encrypted credential store. Removing a source or table is persisted;
an empty table selection writes an empty registry instead of restoring defaults on reload.

Saved database rows expose **Edit** and **Validate**. Validate uses the effective stored
credential. In **Tables**, **Validate** loads current source metadata and **Edit columns** opens
the mapping editor even when the table was originally saved with an inferred schema.

The builder is **off by default** and accepts database credentials, so expose it only on a
trusted administrative network. The Manager bootstrap installs the supported Python database
drivers. See [BACKUP_RESTORE.md](BACKUP_RESTORE.md) before moving configuration between hosts.

Standalone and Manager operator routes require Basic, local-session, or OIDC
authentication. `MANAGER_AUTH_ENABLED=1` is the default; disabled auth or a blank
`MANAGER_AUTH_PASSWORD` prevents non-loopback startup. Loopback-only development
instances still return 503 on operator routes until credentials are complete. S3 data routes remain
independent and continue to use SigV4 settings. If the UI is embedded in a different
website, add that website's exact origin to `CORS_ALLOWED_ORIGINS`; same-origin
browser access does not need a CORS entry.

Inbound operator OIDC values are in **Operational > System configuration >
Operator identity**. Search for either `oidc_issuer` or `FSP_OIDC_ISSUER`, set the
issuer, audience, user claim, and optional JWKS URL, then save and restart. The UI
writes these non-secret values to `config.system.json`; matching `FSP_OIDC_*`
environment variables take precedence. See [SECURITY.md](SECURITY.md#external-oidc-identity-provider)
for Entra examples and TLS requirements.

### 1.3 Materializer drain, restart, and saved configuration

On an Enterprise Manager with `ENABLE_ADMIN_UI=1`, **Operational > System >
Open materializer controls** opens the tracked lifecycle controls. A local,
OIDC, or Entra System Administrator session authorizes operations without a
second `ADMIN_TOKEN`. See [Manager guide, section 4](MANAGER_GUIDE.md#4-control-agents-safely)
for confirmation, status, failure recovery, and API details.

| Deployment setting | Default | Meaning |
| --- | --- | --- |
| `FSP_MATERIALIZER_LIFECYCLE_ENABLED` | disabled | Exact value `1` enables constrained in-cluster Kubernetes materializer control; not needed for local supervisors |
| `FSP_MATERIALIZER_NAMESPACE` | unset | Fixed Kubernetes namespace, set by the Helm release; never selected by an API caller |
| `FSP_MATERIALIZER_STATEFULSET` | unset | Fixed materializer StatefulSet name, set by Helm |
| `FSP_MATERIALIZER_LIFECYCLE_TIMEOUT_SECONDS` | `600` | Whole-operation timeout, including drain, restart, readiness, and re-registration |
| `manager.materializerLifecycle.enabled` | `false` | Helm opt-in; creates a dedicated Manager service account and exact-name namespaced lifecycle RBAC |
| `manager.materializerLifecycle.timeoutSeconds` | `600` | Helm value for the whole-operation timeout |
| `materializer.credentialStoreEnabled` | `"0"` | Must be `"1"` with the Helm lifecycle opt-in so saved credential/key references remain resolvable by workers |

These are deployment controls, not settings editable by a browser caller.
The Helm opt-in rejects autoscaling. Its dedicated service account needs its own
external workload-identity federation/IAM binding, and NetworkPolicies must allow
Kubernetes API egress. Install those before enabling it.

**Apply saved configuration** restarts the entire materializer cohort. Snapshot
followers wait for a new generation fence instead of attaching to the old table
plan. The prospective effective-settings view retains environment precedence;
it is not a report of every worker's active settings. Changing pod environment,
replica layout, artifact-store location, or Manager-only settings still requires
a deployment change or Manager restart. The active published snapshot and saved
secrets/configuration are not deleted by an operation.

### 1.4 Configure audited re-identification

The Config Builder **Operational > System configuration > Optional modules** panel
contains the `reidentification` selector. Select it in the desired profile, set
`enable_reidentification=true` in the system settings, save, and restart the
Manager. The route is not mounted until both controls are active.

Use the Security tab to manage secret-free mappings. The mapping file defaults to
`config.reidentification.json` under `FSP_CONFIG_DIR`; set
`REIDENTIFICATION_MAPPING_FILE` when it must live elsewhere. See
[manual chapter 15](manual/15-reidentification.md) for the mapping schema,
Auditor authorization, audit requirements, quotas, and rollback procedure.

---

## 2. Prerequisites (drivers)

| Source | Driver | Install | Bundled? |
|---|---|---|---|
| SQLite (demo) | `aiosqlite` | included | ✅ |
| **SQL Server** | `aioodbc` **+** OS *ODBC Driver 18 for SQL Server* | Python driver included; install the ODBC driver from Microsoft | ⚠️ OS driver required |
| **PostgreSQL** | `asyncpg` | Manager bootstrap or `pip install -e '.[postgres]'` | ✅ Manager |
| **Oracle** | `oracledb` | Manager bootstrap or `pip install -e '.[oracle]'` | ✅ Manager |
| **Amazon Redshift** (beta) | `sqlalchemy-redshift` + `redshift-connector` | Manager bootstrap or `pip install -e '.[redshift]'` | ✅ Manager |
| **Teradata** (beta) | `teradatasqlalchemy` | Manager bootstrap or `pip install -e '.[teradata]'` | ✅ Manager |
| **Apache Impala** (supported for CDP 7.1.7 / Impala 3.4) | `impyla` | Manager bootstrap or `pip install -e '.[impala]'` | ✅ Manager |

```powershell
# Manual install outside the Manager bootstrap: all supported Python DB drivers
.\.venv\Scripts\python.exe -m pip install -e ".[drivers]"

# SQL Server also needs the OS ODBC driver:
#   https://learn.microsoft.com/sql/connect/odbc/download-odbc-driver-for-sql-server
```

---

## 3. Core concepts

### 3.1 Connection string (`DB_URL`)

The scheme prefix auto-selects the dialect:

```
postgresql+asyncpg://user:pass@host:5432/dbname
mssql+aioodbc://user:pass@host:1433/dbname?driver=ODBC+Driver+18+for+SQL+Server&Encrypt=yes&TrustServerCertificate=no
redshift+redshift_connector://user:pass@host:5439/dbname
teradatasql://user:pass@host/?database=dbname&dbs_port=1025
impala://host:21050/dbname
bigquery://gcp-project/dataset?location=US
```

For BigQuery, `gcp-project` is the project and `dataset` is the default dataset.
The optional `location` query parameter is the dataset or processing region.
Use Application Default Credentials or workload identity; do not put a key,
username, password, or service-account JSON in `DB_URL` or Helm values.
BigQuery source queries do not yet have a proxy-level maximum-bytes-billed
setting, so configure project-side billing controls. Each split query fetches
its complete result before Parquet generation; repeated and structured values
are serialized as JSON text.

For SQL Server, the proxy host must trust the server certificate and the URL
hostname must match it.

### 3.2 The key column (`KEY_COLUMN`): the only thing you must choose

By default, split count is dynamic (`split_target_rows=100000`) and planning uses
contiguous integer key ranges for index-pruned reads when possible. The legacy
modulo predicate remains as deterministic fallback. Ranges are sized by equal
key width by default (`split_balance=span`) or by equal rows (`split_balance=count`);
see §3.5.

Range form (preferred):

```sql
WHERE <key> >= :key_lo AND <key> < :key_hi
ORDER BY <key>
```

Modulo fallback form:

```sql
WHERE (CAST(<key> AS BIGINT) % :num_splits) = :split_index
ORDER BY <key>
```

- If `KEY_COLUMN` is set, that column is the split key **and** its presence turns
  on automatic schema reflection.
- If it is not set, the proxy attempts primary-key reflection, then an eligible
  non-null integer column. Databricks and Impala require an explicit key.
- Normal table startup requires an integer (`int` or `long`) key. The lower-level
  planner implements date ranges and row-number sharding, but startup rejects
  date, timestamp, and string keys.

> **Views** usually have no primary key, always pass `KEY_COLUMN` for a view.

### 3.3 Automatic type mapping

Reflected source types are mapped to Iceberg types automatically:

| Source type | Iceberg |
|---|---|
| `bigint` | `long` |
| `integer`, `smallint`, `int` | `int` |
| `double precision` / `float` | `double` |
| `real` | `double` |
| `numeric(P,S)` / `decimal(P,S)` | `decimal(P,S)` |
| `varchar`, `text`, `nvarchar`, `char` | `string` |
| `boolean` / `bit` | `boolean` |
| `date` | `date` |
| `timestamp` / `datetime2` | `timestamp` |
| `timestamptz` / `datetimeoffset` | `timestamptz` |
| `bytea` / `varbinary` | `binary` |
| `uuid` / `uniqueidentifier` | `uuid` |
| anything else | `string` (safe fallback) |

Column **order** and **names** come straight from the source; `field_id`s are
assigned `1..N` in column order.

### 3.4 Schema-qualified source tables

`DB_SOURCE_TABLE` / `source_table` may be schema-qualified. Reflection and the
generated SQL both handle it:

| Value | PostgreSQL SQL | SQL Server SQL |
|---|---|---|
| `sales` | `"sales"` | `[sales]` |
| `public.sales` | `"public"."sales"` | — |
| `dbo.sales` | — | `[dbo].[sales]` |

### 3.5 Row budget

The effective row cap per split is the maximum of the connection's `QUERY_MAX_ROWS`
(default 500,000), the effective row target, and the byte-derived row target
(`ceil(split_target_bytes / split_estimated_bytes_per_row)` when both are positive).
Size the cap and split plan for the largest split, including skew. The table-wide
row count alone cannot guarantee that every split fits.

Dynamic planning can override `num_splits` when a row estimate is available. To
use a fixed count for a table, set its `split_target_rows` and `split_target_bytes`
to `0` and set `num_splits`. On estimation failure the configured count is used.

Per-table `split_target_rows` overrides the global default for a single table —
useful when a narrow, high-volume table should pack far more rows per split than
the 100,000 default:

```json
{ "name": "clickstream", "source_table": "dbo.clickstream",
  "key_column": "event_id", "split_target_rows": 1000000 }
```

A per-table `split_target_rows` above the connection cap raises that table's
effective cap. Omit the field to inherit the global `split_target_rows`.

Per-table `split_strategy` overrides the global strategy for a single table, so a
small dimension and a large fact table can plan differently — `modulo` (full
scan), `range` (integer key ranges), `date` or `auto`. The date strategy's
temporal-key path is not available through normal table startup:

```json
{ "name": "customers", "source_table": "dbo.customers", "key_column": "customer_id",
  "num_splits": 4, "split_strategy": "modulo" },
{ "name": "clickstream", "source_table": "dbo.clickstream", "key_column": "event_id",
  "split_strategy": "range", "split_target_rows": 1000000 }
```

Omit `split_strategy` to inherit the global `split_strategy`. Both fields are also
editable per table in the config-builder **Tables** tab.

Per-table `split_balance` controls how `range`/`date` splits are **sized**:
`span` (default) cuts the key/time axis into equal widths; `count` cuts at row
quantiles (`NTILE`) so each split holds roughly equal rows — which keeps splits
near `split_target_rows` even when the key is skewed (gappy identity columns,
time-clustered facts). `count` costs a one-time ordered scan of the key column at
planning time (cheapest when the key is indexed) and falls back to `span` when
the source can't compute quantiles; it does not change the number of splits or
the serving queries. Omit to inherit the global `split_balance`.

For large tables, `split_sample_rows` (global, or per-table) caps the rows fed
into `count` planning: when the integer key column is larger, a deterministic
stride sample bounds the planning sort/window/tempdb cost. Boundaries become
approximate but stay far more balanced than `span`; the overall max is still read
from the full table so the last range always covers it. `0` (default) scans the
full key column.

On SQL Server and PostgreSQL, `count` planning for an **integer** key first tries
the optimizer's existing statistics histogram (`sys.dm_db_stats_histogram` /
`pg_stats.histogram_bounds`) — a metadata read with **zero data scan** — and only
falls back to `NTILE` (then equal-span) when no stats exist. Set
`split_use_stats_histogram=false` to force `NTILE` if the stats may be stale.

```json
{ "name": "clickstream", "source_table": "dbo.clickstream", "key_column": "event_id",
  "split_strategy": "range", "split_balance": "count", "split_target_rows": 1000000,
  "split_sample_rows": 500000 }
```

---

## 4. PostgreSQL: single table (env only, no Python)

### 4.1 Source

```sql
CREATE TABLE public.orders (
    order_id    bigint PRIMARY KEY,
    customer    varchar(200),
    amount      numeric(12,2),
    created     date,
    is_paid     boolean
);
```

### 4.2 Configure & launch: that's it

```powershell
.\.venv\Scripts\python.exe -m pip install asyncpg   # once

$env:DB_URL          = "postgresql+asyncpg://appuser:secret@pg-host:5432/salesdb"
$env:DB_SOURCE_TABLE = "public.orders"   # table or view
$env:KEY_COLUMN      = "order_id"        # integer split key -> enables auto-schema
$env:TABLE_NAME      = "orders"          # Iceberg name (path is canonical by default)
$env:NUM_SPLITS      = "8"
.\Manager.ps1 -SkipInstall
```

The Iceberg schema (`order_id long`, `customer string`, `amount decimal(12,2)`,
`created date`, `is_paid boolean`) is reflected automatically. Generated split
SQL (PostgreSQL dialect):

```sql
SELECT "order_id", "customer", "amount", "created", "is_paid"
FROM "public"."orders"
WHERE "order_id" >= :key_lo AND "order_id" < :key_hi
ORDER BY "order_id"
LIMIT :max_rows
```

### 4.3 Verify

```powershell
curl http://localhost:9000/readyz
curl "http://localhost:9000/fabric-iceberg-poc/db/<server>/<database>/<schema>/orders/metadata/v1.metadata.json"

$env:S3EMU_SERVER = "http://127.0.0.1:9000"
.\.venv\Scripts\python.exe validate_pyiceberg.py   # (edit meta path for non-'sales' tables)
```

### 4.4 Fabric shortcut

| Setting | Value |
|---|---|
| URL | `http://<proxy-host>:9000` |
| Bucket | `fabric-iceberg-poc` |
| Sub path | `db/<server>/<database>/<schema>/orders/metadata/v1.metadata.json` |

---

## 5. PostgreSQL: multi table

Multiple tables use `config.tables.json`; no Python editing or hand-written column
schemas are required.

### 5.1 Source

```sql
CREATE TABLE public.orders (
    order_id bigint PRIMARY KEY, customer varchar(200), amount numeric(12,2),
    created date, is_paid boolean
);
CREATE TABLE public.customers (
    customer_id bigint PRIMARY KEY, full_name varchar(200), email varchar(200),
    signup_date date, lifetime_value numeric(12,2)
);
```

### 5.2 Register both tables with split config files (no Python)

```jsonc
// config.connection.json
{
  "connection": {
    "db_url": "postgresql+asyncpg://appuser:secret@pg-host:5432/salesdb"
  }
}
```

```jsonc
// config.performance.json
{
  "performance": {
    "num_splits": 8
  }
}
```

```jsonc
// config.tables.json
{
  "tables": [
    { "name": "orders",    "source_table": "public.orders",    "key_column": "order_id",    "num_splits": 8 },
    { "name": "customers", "source_table": "public.customers", "key_column": "customer_id", "num_splits": 4 }
  ]
}
```

Per-table JSON fields:

| Field | Required | Notes |
|---|---|---|
| `source_table` | yes | Table/view; schema-qualified allowed |
| `name` | no | Defaults to the source table's last segment; canonical path is derived from source identity |
| `key_column` | no | Integer split key; defaults to the primary key |
| `num_splits` | no | Defaults to `config.performance.json` `num_splits` or `NUM_SPLITS` |
| `schema` | no | Explicit override: `[{ "field_id", "name", "type", "nullable" }]` |
| `connection` | no | Source connection id (see §5.4). Defaults to `default` |

**Or** the equivalent `config.py` (`TABLES` list), one line per table:

```python
# config.py
TABLES: list[TableDef] = [
    TableDef(name="orders",    source_table="public.orders",    key_column="order_id",    num_splits=8),
    TableDef(name="customers", source_table="public.customers", key_column="customer_id", num_splits=4),
]
```

`schema` is omitted → reflected from each source. `key_column` is optional if the
table has a primary key (auto-detected); pass it for views or composite keys.

### 5.4 Multiple sources / dialects (one proxy, many databases)

Tables can be served from **different source databases of different dialects** at
once. Declare each extra source in a `connections` array in
[config.connection.json](../config/examples/config.connection.example.json), then bind a table to
one with its `connection` field.

```jsonc
// config.connection.json
{
  "connection": {                              // the DEFAULT source (id "default")
    "db_url": "mssql+aioodbc://user:pass@sql-host/erp?driver=ODBC+Driver+18+for+SQL+Server"
  },
  "connections": [                             // additional named sources
    { "id": "warehouse_pg",  "db_url": "postgresql+asyncpg://user:pass@pg-host:5432/salesdb" },
    { "id": "legacy_oracle", "db_url": "oracle+oracledb://user:pass@ora-host:1521/ORCLPDB1" }
  ]
}
```

```jsonc
// config.tables.json
{
  "tables": [
    { "name": "orders",    "source_table": "dbo.orders",       "key_column": "order_id" },                              // default (SQL Server)
    { "name": "shipments", "source_table": "public.shipments", "key_column": "shipment_id", "connection": "warehouse_pg" }, // PostgreSQL
    { "name": "invoices",  "source_table": "FIN.INVOICES",     "key_column": "invoice_id",  "connection": "legacy_oracle" } // Oracle
  ]
}
```

Notes:
- The id `default` is **reserved** and always derived from `db_url` / `DB_URL`;
  `connections[]` entries must use other ids.
- Each connection gets its **own** engine pool, dialect, capability profile, and
  `SOURCE_MAX_CONCURRENCY` backpressure gate, one busy source can't starve
  another.
- Per-connection `query_timeout_seconds`, `query_max_rows`, `db_max_retries`, and
  `db_retry_backoff_seconds` are optional overrides; unset values fall back to the
  global defaults.
- Canonical object paths are namespaced by each source's server/database, so
  tables from different connections never collide.
- Credentials in `connections[]` are credential-gated exactly like the default
  section, prefer environment variables / secret stores for passwords.

### 5.5 Launch & verify

```powershell
$env:DB_URL = "postgresql+asyncpg://appuser:secret@pg-host:5432/salesdb"
.\Manager.ps1 -SkipInstall

curl "http://localhost:9000/fabric-iceberg-poc/db/<server>/<database>/<schema>/orders/metadata/v1.metadata.json"
curl "http://localhost:9000/fabric-iceberg-poc/db/<server>/<database>/<schema>/customers/metadata/v1.metadata.json"
curl "http://localhost:9000/fabric-iceberg-poc?list-type=2&prefix=db/&delimiter=/"
```

Create one Fabric shortcut per table (`…/orders/…`, `…/customers/…`).

---

## 6. SQL Server: single table (env only)

### 6.1 Source

```sql
CREATE TABLE dbo.orders (
    order_id  bigint       NOT NULL PRIMARY KEY,
    customer  nvarchar(200),
    amount    decimal(12,2),
    created   date,
    is_paid   bit
);
```

### 6.2 Configure & launch

SQL Server supports three authentication methods. Pick one in the Config Builder's
**Authentication** selector (SQL Server only), or set the `DB_URL` directly:

```powershell
# 1) SQL authentication
$env:DB_URL          = "mssql+aioodbc://sa:Str0ng!Pass@mssql-host:1433/SalesDb?driver=ODBC+Driver+18+for+SQL+Server&Encrypt=yes&TrustServerCertificate=no"
$env:DB_SOURCE_TABLE = "dbo.orders"
$env:KEY_COLUMN      = "order_id"
$env:TABLE_NAME      = "orders"
$env:NUM_SPLITS      = "8"
.\Manager.ps1 -SkipInstall

# 2) Windows / integrated authentication (the account running the Manager/agent;
#    on Linux this needs a Kerberos-joined host). No username or password is stored.
# $env:DB_URL = "mssql+aioodbc://@mssql-host/SalesDb?driver=ODBC+Driver+18+for+SQL+Server&Trusted_Connection=yes&Encrypt=yes&TrustServerCertificate=no"

# 3) Entra ID service principal (SPN). The client id is the UID, the secret is the PWD,
#    over an encrypted channel. Needs ODBC Driver 18 (or 17.4+). Grant the SPN a login
#    + read access on the database.
# $env:DB_URL = "mssql+aioodbc://<client-id>:<client-secret>@mssql-host/SalesDb?driver=ODBC+Driver+18+for+SQL+Server&Authentication=ActiveDirectoryServicePrincipal&Encrypt=yes"

# 4) Reuse the proxy's OWN Entra identity — the one already configured for Key Vault
#    (issue #16) — with no separate credentials. In the Config Builder pick
#    "Entra ID — reuse the proxy identity"; the connector uses the proxy's service
#    principal, managed identity, or default credential (per auth_mode). Grant that
#    identity a SQL login + read access. (Effective DB_URL is the same as option 2/3
#    for the resolved mode, filled from AZURE_CLIENT_ID / AZURE_CLIENT_SECRET.)
```

In the Config Builder, choosing **Windows (Integrated Security)** hides the credential
fields, **Service Principal (Entra ID)** swaps them for a client id + client secret, and
**Entra ID — reuse the proxy identity** uses the proxy's own Entra identity from issue #16
(the Key Vault service principal / managed identity / default credential) with nothing to
enter here. The SPN secret is encrypted in the Manager credential store (and mirrored to Key
Vault when write-back is on — see [SECURITY.md](SECURITY.md)). SQL Login is unchanged.

Generated split SQL (SQL Server dialect, brackets, `BIGINT`, `TOP`):

```sql
SELECT TOP (:max_rows) [order_id], [customer], [amount], [created], [is_paid]
FROM [dbo].[orders]
WHERE (CAST([order_id] AS BIGINT) % :num_splits) = :split_index
ORDER BY [order_id]
```

Verify / Fabric shortcut: identical to §4.3 / §4.4.

---

## 7. SQL Server: multi table

### 7.1 Source

```sql
CREATE TABLE dbo.orders (
    order_id bigint NOT NULL PRIMARY KEY, customer nvarchar(200),
    amount decimal(12,2), created date, is_paid bit
);
CREATE TABLE dbo.inventory (
    sku_id bigint NOT NULL PRIMARY KEY, sku nvarchar(64), warehouse nvarchar(64),
    on_hand int, reorder_at int, updated_at datetime2
);
```

### 7.2 `config.py`

```python
TABLES: list[TableDef] = [
    TableDef(name="orders",    source_table="dbo.orders",    key_column="order_id", num_splits=8),
    TableDef(name="inventory", source_table="dbo.inventory", key_column="sku_id",   num_splits=4),
]
```

Or the equivalent `config.tables.json` `tables` array (see §5.2), the JSON keys are the
same for any dialect.

### 7.3 Launch

```powershell
$env:DB_URL = "mssql+aioodbc://sa:Str0ng!Pass@mssql-host:1433/SalesDb?driver=ODBC+Driver+18+for+SQL+Server&Encrypt=yes&TrustServerCertificate=no"
.\Manager.ps1 -SkipInstall
```

Create one Fabric shortcut per table.

---

## 8. Environment variable reference (connection & tuning)

| Variable | Default | Notes |
|---|---|---|
| `DB_URL` | `sqlite+aiosqlite:///./poc_source.db` | Scheme selects the dialect |
| `DB_SOURCE_TABLE` | `sales` | Source table/view; schema-qualified allowed |
| `KEY_COLUMN` | *(unset)* | Integer split key; **set it to enable auto-schema** for your table |
| `TABLE_NAME` | `sales` | Iceberg name; canonical path defaults to `db/<server>/<database>/<schema>/<object>` |
| `NUM_SPLITS` | `8` | Split count |
| `TABLE_FORMAT` | `iceberg` | Output format served to Fabric: `iceberg` (Fabric virtualizes to Delta) or `delta` (native `_delta_log`, no conversion, lower lag). See §13 |
| `QUERY_MAX_ROWS` | `500000` | Connection row cap; larger row or byte-derived targets raise the effective split cap |
| `SPLIT_TARGET_ROWS` | `100000` | Target rows per split for dynamic planning; `0` disables the row target |
| `SPLIT_TARGET_BYTES` | `0` | Target compressed Parquet bytes per split; `0` disables the byte target |
| `SPLIT_ESTIMATED_BYTES_PER_ROW` | `0` | Measured or estimated compressed bytes per row used with `SPLIT_TARGET_BYTES` |
| `QUERY_TIMEOUT` | `30` | SQL timeout (seconds) |
| `S3_BUCKET` | `fabric-iceberg-poc` | Bucket Fabric connects to |
| `PORT` | `9000` | HTTP listen port |
| `VALIDATE_SOURCE_SCHEMA` | `1` | Validate declared columns exist (no-op for reflected schemas) |
| `REQUIRE_SIGV4` | `1` | Enforce AWS SigV4 (keys must match `S3_ACCESS_KEY_ID`/`S3_SECRET_ACCESS_KEY`, or any stored access key) |
| `CORS_ALLOWED_ORIGINS` | *(empty)* | Comma-separated browser origins allowed to call the API |
| `AGENT_HOST_ALLOWLIST` | `127.0.0.1,0.0.0.0,::1,::,localhost` | Hosts or CIDRs accepted in Manager agent registration |
| `AGENT_AUTH_MODE` | `compatibility` at runtime; installers use `required` | `required` accepts Agent tokens only. `compatibility` temporarily also accepts Manager Basic on Agent routes |
| `AGENT_TOKEN` | *(empty)* | Active fleet credential. Use a protected environment, encrypted cache, or Key Vault secret named `agent-token` |
| `AGENT_TOKEN_PREVIOUS` | *(empty)* | Prior fleet credential accepted only before the configured deadline. Manager only |
| `AGENT_TOKEN_PREVIOUS_VALID_UNTIL` | `0` | Positive Unix UTC expiry for the previous token. Manager only |
| `GENERATION_SOURCE_CONSISTENCY` | `best_effort` | Source-read contract for one table generation. SQL Server and PostgreSQL support fail-closed per-table `snapshot` |
| `GENERATION_MEMBERSHIP_POLICY` | `fixed` | Durable work-queue membership: `fixed` preserves initial workers; `elastic` allows live scaling and fenced reassignment |
| `SNAPSHOT_MAX_LIFETIME_SECONDS` | `3600` | Maximum lifetime of a transaction-bound table read point |
| `MATERIALIZATION_WORK_QUEUE` | `1` | Dispatch lazy materialization to Python Agents through the durable Manager queue. Set to `0` only for compatibility rollback |
| `WORK_QUEUE_RETENTION_SECONDS` | `604800` | Retain terminal queue records for seven days. Published manifests and artifacts are not removed |
| `WORK_QUEUE_REQUEST_TIMEOUT_SECONDS` | `600` | End-to-end deadline for one queued table materialization request |
| `FSP_FEDERATION_ENABLED` | `0` | Enable catalog-fenced regional publication in Manager |
| `FSP_REGIONAL_MANAGER_ID` | *(empty)* | Stable regional Manager identity used by catalog ownership records |
| `FSP_REGIONAL_MANAGER_LOCATION` | *(empty)* | Cloud-qualified Manager location, for example `azure:swedencentral` |
| `FSP_CATALOG_OWNER_LEASE_MS` | `60000` | Dataset owner lease renewed by its regional Manager |
| `FSP_CATALOG_RENEW_INTERVAL_SECONDS` | `20` | Finite, positive renewal interval shorter than the owner lease; invalid values prevent Manager startup when federation is enabled. Keep well below the lease to allow for storage latency |
| `AGENT_PLACEMENT_CONFIG` | `{}` | Unsigned inline placement JSON. Leave empty when `FSP_POLICY_BUNDLE_URL` is set |
| `FSP_POLICY_BUNDLE_URL` | *(empty)* | HTTPS URL for the Manager's Ed25519-signed placement bundle. A configured URL replaces `AGENT_PLACEMENT_CONFIG` |
| `FSP_POLICY_BUNDLE_ACCOUNT_URL` | *(empty)* | Private Azure Blob account URL for the signed bundle; mutually exclusive with `FSP_POLICY_BUNDLE_URL` |
| `FSP_POLICY_BUNDLE_CONTAINER` | *(empty)* | Azure container containing the signed policy bundle |
| `FSP_POLICY_BUNDLE_BLOB_NAME` | *(empty)* | Blob key for the signed policy bundle |
| `FSP_POLICY_BUNDLE_AUTH_MODE` | `managed_identity` | Azure policy source auth: `managed_identity` or `workload_identity` |
| `FSP_POLICY_BUNDLE_CLIENT_ID` | *(empty)* | Optional managed/workload identity client ID for the private policy source |
| `FSP_POLICY_BUNDLE_TENANT_ID` | *(empty)* | Optional tenant ID for workload identity |
| `FSP_POLICY_BUNDLE_TOKEN_FILE` | *(empty)* | Federated token file for workload identity |
| `FSP_POLICY_BUNDLE_PUBLIC_KEY_FILE` | *(empty)* | PEM Ed25519 public key used to verify the policy bundle |
| `FSP_POLICY_BUNDLE_CACHE_FILE` | `$FSP_CONFIG_DIR/policy-bundle.json` | Persistent last-known-good signed bundle used only when the remote endpoint is unavailable |
| `FSP_POLICY_BUNDLE_KEY_ID` | *(empty)* | Optional pinned `key_id`; a different bundle key ID fails startup |
| `FSP_POLICY_BUNDLE_TIMEOUT_SECONDS` | `5` | Positive HTTPS fetch timeout. Connection failures, HTTP 408/429, HTTP 5xx, and timeouts use the verified cache |
| `FSP_EGRESS_PRICING` | `{}` | Optional JSON with `currency` and decimal per-GiB `rates` keyed by exact `source->destination`; byte accounting does not depend on pricing |
| `FSP_ARTIFACT_STORE_PROFILE` | *(empty)* | Placement profile bound to the Manager artifact backend or the regional reader's assigned store |
| `FSP_FEDERATION_REPLICA_STORES` | `{}` | Manager-only JSON map of declared replica profile IDs to Azure Blob settings or S3/GCS `bucket`, optional `prefix`, and optional S3 `region`. Azure supports managed/workload identity; S3/GCS use SDK credential chains. Configures reconciliation on the renewal cadence |
| `TMPDIR` | OS temporary directory | Optional explicit upload spool directory for S3/GCS artifacts. A non-empty, inaccessible path fails the upload rather than falling back to another directory |
| `FSP_REGIONAL_SERVING_ENDPOINT_ID` | *(empty)* | Assigned placement endpoint for `python -m enterprise.regional_serving`; the local store must match its provider and location |
| `FSP_REGIONAL_SERVING_BUCKETS` | `{}` | Regional reader JSON map of S3 bucket names to `connection_id::source_table`; no remote replica stores or database access are needed |
| `FSP_REGIONAL_SERVING_CLOUD_STORE` | *(empty)* | Beta S3/GCS regional reader settings: JSON with `bucket`, optional `prefix`, and optional S3 `region`. The matching placement profile and shared Azure catalog must be configured; the Manager control store remains Azure/local |
| `ENABLE_STORAGE_PROXY` | `0` | Serve mounted buckets (`config.mounts.json`) as read-only passthrough, see §14 |
| `ENFORCE_MOUNT_AUTH` | `1` | Require SigV4 on mounted buckets even when `REQUIRE_SIGV4=0` |
| `ENABLE_AUDIT_LOG` | `1` | Audit every mounted-object access (identity/bucket/key/bytes) |
| `AUDIT_LOG_FILE` | *(unset)* | Optional append-only audit file |
| `TLS_CERT_FILE` / `TLS_KEY_FILE` | *(unset)* | Serve HTTPS at the proxy when both are set |

> The single-table shortcut above is env-only. **Multiple** tables use the
> `tables` array in `config.tables.json` (§1.1) or the `TABLES` list in `config.py`
> (both schema-free). Environment variables still override the matching split-file keys,
> for example `DB_URL` overrides `config.connection.json` and `S3_BUCKET` overrides
> `config.system.json`.

### 8.1 Distributed source-read consistency

The `best_effort` mode allows planning and split queries to observe the source at different
times. `snapshot` is a per-table guarantee covering row-count planning, boundary planning,
split queries, and retries.

The first provider set supports:

- SQL Server eager and lazy materialization through one owned `SNAPSHOT` transaction;
- PostgreSQL eager and lazy materialization through an exported snapshot;
- fail-closed behavior for other sources;
- rejection of transaction-bound snapshot providers with virtual materialization.
- rejection of snapshot mode with auto-refresh until refresh read-point lifecycle support is
  added.

Lazy mode acquires the read point during startup planning and holds it until first table
materialization. Set `SNAPSHOT_MAX_LIFETIME_SECONDS` above the expected startup-to-first-read
interval, or use eager mode to materialize and release the transaction immediately.

Changing a running multi-shard deployment between `best_effort` and `snapshot` requires a
coordinated materializer restart. See the manual operations chapter for the scale-to-zero
procedure. Image updates that retain the same consistency mode can roll normally.

### 8.2 Agent control authentication

Manager, Python materializers, and C++ Agents must receive the same active
`AGENT_TOKEN`. Tokens must contain at least 32 bytes; the installer emits 64
hexadecimal characters. Python and C++ send the token through the control request
header, not through a query string, JSON body, or command-line argument.

An explicit environment value takes precedence. Key Vault hydration maps
`agent-token` to `AGENT_TOKEN` and `agent-token-previous` to
`AGENT_TOKEN_PREVIOUS`. The encrypted credential cache supplies the last known
value during a vault outage. With required Key Vault mode, a cold start fails
when neither Key Vault nor the cache supplies the active token.

Only Manager receives `AGENT_TOKEN_PREVIOUS` and
`AGENT_TOKEN_PREVIOUS_VALID_UNTIL`. Agents receive the active token only.
Manager Basic and Entra settings belong on the Manager workload and must not be
present in Agent secrets.

### 8.3 C++ Agent S3 authentication

The C++ serving Agent requires `S3_AUTH_MODE` at process startup:

| Value | Behavior |
|---|---|
| `sigv4` | Verify SigV4 on S3 data requests. Requires `S3_ACCESS_KEY_ID` and `S3_SECRET_ACCESS_KEY`. |
| `trusted-upstream` | Skip local S3 authentication because a trusted gateway already authenticated the request. |

Helm and Kubernetes manifests set `trusted-upstream` for their gateway-backed
topology. Do not expose that Agent service directly. For direct access, select
`sigv4` and provide the key pair from a Secret or another protected environment
source. The configured key can read only `S3_BUCKET`. Set
`S3_ALLOWED_PREFIXES` to a semicolon-separated list to limit reads and listings
to those object-key prefixes. An empty value permits the whole bucket.

The Agent accepts signed GET and HEAD requests, including range reads and
ListObjectsV2. It allows the same valid request to be retried within the
15-minute clock-skew window. It does not support presigned query authentication
or request bodies. `/healthz`, `/readyz`, and `/favicon.ico` do not require
SigV4.

The C++ `1.0.0` serving release uses a single environment-backed key; the Python
encrypted multi-key store and temporary-session credentials are not part of
its serving contract. Rotate the key pair by restarting the Agent, or use
gateway-backed authentication for multi-key policies. TLS terminates externally.
See the [serving Agent release scope](../agent-cpp/README.md).

This guarantee does not cover multiple tables or databases in one transaction. See
[chapter 8 of the manual](manual/08-operations.md#source-read-consistency-contract) for
prerequisites, source costs, and failure behavior.

---

## 9. Advanced: overriding the reflected schema

Reflection covers the common cases. Provide an explicit `schema` on a `TableDef`
only when you need to override a mapped type (e.g. store a text column as a
`date`, as the built-in SQLite demo does):

```python
TABLES = [
    TableDef(
        name="orders",
        source_table="public.orders",
        key_column="order_id",
        schema=[   # explicit override — bypasses reflection for this table
            ColumnDef(field_id=1, name="order_id", iceberg_type="long", nullable=False),
            ColumnDef(field_id=2, name="created",  iceberg_type="date"),
            # …
        ],
    ),
]
```

---

## 10. Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `RuntimeError: … no integer split key found` | No `KEY_COLUMN` and no integer PK | Set `KEY_COLUMN` to an integer column |
| `RuntimeError: key_column … must be an integer` | Key column is text/uuid/etc. | Choose an integer key |
| `RuntimeError: Could not reflect any columns for …` | Bad name or no permission | Fix `DB_SOURCE_TABLE`; grant `SELECT`/metadata rights |
| Rows appear truncated | A split exceeds its effective row cap, including due to skew | Review the split plan and effective cap; increase the cap or adjust the plan |
| PostgreSQL: `ModuleNotFoundError: asyncpg` | Driver not installed | `pip install asyncpg` |
| SQL Server: `Can't open lib 'ODBC Driver 18…'` | OS ODBC driver missing | Install *ODBC Driver 18 for SQL Server* |
| SQL Server: SSL/certificate error | Driver 18 encrypts by default | Add `&TrustServerCertificate=yes` (dev) or use a trusted cert |
| A column has the wrong Iceberg type | Reflected type differs from intent | Override with an explicit `schema` (§9) |
| SQL endpoint warns *"Columns of the specified data types are not supported … TIMESTAMP_NTZ"* | Naive `datetime`/`datetime2` mapped to Iceberg `timestamp` (NTZ), which the Fabric SQL endpoint rejects | Fixed by default (`TIMESTAMP_ASSUME_UTC=1` maps naive datetimes to `timestamptz`); set `TIMESTAMP_ASSUME_UTC=0` to opt out |
| SQL endpoint sync fails `404 BlobNotFound` on a table, or Table view spins >5 min / never loads (esp. multi-table) | Fabric's conversion outlives the in-memory Parquet cache (LRU eviction or `PARQUET_CACHE_TTL`), so a split is regenerated on demand with a *different* byte size than the manifest declared → ranged reads miss | Startup now **pins** materialized splits (`PIN_MATERIALIZED_SPLITS=1`, default) so each data file is served byte-identical for the snapshot's life. If you disable pinning, enable `PARQUET_DISK_CACHE=1` and/or raise `PARQUET_CACHE_MAX_BYTES` / `PARQUET_CACHE_TTL`. |
| XTable conversion log: `Error Code: READ_EXCEPTION` (conversion `Failed`) | XTable fetched a Parquet whose bytes didn't match the manifest-declared size (split regenerated after cache eviction/expiry), same size-drift root cause | Keep `PIN_MATERIALIZED_SPLITS=1` (default). Then **delete + recreate** the shortcut (Fabric caches the failed conversion) and re-check `_delta_log/latest_conversion_log.txt`. |

Diagnostics: `GET /readyz`, `GET /_admin/stats`, and `validate_pyiceberg.py`
(reads the actual served bytes).

**Capturing the Fabric conversion timeline** (request tracing, on by default):

| Endpoint | What it shows |
|---|---|
| `GET /_admin/timeline?table=<name>` | Per-table request count, wall-clock span, time spent **in the proxy** vs. **Fabric-side gaps**, per-kind breakdown, slowest requests, biggest gaps, and 4xx/5xx (missing-blob) samples |
| `GET /_admin/trace?table=&kind=&status=&limit=` | Raw request log, newest first; e.g. `?status=404` lists every blob Fabric asked for that we didn't have |
| `POST /_admin/trace/reset` | Clear the buffer right before starting a fresh Fabric run |
| `GET /_admin/objects?table=<name>` | Every served object with **declared** vs **cached** size, non-zero `size_drift_files` / `uncached_data_files` pinpoints the `BlobNotFound` cause |

Toggle with `REQUEST_TRACE=0`; buffer size via `TRACE_BUFFER_SIZE` (default 5000).

**Monitoring dashboard** (`ENABLE_MONITOR=1`, default off): in Enterprise, open the
authenticated Manager console at `/_manager` and select **Monitor**. Lite mode
continues to serve the standalone UI at `/_monitor/`. The Manager view includes
per-table read/query statistics,
snapshot version, cache/pinned occupancy, and the **query lag** breakdown
(Fabric request → SQL execution → Parquet generation → bytes returned) per data
request. Cluster health includes active alerts and a selectable history window of
1 hour, 5 hours, or 24 hours. It also reports Manager-host CPU, memory, and disk
usage, plus network receive/transmit rates, with line graphs tied to the selected history window. The Manager health endpoints are
`GET /_manager/api/health` and `GET /_manager/api/health/history`. Run it locally,
don't expose publicly.

---

## 11. Optional feature flags (any dialect)

| Flag | Effect |
|---|---|
| `PARQUET_DISK_CACHE=1` | Persist generated Parquet; warm restarts skip regeneration (F5) |
| `ICEBERG_MANIFEST_STATS=1` | Emit column bounds/counts for reader pruning (F3; validate against Fabric first) |
| `ICEBERG_SNAPSHOT_HISTORY=1` | Retain snapshot versions; `POST /_admin/refresh` advances the version (F2) |

See [README.md](../README.md) and [manual/09-reference.md](manual/09-reference.md)
for the full flag list.

## 12. Data freshness (auto-refresh)

By default the proxy serves a fixed point-in-time snapshot (built once at
startup). Enable **auto-refresh** to have it re-read the source, publish a new
Iceberg snapshot whenever content actually changes, and let Fabric pick up the
new data. Nothing is required on the source SQL server, detection is uniform
across SQLite / PostgreSQL / SQL Server.

| Setting | Default | Effect |
|---|---|---|
| `AUTO_REFRESH=1` | `0` (off) | Turn on content-addressed snapshots + the background poller |
| `REFRESH_POLL_SECONDS` | `600` | Poll interval (matches Fabric's metadata-sync cadence) |
| `REFRESH_STRATEGY` | `auto` | `auto` (dialect probe → skip), `dialect_probe`, `content_hash` (always re-read + hash), `ttl`, `manual` |
| `REFRESH_ALLOW_FULL_PULL` | `0` | In `auto`, allow a full content read when the probe is unavailable |
| `REFRESH_TTL_SECONDS` | `1200` | Re-read window for the `ttl` strategy |

How it works: every chunk file is named by the hash of *its rows* (not the
non-deterministic parquet bytes), so identical data is restart-stable (no churn)
and any change yields a new data-file path + a new `current-snapshot-id`. A new
snapshot version is published **only** when content differs. `POST /_admin/refresh`
forces an immediate materialize + publish (bypassing the probe) and reports which
tables changed. Probes and polls are best-effort and fully wrapped, a failing
probe or query degrades gracefully and never crashes startup or the server.

```powershell
$env:AUTO_REFRESH="1"; $env:REFRESH_POLL_SECONDS="600"; python main.py
# force a refresh now:
Invoke-RestMethod -Method Post http://127.0.0.1:9000/_admin/refresh
```

> Freshness latency includes an unavoidable Fabric-side shortcut-cache lag on
> top of `REFRESH_POLL_SECONDS`.

---

## 13. Table format: Iceberg vs Delta (`TABLE_FORMAT`)

The proxy can serve each virtual table in **two on-the-wire formats**. The data
Parquet files are identical; only the *table metadata* differs.

| `TABLE_FORMAT` | What Fabric sees | Trade-off |
|---|---|---|
| `iceberg` *(default)* | Iceberg v2 metadata (`metadata.json` + Avro manifests + `version-hint.text`) | Fabric **virtualizes** Iceberg → Delta on its side. That conversion adds 5 s–2 min of lag, refreshes *at most* once per ~2 min, and is where most conversion-time bugs live. |
| `delta` | A native Delta log (`_delta_log/NNNNNNNNNNNNNNNNNNNN.json`) + the same `data/*.parquet` | Fabric reads the Delta table **directly, no Iceberg→Delta conversion layer**, so lower lag and fewer conversion failure modes. |

Set it once through the environment or `config.system.json`:

```powershell
$env:TABLE_FORMAT="delta"; python main.py
```
```jsonc
// config.system.json
{ "system": { "table_format": "delta" } }
```

Everything else is unchanged: the same content-addressed splits, split **pinning**
(`PIN_MATERIALIZED_SPLITS`), and **auto-refresh** (§12) all work in both modes.
In Delta mode each published snapshot version becomes one Delta commit:

- **commit 0** (`00000000000000000000.json`), `protocol` + `metaData` (the schema)
  + one `add` per split.
- **commit N** (N ≥ 1), a **diff**: `add` only the splits that changed and
  `remove` only the splits they replaced. Because splits are content-addressed,
  unchanged splits keep the same path and carry forward untouched.

Delta commit files are memoized in-process and stay contiguous from commit 0 even
after old snapshot data is pruned. A stale Fabric reader may still ask for a
prior version's data file until it re-syncs the log; those files stay pinned and
served (within `SNAPSHOT_HISTORY_LIMIT`), so you don't get "underlying location
does not exist" errors mid-refresh. Point your Fabric S3 shortcut at
`db/<server>/<database>/<schema>/<object>`, Fabric auto-detects the `_delta_log/`.

> Design notes and the full action layout: [DELTA_FORMAT.md](DELTA_FORMAT.md).

## 14. Storage proxy: mounted buckets (files & object stores)

Independently of the DB→table virtualization, the same S3 endpoint can serve
**existing files** from a storage backend as **read-only byte passthrough**. This
is **additive**: a bucket with a **mount** streams bytes from its backend; every
other bucket (including the DB warehouse) resolves exactly as before. Grounded in
[storage/mounts.py](../src/fabric_shortcut_proxy/storage/mounts.py), [storage/passthrough.py](../src/fabric_shortcut_proxy/storage/passthrough.py),
and [config.mounts.example.json](../config/examples/config.mounts.example.json).

Turn it on with `ENABLE_STORAGE_PROXY=1` and a `config.mounts.json` (gitignored),
or use Config Builder **Sources > Files & object storage**. Save changes and
restart the serving process to apply them.

### 14.1 Mount table (`config.mounts.json`)

```jsonc
{
  "mounts": [
    // NFS/SMB share mounted by the OS — zero extra deps.
    { "bucket": "secure-nfs", "backend": "local", "root": "/mnt/finance", "read_only": true },

    // Native S3 / MinIO / S3-compatible bucket ('root' = upstream bucket).
    { "bucket": "s3vault", "backend": "s3", "root": "reports-bucket", "prefix": "2026/",
      "endpoint": "https://minio.local:9000", "region": "us-east-1",
      "addressing_style": "path", "credential": "s3vault", "read_only": true },

    // Native Azure Blob / ADLS Gen2 container ('root' = container).
    { "bucket": "blobvault", "backend": "azure", "root": "reports",
      "account": "mystorageacct", "credential": "blobvault", "read_only": true },

    // Azure SDK credential chain (no stored credential id).
    { "bucket": "adls-open", "backend": "azure", "root": "public",
      "account": "opendatalake", "auth": "default", "read_only": true },

    // Google Cloud Storage uses ADC/workload identity.
    { "bucket": "gcsvault", "backend": "gcs", "root": "reports-bucket",
      "prefix": "2026/", "auth": "adc", "read_only": true }
  ]
}
```

#### Shared field definitions

| UI field / JSON key | Meaning |
|---|---|
| Enable storage proxy / `ENABLE_STORAGE_PROXY` | Enables serving the configured mounts through FSP's S3 endpoint. Does not create cloud resources or mount OS shares. |
| Bucket / `bucket` | Client-facing S3 bucket **alias**, for example `crosscloud` in `s3://crosscloud/file.parquet` at the FSP endpoint. It need not match the upstream bucket/container. Use a unique valid S3 bucket name, different from the database warehouse bucket (`S3_BUCKET`). |
| Backend / `backend` | Source API: `local`, `s3`, `gcs`, or `azure`. All are presented to clients through FSP's S3 API. |
| Root path / `root` (`local`) | Existing directory visible to the FSP process. Mount NFS/SMB in the OS first; use a container-internal path when containerized. Not a path on the administrator's browser computer. The service account needs directory traversal/list and file read permissions. |
| Upstream bucket / `root` (`s3`, `gcs`) | Actual source bucket name only, without `s3://`, `gs://`, endpoint, or folder. GCS expects a bucket name, not a Google Cloud project ID. |
| Container / `root` (`azure`) | Actual Blob container name, called a filesystem in ADLS Gen2. Not an account name, URL, or subdirectory. ADLS Gen2 is accessed through the Blob API. |
| Prefix / `prefix` | Optional path **relative to the source root**. Restricts serving to that subtree and is removed from client-visible keys. Blank exposes the whole configured root. Use forward slashes; configuration normalizes surrounding slashes and adds a trailing `/`. Parent traversal is rejected. This is not a full URI, wildcard, or client-visible folder name. |
| Credential id / `credential` | Logical ID of an encrypted upstream credential in the Manager's credential store, never a secret itself. Reuse an existing ID with secret fields blank, or provide new details when saving. GCS does not use this form's credential store. |
| Authentication / `auth` | Explicit mode when no stored credential ID is used: S3 `instance` (AWS SDK default chain) or `anonymous`; Azure `default`, `managed_identity`, or `anonymous`; GCS `adc` or `anonymous`. Anonymous requires publicly readable/listable source data; it does not bypass FSP client authentication. |
| Read-only / `read_only` | Mounts list/read existing files; writes and deletes through FSP are not supported. Does not alter upstream IAM or filesystem permissions. |

For plain passthrough with client-facing bucket `crosscloud`, prefix `reports/`,
and client key `file.parquet`, the source location is:

| Backend | Configured root | Source read |
|---|---|---|
| `local` | `/mnt/share` | `/mnt/share/reports/file.parquet` |
| `s3` | `reports-bucket` | `s3://reports-bucket/reports/file.parquet` |
| `gcs` | `reports-bucket` | `gs://reports-bucket/reports/file.parquet` |
| `azure` | `reports` in account `mystorageacct` | `https://mystorageacct.blob.core.windows.net/reports/reports/file.parquet` |

In every case the client requests `s3://crosscloud/file.parquet` using the FSP
endpoint, **not** `s3://crosscloud/reports/file.parquet`. These source URIs
illustrate the mapping; enter only the root name/path and relative prefix in the
form. A mount does not copy files into an upstream bucket named `crosscloud`.

#### S3 connection and credential fields

These settings govern **FSP-to-upstream** requests, not client requests to FSP.

| UI field / JSON key | Meaning |
|---|---|
| Endpoint / `endpoint` | Upstream S3 API base URL, including scheme and optional port, without a bucket or object path. Blank uses AWS SDK endpoint resolution; set it for MinIO, Ceph, R2, or another compatible service. Not the FSP URL. |
| Region / `region` | Upstream region for signing and endpoint selection, such as `eu-west-1`, or the compatible service's required signing region. Blank uses SDK configuration, not an unconditional `us-east-1` default. |
| Addressing style / `addressing_style` | `path`: `endpoint/bucket/key`; `virtual`: `bucket.endpoint/key`. Blank selects `path` for a custom Endpoint, otherwise SDK `auto`. An explicit JSON value `auto` delegates selection to the SDK. |
| Signature version / `signature_version` | Blank uses the SDK default (normally SigV4); `s3v4` selects SigV4; `s3` selects legacy SigV2. Does not change client-facing FSP signing. |
| Verify TLS / `verify_tls` | Blank uses SDK certificate verification; `false` disables verification (unsafe for production); otherwise a CA bundle file path visible to FSP. Does not configure FSP's server certificate. |
| Use FIPS endpoints / `use_fips` | Requests an AWS FIPS endpoint where supported. Not a claim that the deployment is FIPS compliant. |
| Use dual-stack endpoints / `use_dualstack` | Requests upstream IPv4/IPv6 endpoint support where available; does not change FSP's listening address. |
| Authentication | Stored credential resolves `credential`; instance/default chain resolves AWS credentials in the FSP process environment; anonymous sends unsigned requests. |
| Auth type | Stored credential mode: `static`, `session`, `assume_role`, `web_identity`, `profile`, or `sso`. |
| Access key / Secret key | Upstream access key ID and matching secret; not the scoped S3 keys issued to FSP clients. |
| Session token | STS token matching temporary keys in `session` mode. Supplied session credentials expire; use a role mode for automatic refresh. |
| Role ARN | IAM role assumed through STS. `assume_role` uses runtime AWS source credentials; `web_identity` exchanges an OIDC token. |
| External id | Optional STS AssumeRole `ExternalId` required by some cross-account trust policies. |
| Session name | Optional STS role session name shown in AWS audit records; blank uses FSP's default. |
| Web identity token file | Readable OIDC token file path inside the FSP runtime, not token contents. |
| Profile | AWS shared configuration profile available to the OS user running FSP. SSO requires a valid SDK-readable login/cache. Profiles on the browser computer are not used. |

#### Azure Blob / ADLS Gen2 fields

| UI field / JSON key | Meaning |
|---|---|
| Storage account / `account` | Account name only. Builds `https://ACCOUNT.blob.core.windows.net` unless an Account URL or connection-string credential supplies the endpoint. |
| Account URL / `endpoint` | Full Blob service account URL, without a container or SAS token. Overrides the account/suffix URL. Use `blob`, not `dfs`, `abfs`, or `abfss`, including for ADLS Gen2. Can target Azurite or a sovereign cloud. |
| Endpoint suffix / `endpoint_suffix` | DNS suffix used with the account name; defaults to `blob.core.windows.net`. Example: `blob.core.chinacloudapi.cn`. No scheme/account prefix. Ignored with an explicit Account URL or connection-string endpoint. |
| Authentication | Stored credential; `default` (`DefaultAzureCredential` in FSP's runtime); `managed_identity`; or public `anonymous`. For an explicit user-assigned identity client ID use a stored `managed_identity` credential. |
| Auth type | Stored credential mode: `account_key`, `sas`, `connection_string`, `aad_client_secret`, `managed_identity`, or `workload_identity`. |
| Account key | Shared access key for the upstream storage account, saved encrypted. |
| SAS token | SAS query token, not a full URL; needs read/list scope and a valid expiry for the source data. |
| Connection string | Complete encrypted Azure Storage connection string. Its endpoint takes precedence over account, Account URL, and suffix; the container remains configured separately. |
| Tenant id | Microsoft Entra directory ID for service-principal or workload-identity authentication. |
| Client id (service principal) | Application/client ID, not object ID. Pair with the client-secret **value**, not the secret's ID. |
| Client id (managed identity) | Optional user-assigned managed identity client ID available to the FSP host, not its resource ID. Blank selects system-assigned identity. |
| Client id / Federated token file (workload identity) | Client ID of the federated application/identity and path to its projected token file inside FSP's runtime. The platform supplies/rotates the file. |

Identity-based Azure access needs appropriate source data read/list permissions.
Upstream authentication never grants clients permission to read an FSP bucket.

#### Google Cloud Storage fields

GCS uses the shared Bucket, Backend, Upstream bucket, Prefix, and Read-only fields.
Authentication `adc` selects Google Application Default Credentials in the FSP
runtime, including configured ADC, an attached service account, or workload
identity. The identity needs source object read/list permissions. `anonymous` is
for public data only. There is no GCS endpoint, project-ID, or service-account-key
field in this editor, and no GCS secret is saved in `config.mounts.json`.

Install the SDK for native backends: `pip install '.[s3proxy]'` (S3),
`pip install '.[azureblob]'` (Azure), or `pip install '.[gcsproxy]'` (GCS).
`local` needs nothing.

### 14.2 Backends & install extras

| Backend | `root` is | Extra | Auth modes (via `credential` blob or `auth`) |
|---|---|---|---|
| `local` | a filesystem path (NFS/SMB mount) | — | n/a |
| `s3` | the upstream S3 bucket | `.[s3proxy]` | static, session, assume_role, web_identity, profile, sso, instance, anonymous |
| `azure` | the container | `.[azureblob]` | connection_string, account_key, sas, aad_client_secret, managed_identity, workload_identity, default, anonymous |
| `gcs` | the upstream bucket | `.[gcsproxy]` | adc, anonymous |

Upstream secrets live encrypted in the credential store and are set in the config
builder (**Sources → mount editor**) or via `/_config/api/{s3,azure}-credentials`.
S3 `process` credentials are rejected as of 2.9.1 because an HTTP-configured command
could execute with the proxy's operating-system privileges. Replace stored process
credentials with `web_identity`, `assume_role`, `instance`, or `static` credentials.

### 14.3 Tokenized Delta and Iceberg sources

The Config Builder can inspect and tokenize existing local, S3, or Azure Delta and
Iceberg tables. Install the reader and the relevant cloud backend extra:

```powershell
pip install -e ".[objectstore,s3proxy,azureblob,gcsproxy]"
```

An Iceberg mount uses the same backend, `root`, `prefix`, and credential settings
as passthrough mounts. The reader resolves the current metadata file from
`metadata/version-hint.text`, or from the newest numeric metadata version when
there is no usable hint. To make reads reproducible, add a positive snapshot ID:

```jsonc
{
  "bucket": "customers",
  "backend": "s3",
  "root": "warehouse",
  "prefix": "curated/customers",
  "credential": "warehouse-reader",
  "format": "iceberg",
  "snapshot_id": 731245670123456789,
  "key_column": "customer_id",
  "columns": [
    { "field_id": 1, "name": "customer_id", "type": "long", "nullable": false },
    { "field_id": 2, "name": "email_token", "source": "email", "type": "string",
      "transform": { "kind": "deterministic_hash", "key_ref": "customer-email-v1" } }
  ]
}
```

Omit `snapshot_id` to read the current snapshot. A configured pin applies to both
schema inspection and tokenization. Changing or removing a snapshot pin selects
a separate tokenized cache, rather than serving the previously pinned snapshot.
PyIceberg handles Iceberg schemas, field IDs,
partition specifications, manifests, and delete files supported by that installed
version. Unsupported metadata or scan features fail with the reader error rather
than being interpreted as plain files.

Every Iceberg metadata, manifest, data, and delete-file location is checked against
the configured bucket/container and mount prefix before it is read. Local file
locations are also resolved through symlinks and checked against the configured
mount root. Remote URIs, traversal, or references outside that scope are rejected.
The reader is read-only.

S3 `assume_role`, `web_identity`, and `sso` credentials use the SDK's refreshable
provider. Refresh behavior for `profile` and `instance` depends on the selected
AWS credential provider; static and session keys do not refresh. Azure service
principal, managed identity, workload identity, and `default` identity providers
refresh access tokens through Azure Identity. Connection strings, account keys,
and SAS tokens are fixed credentials and must be rotated before they expire.
Credential material remains in the encrypted credential store; mount config and
API responses contain only credential IDs and non-secret connection settings.

The Config Builder disables reader choices when the format/backend combination is
unsupported or its SDK dependency is unavailable. Readiness reports reader
backends, installed backend dependencies, and the auth modes and refresh behavior
the application supports.

The opt-in real-service integration test is
`tests/test_objectstore_remote_integration.py`. It creates and removes unique
test buckets/containers and refuses non-loopback endpoints. Set the
`ISSUE93_MINIO_ENDPOINT`, `ISSUE93_MINIO_ACCESS_KEY`, and
`ISSUE93_MINIO_SECRET_KEY` variables for MinIO, and/or
`ISSUE93_AZURITE_ACCOUNT_URL`, `ISSUE93_AZURITE_ACCOUNT`, and
`ISSUE93_AZURITE_KEY` for Azurite, then run
`python -m pytest tests/test_objectstore_remote_integration.py -q`. Without
those variables, the corresponding service test is skipped.

### 14.4 Access keys & authorization

When a mount exists, issue scoped **access keys** so each client reaches only its
allowed buckets/prefixes:

| Setting | Default | Effect |
|---|---|---|
| `ENABLE_STORAGE_PROXY` | `0` | Serve mounted buckets |
| `ENFORCE_MOUNT_AUTH` | `1` | Require SigV4 on mounts even when `REQUIRE_SIGV4=0` |
| `REQUIRE_SIGV4` | `1` | Enforce SigV4 on **all** buckets |
| `CORS_ALLOWED_ORIGINS` | *(empty)* | Comma-separated browser origins allowed to call the API |
| `ENABLE_AUDIT_LOG` | `1` | Audit every mounted-object access |
| `AUDIT_LOG_FILE` | *(unset)* | Optional append-only audit file |
| `MOUNT_TEST_HOST_ALLOWLIST` | *(empty)* | Exact hosts or IP CIDRs allowed for custom S3/Azure mount test endpoints |
| `MOUNT_TEST_REQUESTS_PER_MINUTE` | `10` | Mount test/inspection requests allowed per identity in a rolling minute |
| `MOUNT_TEST_MAX_CONCURRENCY` | `2` | Concurrent mount test/inspection requests allowed per process |
| `TLS_CERT_FILE` / `TLS_KEY_FILE` | *(unset)* | Serve HTTPS at the proxy |

Manage keys in the Config Builder **Security → Access keys** panel (create returns
the secret once; rotate/delete supported). The legacy single key stays a wildcard
until the first access key is created. Full security model: [SECURITY.md](SECURITY.md).
