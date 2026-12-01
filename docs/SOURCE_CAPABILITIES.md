# SQL source capability matrix and live gates

The runtime source-of-truth is `db/capabilities.py`; this table is parity-tested
against `capability_matrix()`. A `yes` means the implementation is available,
not that every server version or object has suitable metadata. `beta` means the
conservative capability contract and offline release gate pass, while live
source certification remains pending. `preview` requires source-specific
evidence before wider use. Oracle retains its existing `supported` status.
Range/date bounds describe source and planner capabilities; normal table startup
currently requires an integer split key and rejects temporal keys.

| Source | Status | Views | PK reflection | Explicit key required | Range/date bounds | Modulo | NTILE | Stats histogram | Fast row estimate | Freshness probe | Native deterministic | Native random | Bounded-memory streaming |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| oracle | supported | yes | yes | no | yes | yes | yes | no | yes | no | yes | yes | no |
| databricks | supported | yes | no | yes | yes | yes | yes | no | no | no | yes | yes | no |
| redshift | beta | yes | yes | no | yes | yes | yes | no | no | no | no | no | no |
| teradata | beta | yes | yes | no | yes | yes | yes | no | no | no | no | no | no |
| impala | supported | yes | no | yes | yes | yes | yes | no | no | no | no | no | no |
| bigquery | supported | yes | no | yes | yes | yes | yes | no | no | no | no | no | no |

## Beta release gate

Redshift and Teradata are eligible for beta releases under these checks:

- the focused issue #94 regression suite passes;
- documentation matches the runtime capability matrix;
- both report no bounded-memory streaming, freshness probe, statistics
  histogram or source snapshot provider;
- Redshift and Teradata do not advertise native tokenization and require an
  explicit Arrow fallback;
- the release notes identify the missing live-source, reconnect, timeout,
  mutation, scale and publication evidence.

`tests/test_capabilities.py::test_source_certification_does_not_change_capability_limits`
checks source status and capability limits. The offline checks do not replace
source-specific live evidence for promotion from `beta` to `supported`.

## BigQuery live exit gate (#194)

BigQuery is supported for read-only source access in release 3.2.4 after the
live gate passed on 2026-12-01. The gate used an isolated, temporary dataset in
`us-central1` and removed it during teardown. It recorded 34 query executions
against a hard limit of 100, with a 10 MiB billed-bytes ceiling per query. At
$6.25 per TiB, the query ceiling was $0.00202656; this is a worst-case estimate,
not a reported bill.

The gate covers table/view discovery and schema reflection, integer and date
bounds, range and modulo coverage including a negative key, exact counts, and
pool reconnect. It also checks content-hash refresh after insert/update/delete,
signed loopback S3 list/HEAD/full/range reads, unsigned denial, the proxy query
deadline, a follow-up query, read-only SQL rejection, empty results, and JSON
serialization of repeated and nested values. It verifies a one-row query cap
and that a one-byte billed-bytes setting rejects a scanning query.

BigQuery uses synchronous SQLAlchemy execution and requires an explicit
integer split key. It has no primary-key reflection, fast row estimate,
freshness probe, statistics histogram, source snapshot provider, native
tokenization, or bounded-memory source streaming. Repeated and top-level
structured values are serialized as JSON text; nested child paths are not
exposed as independent columns. Runtime queries fetch a complete split result,
and the product does not yet expose a per-query billed-bytes setting. The 10 MiB
ceiling above applied only to the exit gate; use project-level billing controls
for production. BigQuery also requires `sqlalchemy-bigquery`,
`google-cloud-bigquery`, Application Default Credentials or workload identity,
and an explicit GCP project plus dataset.

To run the gate, set `FSP_RUN_SOURCE_CAPABILITY_GATES=1`,
`FSP_RUN_BIGQUERY_EXIT_GATE=1`, `BIGQUERY_PROJECT`, `BIGQUERY_DATASET`,
`BIGQUERY_MAXIMUM_BYTES_BILLED=10485760`, and the four
`INTEGRATION_BIGQUERY_*` table/view/key/date variables. Optionally set
`BIGQUERY_LOCATION`.

## Important limits and fallbacks

- **Streaming:** the dialects in the matrix above use synchronous SQLAlchemy drivers. The
  `stream_split_query` compatibility API fetches the complete result before
  yielding batches. `STREAMING_PARQUET=1` can stream Parquet encoding after that
  fetch, but does **not** bound source-result memory. Use smaller split ranges,
  lower row targets, or a row cap; proxy memory can still grow with the full
  split result.
- **Query timeouts:** the proxy applies `QUERY_TIMEOUT_SECONDS` while awaiting
  each query. With synchronous drivers, cancelling that wait cannot interrupt
  the worker thread or guarantee cancellation at the database; the query can
  continue using a source connection until the driver returns. Use native
  database statement/connect timeouts where available, and keep splits bounded.
- **Databricks and Impala split keys:** PK reflection is not relied on. Choose
  `key_column` explicitly from the reflected source columns. The Config Builder
  leaves this choice blank and blocks apply until the chosen column is present.
  Use a stable integer key for normal table startup; the live gate uses a
  non-null integer key.
- **Oracle quoted identifiers:** lowercase names are treated as conventional
  unquoted Oracle identifiers and normalized to uppercase. Preserve a
  case-sensitive quoted schema, table or column by including its double quotes
  in the configured identifier, for example `"sales"."orders"`.
- **Fast estimates:** only Oracle advertises a catalog estimate among these
  sources. Oracle statistics can be absent or stale, so the estimate may be
  `null` or approximate. For sources without a fast estimate, the fallback is
  exact `COUNT(*)`; this can scan the object and load the source. NTILE
  quantiles may also scan and sort key values. Equal-span ranges avoid the
  quantile scan but can be badly imbalanced under key skew.
- **Freshness:** no dialect in this set has an implemented, reliable catalog
  change-token probe. Configure manual/TTL refresh, or explicitly enable the
  full-content-read refresh path when its source cost is acceptable.
- **Arrow tokenization:** only Oracle and Databricks currently advertise native
  deterministic and random tokenization. Other dialects reject these transforms
  unless `TOKENIZATION_FALLBACK=arrow` is explicitly selected. Arrow fallback
  routes plaintext source values through proxy memory and network; it emits the
  structured `arrow_tokenization_fallback` warning, a monitor counter, and
  per-table fallback details. Neither logs nor metrics contain values or keys.
- **Snapshots and histograms:** these sources have no source-snapshot
  provider and no stats-histogram reader. Independent split reads are best
  effort and may observe different commits. Count-balanced planning uses NTILE
  where enabled; a failed/empty quantile query falls back to equal-span ranges.

## Opt-in live integration gate

The gate is in `tests/test_integration_source_capabilities.py`. It requires
read-only credentials and a small, dedicated fixture table per dialect. The
table must have a unique, non-null integer key, a non-null date/timestamp column, and
few enough rows to fit within the configured per-split row cap. A view must
also be visible to the connection. The gate performs real discovery, column and PK reflection, row-estimate
behavior, key/date bounds, NTILE planning, range and modulo reads, exact
coverage counts, and a pool-dispose/reconnect check. Separate opt-in tests
exercise source reads through content-hash materialization and refresh. The
Arrow gate exercises source reads through Parquet generation and checks the
fallback log and monitor counter on Redshift, Teradata, and Impala. Exact counts
and NTILE can be expensive; do not point these gates at a large production table.

Set the explicit opt-in and source connection values before running:

```powershell
$env:FSP_RUN_SOURCE_CAPABILITY_GATES = "1"
# Set the variables for each dialect you intend to exercise:
$env:ORACLE_HOST = "..."
$env:ORACLE_PORT = "1521"
$env:ORACLE_DATABASE = "..."
$env:ORACLE_USERNAME = "..."
$env:ORACLE_PASSWORD = "..."
$env:INTEGRATION_ORACLE_TABLE = "FSP_GATE.TEST_ROWS"
$env:INTEGRATION_ORACLE_VIEW = "FSP_GATE.TEST_ROWS_VIEW"
$env:INTEGRATION_ORACLE_INTEGER_KEY = "ID"
$env:INTEGRATION_ORACLE_DATE_COLUMN = "EVENT_DATE"
$env:INTEGRATION_ORACLE_PK_COLUMN = "ID"
# Repeat with REDSHIFT and TERADATA prefixes. Impala quickstart uses an
# unauthenticated connection; set IMPALA_HOST/PORT/DATABASE only. For Databricks use
# DATABRICKS_HOST, DATABRICKS_TOKEN, DATABRICKS_HTTP_PATH, optional
# DATABRICKS_CATALOG / DATABRICKS_SCHEMA, and INTEGRATION_DATABRICKS_* values.
# For BigQuery use BIGQUERY_PROJECT, BIGQUERY_DATASET, optional BIGQUERY_LOCATION,
# and INTEGRATION_BIGQUERY_* table/view/key/date values.
.\.venv\Scripts\python.exe -m pytest tests/test_integration_source_capabilities.py -q
```

### Databricks live exit gate (#189)

The supported scope is Azure Databricks Pro SQL Warehouse. The gate passed
on 2026-12-01 with warehouse SQL version `2026.47`, SQLAlchemy `2.0.49`,
`databricks-sqlalchemy` `2.0.10`, and `databricks-sql-connector` `4.9.0`.
Repeated runs used fresh schemas and removed them afterward. The final run
returned four rows in two Parquet splits after mutation, and the 50 ms
proxy query deadline surfaced after 62 ms.

The Lite package requires SQLAlchemy 2.0.x. With SQLAlchemy 2.1.1 and
`databricks-sql-connector` 4.6.0 or 4.9.0, SQLAlchemy's compiled result handler
rejects the connector's `Row` objects during reflection. The package caps
SQLAlchemy below 2.1 until the connector is compatible.

Set `DATABRICKS_HOST` to the workspace hostname without `https://`, and set
`DATABRICKS_HTTP_PATH` and `DATABRICKS_TOKEN` as described in the
[operator runbook](ORACLE_DATABRICKS_OPERATOR_RUNBOOK.md#33-databricks-prerequisites).
Set `DATABRICKS_CATALOG` to a dedicated Unity Catalog **test** catalog with
managed storage. The test identity needs SQL warehouse access and permission
to create schemas and manage Delta tables and views in that catalog. The gate creates
a uniquely named schema with one table and one view, mutates only that table,
and drops the view, table, and schema on teardown. No production table is needed.

```powershell
$env:FSP_RUN_SOURCE_CAPABILITY_GATES = "1"
$env:FSP_RUN_DATABRICKS_EXIT_GATE = "1"
$env:DATABRICKS_CATALOG = "<test catalog>"
.\.venv\Scripts\python.exe -m pytest -q -rP `
  'tests\test_integration_source_capabilities.py::test_source_capability_live_gate[databricks]' `
  'tests\test_integration_source_capabilities.py::test_databricks_native_tokenization_readonly_live_gate' `
  'tests\test_integration_source_capabilities.py::test_databricks_refresh_timeout_and_serving_live_gate'
```

The gate covers table/view discovery and reflection without a reflected PK,
the exact row-count fallback, integer-range, date, NTILE and modulo reads
(including a negative key), native tokenization with NULL and Unicode, and
Parquet publication after insert, update and delete. A SigV4 client uses
loopback TCP to exercise S3 list, HEAD, full and ranged GET. The gate checks
the proxy-side deadline, a successful follow-up query, and pool disposal and
recreation. This does not claim remote Fabric/TLS acceptance or that the
warehouse cancels an already-running query when the proxy stops waiting.

Databricks fetches the complete result before yielding batches. Use an explicit,
unique, non-null integer key. Start with a conservative `split_target_rows`,
prefer count-balanced ranges when key skew puts too many rows in one split,
and keep expected split sizes below the effective cap to avoid truncation.
`QUERY_MAX_ROWS` is a connection cap; larger per-table row/byte targets can
raise the effective cap. Lower source concurrency if concurrent whole-split
fetches exceed the process memory budget. Config Builder connection warnings
and `/readyz` (`source.capability_gaps`) report the reasons, fallback choices,
and costs.

### Local Oracle Free / Impala fixture

The repository fixture initializer creates a small table and view, with four
unique integer IDs, ascending timestamps, a NULL email, and a Unicode email. It
drops/recreates only the named test objects. Run it only against isolated local
instances. Drivers are in the optional `oracle` and `impala` extras.

For Oracle Free, use the PDB service name `FREEPDB1` and a dedicated local test
account with create-table/view privileges and quota on a non-system default
tablespace. SQLAlchemy's Oracle table discovery excludes the `SYSTEM` and
`SYSAUX` tablespaces, even for user-owned tables. Oracle Free Lite can initially
have only system, undo, and temporary tablespaces. An administrator must create
an application tablespace, set it as the fixture account's default, and grant
quota before seeding. The verified local fixture used `FSP94_DATA` with a 100 MB
quota. Move or recreate existing fixture tables if they were seeded in `SYSTEM`;
changing the account's default alone does not move them. Do not disable the
driver's tablespace exclusion to make a fixture pass.

```powershell
$env:ORACLE_HOST = "127.0.0.1"
$env:ORACLE_PORT = "29421"
$env:ORACLE_DATABASE = "FREEPDB1"
$env:ORACLE_USERNAME = "fsp94"
$env:ORACLE_PASSWORD = "<the dedicated test user's password>"
.\.venv\Scripts\python.exe tests\fixtures\source_capabilities\seed_local_fixture.py oracle
```

For the Apache Impala quickstart, publish the coordinator's Beeswax port as
`29450` on localhost; its default NOSASL connection needs no username/password:

```powershell
$env:IMPALA_HOST = "127.0.0.1"
$env:IMPALA_PORT = "29450"
$env:IMPALA_DATABASE = "default"
.\.venv\Scripts\python.exe tests\fixtures\source_capabilities\seed_local_fixture.py impala
```

The Impala seeder creates its objects in `issue94_gate`; use
`IMPALA_DATABASE=issue94_gate` for the subsequent gates.

Each seed command prints the matching `INTEGRATION_<SOURCE>_*` assignments and
the gate opt-in. Copy those into the same PowerShell session, then run only the
local gates:

```powershell
.\.venv\Scripts\python.exe -m pytest tests\test_integration_source_capabilities.py -q -k "oracle or impala"
```

The source materialization/refresh test uses the same variables and is
selected by `-k source_materialization_and_refresh_live_gate`. Arrow fallback
materialization is gated separately for Redshift, Teradata, and Impala; set the
`INTEGRATION_<SOURCE>_TOKEN_COLUMN`, `NULL_ROW_KEY`, and `UNICODE_ROW_KEY`
values printed by the seeder, then select
`-k arrow_fallback_live_materialization_gate`.

Impala support-graduation work is tracked separately from the small fixture
gate in issue #109. Set `FSP_RUN_IMPALA_SUPPORT_GATES=1` and provide an explicit
`IMPALA_USERNAME`, three comma-separated `IMPALA_COORDINATORS`, and the
environment-specific table names before running:

```powershell
.\.venv\Scripts\python.exe -m pytest tests\test_impala_support_gates.py -q
```

The support gate covers the richer type matrix, one-million-row skew fixture,
and every configured coordinator. The timeout check uses Impala's
`EXEC_TIME_LIMIT_S` execution limit; `QUERY_TIMEOUT_S` applies to idle queries
and does not bound active execution. Timeout and source-mutation checks require
the additional `FSP_RUN_IMPALA_TIMEOUT_GATE=1` and
`FSP_RUN_IMPALA_MUTATION_GATE=1` flags. Coordinator restart testing requires
`FSP_RUN_IMPALA_RESTART_GATE=1` plus Cloudera Manager control URL, cluster,
coordinator, username, and password variables. The test discovers the role name
at runtime and restores the role in cleanup. The scoped CDP 7.1.7 / Impala 3.4
support claim requires dedicated LDAP authentication, TLS hostname validation,
network and coordinator recovery, materialization and S3 verification, and
three consecutive clean runs.

Set `FSP_RUN_IMPALA_MATERIALIZATION_GATE=1` to materialize the documented
one-million-row skew fixture into four Parquet splits. The gate verifies exact
row coverage, Parquet metadata, unchanged-refresh deduplication, elapsed time,
peak RSS, ListObjectsV2, HEAD, full GET, range GET, ETag consistency, and
SHA-256 consistency. Optional byte and time limits are supplied through
`IMPALA_MAX_MATERIALIZATION_RSS_BYTES` and
`IMPALA_MAX_MATERIALIZATION_SECONDS`. The gate sets `split_target_rows` to one
million so the effective per-split cap can contain the prepared 800,000-row hot
partition. Production tables with skew must set the target above the largest
expected split; the global query cap otherwise remains an intentional safety
limit.

The Azure network-fault harness is
`tests/fixtures/source_capabilities/run_impala_network_fault_gate.py`. It
requires all resource names, prefixes, pod details, priority, and endpoint
values through environment variables. It creates a uniquely named temporary
deny rule and removes it in `finally`, then requires the HS2 connection to
recover. Do not store environment values in the script or test output.

To include Oracle native null/Unicode tokenization, also set
`INTEGRATION_TOKENIZATION_KEY` to an ephemeral test key and use the
`INTEGRATION_ORACLE_TOKEN_COLUMN`, `INTEGRATION_ORACLE_NULL_ROW_KEY`, and
`INTEGRATION_ORACLE_UNICODE_ROW_KEY` values printed by the seed command:

```powershell
.\.venv\Scripts\python.exe -m pytest tests\test_integration_source_capabilities.py -q -k "native_tokenization and oracle"
```

For Databricks and Impala, no `*_PK_COLUMN` is needed; the integration check
verifies that reflection does not infer one and that the explicitly selected
integer key is reflected. For Oracle, Redshift, and Teradata, set
`INTEGRATION_<SOURCE>_PK_COLUMN` to a reflected PK column.

The separate Oracle/Databricks native-tokenization gate requires the same source
connection variables plus these fixture values:

```powershell
$env:INTEGRATION_TOKENIZATION_KEY = "<ephemeral test key>"
$env:INTEGRATION_ORACLE_TOKEN_COLUMN = "EMAIL"
$env:INTEGRATION_ORACLE_NULL_ROW_KEY = "1"
$env:INTEGRATION_ORACLE_UNICODE_ROW_KEY = "2"
```

Repeat with the `DATABRICKS` prefix. The specified null row must have a null
token column; the Unicode row must contain non-ASCII text. The test verifies
null preservation, Unicode input, deterministic repeatability, and output
different from the source string. The key is supplied only through the test
process environment and must not be committed.

The older
`tests/test_integration_oracle_databricks.py` remains a minimal connection
smoke test. It does not satisfy the capability gate and does not constitute
graduation evidence.

## Local evidence and pending acceptance

On 2026-10-02, the parent-run isolated container gates produced:

| Source/version | Result | Coverage | Persisted JUnit report |
| --- | --- | --- | --- |
| Official Oracle Free Lite 26ai, `FREEPDB1`, fixture in `FSP94_DATA` | 3 passed | Discovery/reflection/planner reads and pool reopening; native deterministic/random tokenization with NULL and Unicode; content-hash materialization/refresh deduplication | `issue94-oracle-live.xml` |
| Official Apache Impala 4.5.0, unauthenticated HS2 | 4 passed | Gate environment contract; discovery/reflection/planner reads and pool reopening; content-hash materialization/refresh deduplication; random Arrow fallback materialization, log, and counter | `issue94-impala-live.xml` |

The reports are session artifacts, not committed certification fixtures. Both
sources used four-row table/view fixtures with integer keys, timestamps, one
NULL email, and one Unicode email. These are functional checks, not scale,
memory, throughput, or production-certification benchmarks.

Redshift and Teradata promotion and the remaining work under issue #94 are
tracked separately from the Databricks exit. Pending evidence includes:

- Actual Redshift and Teradata endpoints and passing per-source
  gates. Other databases or Spark substitutes do not certify these sources.
- Fault-induced reconnect and real driver/database timeout tests. Disposing
  a healthy pool and reopening it verifies pool recreation, not recovery from
  network failure, server restart, or database-side cancellation.
- Representative nullable split keys, decimals, binary values, skewed keys,
  and larger fixtures. The current seed does not cover these cases.
- Refresh after actual source changes and external serving/publication checks.
  The current refresh gate verifies repeated unchanged reads and in-process
  snapshot/Parquet state, not an external catalog or object-store publication.
- Native/Arrow tokenization equivalence across supported normalization and
  encoding cases; current native tests verify NULL, Unicode, repeatability,
  and random variation, not cross-engine byte equivalence.

No dialect in this set claims bounded-memory streaming. A future streaming
implementation requires measured large-result memory evidence before that
capability or a graduation decision changes.
