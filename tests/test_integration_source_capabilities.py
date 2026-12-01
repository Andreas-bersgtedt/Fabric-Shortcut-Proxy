"""Opt-in live capability gates for Oracle, Databricks, Redshift, Teradata, Impala.

These gates require dedicated, small integration tables and read-only credentials.
Set FSP_RUN_SOURCE_CAPABILITY_GATES=1 to opt in. See
docs/SOURCE_CAPABILITIES.md for the per-source environment-variable contract and
the query costs. No source service is contacted when the opt-in flag is absent.
"""
from __future__ import annotations

import asyncio
import hashlib
import io
import importlib.metadata
import os
import socket
import time
from contextlib import ExitStack, asynccontextmanager
from uuid import uuid4

import pytest
import pyarrow.parquet as pq

from fabric_shortcut_proxy import config
import fabric_shortcut_proxy.db.executor as executor
from fabric_shortcut_proxy.config import ColumnDef, ColumnTransform, TableDef
from fabric_shortcut_proxy.db.capabilities import capabilities_for_db_url
from fabric_shortcut_proxy.db.read_points import BestEffortReadSession
from fabric_shortcut_proxy.db.reflect import SchemaReflector, build_url
import fabric_shortcut_proxy.cache.lru_cache as parquet_cache
import fabric_shortcut_proxy.iceberg.state_store as state_store
from fabric_shortcut_proxy.iceberg import freshness
from fabric_shortcut_proxy.iceberg.state_store import SplitDescriptor
from fabric_shortcut_proxy.observability import tokenization as tokenization_metrics
from fabric_shortcut_proxy.planner.dialects import get_dialect
from fabric_shortcut_proxy.planner.split_planner import (
    build_split_query,
    compute_key_ranges,
    compute_temporal_ranges,
    mins_from_equidepth,
)

_SOURCE_ENV = {
    "oracle": ("ORACLE", ("HOST", "DATABASE", "USERNAME", "PASSWORD")),
    "databricks": ("DATABRICKS", ("HOST", "TOKEN", "HTTP_PATH")),
    "bigquery": ("BIGQUERY", ("PROJECT", "DATASET")),
    "redshift": ("REDSHIFT", ("HOST", "DATABASE", "USERNAME", "PASSWORD")),
    "teradata": ("TERADATA", ("HOST", "DATABASE", "USERNAME", "PASSWORD")),
    # The official Impala quickstart accepts unauthenticated NOSASL connections.
    "impala": ("IMPALA", ("HOST", "DATABASE")),
}
_BIGQUERY_MAX_BYTES_BILLED = 10 * 1024 * 1024
_BIGQUERY_MAX_QUERY_JOBS = 100


def _connection(prefix: str, dialect: str) -> dict:
    if dialect == "bigquery":
        query = {}
        location = os.environ.get("BIGQUERY_LOCATION")
        if location:
            query["location"] = location
        maximum_bytes_billed = os.environ.get("BIGQUERY_MAXIMUM_BYTES_BILLED")
        if maximum_bytes_billed:
            query["maximum_bytes_billed"] = maximum_bytes_billed
            query["use_query_cache"] = "false"
            query["labels"] = "fsp_issue:194"
        return {
            "dialect": dialect,
            "host": os.environ.get("BIGQUERY_PROJECT"),
            "database": os.environ.get("BIGQUERY_DATASET"),
            "auth_method": "adc",
            "query": query,
        }
    return {
        "dialect": dialect,
        "host": os.environ.get(f"{prefix}_HOST"),
        "port": int(os.environ[f"{prefix}_PORT"]) if os.environ.get(f"{prefix}_PORT") else None,
        "database": os.environ.get(f"{prefix}_DATABASE"),
        "username": (
            "token" if dialect == "databricks"
            else os.environ.get(f"{prefix}_USERNAME")
        ),
        "password": (
            os.environ.get(f"{prefix}_TOKEN") if dialect == "databricks"
            else os.environ.get(f"{prefix}_PASSWORD")
        ),
        "query": {
            **(
                {"http_path": os.environ[f"{prefix}_HTTP_PATH"]}
                if os.environ.get(f"{prefix}_HTTP_PATH")
                else {}
            ),
            **(
                {"catalog": os.environ[f"{prefix}_CATALOG"]}
                if os.environ.get(f"{prefix}_CATALOG")
                else {}
            ),
            **(
                {"schema": os.environ[f"{prefix}_SCHEMA"]}
                if os.environ.get(f"{prefix}_SCHEMA")
                else {}
            ),
        },
    }


def _row_value(row: dict, name: str):
    return next(
        value for key, value in row.items()
        if str(key).casefold() == name.casefold()
    )


def _live_gate_enabled(prefix: str, required: tuple[str, ...]) -> bool:
    enabled = os.environ.get("FSP_RUN_SOURCE_CAPABILITY_GATES") == "1" and all(
        os.environ.get(f"INTEGRATION_{prefix}_{name}")
        for name in ("TABLE", "VIEW", "INTEGER_KEY", "DATE_COLUMN")
    ) and all(os.environ.get(f"{prefix}_{name}") for name in required)
    if not enabled:
        return False
    if prefix == "BIGQUERY":
        try:
            maximum_bytes_billed = int(os.environ["BIGQUERY_MAXIMUM_BYTES_BILLED"])
        except (KeyError, ValueError):
            return False
        return 0 < maximum_bytes_billed <= _BIGQUERY_MAX_BYTES_BILLED
    return True


@pytest.fixture(scope="module")
def bigquery_exit_fixture():
    if os.environ.get("FSP_RUN_BIGQUERY_EXIT_GATE") != "1":
        pytest.skip("Set FSP_RUN_BIGQUERY_EXIT_GATE=1 to create an isolated BigQuery fixture.")
    if not _live_gate_enabled("BIGQUERY", _SOURCE_ENV["bigquery"][1]):
        pytest.fail(
            "The BigQuery exit gate requires live-gate settings and "
            f"BIGQUERY_MAXIMUM_BYTES_BILLED <= {_BIGQUERY_MAX_BYTES_BILLED}."
        )

    from datetime import datetime, timedelta, timezone
    from google.cloud import bigquery
    from sqlalchemy import event
    from sqlalchemy.engine import Engine

    project = os.environ["BIGQUERY_PROJECT"]
    location = os.environ.get("BIGQUERY_LOCATION", "US")
    maximum_bytes_billed = int(os.environ["BIGQUERY_MAXIMUM_BYTES_BILLED"])
    query_config = bigquery.QueryJobConfig(
        maximum_bytes_billed=maximum_bytes_billed,
        use_query_cache=False,
        labels={"fsp_issue": "194"},
    )
    client = bigquery.Client(
        project=project,
        location=location,
        default_query_job_config=query_config,
    )
    dataset_id = f"fsp194_{uuid4().hex[:10]}"
    dataset_ref = f"{project}.{dataset_id}"
    dataset = bigquery.Dataset(dataset_ref)
    dataset.location = location
    dataset.labels = {"purpose": "fsp194-exit-gate"}
    table_id = f"{dataset_ref}.fixture_rows"
    view_id = f"{dataset_ref}.fixture_view"
    table = bigquery.Table(
        table_id,
        schema=[
            bigquery.SchemaField("id", "INT64", mode="REQUIRED"),
            bigquery.SchemaField("event_date", "DATE", mode="REQUIRED"),
            bigquery.SchemaField("label", "STRING"),
            bigquery.SchemaField("tags", "STRING", mode="REPEATED"),
            bigquery.SchemaField(
                "details",
                "RECORD",
                fields=[
                    bigquery.SchemaField("category", "STRING"),
                    bigquery.SchemaField("rank", "INT64"),
                ],
            ),
        ],
    )
    table.expires = datetime.now(timezone.utc) + timedelta(days=1)
    query_count = 0
    original_query = bigquery.Client.query

    def bounded_query(self, query, *args, **kwargs):
        nonlocal query_count
        if query_count >= _BIGQUERY_MAX_QUERY_JOBS:
            raise RuntimeError(
                f"BigQuery exit gate stopped at {_BIGQUERY_MAX_QUERY_JOBS} query jobs."
            )
        job_config = (
            kwargs.get("job_config")
            or (args[0] if args else None)
            or self.default_query_job_config
        )
        billed_cap = getattr(job_config, "maximum_bytes_billed", None)
        if billed_cap is None or billed_cap > _BIGQUERY_MAX_BYTES_BILLED:
            raise RuntimeError("BigQuery exit gate requires a per-query billed-bytes cap.")
        query_count += 1
        return original_query(self, query, *args, **kwargs)

    def bounded_engine_query(conn, cursor, statement, parameters, context, executemany):
        nonlocal query_count
        if "bigquery" not in conn.engine.url.drivername.lower():
            return
        if query_count >= _BIGQUERY_MAX_QUERY_JOBS:
            raise RuntimeError(
                f"BigQuery exit gate stopped at {_BIGQUERY_MAX_QUERY_JOBS} query jobs."
            )
        query_count += 1

    bigquery.Client.query = bounded_query
    event.listen(Engine, "before_cursor_execute", bounded_engine_query)
    try:
        client.create_dataset(dataset)
        client.create_table(table)
        table.expires = datetime.now(timezone.utc) + timedelta(days=1)
        client.update_table(table, ["expires"])
        load_job = client.load_table_from_json(
            [
                {
                    "id": -5,
                    "event_date": "2026-01-01",
                    "label": None,
                    "tags": ["north", "test"],
                    "details": {"category": "fixture", "rank": 1},
                },
                {
                    "id": 2,
                    "event_date": "2026-01-02",
                    "label": "M\u00fcnchen",
                    "tags": ["south"],
                    "details": {"category": "fixture", "rank": 2},
                },
                {
                    "id": 9,
                    "event_date": "2026-01-03",
                    "label": "before",
                    "tags": [],
                    "details": {"category": "fixture", "rank": 3},
                },
                {
                    "id": 24,
                    "event_date": "2026-01-04",
                    "label": "remove",
                    "tags": ["east"],
                    "details": {"category": "fixture", "rank": 4},
                },
            ],
            table,
            location=location,
            job_config=bigquery.LoadJobConfig(
                schema=table.schema,
                write_disposition=bigquery.WriteDisposition.WRITE_EMPTY,
            ),
        )
        load_job.result(timeout=60)
        view_job = client.query(
            f"CREATE VIEW `{view_id}` AS SELECT * FROM `{table_id}`"
        )
        view_job.result(timeout=60)

        with pytest.MonkeyPatch.context() as env:
            for name, value in {
                "FSP_RUN_SOURCE_CAPABILITY_GATES": "1",
                "BIGQUERY_DATASET": dataset_id,
                "INTEGRATION_BIGQUERY_TABLE": f"{dataset_id}.fixture_rows",
                "INTEGRATION_BIGQUERY_VIEW": f"{dataset_id}.fixture_view",
                "INTEGRATION_BIGQUERY_INTEGER_KEY": "id",
                "INTEGRATION_BIGQUERY_DATE_COLUMN": "event_date",
            }.items():
                env.setenv(name, value)
            yield client, dataset_id, table_id
    finally:
        bigquery.Client.query = original_query
        event.remove(Engine, "before_cursor_execute", bounded_engine_query)
        print(
            "GCP_BIGQUERY_EXIT_BUDGET "
            f"query_jobs={query_count}/{_BIGQUERY_MAX_QUERY_JOBS} "
            f"max_bytes_billed_per_query={maximum_bytes_billed} "
            f"worst_case_usd={query_count * maximum_bytes_billed * 6.25 / 2**40:.8f}"
        )
        client.delete_dataset(dataset_ref, delete_contents=True, not_found_ok=True)


@pytest.fixture(scope="module")
def databricks_exit_fixture():
    if os.environ.get("FSP_RUN_DATABRICKS_EXIT_GATE") != "1":
        pytest.skip("Set FSP_RUN_DATABRICKS_EXIT_GATE=1 to create an isolated fixture.")

    required = (*_SOURCE_ENV["databricks"][1], "CATALOG")
    missing = [f"DATABRICKS_{name}" for name in required if not os.environ.get(f"DATABRICKS_{name}")]
    if os.environ.get("FSP_RUN_SOURCE_CAPABILITY_GATES") != "1" or missing:
        pytest.fail(
            "The Databricks exit gate requires FSP_RUN_SOURCE_CAPABILITY_GATES=1 "
            f"and the connection settings. Missing: {', '.join(missing) or 'none'}."
        )

    from sqlalchemy import create_engine

    schema = f"fsp189_{uuid4().hex[:12]}"
    catalog = os.environ["DATABRICKS_CATALOG"]
    connection = _connection("DATABRICKS", "databricks")
    connection["query"].pop("schema", None)
    url = build_url(**connection)
    adapter = get_dialect(url.render_as_string())
    namespace = f"{adapter.quote(catalog)}.{adapter.quote(schema)}"
    table = f"{namespace}.fixture_rows"
    view = f"{namespace}.fixture_view"
    engine = create_engine(url, hide_parameters=True, pool_pre_ping=True)
    with ExitStack() as cleanup:
        cleanup.callback(engine.dispose)
        writer = cleanup.enter_context(engine.connect())
        writer.exec_driver_sql(f"CREATE SCHEMA {namespace}")
        cleanup.callback(writer.exec_driver_sql, f"DROP SCHEMA {namespace} RESTRICT")
        writer.exec_driver_sql(
            f"CREATE TABLE {table} (id BIGINT NOT NULL, event_date DATE NOT NULL, "
            "label STRING) USING DELTA"
        )
        cleanup.callback(writer.exec_driver_sql, f"DROP TABLE {table}")
        writer.exec_driver_sql(
            f"INSERT INTO {table} VALUES "
            "(-5, DATE '2026-01-01', NULL), (2, DATE '2026-01-02', 'M\u00fcnchen'), "
            "(9, DATE '2026-01-03', 'before'), (24, DATE '2026-01-04', 'remove')"
        )
        writer.exec_driver_sql(f"CREATE VIEW {view} AS SELECT * FROM {table}")
        cleanup.callback(writer.exec_driver_sql, f"DROP VIEW {view}")
        with pytest.MonkeyPatch.context() as env:
            for name, value in {
                "DATABRICKS_SCHEMA": schema,
                "INTEGRATION_DATABRICKS_TABLE": f"{schema}.fixture_rows",
                "INTEGRATION_DATABRICKS_VIEW": f"{schema}.fixture_view",
                "INTEGRATION_DATABRICKS_INTEGER_KEY": "id",
                "INTEGRATION_DATABRICKS_DATE_COLUMN": "event_date",
            }.items():
                env.setenv(name, value)
            yield engine, table


def test_impala_live_gate_supports_unauthenticated_local_quickstart(monkeypatch):
    monkeypatch.setenv("FSP_RUN_SOURCE_CAPABILITY_GATES", "1")
    monkeypatch.setenv("IMPALA_HOST", "127.0.0.1")
    monkeypatch.setenv("IMPALA_DATABASE", "default")
    for name, value in {
        "TABLE": "issue94_gate.issue94_rows",
        "VIEW": "issue94_gate.issue94_rows_view",
        "INTEGER_KEY": "id",
        "DATE_COLUMN": "event_ts",
    }.items():
        monkeypatch.setenv(f"INTEGRATION_IMPALA_{name}", value)
    for name in ("USERNAME", "PASSWORD"):
        monkeypatch.delenv(f"IMPALA_{name}", raising=False)

    assert _live_gate_enabled("IMPALA", _SOURCE_ENV["impala"][1])
    connection = _connection("IMPALA", "impala")
    assert connection["username"] is None
    assert connection["password"] is None


@pytest.mark.asyncio
async def test_databricks_native_tokenization_readonly_live_gate(monkeypatch):
    if (
        os.environ.get("FSP_RUN_SOURCE_CAPABILITY_GATES") != "1"
        or not all(
            os.environ.get(f"DATABRICKS_{name}")
            for name in _SOURCE_ENV["databricks"][1]
        )
    ):
        pytest.skip("Set the Databricks connection and FSP_RUN_SOURCE_CAPABILITY_GATES=1.")

    url = build_url(**_connection("DATABRICKS", "databricks"))
    db_url = url.render_as_string(hide_password=False)
    monkeypatch.setattr(config, "DB_URL", db_url)
    monkeypatch.setenv("FSP_TOKENIZATION_KEY_ISSUE189", "issue189-test-key")
    await executor.dispose_engines()
    dialect = get_dialect(db_url)
    unicode_value = "M\u00fcnchen"

    async def read_tokens(kind: str) -> dict[int, str | None]:
        column = ColumnDef(
            field_id=1,
            name="token_value",
            iceberg_type="string",
            source="input_value",
            transform=ColumnTransform(
                kind=kind,
                key_ref="issue189" if kind == "deterministic_hash" else None,
                domain="issue189",
            ),
        )
        projection, _, params = dialect.render_projection(column, "issue189")
        sql = (
            f"SELECT id, {projection} FROM "
            "(SELECT 1 AS id, CAST(NULL AS STRING) AS input_value "
            "UNION ALL SELECT 2 AS id, :unicode_value AS input_value) fixture "
            "ORDER BY id"
        )
        rows = await executor.execute_split_query(
            sql, {**params, "unicode_value": unicode_value}, 0
        )
        assert len(rows) == 2
        return {int(_row_value(row, "id")): _row_value(row, "token_value") for row in rows}

    try:
        deterministic = await read_tokens("deterministic_hash")
        assert deterministic[1] is None
        expected = hashlib.sha256(
            f"issue189-test-key|issue189|{unicode_value}".encode("utf-8")
        ).hexdigest().upper()
        assert deterministic[2] == expected
        assert await read_tokens("deterministic_hash") == deterministic

        random_values = await read_tokens("random_token")
        random_again = await read_tokens("random_token")
        assert random_values[1] is None and random_again[1] is None
        assert random_values[2] and random_again[2]
        assert random_values[2] != unicode_value
        assert random_values[2] != random_again[2]
    finally:
        await executor.dispose_engines()


@asynccontextmanager
async def _local_gate_server():
    import httpx
    import uvicorn
    from main import app

    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        server = uvicorn.Server(uvicorn.Config(
            app, lifespan="off", log_level="warning", access_log=False,
        ))
        task = asyncio.create_task(server.serve(sockets=[listener]))
        try:
            async with asyncio.timeout(10):
                while not server.started:
                    if task.done():
                        await task
                        pytest.fail("The Databricks gate HTTP listener exited before startup.")
                    await asyncio.sleep(0.01)
            async with httpx.AsyncClient(
                base_url=f"http://127.0.0.1:{listener.getsockname()[1]}",
                trust_env=False,
            ) as client:
                yield client
        finally:
            server.should_exit = True
            await asyncio.wait_for(task, timeout=10)


@pytest.mark.asyncio
async def test_databricks_refresh_timeout_and_serving_live_gate(databricks_exit_fixture, monkeypatch):
    from botocore.auth import S3SigV4Auth
    from botocore.awsrequest import AWSRequest
    from botocore.credentials import Credentials

    engine, qualified_table = databricks_exit_fixture
    url = build_url(**_connection("DATABRICKS", "databricks"))
    db_url = url.render_as_string(hide_password=False)
    monkeypatch.setattr(config, "DB_URL", db_url)
    monkeypatch.setattr(config, "REFRESH_STRATEGY", "content_hash")
    monkeypatch.setattr(config, "GENERATION_SOURCE_CONSISTENCY", "best_effort")
    monkeypatch.setattr(config, "BUCKET_NAME", "issue189-live-gate")
    monkeypatch.setattr(config, "REQUIRE_SIGV4", True)
    monkeypatch.setattr(config, "ACCESS_KEY_ID", "issue189-live-gate")
    monkeypatch.setattr(config, "SECRET_ACCESS_KEY", uuid4().hex)
    source_table = os.environ["INTEGRATION_DATABRICKS_TABLE"]
    name = "issue189_databricks"
    await executor.dispose_engines()

    try:
        table = TableDef(
            name=name,
            source_table=source_table,
            key_column="id",
            num_splits=2,
            split_target_rows=0,
            split_target_bytes=0,
            split_strategy="modulo",
            schema=await executor.derive_table_schema(source_table),
        )
        warehouse_version = await executor.execute_scalar("SELECT current_version().dbsql_version")
        assert warehouse_version
        versions = " ".join(
            f"{package}={importlib.metadata.version(package)}"
            for package in ("SQLAlchemy", "databricks-sqlalchemy", "databricks-sql-connector")
        )
        print(f"DATABRICKS_EXIT_VERSION warehouse={warehouse_version} {versions}")

        assert await freshness.poll_once(table, config.BUCKET_NAME, config.WAREHOUSE_PREFIX)
        first = state_store.get_snapshot(name)
        assert first.total_records == 4
        assert not await freshness.poll_once(table, config.BUCKET_NAME, config.WAREHOUSE_PREFIX)
        assert state_store.get_snapshot(name).snapshot_id == first.snapshot_id

        with engine.connect() as writer:
            writer.exec_driver_sql(f"UPDATE {qualified_table} SET label = 'after' WHERE id = 9")
            writer.exec_driver_sql(f"DELETE FROM {qualified_table} WHERE id = 24")
            writer.exec_driver_sql(
                f"INSERT INTO {qualified_table} VALUES (31, DATE '2026-01-05', 'added')"
            )
        assert await freshness.poll_once(table, config.BUCKET_NAME, config.WAREHOUSE_PREFIX)
        changed = state_store.get_snapshot(name)
        assert changed.snapshot_id != first.snapshot_id
        assert changed.total_records == 4
        assert not await freshness.poll_once(table, config.BUCKET_NAME, config.WAREHOUSE_PREFIX)
        assert state_store.get_snapshot(name).snapshot_id == changed.snapshot_id

        async with _local_gate_server() as client:
            async def signed(method: str, path: str, headers=None):
                request = client.build_request(method, path, headers=headers)
                aws = AWSRequest(method=method, url=str(request.url), headers=dict(request.headers))
                S3SigV4Auth(
                    Credentials(config.ACCESS_KEY_ID, config.SECRET_ACCESS_KEY), "s3", "us-east-1",
                ).add_auth(aws)
                request.headers.update(dict(aws.headers))
                return await client.send(request)

            ready = await client.get("/readyz")
            assert ready.status_code == 200
            source = ready.json()["source"]
            capabilities = capabilities_for_db_url(db_url).to_dict()
            assert source["flavor"] == "databricks"
            assert source["execution_mode"] == "sync-threadpool-fallback"
            assert source["support_status"] == capabilities["support_status"]
            assert source["capability_gaps"] == capabilities["capability_gaps"]
            bucket = f"/{config.BUCKET_NAME}"
            assert (await client.get(f"{bucket}?list-type=2")).status_code == 403
            listing = await signed("GET", f"{bucket}?list-type=2")
            assert listing.status_code == 200
            rows = []
            for split in changed.splits:
                assert split.object_key in listing.text
                path = f"{bucket}/{split.object_key}"
                head = await signed("HEAD", path)
                full = await signed("GET", path)
                partial = await signed("GET", path, {"Range": "bytes=0-127"})
                assert head.status_code == full.status_code == 200
                assert partial.status_code == 206 and partial.content == full.content[:128]
                assert head.headers["etag"] == full.headers["etag"]
                assert int(head.headers["content-length"]) == len(full.content)
                assert full.content == parquet_cache.peek_parquet(split.object_key)
                rows.extend(pq.read_table(io.BytesIO(full.content)).to_pylist())
            assert len(rows) == 4
            assert {row["id"]: row["label"] for row in rows} == {
                -5: None, 2: "M\u00fcnchen", 9: "after", 31: "added",
            }

        timeout_sql = "SELECT SUM(id) FROM range(100000)"
        with monkeypatch.context() as deadline:
            deadline.setattr(config, "QUERY_TIMEOUT_SECONDS", 0.05)
            started = time.monotonic()
            with pytest.raises(executor.SourceUnavailable) as failure:
                await executor.execute_split_query(timeout_sql, {}, 0, max_retries=0)
            assert isinstance(failure.value.__cause__, TimeoutError)
            elapsed = time.monotonic() - started
            assert elapsed < 2
        assert await executor.execute_scalar(timeout_sql) == 4_999_950_000
        print(f"DATABRICKS_EXIT_TIMEOUT proxy_deadline_ms=50 observed_ms={elapsed * 1000:.0f}")
        await executor.dispose_engines()
        assert await executor.execute_scalar("SELECT 1") == 1
    finally:
        for snapshot in state_store.get_snapshot_history(name):
            for split in snapshot.splits:
                parquet_cache.evict_parquet(split.object_key)
        state_store.unregister_snapshot(name)
        freshness._probe_tokens.pop(name, None)
        freshness._ttl_gen.pop(name, None)
        await executor.dispose_engines()


@pytest.mark.asyncio
async def test_bigquery_refresh_timeout_and_serving_live_gate(
    bigquery_exit_fixture, monkeypatch,
):
    from botocore.auth import S3SigV4Auth
    from botocore.awsrequest import AWSRequest
    from botocore.credentials import Credentials

    _, dataset_id, qualified_table = bigquery_exit_fixture
    connection = _connection("BIGQUERY", "bigquery")
    url = build_url(**connection)
    db_url = url.render_as_string(hide_password=False)
    monkeypatch.setattr(config, "DB_URL", db_url)
    monkeypatch.setattr(config, "REFRESH_STRATEGY", "content_hash")
    monkeypatch.setattr(config, "GENERATION_SOURCE_CONSISTENCY", "best_effort")
    monkeypatch.setattr(config, "BUCKET_NAME", "issue194-live-gate")
    monkeypatch.setattr(config, "REQUIRE_SIGV4", True)
    monkeypatch.setattr(config, "ACCESS_KEY_ID", "issue194-live-gate")
    monkeypatch.setattr(config, "SECRET_ACCESS_KEY", uuid4().hex)
    await executor.dispose_engines()

    name = "issue194_bigquery"
    try:
        table = TableDef(
            name=name,
            source_table=f"{dataset_id}.fixture_rows",
            key_column="id",
            num_splits=2,
            split_target_rows=0,
            split_target_bytes=0,
            split_strategy="modulo",
            schema=await executor.derive_table_schema(f"{dataset_id}.fixture_rows"),
        )
        assert await freshness.poll_once(table, config.BUCKET_NAME, config.WAREHOUSE_PREFIX)
        first = state_store.get_snapshot(name)
        assert first.total_records == 4
        assert not await freshness.poll_once(table, config.BUCKET_NAME, config.WAREHOUSE_PREFIX)
        assert state_store.get_snapshot(name).snapshot_id == first.snapshot_id

        with executor.get_sync_engine().connect() as writer:
            writer.exec_driver_sql(
                f"UPDATE `{qualified_table}` SET label = 'after' WHERE id = 9"
            )
            writer.exec_driver_sql(f"DELETE FROM `{qualified_table}` WHERE id = 24")
            writer.exec_driver_sql(
                f"INSERT INTO `{qualified_table}` "
                "VALUES (31, DATE '2026-01-05', 'added', ['west'], "
                "STRUCT('fixture' AS category, 5 AS rank))"
            )
        assert await freshness.poll_once(table, config.BUCKET_NAME, config.WAREHOUSE_PREFIX)
        changed = state_store.get_snapshot(name)
        assert changed.snapshot_id != first.snapshot_id
        assert changed.total_records == 4
        assert not await freshness.poll_once(table, config.BUCKET_NAME, config.WAREHOUSE_PREFIX)
        assert state_store.get_snapshot(name).snapshot_id == changed.snapshot_id

        async with _local_gate_server() as client:
            async def signed(method: str, path: str, headers=None):
                request = client.build_request(method, path, headers=headers)
                aws = AWSRequest(method=method, url=str(request.url), headers=dict(request.headers))
                S3SigV4Auth(
                    Credentials(config.ACCESS_KEY_ID, config.SECRET_ACCESS_KEY), "s3", "us-east-1",
                ).add_auth(aws)
                request.headers.update(dict(aws.headers))
                return await client.send(request)

            ready = await client.get("/readyz")
            assert ready.status_code == 200
            source = ready.json()["source"]
            capabilities = capabilities_for_db_url(db_url).to_dict()
            assert source["flavor"] == "bigquery"
            assert source["execution_mode"] == "sync-threadpool-fallback"
            assert source["support_status"] == capabilities["support_status"]
            assert source["capability_gaps"] == capabilities["capability_gaps"]
            bucket = f"/{config.BUCKET_NAME}"
            assert (await client.get(f"{bucket}?list-type=2")).status_code == 403
            listing = await signed("GET", f"{bucket}?list-type=2")
            assert listing.status_code == 200
            rows = []
            for split in changed.splits:
                assert split.object_key in listing.text
                path = f"{bucket}/{split.object_key}"
                head = await signed("HEAD", path)
                full = await signed("GET", path)
                partial = await signed("GET", path, {"Range": "bytes=0-127"})
                assert head.status_code == full.status_code == 200
                assert partial.status_code == 206 and partial.content == full.content[:128]
                assert head.headers["etag"] == full.headers["etag"]
                assert int(head.headers["content-length"]) == len(full.content)
                assert full.content == parquet_cache.peek_parquet(split.object_key)
                rows.extend(pq.read_table(io.BytesIO(full.content)).to_pylist())
            assert len(rows) == 4
            assert {row["id"]: row["label"] for row in rows} == {
                -5: None, 2: "M\u00fcnchen", 9: "after", 31: "added",
            }

        timeout_sql = f"SELECT COUNT(*) FROM `{qualified_table}`"
        with monkeypatch.context() as deadline:
            deadline.setattr(config, "QUERY_TIMEOUT_SECONDS", 0.000001)
            started = time.monotonic()
            with pytest.raises(executor.SourceUnavailable) as failure:
                await executor.execute_split_query(timeout_sql, {}, 0, max_retries=0)
            assert isinstance(failure.value.__cause__, TimeoutError)
            elapsed = time.monotonic() - started
            assert elapsed < 2
        await asyncio.sleep(0.5)
        assert await executor.execute_scalar("SELECT 1") == 1
        await executor.dispose_engines()
        assert await executor.execute_scalar("SELECT 1") == 1
        print(
            "GCP_BIGQUERY_EXIT_TIMEOUT "
            f"proxy_deadline_us=1 observed_ms={elapsed * 1000:.0f}"
        )
    finally:
        for snapshot in state_store.get_snapshot_history(name):
            for split in snapshot.splits:
                parquet_cache.evict_parquet(split.object_key)
        state_store.unregister_snapshot(name)
        freshness._probe_tokens.pop(name, None)
        freshness._ttl_gen.pop(name, None)
        await executor.dispose_engines()


@pytest.mark.asyncio
@pytest.mark.parametrize("dialect", tuple(_SOURCE_ENV))
async def test_source_capability_live_gate(dialect: str, monkeypatch, request):
    if dialect == "databricks" and os.environ.get("FSP_RUN_DATABRICKS_EXIT_GATE") == "1":
        request.getfixturevalue("databricks_exit_fixture")
    if dialect == "bigquery" and os.environ.get("FSP_RUN_BIGQUERY_EXIT_GATE") == "1":
        request.getfixturevalue("bigquery_exit_fixture")
    prefix, required = _SOURCE_ENV[dialect]
    if not _live_gate_enabled(prefix, required):
        pytest.skip(
            f"Set FSP_RUN_SOURCE_CAPABILITY_GATES=1 and the documented "
            f"{prefix} integration variables to run this live gate."
        )
    if capabilities_for_db_url(f"{dialect}://example").supports_primary_key_reflection:
        if not os.environ.get(f"INTEGRATION_{prefix}_PK_COLUMN"):
            pytest.skip(f"INTEGRATION_{prefix}_PK_COLUMN is required for the PK-reflection gate.")

    connection = _connection(prefix, dialect)
    url = build_url(**connection)
    db_url = url.render_as_string(hide_password=False)
    monkeypatch.setattr(config, "DB_URL", db_url)
    await executor.dispose_engines()
    table = os.environ[f"INTEGRATION_{prefix}_TABLE"]
    view = os.environ[f"INTEGRATION_{prefix}_VIEW"]
    integer_key = os.environ[f"INTEGRATION_{prefix}_INTEGER_KEY"]
    date_column = os.environ[f"INTEGRATION_{prefix}_DATE_COLUMN"]
    caps = capabilities_for_db_url(db_url)
    assert caps.supports_streaming_query is False
    assert caps.supports_freshness_probe is False

    async with SchemaReflector(url) as reflector:
        objects = await reflector.list_tables()
        listed = {
            (str(item.get("schema") or "").casefold(), str(item["name"]).casefold()): item["kind"]
            for item in objects
        }
        table_schema, _, table_name = table.rpartition(".")
        view_schema, _, view_name = view.rpartition(".")
        table_ref = (table_schema.casefold(), table_name.casefold())
        view_ref = (view_schema.casefold(), view_name.casefold())
        assert table_ref in listed
        assert view_ref in listed
        if dialect == "databricks":
            assert listed[table_ref] == "table"
            assert listed[view_ref] == "view"
            view_columns = await reflector.columns(view)
            assert integer_key.casefold() in {column["name"].casefold() for column in view_columns}
        columns = await reflector.columns(table)
        reflected_names = {column["name"].casefold() for column in columns}
        assert integer_key.casefold() in reflected_names
        assert date_column.casefold() in reflected_names
        from fabric_shortcut_proxy.configbuilder.router import _split_key_metadata

        key_metadata = await _split_key_metadata(
            reflector, db_url, table, columns
        )
        if caps.requires_explicit_split_key:
            assert key_metadata["detected_key"] is None
            assert key_metadata["primary_key"] == []
            assert integer_key.casefold() in {
                column.casefold() for column in key_metadata["integer_keys"]
            }
        elif caps.supports_primary_key_reflection:
            expected_pk = os.environ[f"INTEGRATION_{prefix}_PK_COLUMN"]
            assert expected_pk.casefold() in {
                column.casefold() for column in key_metadata["primary_key"]
            }
        estimate = await reflector.approx_row_count(table)
        assert estimate is None or estimate >= 0

    session = BestEffortReadSession()
    integer_bounds = await session.fetch_key_bounds(table, integer_key)
    date_bounds = await session.fetch_column_bounds(table, date_column)
    quantiles = await session.fetch_key_quantile_bounds(
        table, integer_key, 2, key_is_integer=True
    )
    assert integer_bounds is not None and integer_bounds[0] <= integer_bounds[1]
    assert date_bounds is not None and date_bounds[0] <= date_bounds[1]
    assert quantiles is not None
    if dialect == "databricks":
        mins, high = quantiles
        assert mins and mins[0] == integer_bounds[0]
        assert high == integer_bounds[1]
    assert mins_from_equidepth([1, 5, 9], 2) == [1, 5]
    exact_rows = await session.fetch_table_row_count(table)
    assert exact_rows is not None and exact_rows >= 1
    if dialect == "databricks":
        assert estimate == exact_rows

    # Exercise actual range queries and verify complete, non-overlapping key coverage.
    schema = [
        ColumnDef(
            field_id=index + 1,
            name=column["name"],
            iceberg_type=column["type"],
            nullable=column["nullable"],
        )
        for index, column in enumerate(columns)
    ]
    table_def = TableDef(
        name=table_name,
        source_table=table,
        schema=schema,
        key_column=integer_key,
        num_splits=2,
        split_strategy="range",
    )
    bounds = compute_key_ranges(*integer_bounds, 2)
    split_keys: list[int] = []
    for index, (low, high) in enumerate(bounds):
        split = SplitDescriptor(
            split_index=index,
            num_splits=2,
            object_key=f"issue94/{dialect}/split-{index}.parquet",
            watermark_ms=0,
            table=table_def,
            split_key_column=integer_key,
            key_lo=low,
            key_hi=high,
        )
        sql, params = build_split_query(split)
        rows = await executor.execute_split_query(
            sql, params, index, connection="default"
        )
        split_keys.extend(int(_row_value(row, integer_key)) for row in rows)
    assert len(split_keys) == len(set(split_keys))
    assert len(split_keys) == await session.execute_scalar(
        f"SELECT COUNT(*) FROM {get_dialect(db_url).quote_qualified(table)} "
        f"WHERE {get_dialect(db_url).quote(integer_key)} IS NOT NULL"
    )

    # Exercise actual date bounds/ranges and modulo queries against the source.
    date_type = next(
        column.iceberg_type for column in schema
        if column.name.casefold() == date_column.casefold()
    )
    assert date_type in {"date", "timestamp", "timestamptz"}
    date_ranges = compute_temporal_ranges(
        *date_bounds, 2, "date" if date_type == "date" else "timestamp"
    )
    date_table = TableDef(
        name=table_name,
        source_table=table,
        schema=schema,
        key_column=date_column,
        num_splits=2,
        split_strategy="date",
    )
    date_rows = 0
    for index, (low, high) in enumerate(date_ranges):
        split = SplitDescriptor(
            split_index=index,
            num_splits=2,
            object_key=f"issue94/{dialect}/date-split-{index}.parquet",
            watermark_ms=0,
            table=date_table,
            split_key_column=date_column,
            key_lo=low,
            key_hi=high,
        )
        sql, params = build_split_query(split)
        date_rows += len(
            await executor.execute_split_query(sql, params, index, connection="default")
        )
    expected_date_rows = await session.execute_scalar(
        f"SELECT COUNT(*) FROM {get_dialect(db_url).quote_qualified(table)} "
        f"WHERE {get_dialect(db_url).quote(date_column)} IS NOT NULL"
    )
    assert date_rows == expected_date_rows, (
        f"{dialect} temporal range coverage was incomplete: "
        f"actual={date_rows}, expected={expected_date_rows}, "
        f"type={date_type}, bounds={date_bounds!r}, ranges={date_ranges!r}"
    )

    modulo_keys: list[int] = []
    for index in range(2):
        split = SplitDescriptor(
            split_index=index,
            num_splits=2,
            object_key=f"issue94/{dialect}/modulo-split-{index}.parquet",
            watermark_ms=0,
            table=table_def,
            split_key_column=integer_key,
        )
        sql, params = build_split_query(split)
        rows = await executor.execute_split_query(sql, params, index, connection="default")
        modulo_keys.extend(int(_row_value(row, integer_key)) for row in rows)
    assert len(modulo_keys) == len(set(modulo_keys)) == exact_rows

    # Reopen a disposed pool and verify the source remains reachable.
    await executor.dispose_engines()
    smoke_sql = "SELECT 1 FROM dual" if dialect == "oracle" else "SELECT 1"
    assert int(await executor.execute_scalar(smoke_sql)) == 1
    if dialect == "bigquery":
        sqlalchemy_bigquery_version = importlib.metadata.version("sqlalchemy-bigquery")
        google_bigquery_version = importlib.metadata.version("google-cloud-bigquery")
        print(
            "GCP_LIVE_BIGQUERY_EVIDENCE "
            f"project={os.environ.get('BIGQUERY_PROJECT')} "
            f"location={os.environ.get('BIGQUERY_LOCATION') or 'US'} "
            f"dataset={os.environ.get('BIGQUERY_DATASET')} "
            f"table={table} view={view} "
            f"sdk=sqlalchemy-bigquery:{sqlalchemy_bigquery_version},"
            f"google-cloud-bigquery:{google_bigquery_version} "
            "scope=discovery,schema,range,modulo,date,count,reconnect"
        )
    await executor.dispose_engines()


@pytest.mark.asyncio
async def test_bigquery_live_edge_cases(monkeypatch, bigquery_exit_fixture):
    from sqlalchemy import create_engine
    from sqlalchemy.exc import DatabaseError

    if not _live_gate_enabled(
        "BIGQUERY",
        ("PROJECT", "DATASET"),
    ):
        pytest.skip(
            "Set FSP_RUN_SOURCE_CAPABILITY_GATES=1 and the documented "
            "BIGQUERY integration variables to run this live edge gate."
        )

    connection = _connection("BIGQUERY", "bigquery")
    url = build_url(**connection)
    db_url = url.render_as_string(hide_password=False)
    monkeypatch.setattr(config, "DB_URL", db_url)
    await executor.dispose_engines()

    _, _, table = bigquery_exit_fixture
    table = table.removeprefix(f"{os.environ['BIGQUERY_PROJECT']}.")
    integer_key = os.environ["INTEGRATION_BIGQUERY_INTEGER_KEY"]
    dialect = get_dialect(db_url)
    byte_cap_connection = _connection("BIGQUERY", "bigquery")
    byte_cap_connection["query"]["maximum_bytes_billed"] = "1"
    byte_cap_engine = create_engine(build_url(**byte_cap_connection))
    try:
        with pytest.raises(DatabaseError, match="Query exceeded limit for bytes billed"):
            with byte_cap_engine.connect() as connection:
                connection.exec_driver_sql(
                    f"SELECT SUM(id) FROM {dialect.quote_qualified(table)}"
                )
    finally:
        byte_cap_engine.dispose()

    row_cap_table = TableDef(
        name="issue194_row_cap",
        source_table=table,
        key_column=integer_key,
        schema=await executor.derive_table_schema(table),
        num_splits=1,
        split_strategy="modulo",
        split_target_rows=0,
        split_target_bytes=0,
    )
    row_cap_split = SplitDescriptor(
        split_index=0,
        num_splits=1,
        object_key="issue194/row-cap.parquet",
        watermark_ms=0,
        table=row_cap_table,
        split_key_column=integer_key,
    )
    with monkeypatch.context() as row_cap:
        row_cap.setattr(config, "QUERY_MAX_ROWS", 1)
        row_cap_sql, row_cap_params = build_split_query(row_cap_split)
        assert row_cap_params["max_rows"] == 1
        assert len(
            await executor.execute_split_query(row_cap_sql, row_cap_params, 0)
        ) == 1

    empty_sql = (
        f"SELECT COUNT(*) FROM {dialect.quote_qualified(table)} "
        f"WHERE {dialect.quote(integer_key)} = 999999"
    )
    assert await executor.execute_scalar(empty_sql) == 0

    for sql in (
        f"DELETE FROM {dialect.quote_qualified(table)} WHERE id = 1",
        f"DROP TABLE {dialect.quote_qualified(table)}",
        f"CREATE TABLE {dialect.quote_qualified(table + '_invalid')}(id INTEGER)",
        "EXPORT DATA OPTIONS(uri='gs://invalid/*') AS SELECT 1",
        f"LOAD DATA OVERWRITE {dialect.quote_qualified(table + '_invalid')} FROM FILES(...)",
    ):
        with pytest.raises(ValueError):
            executor._validate_read_only_sql(sql)

    async with SchemaReflector(url) as reflector:
        columns = await reflector.columns(table)
    mapped = {column["name"]: column["type"] for column in columns}
    assert mapped["tags"] == "string"
    assert mapped["details"] == "string"

    repeated_sql = (
        f"SELECT id, tags, details FROM {dialect.quote_qualified(table)} "
        "ORDER BY id"
    )
    rows = await executor.execute_split_query(repeated_sql, {}, 0)
    assert len(rows) == 4
    assert all(isinstance(row["tags"], str) for row in rows)
    assert all(isinstance(row["details"], str) for row in rows)

    print(
        "GCP_LIVE_BIGQUERY_EDGE_EVIDENCE "
        f"project={os.environ.get('BIGQUERY_PROJECT')} "
        f"dataset={os.environ.get('BIGQUERY_DATASET')} "
        f"table={table} "
        "scope=empty,read-only,repeated-nested"
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("dialect", tuple(_SOURCE_ENV))
async def test_source_materialization_and_refresh_live_gate(dialect: str, monkeypatch):
    prefix, required = _SOURCE_ENV[dialect]
    if not _live_gate_enabled(prefix, required):
        pytest.skip(
            f"Set FSP_RUN_SOURCE_CAPABILITY_GATES=1 and the documented "
            f"{prefix} integration variables to run this live gate."
        )
    if (
        capabilities_for_db_url(f"{dialect}://example").supports_primary_key_reflection
        and not os.environ.get(f"INTEGRATION_{prefix}_PK_COLUMN")
    ):
        pytest.skip(f"INTEGRATION_{prefix}_PK_COLUMN is required for the PK-reflection gate.")

    url = build_url(**_connection(prefix, dialect))
    db_url = url.render_as_string(hide_password=False)
    monkeypatch.setattr(config, "DB_URL", db_url)
    monkeypatch.setattr(config, "REFRESH_STRATEGY", "content_hash")
    await executor.dispose_engines()

    source_table = os.environ[f"INTEGRATION_{prefix}_TABLE"]
    integer_key = os.environ[f"INTEGRATION_{prefix}_INTEGER_KEY"]
    name = f"issue94_refresh_{dialect}"
    async with SchemaReflector(url) as reflector:
        reflected = await reflector.columns(source_table)
    schema = [
        ColumnDef(
            field_id=index + 1,
            name=column["name"],
            iceberg_type=column["type"],
            nullable=column["nullable"],
        )
        for index, column in enumerate(reflected)
    ]
    table = TableDef(
        name=name,
        source_table=source_table,
        schema=schema,
        key_column=integer_key,
        num_splits=2,
        split_strategy="range",
    )
    expected_rows = await BestEffortReadSession().execute_scalar(
        f"SELECT COUNT(*) FROM {get_dialect(db_url).quote_qualified(source_table)}"
    )

    state_store.unregister_snapshot(name)
    try:
        assert await freshness.poll_once(table, "issue94-live-gate", "issue94-live-gate")
        first = state_store.get_snapshot(name)
        assert first.total_records == expected_rows
        assert sum(split.record_count or 0 for split in first.splits) == expected_rows
        for split in first.splits:
            data = parquet_cache.peek_parquet(split.object_key)
            assert data is not None
            assert pq.read_metadata(io.BytesIO(data)).num_rows == split.record_count

        assert not await freshness.poll_once(
            table, "issue94-live-gate", "issue94-live-gate"
        )
        assert state_store.get_snapshot(name).snapshot_id == first.snapshot_id
        assert len(state_store.get_snapshot_history(name)) == 1
    finally:
        for split in state_store.get_snapshot_history(name):
            for data_split in split.splits:
                parquet_cache.evict_parquet(data_split.object_key)
        state_store.unregister_snapshot(name)
        freshness._probe_tokens.pop(name, None)
        freshness._ttl_gen.pop(name, None)
        await executor.dispose_engines()


@pytest.mark.asyncio
@pytest.mark.parametrize("dialect", ("redshift", "teradata", "impala"))
async def test_arrow_fallback_live_materialization_gate(
    dialect: str, monkeypatch, capsys
):
    prefix, required = _SOURCE_ENV[dialect]
    fixture_fields = (
        "TABLE", "INTEGER_KEY", "TOKEN_COLUMN", "NULL_ROW_KEY", "UNICODE_ROW_KEY"
    )
    if (
        not _live_gate_enabled(prefix, required)
        or not all(
            os.environ.get(f"INTEGRATION_{prefix}_{field}")
            for field in fixture_fields
        )
    ):
        pytest.skip(
            f"Set the {prefix} live gate variables plus token, NULL-row, and "
            "Unicode-row fixture values to run Arrow fallback materialization."
        )

    url = build_url(**_connection(prefix, dialect))
    db_url = url.render_as_string(hide_password=False)
    monkeypatch.setattr(config, "DB_URL", db_url)
    monkeypatch.setattr(config, "TOKENIZATION_FALLBACK", "arrow")
    await executor.dispose_engines()
    tokenization_metrics.reset()

    source_table = os.environ[f"INTEGRATION_{prefix}_TABLE"]
    key_column = os.environ[f"INTEGRATION_{prefix}_INTEGER_KEY"]
    token_column = os.environ[f"INTEGRATION_{prefix}_TOKEN_COLUMN"]
    null_key = int(os.environ[f"INTEGRATION_{prefix}_NULL_ROW_KEY"])
    unicode_key = int(os.environ[f"INTEGRATION_{prefix}_UNICODE_ROW_KEY"])
    dialect_adapter = get_dialect(db_url)
    raw_unicode_value = await executor.execute_scalar(
        f"SELECT {dialect_adapter.quote(token_column)} "
        f"FROM {dialect_adapter.quote_qualified(source_table)} "
        f"WHERE {dialect_adapter.quote(key_column)} = :unicode_key",
        {"unicode_key": unicode_key},
    )
    assert isinstance(raw_unicode_value, str)
    assert any(ord(character) > 127 for character in raw_unicode_value)
    expected_rows = await executor.execute_scalar(
        f"SELECT COUNT(*) FROM {dialect_adapter.quote_qualified(source_table)}"
    )
    name = f"issue94_arrow_{dialect}"
    table = TableDef(
        name=name,
        source_table=source_table,
        key_column=key_column,
        num_splits=1,
        schema=[
            ColumnDef(field_id=1, name=key_column, iceberg_type="long", nullable=False),
            ColumnDef(
                field_id=2,
                name="token_value",
                iceberg_type="string",
                source=token_column,
                transform=ColumnTransform(kind="random_token"),
            ),
        ],
    )
    split = SplitDescriptor(
        split_index=0,
        num_splits=1,
        object_key=f"issue94-live-gate/{dialect}/arrow.parquet",
        watermark_ms=0,
        table=table,
    )
    try:
        from fabric_shortcut_proxy.runtime.materializer import _materialize_split_once

        assert capabilities_for_db_url(db_url).tokenization_backend(
            "random_token", "arrow"
        ) == "arrow"
        assert await _materialize_split_once(split) == expected_rows
        data = parquet_cache.peek_parquet(split.object_key)
        assert data is not None
        rows = pq.read_table(io.BytesIO(data)).to_pylist()
        tokens = {
            int(_row_value(row, key_column)): _row_value(row, "token_value")
            for row in rows
        }
        assert tokens[null_key] is None
        assert tokens[unicode_key]
        assert tokens[unicode_key] != raw_unicode_value
        assert tokenization_metrics.snapshot()[name] == {
            "count": 1,
            "columns": ["token_value"],
            "flavors": [dialect],
            "kinds": ["random_token"],
        }
        logs = capsys.readouterr().out
        assert "arrow_tokenization_fallback" in logs
        assert "plaintext_values_cross_proxy=True" in logs
        assert raw_unicode_value not in logs
    finally:
        parquet_cache.evict_parquet(split.object_key)
        tokenization_metrics.reset()
        await executor.dispose_engines()


@pytest.mark.asyncio
@pytest.mark.parametrize("dialect", ("oracle", "databricks"))
async def test_native_tokenization_live_null_and_unicode_gate(dialect: str, monkeypatch):
    prefix, required = _SOURCE_ENV[dialect]
    token_key = os.environ.get("INTEGRATION_TOKENIZATION_KEY")
    fixture_fields = (
        "TABLE", "INTEGER_KEY", "TOKEN_COLUMN", "NULL_ROW_KEY", "UNICODE_ROW_KEY"
    )
    if (
        not _live_gate_enabled(prefix, required)
        or not token_key
        or not all(os.environ.get(f"INTEGRATION_{prefix}_{field}") for field in fixture_fields)
    ):
        pytest.skip(
            "Set the source gate variables plus INTEGRATION_TOKENIZATION_KEY and "
            "the null/Unicode tokenization fixture row variables."
        )
    monkeypatch.setenv("FSP_TOKENIZATION_KEY_ISSUE94_LIVE_GATE", token_key)
    connection = _connection(prefix, dialect)
    url = build_url(**connection)
    db_url = url.render_as_string(hide_password=False)
    monkeypatch.setattr(config, "DB_URL", db_url)
    await executor.dispose_engines()
    table = os.environ[f"INTEGRATION_{prefix}_TABLE"]
    key_column = os.environ[f"INTEGRATION_{prefix}_INTEGER_KEY"]
    token_column = os.environ[f"INTEGRATION_{prefix}_TOKEN_COLUMN"]
    null_key = int(os.environ[f"INTEGRATION_{prefix}_NULL_ROW_KEY"])
    unicode_key = int(os.environ[f"INTEGRATION_{prefix}_UNICODE_ROW_KEY"])
    dialect_adapter = get_dialect(db_url)
    raw_value = await executor.execute_scalar(
        f"SELECT {dialect_adapter.quote(token_column)} "
        f"FROM {dialect_adapter.quote_qualified(table)} "
        f"WHERE {dialect_adapter.quote(key_column)} = :unicode_row_key",
        {"unicode_row_key": unicode_key},
    )
    assert isinstance(raw_value, str)
    assert any(ord(character) > 127 for character in raw_value)

    async def read_tokens(kind: str) -> list[dict]:
        transform = ColumnTransform(
            kind=kind,
            key_ref="issue94-live-gate" if kind == "deterministic_hash" else None,
            domain="issue94-native-tokenization",
        )
        column = ColumnDef(
            field_id=1,
            name="token_value",
            iceberg_type="string",
            source=token_column,
            transform=transform,
        )
        projection, _, params = dialect_adapter.render_projection(column, "live_gate")
        sql = (
            f"SELECT {dialect_adapter.quote(key_column)}, {projection} "
            f"FROM {dialect_adapter.quote_qualified(table)} "
            f"WHERE {dialect_adapter.quote(key_column)} IN "
            "(:null_row_key, :unicode_row_key) "
            f"ORDER BY {dialect_adapter.quote(key_column)}"
        )
        return await executor.execute_split_query(
            sql, {**params, "null_row_key": null_key, "unicode_row_key": unicode_key}, 0
        )

    deterministic = await read_tokens("deterministic_hash")
    deterministic_again = await read_tokens("deterministic_hash")
    assert len(deterministic) == 2
    deterministic_by_key = {
        _row_value(row, key_column): _row_value(row, "token_value")
        for row in deterministic
    }
    repeated_by_key = {
        _row_value(row, key_column): _row_value(row, "token_value")
        for row in deterministic_again
    }
    assert deterministic_by_key[null_key] is None
    assert deterministic_by_key[unicode_key]
    assert deterministic_by_key[unicode_key] != raw_value
    assert deterministic_by_key[unicode_key] == repeated_by_key[unicode_key]

    random_values = await read_tokens("random_token")
    random_values_again = await read_tokens("random_token")
    assert len(random_values) == 2
    random_by_key = {
        _row_value(row, key_column): _row_value(row, "token_value")
        for row in random_values
    }
    random_again_by_key = {
        _row_value(row, key_column): _row_value(row, "token_value")
        for row in random_values_again
    }
    assert random_by_key[null_key] is None
    assert random_by_key[unicode_key]
    assert random_by_key[unicode_key] != raw_value
    assert random_by_key[unicode_key] != random_again_by_key[unicode_key]
    await executor.dispose_engines()
