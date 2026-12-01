"""Real-environment integration smoke tests for Oracle + Databricks.

The live tests are skipped unless the required environment variables are
present. They exercise end-to-end connectivity + reflection + query execution
against real services. The DBAPI row compatibility regression runs offline.

Run manually:
  .\\.venv\\Scripts\\python.exe -m pytest tests/test_integration_oracle_databricks.py -q
"""
from __future__ import annotations

import os

import pytest

from fabric_shortcut_proxy import config
from fabric_shortcut_proxy.db.reflect import build_url, SchemaReflector
import fabric_shortcut_proxy.db.executor as executor


def _has_required(prefix: str, required: list[str]) -> bool:
    return all(os.environ.get(f"{prefix}_{k}") for k in required)


def _oracle_conn() -> dict:
    return {
        "dialect": "oracle",
        "host": os.environ.get("ORACLE_HOST"),
        "port": int(os.environ["ORACLE_PORT"]) if os.environ.get("ORACLE_PORT") else None,
        "database": os.environ.get("ORACLE_DATABASE") or os.environ.get("ORACLE_SERVICE"),
        "username": os.environ.get("ORACLE_USERNAME"),
        "password": os.environ.get("ORACLE_PASSWORD"),
    }


def _databricks_conn() -> dict:
    return {
        "dialect": "databricks",
        "host": os.environ.get("DATABRICKS_HOST"),
        "port": int(os.environ["DATABRICKS_PORT"]) if os.environ.get("DATABRICKS_PORT") else None,
        "username": "token",
        "password": os.environ.get("DATABRICKS_TOKEN"),
        "query": {
            "http_path": os.environ.get("DATABRICKS_HTTP_PATH"),
            **({"catalog": os.environ.get("DATABRICKS_CATALOG")} if os.environ.get("DATABRICKS_CATALOG") else {}),
            **({"schema": os.environ.get("DATABRICKS_SCHEMA")} if os.environ.get("DATABRICKS_SCHEMA") else {}),
        },
    }


async def _assert_reflection_smoke(conn: dict) -> None:
    url = build_url(**conn)
    async with SchemaReflector(url) as ref:
        # Any successful response proves connectivity + inspector wiring.
        _ = await ref.server_version()
        tables = await ref.list_tables()
        assert isinstance(tables, list)

        smoke_table = os.environ.get("INTEGRATION_SMOKE_TABLE")
        if smoke_table:
            schema, _, name = smoke_table.rpartition(".")
            assert any(
                item["name"].casefold() == name.casefold()
                and (not schema or (item["schema"] or "").casefold() == schema.casefold())
                for item in tables
            )
            cols = await ref.columns(smoke_table)
            assert cols


async def _assert_query_smoke(db_url: str, sql: str) -> None:
    old_url = config.DB_URL
    config.DB_URL = db_url
    executor._engine = None
    executor._sync_engine = None
    try:
        v = await executor.execute_scalar(sql)
        assert int(v) == 1
    finally:
        await executor.dispose_engines()
        config.DB_URL = old_url


def test_databricks_dbapi_rows_are_accepted_by_sqlalchemy():
    import sqlite3

    from databricks.sql.types import Row
    from sqlalchemy import create_engine, text

    def connect():
        connection = sqlite3.connect(":memory:")
        connection.row_factory = lambda cursor, row: Row(
            *(column[0] for column in cursor.description)
        )(*row)
        return connection

    engine = create_engine("sqlite://", creator=connect)
    try:
        with engine.connect() as connection:
            assert connection.execute(text("SELECT 1 AS value")).all() == [(1,)]
    finally:
        engine.dispose()


@pytest.mark.asyncio
async def test_oracle_reflection_and_query_smoke():
    if not _has_required("ORACLE", ["HOST", "DATABASE", "USERNAME", "PASSWORD"]):
        pytest.skip("Oracle integration env vars not configured.")

    conn = _oracle_conn()
    await _assert_reflection_smoke(conn)
    url = build_url(**conn)
    await _assert_query_smoke(url.render_as_string(hide_password=False), "SELECT 1 FROM dual")


@pytest.mark.asyncio
async def test_databricks_reflection_and_query_smoke():
    if not _has_required("DATABRICKS", ["HOST", "TOKEN", "HTTP_PATH"]):
        pytest.skip("Databricks integration env vars not configured.")

    conn = _databricks_conn()
    await _assert_reflection_smoke(conn)
    url = build_url(**conn)
    await _assert_query_smoke(url.render_as_string(hide_password=False), "SELECT 1")
