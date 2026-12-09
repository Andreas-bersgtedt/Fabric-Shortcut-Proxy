"""Phase 3 — source database -> landing-zone orchestration tests.

Seeds a real SQLite source, reflects its schema through the same executor the read
path uses, reads its rows, and publishes an initial load into a local landing zone.
No mocks: the query, reflection, and Parquet write all run for real.
"""
from __future__ import annotations

import os
import pathlib

os.environ.setdefault("DB_URL", "sqlite+aiosqlite:///:memory:")

import pyarrow.parquet as pq
import pytest
from sqlalchemy import create_engine, text

from fabric_shortcut_proxy import config
import fabric_shortcut_proxy.db.executor as executor
from fabric_shortcut_proxy.config import ColumnDef, ColumnTransform
from fabric_shortcut_proxy.open_mirror import target_from_dict
from fabric_shortcut_proxy.open_mirror.source import (
    _select_all_sql,
    _control_columns,
    _configured_columns,
    _render_projection,
    _validate_projection_strategy,
    publish_initial_load,
    publish_target_initial_load,
)
from fabric_shortcut_proxy.open_mirror.state import projection_fingerprint
from fabric_shortcut_proxy.planner.dialects import _MSSQL, _ORACLE, _SQLITE, _TERADATA


def _seed_sqlite(path: pathlib.Path) -> None:
    eng = create_engine(f"sqlite:///{path.as_posix()}")
    with eng.begin() as c:
        c.execute(text("CREATE TABLE sales (id INTEGER PRIMARY KEY, name TEXT, status TEXT)"))
        for i in range(1, 6):
            c.execute(
                text("INSERT INTO sales (id, name, status) VALUES (:i, :n, :s)"),
                {"i": i, "n": f"n{i}", "s": "active"},
            )
    eng.dispose()


@pytest.fixture
async def sqlite_source(tmp_path, monkeypatch):
    db = tmp_path / "src.db"
    _seed_sqlite(db)
    monkeypatch.setattr(config, "DB_URL", f"sqlite+aiosqlite:///{db.as_posix()}", raising=False)
    monkeypatch.setattr(
        config, "OPEN_MIRROR_STATE_DIR", str(tmp_path / "state"), raising=False
    )
    executor._engine = None
    executor._sync_engine = None
    yield tmp_path
    await executor.dispose_engines()


def _target(landing_root: pathlib.Path):
    return target_from_dict({
        "id": "fabric-sales",
        "connection": "default",
        "landing_zone_root": str(landing_root),
        "source_type": "SQL",
        "tables": [{
            "name": "sales", "source_table": "sales", "target_table": "sales",
            "key_column": "id", "schema": "dbo",
        }],
    })


# --- select-all SQL per dialect --------------------------------------------

def test_select_all_sql_per_dialect():
    assert _select_all_sql(_SQLITE, '"id"', '"sales"') == 'SELECT "id" FROM "sales" LIMIT :max_rows'
    assert _select_all_sql(_MSSQL, "[id]", "[sales]") == "SELECT TOP (:max_rows) [id] FROM [sales]"
    assert "FETCH FIRST :max_rows ROWS ONLY" in _select_all_sql(_ORACLE, '"id"', '"sales"')
    assert "QUALIFY ROW_NUMBER()" in _select_all_sql(_TERADATA, '"id"', '"sales"')


def test_open_mirror_columns_reuse_tokenization_projection(monkeypatch):
    monkeypatch.setenv("FSP_TOKENIZATION_KEY_CUSTOMER_PII_V1", "secret-value")
    columns = [
        ColumnDef(field_id=1, name="id", iceberg_type="long", nullable=False),
        ColumnDef(
            field_id=2,
            name="email_token",
            source="email",
            iceberg_type="string",
            transform=ColumnTransform(
                kind="deterministic_hash",
                key_ref="customer-pii-v1",
                domain="customer-email",
                normalization="trim_lower",
            ),
        ),
    ]

    projected, params = _render_projection(_MSSQL, columns)

    assert "HASHBYTES('SHA2_256'" in projected
    assert "[email_token]" in projected
    assert "secret-value" not in projected
    assert params["fsp_token_key_om_2"] == "secret-value"
    assert params["fsp_token_domain_om_2"] == "customer-email"


def test_omitted_watermark_uses_private_control_alias(tmp_path):
    target = target_from_dict({
        "id": "fabric-sales",
        "connection": "default",
        "landing_zone_root": str(tmp_path),
        "tables": [{
            "name": "sales",
            "source_table": "sales",
            "target_table": "sales",
            "key_column": "id",
            "watermark_column": "ModifiedDate",
            "mode": "watermark",
            "columns": [{"field_id": 1, "name": "id", "type": "long", "nullable": False}],
        }],
    })
    reflected = [
        ColumnDef(field_id=1, name="id", iceberg_type="long", nullable=False),
        ColumnDef(field_id=2, name="ModifiedDate", iceberg_type="timestamp"),
    ]
    published = _configured_columns(target.tables[0], reflected)
    internal, aliases = _control_columns(target.tables[0], reflected, published)
    projected, _ = _render_projection(_MSSQL, published, internal)

    assert aliases == {"ModifiedDate": "__om_control_0"}
    assert "[ModifiedDate] AS [__om_control_0]" in projected
    assert "ModifiedDate" not in [column.name for column in published]


def test_projection_fingerprint_changes_when_token_key_rotates(monkeypatch):
    columns = [
        ColumnDef(field_id=1, name="id", iceberg_type="long", nullable=False),
        ColumnDef(
            field_id=2,
            name="email_token",
            source="email",
            iceberg_type="string",
            transform=ColumnTransform(
                kind="deterministic_hash",
                key_ref="customer-pii-v1",
            ),
        ),
    ]
    monkeypatch.setenv("FSP_TOKENIZATION_KEY_CUSTOMER_PII_V1", "first-key")
    first = projection_fingerprint(columns)
    monkeypatch.setenv("FSP_TOKENIZATION_KEY_CUSTOMER_PII_V1", "second-key")
    second = projection_fingerprint(columns)

    assert first != second
    assert "first-key" not in first and "second-key" not in second


def test_open_mirror_columns_require_pass_through_control_columns(tmp_path):
    with pytest.raises(ValueError, match="control column 'id' must be pass-through"):
        target_from_dict({
            "id": "fabric-sales",
            "connection": "default",
            "landing_zone_root": str(tmp_path),
            "tables": [{
                "name": "sales",
                "source_table": "sales",
                "target_table": "sales",
                "key_column": "id",
                "columns": [{
                    "field_id": 1,
                    "name": "id_token",
                    "source": "id",
                    "type": "string",
                    "transform": {
                        "kind": "deterministic_hash",
                        "key_ref": "customer-pii-v1",
                    },
                }],
            }],
        })


def test_open_mirror_random_tokens_are_allowed_with_prepared_recovery():
    columns = [
        ColumnDef(field_id=1, name="id", iceberg_type="long", nullable=False),
        ColumnDef(
            field_id=2,
            name="note_token",
            source="note",
            iceberg_type="string",
            transform=ColumnTransform(kind="random_token"),
        ),
    ]

    _validate_projection_strategy(columns, "snapshot")


# --- end-to-end publish from a live source ---------------------------------

async def test_publish_initial_load_from_source(sqlite_source):
    landing = sqlite_source / "lz"
    target = _target(landing)

    result = await publish_initial_load(target, target.tables[0])

    assert result.rows == 5
    assert result.path == "dbo.schema/sales/00000000000000000001.parquet"
    assert [c.name for c in result.columns] == ["id", "name", "status"]

    data_path = landing / "dbo.schema" / "sales" / "00000000000000000001.parquet"
    table = pq.read_table(data_path)
    assert table.num_rows == 5
    assert table.column("id").to_pylist() == [1, 2, 3, 4, 5]
    assert "__rowMarker__" not in table.schema.names

    meta_path = landing / "dbo.schema" / "sales" / "_metadata.json"
    assert meta_path.exists()
    partner_path = landing / "_partnerEvents.json"
    assert partner_path.exists()


async def test_publish_segment_policies_persists_only_protected_outputs(sqlite_source, monkeypatch):
    from fabric_shortcut_proxy.tokenization.policy import (
        TokenizationPolicy,
        TokenizationPolicyRegistry,
        save_registry,
    )

    raw = "1234567890123456"
    eng = create_engine(f"sqlite:///{(sqlite_source / 'src.db').as_posix()}")
    with eng.begin() as connection:
        connection.execute(text("UPDATE sales SET name = :identifier"), {"identifier": raw})
    eng.dispose()
    path = sqlite_source / "policies.json"
    monkeypatch.setenv("TOKENIZATION_POLICY_FILE", str(path))
    monkeypatch.setenv("FSP_TOKENIZATION_KEY_EXAMPLE_V1", "synthetic-test-key")
    policies = [
        TokenizationPolicy.from_dict({
            "policy_id": "display", "kind": "static_mask", "visible_suffix": 4,
        }),
        TokenizationPolicy.from_dict({
            "policy_id": "prefix", "kind": "partial_token", "key_ref": "example-v1",
            "segment_drop_suffix": 4,
        }),
    ]
    save_registry(str(path), TokenizationPolicyRegistry(policies))
    landing = sqlite_source / "protected"
    target = target_from_dict({
        "id": "protected-sales", "landing_zone_root": str(landing),
        "tables": [{
            "name": "sales", "source_table": "sales", "key_column": "id",
            "columns": [
                {"field_id": 1, "name": "id", "type": "long", "nullable": False},
                *[
                    {"field_id": index, "name": policy.policy_id, "source": "name", "type": "string",
                     "tokenization": {"action": policy.kind, "policy_id": policy.policy_id}}
                    for index, policy in enumerate(policies, start=2)
                ],
            ],
        }],
    })
    monkeypatch.setattr(config, "TOKENIZATION_FALLBACK", "none")
    with pytest.raises(ValueError, match="explicit Arrow fallback"):
        await publish_initial_load(target, target.tables[0])
    assert not list(landing.rglob("*.parquet"))
    monkeypatch.setattr(config, "TOKENIZATION_FALLBACK", "arrow")
    result = await publish_initial_load(target, target.tables[0])
    output = pq.read_table(landing / result.path)
    assert output.column_names == ["id", "display", "prefix"]
    assert output["display"].to_pylist() == ["************3456"] * 5
    assert output["prefix"].to_pylist() == [
        policies[1].apply_segment(raw, key="synthetic-test-key"),
    ] * 5
    assert all(raw[:12].encode() not in file.read_bytes() for file in landing.rglob("*") if file.is_file())


async def test_publish_respects_max_rows(sqlite_source):
    landing = sqlite_source / "lz"
    target = _target(landing)

    result = await publish_initial_load(target, target.tables[0], max_rows=2)
    assert result.rows == 2

    table = pq.read_table(landing / "dbo.schema" / "sales" / "00000000000000000001.parquet")
    assert table.num_rows == 2


async def test_publish_target_initial_load_iterates_tables(sqlite_source):
    landing = sqlite_source / "lz"
    target = _target(landing)

    results = await publish_target_initial_load(target)
    assert len(results) == 1
    assert results[0].rows == 5
