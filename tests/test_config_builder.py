"""
Config Builder tests (M1 API + reflection helpers).

The router is exercised in isolation (its own FastAPI app) against a temp SQLite
DB, so it does not depend on main.py's ENABLE_CONFIG_BUILDER mount order.
"""
from __future__ import annotations

import json
import pathlib
from types import SimpleNamespace

import pytest
import httpx
from fastapi import FastAPI
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

import fabric_shortcut_proxy.db.reflect as reflect
from fabric_shortcut_proxy.db.reflect import build_url, detect_key_column, UnsupportedDialect
from fabric_shortcut_proxy.configbuilder.router import _clean_error, _conn_fields, _connection_form_fields
from fabric_shortcut_proxy.configbuilder.router import router as cb_router

_DB = pathlib.Path(__file__).parent / "test_cfgbuilder.db"


# ---------------------------------------------------------------------------
# Pure helpers
# ---------------------------------------------------------------------------

def test_manager_fleet_probe_runs_only_after_session_authentication():
    html = (
        pathlib.Path(__file__).parents[1]
        / "src"
        / "fabric_shortcut_proxy"
        / "configbuilder"
        / "index.html"
    ).read_text(encoding="utf-8")
    call_sites = [line.strip() for line in html.splitlines() if "loadManagerFleet();" in line]
    assert call_sites == ["await loadManagerFleet();"]
    assert '<body class="auth-pending">' in html
    assert "body.auth-locked > .tab-content" in html
    assert "policyAdminToken" not in html
    assert "userAdminToken" not in html
    assert '<select id="policyKeyRef">' in html
    assert '<input id="policyKeyRef"' not in html
    assert "renderPolicyKeyReferences();" in html
    assert '$("policyKind").onchange=renderPolicyKeyReferences;' in html


def test_settings_search_matches_environment_variable_names():
    html = (
        pathlib.Path(__file__).parents[1]
        / "src"
        / "fabric_shortcut_proxy"
        / "configbuilder"
        / "index.html"
    ).read_text(encoding="utf-8")
    env_search = '(s.env||"").toLowerCase().includes(q)'
    assert html.count(env_search) == 2


def test_build_url_postgres_defaults_and_encoding():
    url = build_url(dialect="postgresql", host="h", database="db",
                    username="u", password="p@ss:w/rd")
    s = url.render_as_string(hide_password=False)
    assert s.startswith("postgresql+asyncpg://u:")
    assert "@h:5432/db" in s            # default port applied, host present


def test_build_url_mssql_adds_driver_and_cert():
    url = build_url(dialect="mssql", host="h", database="db", username="u", password="p")
    s = url.render_as_string(hide_password=False)
    assert s.startswith("mssql+aioodbc://")
    assert "ODBC" in s and "Driver" in s
    assert "TrustServerCertificate" in s


def test_connection_form_fields_restore_non_secret_mssql_settings():
    url = build_url(
        dialect="mssql",
        host="sql.example.com",
        port=1444,
        database="sales",
        username="reader",
        driver="ODBC Driver 18 for SQL Server",
        trust_cert=True,
    )

    fields = _connection_form_fields(
        "warehouse", url.render_as_string(hide_password=False)
    )

    assert fields == {
        "id": "warehouse",
        "dialect": "mssql",
        "host": "sql.example.com",
        "port": "1444",
        "database": "sales",
        "username": "reader",
        "password": "",
        "driver": "ODBC Driver 18 for SQL Server",
        "trust_cert": True,
        "token": "",
        "http_path": "",
        "catalog": "",
        "schema": "",
        "location": "",
        "auth_method": "sql",
        "client_id": "",
        "client_secret": "",
    }


def test_connection_form_fields_restore_mssql_auth_mode_without_secret():
    from sqlalchemy.engine import URL

    url = URL.create(
        "mssql+aioodbc",
        host="sql.example.com",
        database="sales",
        username="application-id",
        query={"Authentication": "ActiveDirectoryServicePrincipal"},
    )

    fields = _connection_form_fields(
        "warehouse", url.render_as_string(hide_password=False)
    )

    assert fields["auth_method"] == "spn"
    assert fields["client_id"] == "application-id"
    assert fields["client_secret"] == ""
    assert fields["username"] == ""


def test_build_url_mssql_prefers_installed_driver(monkeypatch):
    monkeypatch.setattr(reflect, "_installed_sql_server_odbc_drivers",
                        lambda: ["ODBC Driver 17 for SQL Server"])
    url = build_url(dialect="mssql", host="h", database="db", username="u", password="p")
    assert url.query["driver"] == "ODBC Driver 17 for SQL Server"


# --- issue #19: SQL Server SPN + Windows auth --------------------------------

def test_build_url_mssql_sql_auth_unchanged():
    # Explicit auth_method="sql" is the default path: username/password, no auth keyword.
    url = build_url(dialect="mssql", host="h", database="db",
                    username="u", password="p", auth_method="sql")
    assert url.username == "u" and url.password == "p"
    assert "Authentication" not in url.query and "Trusted_Connection" not in url.query


def test_build_url_mssql_windows_auth():
    url = build_url(dialect="mssql", host="h", database="db", auth_method="windows")
    # Integrated Security: no UID/PWD, Trusted_Connection set.
    assert url.username is None and url.password is None
    assert url.query["Trusted_Connection"] == "yes"


def test_build_url_mssql_windows_ignores_any_credentials():
    url = build_url(dialect="mssql", host="h", database="db",
                    username="stray", password="stray", auth_method="windows")
    assert url.username is None and url.password is None
    assert url.query["Trusted_Connection"] == "yes"


def test_build_url_mssql_spn_auth():
    url = build_url(dialect="mssql", host="h", database="db", auth_method="spn",
                    client_id="app-guid", client_secret="sekret")
    assert url.username == "app-guid" and url.password == "sekret"
    assert url.query["Authentication"] == "ActiveDirectoryServicePrincipal"
    assert url.query["Encrypt"] == "yes"


def test_build_url_mssql_spn_requires_client_id_and_secret():
    with pytest.raises(ValueError, match="service-principal"):
        build_url(dialect="mssql", host="h", database="db", auth_method="spn",
                  client_id="app-guid")   # secret missing


def test_build_url_mssql_unknown_auth_method_errors():
    with pytest.raises(ValueError, match="auth method"):
        build_url(dialect="mssql", host="h", database="db", auth_method="nope")


def test_build_url_non_mssql_rejects_non_sql_auth_method():
    with pytest.raises(ValueError, match="only supported for SQL Server"):
        build_url(dialect="postgresql", host="h", database="db", auth_method="windows")


def test_conn_fields_passes_auth_mode_and_spn_creds():
    out = _conn_fields({"dialect": "mssql", "host": "h", "database": "db",
                        "auth_method": "SPN", "client_id": "app", "client_secret": "s"})
    assert out["auth_method"] == "spn"
    assert out["client_id"] == "app" and out["client_secret"] == "s"


def test_conn_fields_defaults_auth_method_to_sql():
    out = _conn_fields({"dialect": "mssql", "host": "h", "database": "db",
                        "username": "u", "password": "p"})
    assert out["auth_method"] == "sql"
    assert out["client_id"] is None and out["client_secret"] is None


# --- issue #19: reuse the proxy's Entra identity (Key Vault SPN/MI/default) ---

def test_build_url_mssql_managed_identity():
    url = build_url(dialect="mssql", host="h", database="db",
                    auth_method="managed_identity", client_id="mi-client")
    assert url.query["Authentication"] == "ActiveDirectoryManagedIdentity"
    assert url.username == "mi-client" and url.password is None
    assert url.query["Encrypt"] == "yes"


def test_build_url_mssql_default_identity():
    url = build_url(dialect="mssql", host="h", database="db", auth_method="default")
    assert url.query["Authentication"] == "ActiveDirectoryDefault"
    assert url.password is None


def test_conn_fields_entra_proxy_reuses_service_principal(monkeypatch):
    from fabric_shortcut_proxy import config
    monkeypatch.setattr(config, "AUTH_MODE", "service_principal", raising=False)
    monkeypatch.setattr(config, "AZURE_CLIENT_ID", "proxy-app-id", raising=False)
    monkeypatch.setenv("AZURE_CLIENT_SECRET", "proxy-secret")
    out = _conn_fields({"dialect": "mssql", "host": "h", "database": "db",
                        "auth_method": "entra_proxy"})
    assert out["auth_method"] == "spn"
    assert out["client_id"] == "proxy-app-id" and out["client_secret"] == "proxy-secret"
    url = build_url(**out)
    assert url.query["Authentication"] == "ActiveDirectoryServicePrincipal"
    assert url.username == "proxy-app-id" and url.password == "proxy-secret"


def test_conn_fields_entra_proxy_managed_identity(monkeypatch):
    from fabric_shortcut_proxy import config
    monkeypatch.setattr(config, "AUTH_MODE", "managed_identity", raising=False)
    monkeypatch.setattr(config, "AZURE_CLIENT_ID", "mi-client", raising=False)
    out = _conn_fields({"dialect": "mssql", "host": "h", "database": "db",
                        "auth_method": "entra_proxy"})
    assert out["auth_method"] == "managed_identity"
    assert build_url(**out).query["Authentication"] == "ActiveDirectoryManagedIdentity"


def test_conn_fields_entra_proxy_default(monkeypatch):
    from fabric_shortcut_proxy import config
    monkeypatch.setattr(config, "AUTH_MODE", "default", raising=False)
    monkeypatch.setattr(config, "AZURE_CLIENT_ID", "", raising=False)
    out = _conn_fields({"dialect": "mssql", "host": "h", "database": "db",
                        "auth_method": "entra_proxy"})
    assert out["auth_method"] == "default"
    assert build_url(**out).query["Authentication"] == "ActiveDirectoryDefault"


def test_conn_fields_entra_proxy_sp_missing_secret_errors(monkeypatch):
    from fabric_shortcut_proxy import config
    monkeypatch.setattr(config, "AUTH_MODE", "service_principal", raising=False)
    monkeypatch.setattr(config, "AZURE_CLIENT_ID", "proxy-app-id", raising=False)
    monkeypatch.delenv("AZURE_CLIENT_SECRET", raising=False)
    with pytest.raises(ValueError, match="service principal"):
        _conn_fields({"dialect": "mssql", "host": "h", "database": "db",
                      "auth_method": "entra_proxy"})


def test_clean_error_im002_adds_driver_hint(monkeypatch):
    monkeypatch.setattr(
        "fabric_shortcut_proxy.configbuilder.router._installed_sql_server_odbc_drivers",
        lambda: ["ODBC Driver 17 for SQL Server"],
    )
    err = Exception(
        "(pyodbc.InterfaceError) ('IM002', '[IM002] [Microsoft][ODBC Driver Manager] "
        "Data source name not found and no default driver specified (0) (SQLDriverConnect)')"
    )
    msg = _clean_error(err)
    assert "Hint:" in msg
    assert "ODBC Driver 17 for SQL Server" in msg


def test_build_url_oracle_defaults_port():
    url = build_url(dialect="oracle", host="orcl-host", database="ORCLPDB1",
                    username="u", password="p")
    s = url.render_as_string(hide_password=False)
    assert s.startswith("oracle+oracledb://u:")
    assert "@orcl-host:1521?service_name=ORCLPDB1" in s
    assert url.query["service_name"] == "ORCLPDB1"
    assert url.database is None


def test_build_url_oracle_explicit_sid_is_preserved():
    url = build_url(
        dialect="oracle",
        host="orcl-host",
        database="ORCL",
        query={"sid": "ORCL"},
    )
    assert url.database is None
    assert url.query["sid"] == "ORCL"
    assert "service_name" not in url.query


def test_build_url_oracle_rejects_sid_and_service_name_together():
    with pytest.raises(ValueError, match="both sid and service_name"):
        build_url(
            dialect="oracle",
            host="orcl-host",
            query={"sid": "ORCL", "service_name": "ORCLPDB1"},
        )


def test_build_url_databricks_with_http_path():
    url = build_url(
        dialect="databricks",
        host="dbc.example.com",
        username="token",
        password="dapi-example",
        query={"http_path": "/sql/1.0/warehouses/abc"},
    )
    s = url.render_as_string(hide_password=False)
    assert s.startswith("databricks://token:")
    assert "@dbc.example.com:443" in s
    assert "http_path=%2Fsql%2F1.0%2Fwarehouses%2Fabc" in s


def test_build_url_bigquery_adc_and_location():
    url = build_url(
        dialect="bigquery",
        host="gcp-project",
        database="analytics",
        auth_method="adc",
        query={"location": "europe-west4"},
    )
    assert url.drivername == "bigquery"
    assert url.host == "gcp-project"
    assert url.database == "analytics"
    assert url.query["location"] == "europe-west4"
    assert url.username is None and url.password is None


def test_build_url_bigquery_rejects_missing_project_and_credentials():
    with pytest.raises(ValueError, match="GCP project"):
        build_url(dialect="bigquery", database="analytics")
    with pytest.raises(ValueError, match="default dataset"):
        build_url(dialect="bigquery", host="gcp-project")
    with pytest.raises(ValueError, match="ADC/workload identity"):
        build_url(
            dialect="bigquery",
            host="gcp-project",
            database="analytics",
            username="service-account",
            password="secret",
        )


def test_connection_form_fields_restore_bigquery_location():
    url = build_url(
        dialect="bigquery",
        host="gcp-project",
        database="analytics",
        auth_method="adc",
        query={"location": "US"},
    )
    fields = _connection_form_fields(
        "bigquery-source", url.render_as_string(hide_password=False)
    )
    assert fields["dialect"] == "bigquery"
    assert fields["host"] == "gcp-project"
    assert fields["database"] == "analytics"
    assert fields["location"] == "US"
    assert fields["auth_method"] == "adc"
    assert fields["username"] == ""
    assert fields["password"] == ""


def test_build_url_redshift_defaults_port():
    url = build_url(dialect="redshift", host="rs-host", database="analytics",
                    username="u", password="p")
    s = url.render_as_string(hide_password=False)
    assert s.startswith("redshift+redshift_connector://u:")
    assert "@rs-host:5439/analytics" in s


def test_build_url_teradata_uses_connection_params():
    url = build_url(dialect="teradata", host="td-host", database="dbc",
                    username="u", password="p")
    s = url.render_as_string(hide_password=False)
    assert s.startswith("teradatasql://u:")
    assert "@td-host" in s
    # database + port travel as driver connection params, not URL path/port.
    assert url.query["database"] == "dbc"
    assert url.query["dbs_port"] == "1025"
    assert url.database is None
    assert url.port is None


def test_build_url_impala_defaults_port():
    url = build_url(dialect="impala", host="impala-host", database="default",
                    username="u", password="p")
    s = url.render_as_string(hide_password=False)
    assert s.startswith("impala://u:")
    assert "@impala-host:21050/default" in s


def test_build_url_rejects_unknown_dialect():
    with pytest.raises(UnsupportedDialect):
        build_url(dialect="not-a-real-dialect", host="h", database="db")


def test_detect_key_column():
    cols = [{"name": "id", "type": "long", "nullable": False},
            {"name": "n", "type": "string", "nullable": True}]
    key, ints = detect_key_column(cols, ["id"])
    assert key == "id" and ints == ["id"]

    cols2 = [{"name": "a", "type": "string", "nullable": False},
             {"name": "b", "type": "int", "nullable": False}]
    key2, ints2 = detect_key_column(cols2, [])
    assert key2 == "b" and ints2 == ["b"]

    key3, ints3 = detect_key_column([{"name": "s", "type": "string", "nullable": False}], [])
    assert key3 is None and ints3 == []


# ---------------------------------------------------------------------------
# API (isolated app + temp SQLite)
# ---------------------------------------------------------------------------

@pytest.fixture(scope="module")
def app():
    a = FastAPI()
    a.include_router(cb_router)
    return a


@pytest.fixture(scope="module")
async def db_path():
    url = f"sqlite+aiosqlite:///{_DB.as_posix()}"
    eng = create_async_engine(url)
    async with eng.begin() as conn:
        await conn.execute(text("DROP TABLE IF EXISTS gadgets"))
        await conn.execute(text(
            "CREATE TABLE gadgets (gadget_id INTEGER PRIMARY KEY, label TEXT, price REAL)"
        ))
        await conn.execute(text("INSERT INTO gadgets VALUES (1,'a',1.0),(2,'b',2.0),(3,'c',3.0)"))
    await eng.dispose()
    yield _DB.as_posix()
    if _DB.exists():
        _DB.unlink(missing_ok=True)


def _client(app):
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t")


async def test_index_serves_html(app):
    async with _client(app) as c:
        r = await c.get("/_config/")
    assert 'fetch("/_config/api/connections/"+encodeURIComponent(id)' in r.text
    assert r.status_code == 200
    assert "Config Builder" in r.text
    assert "column policies" in r.text
    assert 'kind:"deterministic_hash"' in r.text
    assert 'kind:"random_token"' in r.text
    assert 'column.policy!=="remove"' in r.text
    assert 'const splitKey = entry.columns.find(column=>column.source===entry.key_column);' in r.text
    assert 'if(splitKey && splitKey.policy!=="keep")' in r.text
    assert '!kept.some(column=>column.source===entry.key_column)' not in r.text
    assert '["mssql", "postgresql", "postgres", "oracle", "databricks"]' in r.text
    assert 'id="materializeMode"' in r.text
    assert 'data-tab="sources"' in r.text
    assert 'id="btnAddTable"' in r.text
    assert 'id="tableSource"' in r.text
    assert 'data-tab="storage"' not in r.text
    assert 'id="includePassword"' not in r.text
    assert 'id="preview"' not in r.text
    assert 'id="btnDownload"' not in r.text
    assert 'id="btnCopy"' not in r.text
    assert 'disabled${currentReference?"":" selected"}' in r.text
    assert 'box.querySelectorAll(".om-policy-central")' in r.text
    assert 'if(await applyTables({removing:true})) return;' in r.text


async def test_apply_empty_tables_persists_and_updates_bootstrap(app, tmp_path, monkeypatch):
    import fabric_shortcut_proxy.configbuilder.router as router_module

    monkeypatch.chdir(tmp_path)
    router_module._BUILDER_TABLES_OVERRIDE = None
    try:
        async with _client(app) as client:
            applied = await client.post(
                "/_config/api/apply",
                json={"settings": {"tables": []}},
            )
            bootstrap = await client.get("/_config/api/bootstrap")

        assert applied.status_code == 200
        assert json.loads((tmp_path / "config.tables.json").read_text())["tables"] == []
        assert bootstrap.json()["builder"]["tables"] == []
    finally:
        router_module._BUILDER_TABLES_OVERRIDE = None


async def test_delete_connection_persists_and_removes_credential(app, tmp_path, monkeypatch):
    from fabric_shortcut_proxy import config
    import fabric_shortcut_proxy.configbuilder.router as router_module

    class FakeStore:
        deleted = []

        def list_ids(self):
            return ["SaleLT"]

        def get_url(self, connection_id):
            return "postgresql+asyncpg://stored/db"

        def delete(self, connection_id):
            self.deleted.append(connection_id)
            return True

    store = FakeStore()
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(config, "ENABLE_CREDENTIAL_STORE", True)
    monkeypatch.setattr(config, "CONNECTIONS", {
        "SaleLT": SimpleNamespace(db_url="postgresql+asyncpg://stored/db"),
    })
    monkeypatch.setattr(config, "TABLES", [SimpleNamespace(connection_id="SaleLT")])
    monkeypatch.setattr(router_module, "_store", lambda: store)
    monkeypatch.setattr(router_module, "_open_mirror_targets_payload", lambda: [])
    router_module._REMOVED_CONNECTION_IDS.discard("SaleLT")

    try:
        async with _client(app) as client:
            deleted = await client.request(
                "DELETE",
                "/_config/api/connections/SaleLT",
                json={"connections": [], "tables": []},
            )
            bootstrap = await client.get("/_config/api/bootstrap")

        assert deleted.status_code == 200
        assert deleted.json()["credential_removed"] is True
        assert store.deleted == ["SaleLT"]
        assert json.loads((tmp_path / "config.connection.json").read_text())["connections"] == []
        assert json.loads((tmp_path / "config.tables.json").read_text())["tables"] == []
        assert bootstrap.json()["builder"]["connections"] == []
        assert bootstrap.json()["builder"]["tables"] == []
    finally:
        router_module._REMOVED_CONNECTION_IDS.discard("SaleLT")


async def test_delete_connection_rejects_primary_connection(app):
    async with _client(app) as client:
        response = await client.request(
            "DELETE",
            "/_config/api/connections/default",
            json={"connections": [], "tables": []},
        )

    assert response.status_code == 400
    assert "cannot be deleted" in response.json()["error"]


def test_settings_catalog_has_defaults():
    from fabric_shortcut_proxy import config
    cat = config.settings_catalog()
    m = {s["key"]: s for s in cat}
    # A representative spread of settings with their built-in defaults.
    assert m["num_splits"]["default"] == 8
    assert m["pin_materialized_splits"]["default"] is True
    assert m["materialize_mode"]["default"] == "eager"
    assert m["materialize_mode"]["choices"] == ["eager", "lazy", "virtual"]
    assert m["auto_refresh"]["default"] is False
    assert m["refresh_ttl_seconds"]["default"] == 1200
    # Secrets are flagged (so the builder never prefills their value).
    assert m["db_url"]["secret"] is True
    # Every entry carries the fields the UI needs.
    for s in cat:
        assert {"key", "env", "type", "default", "category", "help", "secret"} <= set(s)


async def test_settings_api(app):
    async with _client(app) as c:
        r = await c.get("/_config/api/settings")
    assert r.status_code == 200
    keys = {s["key"] for s in r.json()["settings"]}
    assert {"num_splits", "pin_materialized_splits", "auto_refresh", "require_sigv4"} <= keys


async def test_tokenization_key_references_hide_values(app, monkeypatch):
    monkeypatch.setenv("FSP_TOKENIZATION_KEY_CUSTOMER_PII_V1", "super-secret-value")
    monkeypatch.setenv("FSP_TOKENIZATION_KEY_ORDER_HASH", "another-secret")
    monkeypatch.setenv("FSP_TOKENIZATION_KEY_EMPTY", "")

    async with _client(app) as client:
        response = await client.get("/_config/api/tokenization-key-references")

    assert response.status_code == 200
    assert response.json() == {
        "ok": True,
        "references": ["customer-pii-v1", "order-hash"],
    }
    assert "super-secret-value" not in response.text
    assert "another-secret" not in response.text


async def test_reidentification_mapping_status_is_metadata_only(app, monkeypatch, tmp_path):
    import fabric_shortcut_proxy.configbuilder.router as router_module

    monkeypatch.setenv("FSP_CONFIG_DIR", str(tmp_path))
    monkeypatch.setattr(router_module, "_check_security_permission", lambda *_: None)
    async with _client(app) as client:
        response = await client.get("/_config/api/reidentification/mappings")

    assert response.status_code == 200
    payload = response.json()
    assert payload["ok"] is True
    assert payload["mappings"] == []
    assert payload["required_role"] == "auditor"
    assert payload["restart_required"] is True
    assert "path" not in payload
    assert "token" not in json.dumps(payload).lower()
    assert "value" not in json.dumps(payload).lower()


async def test_bootstrap_api_prefills_running_builder_config(app):
    async with _client(app) as c:
        r = await c.get("/_config/api/bootstrap")
    assert r.status_code == 200
    b = r.json()["builder"]
    assert isinstance(b.get("bucket"), str)
    assert isinstance(b.get("num_splits"), int)
    assert b.get("table_format") in ("iceberg", "delta")
    assert b.get("materialize_mode") in ("eager", "lazy")
    assert isinstance(b.get("tables"), list)
    assert isinstance(b.get("flavor"), str)
    assert b["default_connection_fields"]["password"] == ""
    assert b["default_connection_fields"]["client_secret"] == ""


async def test_bootstrap_api_preserves_column_policies(app, monkeypatch):
    from fabric_shortcut_proxy import config

    table = config.TableDef(
        name="customers_safe",
        source_table="dbo.customers",
        key_column="customer_id",
        schema=[
            config.ColumnDef(1, "customer_id", "long", nullable=False),
            config.ColumnDef(
                2,
                "email_token",
                "string",
                source="email",
                transform=config.ColumnTransform(
                    kind="deterministic_hash",
                    key_ref="customer-pii-v1",
                    domain="customer-email",
                    normalization="trim_lower",
                ),
            ),
        ],
    )
    monkeypatch.setattr(config, "TABLES", [table])
    async with _client(app) as c:
        response = await c.get("/_config/api/bootstrap")

    schema = response.json()["builder"]["tables"][0]["schema"]
    assert schema[1] == {
        "field_id": 2,
        "name": "email_token",
        "type": "string",
        "nullable": True,
        "source": "email",
        "transform": {
            "kind": "deterministic_hash",
            "normalization": "trim_lower",
            "key_ref": "customer-pii-v1",
            "domain": "customer-email",
        },
    }
    assert "uat-secret" not in response.text


async def test_connect_lists_tables(app, db_path):
    async with _client(app) as c:
        r = await c.post("/_config/api/connect",
                         json={"dialect": "sqlite", "database": db_path})
    assert r.status_code == 200
    data = r.json()
    assert data["ok"] is True
    assert "gadgets" in [t["name"] for t in data["tables"]]
    assert data["db_url"].startswith("sqlite+aiosqlite")
    assert data["capabilities"]["flavor"] == "sqlite"
    assert data["capabilities"]["execution_mode"] == "async-native"


async def test_connect_bad_dialect(app):
    async with _client(app) as c:
        r = await c.post("/_config/api/connect", json={"dialect": "bad", "database": "x"})
    assert r.status_code == 400
    assert r.json()["ok"] is False


async def test_connect_databricks_requires_http_path(app):
    async with _client(app) as c:
        r = await c.post("/_config/api/connect", json={
            "dialect": "databricks",
            "host": "dbc.example.com",
            "token": "dapi-example",
        })
    assert r.status_code == 400
    assert "http_path" in r.json()["error"]


async def test_connect_databricks_shows_split_and_memory_tradeoffs(app, monkeypatch):
    class FixtureReflector:
        def __init__(self, _url):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            pass

        async def list_tables(self):
            return [{"schema": "fixture", "name": "events", "kind": "table"}]

        async def server_version(self):
            return None

    monkeypatch.setattr("fabric_shortcut_proxy.configbuilder.router.SchemaReflector", FixtureReflector)
    async with _client(app) as client:
        response = await client.post("/_config/api/connect", json={
            "dialect": "databricks",
            "host": "dbc.example.test",
            "token": "test-token",
            "http_path": "/sql/1.0/warehouses/test",
        })

    assert response.status_code == 200
    result = response.json()
    assert result["capabilities"]["requires_explicit_split_key"] is True
    assert result["capabilities"]["supports_primary_key_reflection"] is False
    warnings = " ".join(result["warnings"])
    assert "complete result" in warnings
    assert "split_target_rows" in warnings
    assert "memory remains proportional" in warnings
    assert "unique and non-null" in warnings
    assert "rereading and hashing the full source" in warnings


async def test_inspect_reflects_and_detects_key(app, db_path):
    async with _client(app) as c:
        r = await c.post("/_config/api/inspect", json={
            "connection": {"dialect": "sqlite", "database": db_path},
            "tables": [{"name": "gadgets"}],
        })
    assert r.status_code == 200
    t = r.json()["tables"][0]
    assert t["source_table"] == "gadgets"
    assert t["detected_key"] == "gadget_id"
    assert "gadget_id" in t["integer_keys"]
    assert {c["name"] for c in t["columns"]} == {"gadget_id", "label", "price"}
    assert t["approx_rows"] == 3


@pytest.mark.parametrize(
    "db_url",
    ["databricks://dbc.example", "impala://host:21050/analytics"],
)
async def test_key_metadata_does_not_infer_keys_without_pk_reflection(db_url):
    from fabric_shortcut_proxy.configbuilder.router import _split_key_metadata

    class ReflectionMustNotRun:
        async def primary_key(self, _source_table):
            raise AssertionError("unavailable PK reflection must not be called")

    columns = [
        {"name": "id", "type": "long", "nullable": False},
        {"name": "label", "type": "string", "nullable": True},
    ]
    result = await _split_key_metadata(
        ReflectionMustNotRun(), db_url, "events", columns
    )
    assert result["primary_key"] == []
    assert result["detected_key"] is None
    assert result["integer_keys"] == ["id"]
    assert result["requires_explicit_split_key"] is True
    assert "primary-key reflection is unavailable" in result["split_key_guidance"]


async def test_source_catalog_namespaces_database_and_storage(app, db_path, monkeypatch):
    from fabric_shortcut_proxy import config
    import fabric_shortcut_proxy.storage.mounts as mounts
    from types import SimpleNamespace

    monkeypatch.setattr(config, "DB_URL", f"sqlite+aiosqlite:///{db_path}")
    monkeypatch.setattr(config, "CONNECTIONS", {})
    monkeypatch.setattr(mounts, "MOUNTS", {
        "lake": SimpleNamespace(bucket="lake", backend="local", format="delta", credential="")
    })
    async with _client(app) as client:
        response = await client.get("/_config/api/sources")

    assert response.status_code == 200
    sources = {source["id"]: source for source in response.json()["sources"]}
    assert sources["database:default"]["label"] == "Primary database"
    assert sources["storage:lake"]["format"] == "delta"
    assert "db_url" not in response.text
    assert db_path not in response.text


async def test_saved_source_discovery_and_inspection(app, db_path, monkeypatch):
    from fabric_shortcut_proxy import config

    url = f"sqlite+aiosqlite:///{db_path}"
    monkeypatch.setattr(config, "effective_db_url", lambda connection_id="default": url)
    async with _client(app) as client:
        discovered = await client.post("/_config/api/sources/database:default/discover", json={})
        objects = discovered.json()["objects"]
        gadget = next(item for item in objects if item["name"] == "gadgets")
        inspected = await client.post("/_config/api/sources/database:default/inspect", json={
            "schema": gadget["schema"], "name": gadget["name"],
        })
        rejected = await client.post("/_config/api/sources/database:default/inspect", json={
            "schema": gadget["schema"], "name": "missing",
        })

    assert discovered.status_code == 200
    assert "gadgets" in {item["name"] for item in objects}
    assert inspected.status_code == 200
    metadata = inspected.json()["object"]
    assert metadata["source_table"] == "main.gadgets"
    assert metadata["detected_key"] == "gadget_id"
    assert {column["name"] for column in metadata["columns"]} == {"gadget_id", "label", "price"}
    assert rejected.status_code == 400
    assert "not part of the selected database source" in rejected.json()["error"]


async def test_saved_source_validation_uses_effective_url(app, db_path, monkeypatch):
    from fabric_shortcut_proxy import config

    url = f"sqlite+aiosqlite:///{db_path}"
    monkeypatch.setattr(config, "effective_db_url", lambda connection_id="default": url)
    async with _client(app) as client:
        response = await client.post(
            "/_config/api/sources/database:default/validate", json={}
        )

    assert response.status_code == 200
    payload = response.json()
    assert payload["ok"] is True
    assert "gadgets" in {item["name"] for item in payload["objects"]}
    assert payload["capabilities"]["flavor"] == "sqlite"
    assert db_path not in response.text


async def test_saved_source_validation_rejects_unknown_source(app):
    async with _client(app) as client:
        response = await client.post(
            "/_config/api/sources/database:missing/validate", json={}
        )

    assert response.status_code == 400
    assert "unknown database source" in response.json()["error"]


def test_builder_has_source_and_table_edit_actions():
    html = (
        pathlib.Path(__file__).parents[1]
        / "src"
        / "fabric_shortcut_proxy"
        / "configbuilder"
        / "index.html"
    ).read_text(encoding="utf-8")

    assert 'edit.textContent = "Edit"' in html
    assert 'validate.textContent = c.validating ? "Validating…" : "Validate"' in html
    assert 'editColumns.textContent="Edit columns"' in html
    assert "validateConfiguredTable(entry" in html
    assert "mergeReflectedColumns(entry" in html
    assert "c.saved_source_validated=true;" in html
    assert "c.persisted && c.saved_source_validated && c.db_url_masked" in html
    assert ".filter(c=>c.id!==\"default\" && connectionReadyForTables(c))" in html
    assert '<span class="badge ok">validated</span>' in html
    assert "Passed validation:" in html
    assert "function parquetSafeName(" in html
    assert "normalizeOutputNames(merged)" in html
    assert 'safe=safe.replace(/[^A-Za-z0-9_]+/g,"_")' in html
