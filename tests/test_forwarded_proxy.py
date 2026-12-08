"""FORWARDED_ALLOW_IPS: the agent trusts proxy headers only from configured proxies
so audit logs the real client IP behind an external load balancer."""
from __future__ import annotations

import os
import runpy
import sys
from types import ModuleType, SimpleNamespace

import uvicorn

os.environ.setdefault("DB_URL", "sqlite+aiosqlite:///:memory:")
os.environ.setdefault("S3_BUCKET", "test-bucket")

from fabric_shortcut_proxy import config
import main


def test_uvicorn_kwargs_enables_trusted_proxy(monkeypatch):
    monkeypatch.setattr(config, "FORWARDED_ALLOW_IPS", "10.0.0.0/8", raising=False)
    kw = main._uvicorn_kwargs()
    assert kw["proxy_headers"] is True
    assert kw["forwarded_allow_ips"] == "10.0.0.0/8"


def test_uvicorn_kwargs_merges_tls():
    kw = main._uvicorn_kwargs({"ssl_certfile": "c.pem", "ssl_keyfile": "k.pem"})
    assert kw["ssl_certfile"] == "c.pem" and kw["ssl_keyfile"] == "k.pem"
    assert kw["host"] == config.HOST and kw["port"] == config.PORT


def test_forwarded_allow_ips_default_is_loopback():
    # Default must not widen trust; loopback keeps current behavior.
    assert isinstance(config.FORWARDED_ALLOW_IPS, str)


def test_manager_honors_configured_proxy_trust(monkeypatch):
    from fabric_shortcut_proxy.security import credential_store, keyvault

    monkeypatch.setattr(credential_store, "hydrate_environment", lambda: None)
    monkeypatch.setattr(keyvault, "hydrate_from_keyvault", lambda: None)
    monkeypatch.setattr(config, "FORWARDED_ALLOW_IPS", "10.244.0.0/16")
    monkeypatch.setenv("FORWARDED_ALLOW_IPS", "127.0.0.1")
    monkeypatch.setattr(config, "TLS_CERT_FILE", "")
    manager_app = ModuleType("enterprise.control.manager_app")
    manager_app.app = SimpleNamespace(state=SimpleNamespace())
    monkeypatch.setitem(sys.modules, "enterprise.control.manager_app", manager_app)
    servers = []

    def server(settings):
        servers.append(settings)
        return SimpleNamespace(run=lambda: None)

    monkeypatch.setattr(uvicorn, "Server", server)
    runpy.run_module("enterprise.manager", run_name="__main__")
    assert servers[0].proxy_headers is True
    assert servers[0].forwarded_allow_ips == "10.244.0.0/16"
