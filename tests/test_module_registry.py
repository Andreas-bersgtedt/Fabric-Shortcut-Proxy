import json
import platform

import pytest

import module_registry


def test_required_modules_from_config(monkeypatch, tmp_path):
    monkeypatch.setenv("FSP_CONFIG_DIR", str(tmp_path))
    (tmp_path / "config.connection.json").write_text(
        json.dumps({"connections": [{"id": "pg", "db_url": "postgresql+asyncpg://db"}]}),
        encoding="utf-8",
    )
    (tmp_path / "config.mounts.json").write_text(
        json.dumps({"mounts": [{"bucket": "files", "backend": "azure"}]}),
        encoding="utf-8",
    )
    assert module_registry.required_modules()["postgres"] == "configured PostgreSQL source"
    assert module_registry.required_modules()["azureblob"] == "configured Azure mount"
    if platform.system().lower() in ("linux", "darwin"):
        assert "credentials" in module_registry.required_modules()


def test_module_plan_blocks_required_disable(monkeypatch, tmp_path):
    monkeypatch.setenv("FSP_CONFIG_DIR", str(tmp_path))
    (tmp_path / "config.connection.json").write_text(
        json.dumps({"connections": [{"id": "pg", "db_url": "postgresql+asyncpg://db"}]}),
        encoding="utf-8",
    )
    plan = module_registry.module_plan([])
    expected = ["postgres"]
    if platform.system().lower() in ("linux", "darwin"):
        expected.insert(0, "credentials")
    assert plan["blocked"] == expected


def test_save_desired_profile_is_atomic_and_allowlisted(monkeypatch, tmp_path):
    monkeypatch.setenv("FSP_CONFIG_DIR", str(tmp_path))
    result = module_registry.save_desired_profile(["postgres", "unknown", "postgres"])
    saved = json.loads((tmp_path / "config.modules.json").read_text(encoding="utf-8"))
    assert result["desired"] == ["postgres"]
    assert saved == {"schema_version": 1, "modules": {"desired": ["postgres"]}}


def test_status_reports_installed_and_active(monkeypatch):
    monkeypatch.setattr(module_registry.importlib.metadata, "version", lambda package: "1.0")
    monkeypatch.setattr(module_registry.importlib.util, "find_spec", lambda name: object())
    status = module_registry.module_status()
    postgres = next(row for row in status["modules"] if row["id"] == "postgres")
    assert postgres["installed"] is True
    assert postgres["active"] is True
    assert postgres["effective_enabled"] is True
    assert postgres["restart_required"] is True


def test_status_keeps_reidentification_disabled_until_profile_selected(monkeypatch):
    monkeypatch.setattr(module_registry.importlib.metadata, "version", lambda package: "1.0")
    monkeypatch.setattr(module_registry.importlib.util, "find_spec", lambda name: object())
    status = module_registry.module_status()
    reidentification = next(
        row for row in status["modules"] if row["id"] == "reidentification"
    )
    assert reidentification["active"] is True
    assert reidentification["desired"] is False
    assert reidentification["effective_enabled"] is False


def test_status_ignores_desired_profile_for_missing_package(monkeypatch):
    monkeypatch.setattr(module_registry, "desired_profile", lambda: ["oracle"])
    monkeypatch.setattr(module_registry, "required_modules", lambda: {})
    monkeypatch.setattr(
        module_registry,
        "_installed",
        lambda module: (False, {}),
    )
    monkeypatch.setattr(
        module_registry,
        "_active",
        lambda module, installed: (False, "package missing"),
    )
    status = module_registry.module_status()
    oracle = next(row for row in status["modules"] if row["id"] == "oracle")
    assert oracle["desired"] is True
    assert oracle["installed"] is False
    assert oracle["active"] is False
    assert oracle["effective_enabled"] is False


def test_module_installer_targets_writable_directory():
    import module_installer

    command, packages = module_installer._pip_command(
        ["postgres", "oracle"],
        "/config/module-packages",
    )
    assert "--target" in command
    target = command[command.index("--target") + 1]
    assert target == "/config/module-packages"
    assert "asyncpg" in packages
    assert "oracledb" in packages


@pytest.mark.asyncio
async def test_install_uses_allowlisted_profile(monkeypatch, tmp_path):
    import module_installer

    monkeypatch.setenv("FSP_CONFIG_DIR", str(tmp_path))
    packages_dir = tmp_path / "module-packages"
    monkeypatch.setenv("FSP_MODULE_PACKAGES_DIR", str(packages_dir))
    monkeypatch.setenv("TMPDIR", "/run/fsp-replica-spool")
    calls = []

    class FakeProcess:
        returncode = 0

        async def communicate(self):
            return b"installed", None

    async def fake_create(*command, **kwargs):
        calls.append((command, kwargs))
        return FakeProcess()

    monkeypatch.setattr(module_installer.asyncio, "create_subprocess_exec", fake_create)
    module_installer._TASK = None
    accepted = module_installer.start_install(["postgres", "not-a-package"])
    await module_installer._TASK

    assert accepted["desired"] == ["postgres"]
    assert module_installer.status()["status"] == "succeeded"
    command, options = calls[0]
    assert "--target" in command
    target = command[command.index("--target") + 1]
    assert target == str(packages_dir)
    assert options["env"]["TMPDIR"] == str(packages_dir / ".tmp")
    assert options["env"]["PIP_CACHE_DIR"] == str(packages_dir / ".tmp" / "pip-cache")
    assert "asyncpg" in command
    assert "not-a-package" not in command
