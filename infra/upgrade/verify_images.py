"""Check the exact candidates that will be pushed, without starting services."""

import json
import os
import subprocess
from pathlib import Path


def main():
    expected = os.environ["EXPECTED_VERSION"]
    python_check = """
import importlib, importlib.metadata, json, os
assert importlib.metadata.version('fabric-shortcut-proxy') == os.environ['EXPECTED_VERSION']
assert os.environ['FSP_BUILD_COMMIT'] == os.environ['EXPECTED_COMMIT']
import enterprise.manager
from module_registry import module_status
status = module_status()
assert all(row['installed'] and row['active'] for row in status['modules'])
driver_imports = {
    'sqlite': ('aiosqlite',),
    'postgresql': ('asyncpg',),
    'mssql': ('aioodbc', 'pyodbc'),
    'oracle': ('oracledb',),
    'redshift': ('sqlalchemy_redshift', 'redshift_connector'),
    'teradata': ('teradatasqlalchemy', 'teradatasql'),
    'impala': ('impala',),
    'bigquery': ('sqlalchemy_bigquery', 'google.cloud.bigquery'),
    'databricks': ('databricks.sql', 'databricks.sqlalchemy'),
}
drivers = []
for flavor, imports in driver_imports.items():
    for name in imports:
        importlib.import_module(name)
    drivers.append(flavor)
for name in ('jwt', 'msal', 'boto3', 'google.cloud.storage'):
    importlib.import_module(name)
import pyodbc
assert 'ODBC Driver 18 for SQL Server' in pyodbc.drivers()
from fabric_shortcut_proxy.db.capabilities import capability_matrix
assert set(drivers) <= set(capability_matrix())
print('FSP_CAPABILITIES=' + json.dumps({
    'modules': sorted(row['id'] for row in status['modules'] if row['installed'] and row['active']),
    'drivers': sorted(drivers),
    'profile': os.environ.get('FSP_MODULE_PROFILE', 'default'),
}))
"""
    output = subprocess.check_output([
        "docker", "run", "--rm", "--network", "none",
        "-e", f"EXPECTED_VERSION={expected}", "-e", f"EXPECTED_COMMIT={os.environ['SOURCE_COMMIT']}",
        "fsp-python:release-candidate", "python", "-c", python_check,
    ], text=True)
    cpp = subprocess.check_output(
        ["docker", "run", "--rm", "--network", "none", "fsp-cpp:release-candidate", "--version"],
        text=True,
    ).strip()
    if cpp != f"cpp-{expected}":
        raise ValueError("Built C++ version differs from release")
    compatibility = json.loads(Path("infra/upgrade/release.json").read_text())
    inventory = json.loads(next(
        line.removeprefix("FSP_CAPABILITIES=") for line in output.splitlines()
        if line.startswith("FSP_CAPABILITIES=")
    ))
    if inventory["profile"] not in compatibility["supported_profiles"]:
        raise ValueError("Built profile must match the published profile contract")
    if (sorted(compatibility["modules"]) != inventory["modules"]
            or sorted(compatibility["drivers"]) != inventory["drivers"]):
        raise ValueError("Declared modules/drivers must match the tested image inventory")
    Path("dist").mkdir(exist_ok=True)
    Path("dist/image-capabilities.json").write_text(
        json.dumps(inventory, sort_keys=True) + "\n", encoding="utf-8",
    )


if __name__ == "__main__":
    main()
