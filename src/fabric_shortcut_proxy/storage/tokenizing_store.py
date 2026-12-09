"""
Tokenized-copy cache store for object-store mounts (issue #12).

Materializes a *virtual, tokenized* copy of a mount's source Delta/Iceberg table
into a local cache directory (a real Delta table written by delta-rs), which the
transforming mount then serves through ordinary passthrough. The cache exists so
the read contract holds: HEAD/List/manifest must declare the exact byte size a GET
returns, and tokenized Parquet has a different, non-derivable size than the source
(see devplan/Issue_12_Object_Store_Tokenizer_Plan.md, PureVirtualization.md).

Cache key = source bucket + a policy hash over the column policy AND a one-way
fingerprint of each deterministic key, so rotating a key or changing the policy
invalidates the cache cleanly. The key value itself is never stored or logged.
This module lives in the storage subsystem and never touches the SQL engine.
"""
from __future__ import annotations

import hashlib
import json
import os
import threading
from typing import TYPE_CHECKING

from fabric_shortcut_proxy import system_config
from fabric_shortcut_proxy.observability import governance
from fabric_shortcut_proxy.runtime.artifact_store import LocalDirStore
from fabric_shortcut_proxy.observability.logging import get_logger

if TYPE_CHECKING:
    from fabric_shortcut_proxy.storage.mounts import Mount

log = get_logger(__name__)

_BATCH_ROWS = 65536


def _cache_root() -> str:
    override = os.environ.get("FSP_TOKENIZING_CACHE_DIR")
    if override:
        return override
    return os.path.join(getattr(system_config, "ARTIFACT_STORE_DIR", "./.artifacts"), "tokenized")


def _resolve_output_format(mount: "Mount") -> str:
    """Serve format for the tokenized copy: unset/"delta" -> Delta (safe default),
    "iceberg" -> Iceberg, "auto" -> mirror the source format."""
    of = (getattr(mount, "output_format", "") or "").strip().lower()
    if of == "auto":
        return (mount.format or "delta").strip().lower()
    if of in ("delta", "iceberg"):
        return of
    return "delta"


def _policy_document(mount: "Mount") -> dict:
    """Canonical, secret-free description of the mount's tokenization policy."""
    columns = []
    for column in mount.columns:
        transform = column.transform
        columns.append({
            "name": column.name,
            "source": column.source_name,
            "type": column.iceberg_type,
            "nullable": column.nullable,
            "transform": None if transform is None else {
                "kind": transform.kind,
                "key_ref": transform.key_ref,
                "domain": transform.domain,
                "normalization": transform.normalization,
            },
        })
        if column.policy_id is not None:
            columns[-1]["policy_id"] = column.policy_id
        if column.policy_version is not None:
            columns[-1]["policy_version"] = column.policy_version
        if transform and transform.segment_policy:
            columns[-1]["segment_policy"] = transform.segment_policy.to_public()
    policy = {"format": mount.format, "key_column": mount.key_column,
              "output_format": _resolve_output_format(mount), "columns": columns}
    if mount.snapshot_id is not None:
        policy["snapshot_id"] = mount.snapshot_id
    return policy


def _key_fingerprints(mount: "Mount") -> dict:
    """One-way fingerprints of the resolved deterministic keys (never the key)."""
    from fabric_shortcut_proxy import config

    out: dict[str, str] = {}
    for column in mount.columns:
        transform = column.transform
        if transform and transform.kind in {"deterministic_hash", "partial_token"} and transform.key_ref:
            if transform.key_ref not in out:
                key = config.resolve_tokenization_key(transform.key_ref)
                out[transform.key_ref] = hashlib.sha256(key.encode("utf-8")).hexdigest()[:16]
    return out


def _policy_hash(mount: "Mount") -> str:
    doc = {"policy": _policy_document(mount), "keys": _key_fingerprints(mount)}
    blob = json.dumps(doc, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(blob).hexdigest()[:24]


def _paths(mount: "Mount") -> tuple[str, str, str]:
    """Return ``(table_dir, marker_file, served_root_ptr)``. The marker and the
    served-root pointer are siblings so they never pollute the served table dir.
    The served root differs from ``table_dir`` for Iceberg output (nested warehouse)."""
    base = os.path.join(_cache_root(), mount.bucket)
    digest = _policy_hash(mount)
    return (os.path.join(base, digest),
            os.path.join(base, f"{digest}.ok"),
            os.path.join(base, f"{digest}.root"))


def _read_served_target(root_ptr: str, default: str) -> tuple[str, str | None]:
    try:
        with open(root_ptr, "r", encoding="utf-8") as fh:
            value = fh.read().strip()
    except (OSError, UnicodeError):
        return default, None
    try:
        target = json.loads(value)
    except ValueError:
        return value or default, None
    if isinstance(target, dict) and isinstance(target.get("root"), str):
        generation = target.get("generation")
        if (isinstance(generation, str) and len(generation) == 32
                and all(char in "0123456789abcdef" for char in generation)):
            return target["root"], generation
        return target["root"], None
    return default, None


_locks: dict[str, threading.Lock] = {}
_locks_guard = threading.Lock()


def _lock_for(path: str) -> threading.Lock:
    with _locks_guard:
        lock = _locks.get(path)
        if lock is None:
            lock = threading.Lock()
            _locks[path] = lock
        return lock


def cache_dir_for(mount: "Mount") -> str:
    return _paths(mount)[0]


def ensure_materialized(mount: "Mount") -> str:
    """Return the served table root, materializing the tokenized copy once if needed.

    For Delta output the served root is the cache dir; for Iceberg output it is the
    nested warehouse table location, recorded in a sibling ``.root`` pointer file.
    """
    return _ensure_materialized_target(mount)[0]


def _ensure_materialized_target(mount: "Mount") -> tuple[str, str | None]:
    lineage = governance.mount_assignments(mount)
    try:
        table_dir, marker, root_ptr = _paths(mount)
    except Exception:
        governance.record_publication(
            lineage, governance.opaque_id(mount.bucket, "unpublished"),
            governance.new_operation(), success=False,
        )
        raise
    if os.path.exists(marker):
        return _read_served_target(root_ptr, table_dir)
    with _lock_for(table_dir):
        if os.path.exists(marker):
            return _read_served_target(root_ptr, table_dir)
        generation = governance.new_operation()
        operation = governance.opaque_id("mount-materialization")
        try:
            served_root, rows = _materialize(mount, table_dir)
            with open(root_ptr, "w", encoding="utf-8") as fh:
                json.dump({"root": served_root, "generation": generation}, fh)
            with open(marker, "w", encoding="utf-8") as fh:
                fh.write("ok")
        except Exception:
            governance.record_publication(lineage, generation, operation, success=False)
            raise
        governance.record_publication(lineage, generation, operation, rows=rows)
    return served_root, generation


def store_and_generation_for(mount: "Mount") -> tuple[LocalDirStore, str]:
    root, generation = _ensure_materialized_target(mount)
    if generation is None:
        relative = os.path.relpath(root, os.path.join(_cache_root(), mount.bucket))
        generation = governance.opaque_id(mount.bucket, relative.split(os.sep, 1)[0])
        governance.note_missing_lineage()
    return LocalDirStore(root), generation


def _materialize(mount: "Mount", table_dir: str) -> tuple[str, int]:
    import pyarrow as pa
    from fabric_shortcut_proxy.storage.objectstore_reader import reader_for_mount
    from fabric_shortcut_proxy.storage.tokenizer import output_arrow_schema, tokenize_batch

    reader = reader_for_mount(mount)
    columns = list(mount.columns)
    out_schema = output_arrow_schema(reader.schema(), columns)

    batches: list[pa.RecordBatch] = []
    total = 0
    for batch in reader.read_batches(batch_rows=_BATCH_ROWS):
        tokenized = tokenize_batch(batch, columns)
        batches.append(tokenized)
        total += tokenized.num_rows

    table = pa.Table.from_batches(batches).cast(out_schema) if batches else out_schema.empty_table()

    os.makedirs(table_dir, exist_ok=True)
    output_format = _resolve_output_format(mount)
    if output_format == "iceberg":
        served = _write_iceberg(table_dir, table)
        log.info("tokenized_materialized", bucket=mount.bucket, format=mount.format,
                 output_format="iceberg", rows=total, columns=len(columns), cache_dir=served)
        return served, total

    from deltalake import write_deltalake
    write_deltalake(table_dir, table, mode="overwrite")
    log.info("tokenized_materialized", bucket=mount.bucket, format=mount.format,
             output_format="delta", rows=total, columns=len(columns), cache_dir=table_dir)
    return table_dir, total


def _write_iceberg(table_dir: str, table) -> str:
    """Write the tokenized Arrow table as an Iceberg table and return its root path."""
    import pathlib
    from pyiceberg.catalog.sql import SqlCatalog

    # fsspec FileIO handles Windows file:// paths that pyarrow FileIO mishandles.
    impl = {"py-io-impl": "pyiceberg.io.fsspec.FsspecFileIO"}
    catalog = SqlCatalog(
        "fsp",
        uri=f"sqlite:///{pathlib.Path(os.path.join(table_dir, '_fsp_catalog.db')).as_posix()}",
        warehouse=pathlib.Path(table_dir).as_uri(),
        **impl,
    )
    catalog.create_namespace("fsp")
    tbl = catalog.create_table("fsp.tokenized", schema=table.schema)
    if table.num_rows:
        tbl.append(table)
    location = tbl.location()
    served = location[len("file://"):] if location.startswith("file://") else location
    return served.lstrip("/") if os.name == "nt" else served
