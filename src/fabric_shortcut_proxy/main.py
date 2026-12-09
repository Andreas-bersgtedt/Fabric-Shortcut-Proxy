"""
FastAPI application entry point.

Startup sequence:
  1. Configure structured logging
  2. Seed demo SQLite database (if DB is SQLite and table is empty)
  3. Build initial Iceberg snapshot (state store)
  4. Mount S3 router
"""
from __future__ import annotations

import asyncio
import contextlib
import functools
import os
import pathlib
import sys

from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fabric_shortcut_proxy.observability import governance

# Resolve Key Vault-backed secrets into the environment before config binds them
# (issue #16). No-op unless a Key Vault URI is configured; never fatal on outage.
from fabric_shortcut_proxy.security.keyvault import hydrate_from_keyvault as _hydrate_from_keyvault
_hydrate_from_keyvault()

from fabric_shortcut_proxy import config
from fabric_shortcut_proxy.observability.logging import configure_logging, get_logger
from fabric_shortcut_proxy.iceberg.state_store import build_all_snapshots
from fabric_shortcut_proxy.s3.router import router as s3_router
from fabric_shortcut_proxy.s3.auth import verify_signature, SigV4Error
from fabric_shortcut_proxy.observability.endpoints import router as ops_router

log = get_logger(__name__)


# Holds the running uvicorn Server (set in __main__) so an in-process control
# command (drain) can request a graceful shutdown without OS signals.
_uvicorn_server = None


def _validate_agent_startup_config() -> None:
    """Validate Agent settings without requiring Manager operator credentials."""
    config.validate_config()


def _set_uvicorn_server(server) -> None:
    global _uvicorn_server
    _uvicorn_server = server


def _request_shutdown() -> None:
    """Ask the running server to exit gracefully (used by the drain command)."""
    if _uvicorn_server is not None:
        _uvicorn_server.should_exit = True
        log.info("graceful_shutdown_requested")


def _begin_drain() -> None:
    """Drain: flip /readyz to 503 so an external LB deregisters this backend, then
    exit after AGENT_DRAIN_GRACE_SECONDS so in-flight requests can finish."""
    from fabric_shortcut_proxy.runtime.drain import set_draining
    set_draining(True)
    grace = max(0.0, config.AGENT_DRAIN_GRACE_SECONDS)
    log.info("drain_started", grace_seconds=grace)
    try:
        asyncio.get_event_loop().call_later(grace, _request_shutdown)
    except RuntimeError:
        _request_shutdown()


def _uvicorn_kwargs(tls: dict | None = None) -> dict:
    """uvicorn.Config kwargs. Trusts proxy headers only from FORWARDED_ALLOW_IPS so
    audit logging sees the real client IP (not the LB's) behind an external LB."""
    kw = {
        "host": config.HOST, "port": config.PORT, "log_level": "info",
        "proxy_headers": True, "forwarded_allow_ips": config.FORWARDED_ALLOW_IPS,
    }
    kw.update(tls or {})
    return kw


def _source_connect_hint(exc: Exception) -> str:
    """A concise, credential-redacted message when a source DB can't be reached at startup."""
    conns: dict[str, str] = {}
    for t in config.TABLES:
        cid = getattr(t, "connection_id", "default")
        if cid not in conns:
            conns[cid] = config.redact_db_url(config.effective_db_url(cid))
    lines = "\n".join(f"    - {cid}: {url}" for cid, url in conns.items())
    err = config.redact_db_url(str(exc))[:300]
    return (
        "Cannot reach the source database at startup (schema reflection failed).\n"
        "  Connection(s) used by your tables:\n" + lines + "\n"
        f"  Underlying error: {err}\n"
        "  Likely causes:\n"
        "    - Wrong username/password (SQL Server error 18456 = the server rejected the login).\n"
        "    - A named source is missing its DB_URL_<ID> environment variable (password stripped).\n"
        "    - The database host/port is unreachable or blocked by a firewall.\n"
        "  Fix the credentials via the config builder, the DB_URL env var (Manager.ps1 -DbUrl),\n"
        "  or config.connection.json, then restart."
    )


@contextlib.asynccontextmanager
async def lifespan(app: FastAPI):
    configure_logging()
    _validate_agent_startup_config()

    log.info(
        "startup",
        bucket=config.BUCKET_NAME,
        tables=[t.name for t in config.TABLES],
        db_url=config.redact_db_url(config.DB_URL),
    )

    # Seed demo data if using SQLite
    if "sqlite" in config.DB_URL:
        from fabric_shortcut_proxy.demo.seed_db import seed_demo_database
        await seed_demo_database()

    # Resolve each table's schema (reflected from source metadata unless declared
    # explicitly) and split key column, in place, before snapshots are built.
    from fabric_shortcut_proxy.db.executor import resolve_tables
    # Skip manually-disabled tables (config.tables.json "enabled": false).
    _active_tables = [t for t in config.TABLES if getattr(t, "enabled", True)]
    if config.QUARANTINE_FAILED_TABLES:
        # Resilient startup: resolve each table independently. A source that is
        # unreachable / misconfigured is QUARANTINED and retried in the background
        # instead of exiting EX_CONFIG (78) and taking every healthy table AND every
        # storage-proxy mount down with it.
        from fabric_shortcut_proxy.runtime import quarantine, table_health
        healthy_tables = await table_health.resolve_resiliently(_active_tables)
        if quarantine.names():
            log.warning("tables_quarantined_at_startup", quarantined=quarantine.names(),
                        healthy=[t.name for t in healthy_tables],
                        retry_seconds=config.TABLE_RETRY_SECONDS)
    else:
        try:
            await resolve_tables(_active_tables)
            # Fail fast (H6) if any source table doesn't expose every declared column.
            if config.VALIDATE_SOURCE_SCHEMA:
                from fabric_shortcut_proxy.db.executor import validate_source_schema
                for table in _active_tables:
                    await validate_source_schema(table)
            healthy_tables = _active_tables
        except Exception as exc:  # noqa: BLE001 - turn a raw driver stack trace into a clear message
            hint = _source_connect_hint(exc)
            log.error("source_connect_failed", detail=hint)
            # A bad credential / unreachable source is a PERMANENT config error, not a
            # transient crash. Exit with EX_CONFIG (78) and no traceback so the
            # supervisor stops restarting (see control/supervisor.py) instead of
            # crash-looping the whole fleet. The Manager UI (/_config) stays up to fix it.
            print("\n[startup] " + hint + "\n", file=sys.stderr, flush=True)
            sys.stderr.flush()
            os._exit(78)

    _generation_context = None
    app.state.generation_renewal_task = None
    app.state.snapshot_preparation = None
    if config.AUTO_REFRESH:
        # Data-freshness path (content-addressed snapshots + background poller).
        # Each chunk is named by the hash of its rows, so a new snapshot (and new
        # data-file paths) is published only when content actually changes.
        from fabric_shortcut_proxy.iceberg import freshness
        from fabric_shortcut_proxy.runtime import quarantine
        _served: list = []
        for t in healthy_tables:
            try:
                candidate = await freshness.materialize_table(
                    t, config.BUCKET_NAME, config.WAREHOUSE_PREFIX
                )
                await freshness.publish(candidate)
                await freshness.prime_probe(t)
            except Exception as exc:  # noqa: BLE001 - isolate a mid-materialize failure
                if not config.QUARANTINE_FAILED_TABLES:
                    raise
                reason = str(exc).splitlines()[0][:300] if str(exc).strip() else exc.__class__.__name__
                quarantine.quarantine(t.name, reason)
                log.error("table_quarantined", table=t.name, reason=reason)
                continue
            _served.append(t)
        freshness.start_poller(
            _served, config.BUCKET_NAME, config.WAREHOUSE_PREFIX
        )
        log.info(
            "auto_refresh_enabled",
            tables=[t.name for t in _served],
            poll_seconds=config.REFRESH_POLL_SECONDS,
            strategy=config.REFRESH_STRATEGY,
        )
        # Fabric's Iceberg->Delta conversion + SQL-endpoint sync can't keep up if
        # the source Iceberg table changes more often than ~once per 2 minutes
        # (it sees an inconsistent view and never settles). Warn if the poll
        # interval could republish faster than that.
        if config.REFRESH_POLL_SECONDS < 120:
            log.warning(
                "refresh_poll_too_fast_for_fabric",
                poll_seconds=config.REFRESH_POLL_SECONDS,
                hint="Fabric needs source Iceberg updates less frequent than once "
                     "per ~2 min; set refresh_poll_seconds >= 300 (600 recommended) "
                     "or the SQL endpoint may never converge on the latest version.",
            )
    else:
        runtime_tables = list(healthy_tables)
        _snapshot_mode = config.GENERATION_SOURCE_CONSISTENCY == "snapshot"
        _generation_store = None
        _snapshot_preparation = None
        if _snapshot_mode:
            from fabric_shortcut_proxy.runtime.artifact_store import MemoryStore
            from fabric_shortcut_proxy.runtime.artifact_store import build_store as _generation_store_factory
            from fabric_shortcut_proxy.runtime.generation import acquire_generation, join_generation
            from fabric_shortcut_proxy.runtime.snapshot_planning import (
                activate_snapshot_preparation,
                hydrate_snapshot_generation,
                prepare_snapshot_generation,
            )

            _generation_store = (
                _generation_store_factory(
                    config.ARTIFACT_STORE_BACKEND,
                    local_dir=config.ARTIFACT_STORE_DIR,
                )
                if config.ARTIFACT_STORE_SERVING
                else MemoryStore()
            )
            if config.AGENT_SHARD_INDEX == 0:
                _generation_context = acquire_generation(
                    _generation_store,
                    config.AGENT_SHARD_COUNT,
                    lease_seconds=3600,
                    source_consistency="snapshot",
                    prepare_plan=True,
                )
                _snapshot_preparation = await prepare_snapshot_generation(
                    _generation_store,
                    _generation_context,
                    runtime_tables,
                    bucket=config.BUCKET_NAME,
                    warehouse_prefix=config.WAREHOUSE_PREFIX,
                    owner_shard=0,
                )
            else:
                _generation_context = await asyncio.get_event_loop().run_in_executor(
                    None,
                    lambda: join_generation(
                        _generation_store,
                        config.AGENT_SHARD_COUNT,
                        timeout_seconds=config.MATERIALIZE_WAIT_SECONDS,
                    ),
                )
                _snapshot_preparation = await hydrate_snapshot_generation(
                    _generation_context,
                    runtime_tables,
                    bucket=config.BUCKET_NAME,
                    warehouse_prefix=config.WAREHOUSE_PREFIX,
                    shard_index=config.AGENT_SHARD_INDEX,
                )
            _generation_context = _snapshot_preparation.context
            snapshots = _snapshot_preparation.snapshots
            activate_snapshot_preparation(_snapshot_preparation)
            app.state.snapshot_preparation = _snapshot_preparation
        else:
            # Dynamic split-count selection from row-target planning.
            if any(
                t.effective_split_target_rows > 0
                or (
                    t.effective_split_target_bytes > 0
                    and t.effective_split_estimated_bytes_per_row > 0
                )
                for t in runtime_tables
            ):
                from fabric_shortcut_proxy.planner.split_planner import choose_table_num_splits
                for t in runtime_tables:
                    t.num_splits = await choose_table_num_splits(t)

            snapshots = build_all_snapshots(
                runtime_tables,
                bucket=config.BUCKET_NAME,
                warehouse_prefix=config.WAREHOUSE_PREFIX,
            )

            if any(
                t.effective_split_strategy in ("range", "date", "auto")
                for t in runtime_tables
            ) or any(t.effective_split_target_rows > 0 for t in runtime_tables):
                from fabric_shortcut_proxy.planner.split_planner import plan_ranges_for_snapshot
                for snap in snapshots:
                    await plan_ranges_for_snapshot(snap)

        log.info(
            "snapshots_ready",
            tables=[s.table.name for s in snapshots],
            count=len(snapshots),
            source_consistency=config.GENERATION_SOURCE_CONSISTENCY,
        )

        # Eagerly materialize every split's Parquet bytes so the Iceberg manifest
        # reports ACCURATE record_count and file_size_in_bytes. Iceberg/Parquet
        # readers (and OneLake's Iceberg->Delta virtualization) rely on the declared
        # file size to locate the Parquet footer; placeholder sizes break the read.
        #
        # F5: a warm restart loads bytes from the persistent disk cache and skips SQL
        #     + Parquet regeneration entirely (keys are deterministic).
        # F4: splits are materialized concurrently (bounded by
        #     MAX_CONCURRENT_GENERATIONS) unless CONCURRENT_STARTUP_MATERIALIZATION
        #     is disabled.
        import io as _io
        import hashlib as _hashlib
        import fabric_shortcut_proxy.cache.lru_cache as _cache
        import pyarrow.parquet as _pq
        from fabric_shortcut_proxy.planner.split_planner import build_split_query
        from fabric_shortcut_proxy.db.executor import execute_split_query, stream_split_query
        from fabric_shortcut_proxy.parquet.generator import rows_to_parquet, stream_rows_to_parquet
        from fabric_shortcut_proxy.runtime.materializer import _apply_arrow_fallback
        from fabric_shortcut_proxy.iceberg.stats import collect_split_stats
        from fabric_shortcut_proxy.runtime.split_completion import (
            apply_split_completion as _apply_split_completion,
            publish_split_completion as _publish_split_completion,
            read_split_completion as _read_split_completion,
        )
        from fabric_shortcut_proxy.runtime.generation import (
            acquire_generation,
            assign_generation,
            join_generation,
            renew_generation,
        )

        _mat_sem = asyncio.Semaphore(config.MAX_CONCURRENT_GENERATIONS)
        if config.AGENT_SHARD_COUNT > 1 and config.ARTIFACT_STORE_SERVING:
            from fabric_shortcut_proxy.runtime.artifact_store import build_store as _generation_store_factory
            if _generation_store is None:
                _generation_store = _generation_store_factory(
                    config.ARTIFACT_STORE_BACKEND, local_dir=config.ARTIFACT_STORE_DIR
                )
            if _generation_context is None:
                if config.AGENT_SHARD_INDEX == 0:
                    _generation_context = acquire_generation(
                        _generation_store,
                        config.AGENT_SHARD_COUNT,
                        lease_seconds=3600,
                        source_consistency=config.GENERATION_SOURCE_CONSISTENCY,
                    )
                else:
                    _generation_context = await asyncio.get_event_loop().run_in_executor(
                        None,
                        lambda: join_generation(
                            _generation_store,
                            config.AGENT_SHARD_COUNT,
                            timeout_seconds=config.MATERIALIZE_WAIT_SECONDS,
                        ),
                    )
                assign_generation(snapshots, _generation_context)

            if config.AGENT_SHARD_INDEX == 0:
                async def _generation_renewal_loop():
                    nonlocal _generation_context
                    try:
                        while True:
                            await asyncio.sleep(300)
                            try:
                                _generation_context = renew_generation(
                                    _generation_store,
                                    _generation_context,
                                    lease_seconds=3600,
                                )
                                log.info(
                                    "generation_lease_renewed",
                                    generation_id=_generation_context.generation_id,
                                )
                            except Exception as exc:  # noqa: BLE001 - keep serving while renewal retries
                                log.warning("generation_lease_renewal_failed", error=str(exc))
                    except asyncio.CancelledError:
                        raise

                app.state.generation_renewal_task = asyncio.create_task(
                    _generation_renewal_loop(), name="generation-renewal"
                )

        # Size-weighted split ownership (devplan/shardweight.md). When enabled with
        # >1 shard and a shared store, compute a per-table LPT assignment from the
        # prior run's observed split sizes so each shard gets a balanced share of
        # BYTES, not just count. Falls back to modulo per split when absent.
        _weight_store = None
        _shard_assignment: dict | None = None
        if config.SHARD_STRATEGY == "weighted" and config.AGENT_SHARD_COUNT > 1:
            from fabric_shortcut_proxy.planner import shard_weight as _sw
            from fabric_shortcut_proxy.runtime.artifact_store import build_store as _build_store
            try:
                _weight_store = _build_store(config.ARTIFACT_STORE_BACKEND,
                                             local_dir=config.ARTIFACT_STORE_DIR)
                _weights = _sw.load_weights(_weight_store)
                _shard_assignment = _sw.build_assignment(snapshots, config.AGENT_SHARD_COUNT, _weights)
                log.info("shard_assignment", strategy="weighted",
                         shard_index=config.AGENT_SHARD_INDEX,
                         shard_count=config.AGENT_SHARD_COUNT,
                         warm=bool(_weights),
                         loads=_sw.shard_loads(_shard_assignment, config.AGENT_SHARD_COUNT, _weights))
            except Exception as exc:  # noqa: BLE001 - never let weighting break startup
                log.warning("shard_weight_disabled", error=str(exc))
                _weight_store = None
                _shard_assignment = None

        def _owns_split(split) -> bool:
            """Phase 3: this Agent's shard owns (materializes) the split. With a
            single shard every split is owned (single-Agent / known-good path).
            When a weighted assignment is active, it decides ownership; otherwise
            (or for an unseen split) fall back to round-robin by split index."""
            n = config.AGENT_SHARD_COUNT
            if n <= 1:
                return True
            if (
                config.GENERATION_SOURCE_CONSISTENCY == "snapshot"
                and not bool(
                    getattr(split, "generation_distributed_snapshot", False)
                )
            ):
                return int(
                    getattr(split, "generation_owner_shard", 0)
                ) == config.AGENT_SHARD_INDEX
            if _shard_assignment is not None:
                from fabric_shortcut_proxy.planner.shard_weight import stable_key
                owner = _shard_assignment.get(stable_key(split.table.name, split.split_index))
                if owner is not None:
                    return owner == config.AGENT_SHARD_INDEX
            return split.split_index % n == config.AGENT_SHARD_INDEX

        async def _wait_for_completion(split):
            """Poll for another shard's completion without loading its Parquet."""
            deadline = asyncio.get_event_loop().time() + config.MATERIALIZE_WAIT_SECONDS
            while asyncio.get_event_loop().time() < deadline:
                await asyncio.sleep(0.25)
                completion = _read_split_completion(split)
                if completion is not None:
                    return completion
            return None

        def _apply_warm(split, warm: bytes) -> int:
            split.file_size_in_bytes = len(warm)
            split.record_count = _pq.read_metadata(_io.BytesIO(warm)).num_rows
            split.content_hash = _hashlib.sha256(warm).hexdigest()
            split.s3_etag = _hashlib.md5(warm, usedforsecurity=False).hexdigest()
            if config.ICEBERG_MANIFEST_STATS:
                split.stats = collect_split_stats(warm, split.table.schema)
            if config.AGENT_SHARD_COUNT > 1 and config.ARTIFACT_STORE_SERVING:
                _publish_split_completion(split, warm)
            if config.PIN_MATERIALIZED_SPLITS:
                _cache.pin_parquet(split.object_key, warm)
            return split.record_count

        async def _materialize(split) -> int:
            key = split.object_key
            if not _owns_split(split) and config.ARTIFACT_STORE_SERVING:
                completion = await _wait_for_completion(split)
                if completion is None:
                    raise TimeoutError(
                        f"timed out waiting for owner completion: table={split.table.name} "
                        f"split={split.split_index}"
                    )
                return _apply_split_completion(split, completion)
            # Fast path: already durable (disk/artifact store) -> zero regeneration.
            warm = _cache.warm_parquet(key)
            if warm is not None:
                return _apply_warm(split, warm)
            # Generate (owner, or non-owner fallback) under the concurrency guard.
            async with _mat_sem:
                warm = _cache.warm_parquet(key)   # another writer may have won the race
                if warm is not None:
                    return _apply_warm(split, warm)
                sql, params = build_split_query(split)
                _read_session = None
                if config.GENERATION_SOURCE_CONSISTENCY == "snapshot":
                    from fabric_shortcut_proxy.runtime.snapshot_planning import read_session_for

                    _read_session = read_session_for(split.table)
                    if _read_session is None:
                        raise RuntimeError(
                            f"snapshot read session is unavailable for "
                            f"{split.table.name!r}"
                        )
                if config.STREAMING_PARQUET:
                    # Bounded-memory path: stream row batches straight into Parquet.
                    batches = (
                        _read_session.stream_split_query(
                            sql,
                            params,
                            split_index=split.split_index,
                            batch_rows=config.STREAM_BATCH_ROWS,
                        )
                        if _read_session is not None
                        else stream_split_query(
                            sql, params, split_index=split.split_index,
                            batch_rows=config.STREAM_BATCH_ROWS,
                            connection=split.table.connection_id,
                        )
                    )
                    announced = set()

                    async def transformed_batches():
                        async for batch in batches:
                            yield _apply_arrow_fallback(batch, split, announced)

                    pq_bytes, nrows = await stream_rows_to_parquet(
                        transformed_batches(), split_index=split.split_index, columns=split.table.schema
                    )
                else:
                    rows = (
                        await _read_session.execute_split_query(
                            sql, params, split_index=split.split_index
                        )
                        if _read_session is not None
                        else await execute_split_query(
                            sql,
                            params,
                            split_index=split.split_index,
                            connection=split.table.connection_id,
                        )
                    )
                    pq_bytes = rows_to_parquet(
                        _apply_arrow_fallback(rows, split), split_index=split.split_index, columns=split.table.schema
                    )
                    nrows = len(rows)
                split.record_count = nrows
                split.file_size_in_bytes = len(pq_bytes)
                split.content_hash = _hashlib.sha256(pq_bytes).hexdigest()
                split.s3_etag = _hashlib.md5(pq_bytes, usedforsecurity=False).hexdigest()
                if config.ICEBERG_MANIFEST_STATS:
                    split.stats = collect_split_stats(pq_bytes, split.table.schema)
                if config.AGENT_SHARD_COUNT > 1 and config.ARTIFACT_STORE_SERVING:
                    _publish_split_completion(split, pq_bytes)
                if config.PIN_MATERIALIZED_SPLITS:
                    _cache.pin_parquet(split.object_key, pq_bytes)
                else:
                    _cache.put_parquet(split.object_key, pq_bytes)
                lineage = governance.split_assignments(split)
                if lineage:
                    governance.record_publication(
                        lineage, governance.split_generation(split),
                        governance.opaque_id(str(split.split_index)), rows=nrows,
                    )
                return nrows

        if config.MATERIALIZE_MODE in ("lazy", "virtual"):
            log.info(
                "deferred_materialization_enabled",
                mode=config.MATERIALIZE_MODE,
                tables=[s.table.name for s in snapshots],
                hint="splits materialize on first read per table",
            )
        else:
            _failed_snaps: list = []
            for snap in snapshots:
                try:
                    if (
                        config.CONCURRENT_STARTUP_MATERIALIZATION
                        and config.GENERATION_SOURCE_CONSISTENCY != "snapshot"
                    ):
                        counts = await asyncio.gather(*(_materialize(s) for s in snap.splits))
                    else:
                        counts = [await _materialize(s) for s in snap.splits]
                except Exception as exc:  # noqa: BLE001 - isolate a table whose splits fail to materialize
                    lineage = governance.sql_assignments(snap.table)
                    if lineage:
                        generation = (governance.split_generation(snap.splits[0]) if snap.splits
                                      else governance.sql_generation(snap.table, snap.snapshot_id))
                        governance.record_publication(
                            lineage, generation, governance.new_operation(), success=False,
                        )
                    if config.GENERATION_SOURCE_CONSISTENCY == "snapshot":
                        from fabric_shortcut_proxy.runtime.snapshot_planning import close_active_table

                        await close_active_table(
                            snap.table, abort_reason="table materialization failed"
                        )
                    if not config.QUARANTINE_FAILED_TABLES:
                        raise
                    from fabric_shortcut_proxy.runtime import quarantine
                    from fabric_shortcut_proxy.iceberg import state_store as _ss
                    reason = str(exc).splitlines()[0][:300] if str(exc).strip() else exc.__class__.__name__
                    quarantine.quarantine(snap.table.name, reason)
                    _ss.unregister_snapshot(snap.table.name)
                    log.error("table_quarantined", table=snap.table.name, reason=reason)
                    _failed_snaps.append(snap)
                    continue
                snap.total_records = sum(counts)
                if config.GENERATION_SOURCE_CONSISTENCY == "snapshot":
                    from fabric_shortcut_proxy.runtime.snapshot_planning import close_active_table

                    await close_active_table(snap.table)
                log.info("splits_materialized", table=snap.table.name,
                         total_records=snap.total_records, splits=len(snap.splits))
            for snap in _failed_snaps:
                snapshots.remove(snap)

            # Persist this run's observed split sizes so the next run can balance by
            # bytes (weighted strategy). Shard 0 writes the full map — after the loop
            # every Agent knows all sizes (owned=generated, non-owned=fetched). Idempotent.
            if (config.SHARD_STRATEGY == "weighted" and _weight_store is not None
                    and config.AGENT_SHARD_INDEX == 0):
                from fabric_shortcut_proxy.planner.shard_weight import stable_key, save_weights
                sizes = {
                    stable_key(snap.table.name, s.split_index): int(s.file_size_in_bytes)
                    for snap in snapshots for s in snap.splits
                    if s.file_size_in_bytes
                }
                if save_weights(_weight_store, sizes):
                    log.info("shard_weights_saved", entries=len(sizes))

            # Correctness guard for multi-table: Fabric's Iceberg->Delta conversion +
            # SQL-endpoint sync can run for MINUTES. If the in-memory Parquet cache
            # can't hold every materialized split for that whole window (LRU eviction
            # or TTL expiry), an evicted split is regenerated on demand — and Parquet
            # output is NOT byte-identical, so its size no longer matches the size
            # already declared in the manifest. Fabric's ranged reads then fail with
            # 404 BlobNotFound / footer-parse errors. PIN_MATERIALIZED_SPLITS (default)
            # keeps the authoritative bytes pinned so this can't happen; only warn when
            # it's disabled and there's no disk cache to give identical regeneration.
            total_data_bytes = sum(
                s.file_size_in_bytes or 0 for snap in snapshots for s in snap.splits
            )
            if config.PIN_MATERIALIZED_SPLITS:
                log.info(
                    "splits_pinned",
                    pinned_bytes=total_data_bytes,
                    tables=len(snapshots),
                )
            if config.ARTIFACT_STORE_SERVING:
                log.info(
                    "artifact_store_serving",
                    backend=config.ARTIFACT_STORE_BACKEND,
                    dir=config.ARTIFACT_STORE_DIR if config.ARTIFACT_STORE_BACKEND == "local" else None,
                    hint="materialized splits are durable in the artifact store; a restart serves from it with zero regeneration",
                )
            elif not config.PARQUET_DISK_CACHE and total_data_bytes > config.PARQUET_CACHE_MAX_BYTES:
                log.warning(
                    "parquet_cache_undersized",
                    materialized_bytes=total_data_bytes,
                    parquet_cache_max_bytes=config.PARQUET_CACHE_MAX_BYTES,
                    parquet_cache_ttl_seconds=config.PARQUET_CACHE_TTL_SECONDS,
                    hint="Fabric conversion may outlive the cache and regenerate splits "
                         "(size drift -> 404 BlobNotFound). Keep PIN_MATERIALIZED_SPLITS=1, "
                         "enable PARQUET_DISK_CACHE=1, or raise PARQUET_CACHE_MAX_BYTES / TTL.",
                )

    # Native Delta output: build the initial _delta_log commits now (before any
    # freshness pruning could drop version 1). Fabric reads this directly — no
    # Iceberg->Delta conversion layer. In lazy mode the commits are built per table
    # on first read (after that table's splits are materialized), so skip startup sync.
    if config.TABLE_FORMAT == "delta":
        from fabric_shortcut_proxy.delta import log as delta_log
        if config.MATERIALIZE_MODE not in ("lazy", "virtual"):
            delta_log.sync_all()
        log.info("delta_format_enabled", tables=[t.name for t in config.TABLES])

    # Phase 6: publish a complete servable image (data + metadata) to the store so
    # a stateless/C++ Agent can serve every object as opaque bytes. Requires the
    # store serving tier; default off.
    if (config.PUBLISH_SERVING_IMAGE and config.ARTIFACT_STORE_SERVING
            and config.AGENT_SHARD_INDEX == 0):
        from fabric_shortcut_proxy.runtime.artifact_store import build_store
        from fabric_shortcut_proxy.runtime.serving_image import publish_serving_image
        _img_store = build_store(config.ARTIFACT_STORE_BACKEND, local_dir=config.ARTIFACT_STORE_DIR)
        _ctx_holder: list = []
        await asyncio.get_event_loop().run_in_executor(
            None,
            functools.partial(
                publish_serving_image, _img_store, _generation_context,
                lease_seconds=3600, on_context=_ctx_holder.append,
            ),
        )
        # Publication renews the lease per object; keep the renewal loop on the latest context.
        if _ctx_holder:
            _generation_context = _ctx_holder[-1]

    # Cluster mode (Phase 1): if a Manager is configured, register + heartbeat.
    # Standalone (empty MANAGER_URL) skips this entirely — behavior unchanged.
    app.state.agent_link = None
    if config.MANAGER_URL:
        try:
            from enterprise.agent_link import AgentLink
        except ImportError as exc:
            raise RuntimeError(
                "MANAGER_URL is set but the enterprise package is not installed. "
                "Install it with: pip install fabric-shortcut-proxy-enterprise"
            ) from exc
        link = AgentLink(on_drain=_begin_drain)
        await link.start()
        app.state.agent_link = link

    # Phase 5: retention GC — one Agent (shard 0) periodically prunes orphaned
    # Parquet splits (from snapshot versions aged out of history) from the shared
    # store. Idempotent + best-effort; default off.
    app.state.gc_task = None
    if config.RETENTION_GC and config.AGENT_SHARD_INDEX == 0:
        from fabric_shortcut_proxy.runtime.artifact_store import build_store
        try:
            from enterprise.retention import gc_orphaned_data
        except ImportError as exc:
            raise RuntimeError(
                "RETENTION_GC is enabled but the enterprise package is not installed. "
                "Install it with: pip install fabric-shortcut-proxy-enterprise"
            ) from exc
        _gc_store = build_store(config.ARTIFACT_STORE_BACKEND, local_dir=config.ARTIFACT_STORE_DIR)
        app.state.gc_store = _gc_store

        async def _retention_gc_loop():
            interval = max(1.0, config.RETENTION_GC_INTERVAL_SECONDS)
            try:
                while True:
                    await asyncio.sleep(interval)
                    try:
                        await asyncio.get_event_loop().run_in_executor(
                            None, gc_orphaned_data, _gc_store)
                    except Exception:
                        log.exception("retention_gc_loop_error")
            except asyncio.CancelledError:
                raise

        app.state.gc_task = asyncio.create_task(_retention_gc_loop(), name="retention-gc")
        log.info("retention_gc_enabled", interval_seconds=config.RETENTION_GC_INTERVAL_SECONDS)

    # Resilient startup: retry quarantined tables in the background so they
    # self-heal when the source recovers (default 60s; 0 disables).
    app.state.table_retry_task = None
    if config.QUARANTINE_FAILED_TABLES and config.TABLE_RETRY_SECONDS > 0:
        from fabric_shortcut_proxy.runtime import table_health
        app.state.table_retry_task = asyncio.create_task(
            table_health.retry_loop(_active_tables, config.BUCKET_NAME,
                                    config.WAREHOUSE_PREFIX, config.TABLE_RETRY_SECONDS),
            name="table-retry",
        )
        log.info("table_retry_enabled", interval_seconds=config.TABLE_RETRY_SECONDS)

    # Key Vault background refresh (issue #16): keep the local cache warm; a KV
    # outage is logged and the last-known-good cache retained (never fatal). The
    # SDK call is synchronous, so it runs off the event loop.
    app.state.keyvault_refresh_task = None
    if config.KEYVAULT_URI and config.KEYVAULT_REFRESH_SECONDS > 0:
        from fabric_shortcut_proxy.security import keyvault as _kv
        from fabric_shortcut_proxy.security.credential_store import CredentialStore as _KVStore
        _kv_source = _kv.KeyVaultSecretSource(_kv.config_from_settings(config))
        _kv_store = _KVStore()
        _kv_interval = max(1.0, float(config.KEYVAULT_REFRESH_SECONDS))

        async def _keyvault_refresh_loop():
            while True:
                try:
                    names = await asyncio.to_thread(_kv.refresh_secrets_once, _kv_source, _kv_store)
                    if names:
                        log.info("keyvault_refreshed", secrets=names)
                except Exception as exc:  # noqa: BLE001 - never let the loop die
                    log.warning("keyvault_refresh_failed", error=str(exc))
                await asyncio.sleep(_kv_interval)

        app.state.keyvault_refresh_task = asyncio.create_task(
            _keyvault_refresh_loop(), name="keyvault-refresh")
        log.info("keyvault_refresh_enabled", interval_seconds=int(_kv_interval))

    yield  # Application runs here

    log.info("shutdown")
    # Stop generation lease renewal before disposing shared resources.
    if getattr(app.state, "generation_renewal_task", None) is not None:
        app.state.generation_renewal_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await app.state.generation_renewal_task
    # Stop the Agent control link (if any) first.
    if getattr(app.state, "agent_link", None) is not None:
        await app.state.agent_link.stop()
    # Stop the retention GC loop (if running).
    if getattr(app.state, "gc_task", None) is not None:
        app.state.gc_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await app.state.gc_task
    # Stop the table-retry loop (if running).
    if getattr(app.state, "table_retry_task", None) is not None:
        app.state.table_retry_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await app.state.table_retry_task
    # Stop the Key Vault refresh loop (if running).
    if getattr(app.state, "keyvault_refresh_task", None) is not None:
        app.state.keyvault_refresh_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await app.state.keyvault_refresh_task
    # Stop the freshness poller (if running) before disposing the engine.
    if config.AUTO_REFRESH:
        from fabric_shortcut_proxy.iceberg import freshness
        await freshness.stop_poller()
    if getattr(app.state, "snapshot_preparation", None) is not None:
        from fabric_shortcut_proxy.runtime.snapshot_planning import close_snapshot_preparation

        await close_snapshot_preparation(
            app.state.snapshot_preparation,
            abort_reason="application shutdown",
        )
    # Dispose DB engines cleanly (async-native and sync-fallback modes).
    from fabric_shortcut_proxy.db.executor import dispose_engines
    await dispose_engines()


app = FastAPI(
    title="Fabric Shortcut Proxy (POC)",
    description="Virtual Iceberg-over-S3 proxy that serves SQL pushdown as Parquet",
    version="3.2.5",
    lifespan=lifespan,
)

# Cross-origin access is opt-in. Credentials and administrative APIs are not
# exposed to arbitrary browser origins by default.
_cors_origins = [origin.strip() for origin in config.CORS_ALLOWED_ORIGINS.split(",") if origin.strip()]
app.add_middleware(
    CORSMiddleware,
    allow_origins=_cors_origins,
    allow_methods=["GET", "HEAD", "PUT", "DELETE", "POST"],
    allow_headers=["*"],
)
from fabric_shortcut_proxy.security.authorization_middleware import AuthorizationMiddleware
from fabric_shortcut_proxy.security.operator_auth import ManagerAuthMiddleware, internal_monitor_ok, is_operator_route

_STANDALONE_OPERATOR_PREFIXES = ("/_admin", "/_config", "/_monitor")

app.add_middleware(AuthorizationMiddleware)
app.add_middleware(
    ManagerAuthMiddleware,
    operator_only=True,
    operator_prefixes=_STANDALONE_OPERATOR_PREFIXES,
)


# ---------------------------------------------------------------------------
# SigV4 authentication (H3). Health/readiness/metrics and CORS preflight
# remain public. Administrative and configuration routes require authentication.
# The console lives on the Manager, and an Agent bounces /_manager
# there (see below) instead of rejecting it with a confusing SigV4 403.
# ---------------------------------------------------------------------------
_AUTH_EXEMPT_PREFIXES = ("/healthz", "/readyz", "/metrics", "/favicon.ico")


def _bucket_key_from_path(path: str) -> tuple[str, str]:
    """Split ``/{bucket}/{key}`` into (bucket, key); ('', '') for the service root."""
    p = path.lstrip("/")
    if not p:
        return "", ""
    parts = p.split("/", 1)
    return parts[0], (parts[1] if len(parts) > 1 else "")


@app.middleware("http")
async def sigv4_auth_middleware(request, call_next):
    if request.method == "OPTIONS":
        return await call_next(request)
    path = request.url.path
    if any(path == p or path.startswith(p) for p in _AUTH_EXEMPT_PREFIXES):
        return await call_next(request)
    if is_operator_route(path, _STANDALONE_OPERATOR_PREFIXES) or is_operator_route(
        path, ("/_manager",)
    ):
        return await call_next(request)
    if path.startswith("/_monitor/api/") and internal_monitor_ok(request):
        return await call_next(request)

    from fabric_shortcut_proxy.s3.xml_responses import error_response
    from fastapi.responses import Response as _Response
    from fabric_shortcut_proxy.security import access_keys

    bucket, key = _bucket_key_from_path(path)
    mounted = False
    if bucket:
        try:
            from fabric_shortcut_proxy.storage.mounts import get_mount
            mounted = get_mount(bucket) is not None
        except Exception:  # noqa: BLE001 - proxy lookup must never break the front door
            mounted = False

    # SigV4 controls the S3 data plane only; operator routes use Basic/session/OIDC.
    require = config.REQUIRE_SIGV4 or (mounted and config.ENFORCE_MOUNT_AUTH)
    if require:
        try:
            raw_path = request.scope.get("raw_path")
            if isinstance(raw_path, bytes):
                canonical_path = "".join(
                    chr(byte) if byte < 0x80 else f"%{byte:02X}"
                    for byte in raw_path
                )
            else:
                canonical_path = request.url.path
            identity = verify_signature(
                request.method,
                canonical_path,
                request.url.query,
                request.headers,
                secret_resolver=access_keys.resolve_secret,
            )
        except SigV4Error as exc:
            log.warning("sigv4_rejected", code=exc.code, path=path)
            if mounted:
                from fabric_shortcut_proxy.observability import audit
                audit.record(identity="-", client=(request.client.host if request.client else ""),
                             bucket=bucket, key=key, backend="mount", method=request.method,
                             action="auth", status=403, reason=exc.code)
            return _Response(content=error_response(exc.code, exc.message, path),
                             status_code=403, media_type="application/xml")

        denial = access_keys.authorize(identity, bucket, key, request.method)
        if denial is not None:
            log.warning("authz_denied", identity=identity, bucket=bucket, reason=denial)
            if mounted:
                from fabric_shortcut_proxy.observability import audit
                audit.record(identity=identity, client=(request.client.host if request.client else ""),
                             bucket=bucket, key=key, backend="mount", method=request.method,
                             action="authz", status=403, reason=denial)
            return _Response(content=error_response("AccessDenied", denial, path),
                             status_code=403, media_type="application/xml")
        request.state.identity = identity
    return await call_next(request)


# ---------------------------------------------------------------------------
# Request tracing (capture the Fabric read/convert timeline). Outermost
# middleware so it measures total handling time incl. auth. Skips ops paths.
# ---------------------------------------------------------------------------
_TRACE_EXEMPT_PREFIXES = ("/healthz", "/readyz", "/metrics", "/favicon.ico")


@app.middleware("http")
async def request_trace_middleware(request, call_next):
    if not config.REQUEST_TRACE:
        return await call_next(request)
    path = request.url.path
    if path == "/" or any(path == p or path.startswith(p) for p in _TRACE_EXEMPT_PREFIXES):
        return await call_next(request)
    import time as _time
    t0 = _time.perf_counter()
    response = await call_next(request)
    dur_ms = (_time.perf_counter() - t0) * 1000.0
    # Strip the leading /{bucket}/ to get the object key ("" for a bucket list).
    parts = path.lstrip("/").split("/", 1)
    obj_key = parts[1] if len(parts) > 1 else ""
    try:
        resp_bytes = int(response.headers.get("content-length", 0) or 0)
    except (TypeError, ValueError):
        resp_bytes = 0
    from fabric_shortcut_proxy.observability import trace as _trace
    _trace.record(
        method=request.method,
        key=obj_key,
        status=response.status_code,
        duration_ms=dur_ms,
        resp_bytes=resp_bytes,
        range_header=request.headers.get("range"),
        user_agent=request.headers.get("user-agent"),
        query=request.url.query,
        etag=response.headers.get("etag"),
        last_modified=response.headers.get("last-modified"),
    )
    return response

from fabric_shortcut_proxy.observability.operator_errors import (
    STANDALONE_OPERATOR_API_PREFIXES,
    install_operator_errors,
)

install_operator_errors(app, prefixes=STANDALONE_OPERATOR_API_PREFIXES)

# Operational endpoints (health / readiness / metrics). Mounted BEFORE the S3
# catch-all router so literal paths like /metrics and /_admin/stats are not
# captured by the /{bucket} and /{bucket}/{key} routes.
app.include_router(ops_router)
app.add_middleware(governance.DeliveryAuditMiddleware)

from fabric_shortcut_proxy.observability.governance_routes import router as governance_router

app.include_router(governance_router)

# Optional config-builder admin SPA at /_config (must precede the S3 catch-all).
if config.ENABLE_CONFIG_BUILDER:
    from fabric_shortcut_proxy.configbuilder.router import router as config_builder_router
    app.include_router(config_builder_router)
    log.info("config_builder_enabled", path="/_config/")

# Optional monitoring dashboard SPA at /_monitor (must precede the S3 catch-all).
if config.ENABLE_MONITOR:
    from fabric_shortcut_proxy.monitor.router import router as monitor_router
    app.include_router(monitor_router)
    log.info("monitor_enabled", path="/_monitor/")

# Optional audited re-identification API. Both the persisted module profile and
# explicit system setting are required before its route exists.
from fabric_shortcut_proxy.reidentification.gate import enabled as reidentification_enabled

if reidentification_enabled():
    from fabric_shortcut_proxy.reidentification.router import router as reidentification_router
    app.include_router(reidentification_router)
    log.info("reidentification_enabled", path="/_reidentify/api/v1/lookup")

# The operator console lives on the Manager (control port), not on an Agent. If a
# browser points at an Agent's /_manager, bounce it to the Manager's console
# (via MANAGER_URL) instead of returning a confusing SigV4 403. Mounted BEFORE the
# S3 catch-all so /{bucket} doesn't capture it.
@app.get("/_manager")
@app.get("/_manager/{rest:path}")
async def _manager_console_redirect(rest: str = ""):
    from fastapi.responses import RedirectResponse, JSONResponse
    if config.MANAGER_URL:
        suffix = f"/{rest}" if rest else ""
        return RedirectResponse(url=f"{config.MANAGER_URL.rstrip('/')}/_manager{suffix}", status_code=307)
    return JSONResponse(status_code=404, content={
        "error": "not_found",
        "detail": "This is an Agent (S3 data plane). The operator console runs on the "
                  "Manager's control port (default :9200) at /_manager.",
    })


@app.get("/favicon.ico")
async def _favicon():
    from fastapi.responses import FileResponse
    return FileResponse(
        pathlib.Path(__file__).parents[2] / "docs" / "images" / "FSP_FaviIcon.png",
        media_type="image/png",
    )


# Mount S3 router at root – all routes are /{bucket}/...
app.include_router(s3_router)


# ---------------------------------------------------------------------------
# Admin endpoint: force snapshot refresh
# ---------------------------------------------------------------------------

@app.post("/_admin/refresh")
async def refresh_snapshot():
    """Rebuild every table's Iceberg snapshot (e.g., after schema/data change).

    With AUTO_REFRESH enabled, this forces a content-addressed materialize +
    publish per table (bypassing the change probe): a new snapshot version is
    published only for tables whose content actually changed.

    With ICEBERG_SNAPSHOT_HISTORY enabled, this instead *advances* each table to
    a new snapshot version (retaining history for time-travel); the shared data
    files are reused, so only the metadata/manifest caches are cleared.
    """
    from fabric_shortcut_proxy.cache.lru_cache import _metadata_cache, _parquet_cache

    if config.AUTO_REFRESH:
        from fabric_shortcut_proxy.iceberg import freshness
        import fabric_shortcut_proxy.iceberg.state_store as state_store
        changed = await freshness.refresh_all(
            config.TABLES, config.BUCKET_NAME, config.WAREHOUSE_PREFIX
        )
        log.info("snapshots_refreshed_auto", changed=changed)
        return {
            "mode": "auto_refresh",
            "changed": changed,
            "tables": [
                {
                    "table": t.name,
                    "version": getattr(state_store._snapshots.get(t.name), "version", None),
                    "snapshot_id": getattr(state_store._snapshots.get(t.name), "snapshot_id", None),
                    "changed": t.name in changed,
                }
                for t in config.TABLES
            ],
        }

    if config.ICEBERG_SNAPSHOT_HISTORY:
        from fabric_shortcut_proxy.iceberg.state_store import advance_table_snapshot
        _metadata_cache._store.clear()
        _metadata_cache._current_bytes = 0
        snapshots = [
            advance_table_snapshot(t.name, config.BUCKET_NAME, config.WAREHOUSE_PREFIX)
            for t in config.TABLES
        ]
        log.info("snapshots_advanced",
                 tables=[(s.table.name, s.version) for s in snapshots])
        return {
            "tables": [
                {"table": s.table.name, "version": s.version,
                 "snapshot_id": s.snapshot_id, "splits": len(s.splits)}
                for s in snapshots
            ]
        }

    _metadata_cache._store.clear()
    _metadata_cache._current_bytes = 0
    _parquet_cache._store.clear()
    _parquet_cache._current_bytes = 0

    snapshots = build_all_snapshots(
        config.TABLES,
        bucket=config.BUCKET_NAME,
        warehouse_prefix=config.WAREHOUSE_PREFIX,
    )
    log.info("snapshots_refreshed", tables=[s.table.name for s in snapshots])
    return {
        "tables": [
            {"table": s.table.name, "snapshot_id": s.snapshot_id, "splits": len(s.splits)}
            for s in snapshots
        ]
    }


@app.post("/_admin/gc")
async def admin_gc(dry_run: bool = False):
    """Phase 5: prune orphaned Parquet splits from the shared artifact store.

    Deletes data files no retained snapshot references (from versions aged out of
    history). ``?dry_run=true`` reports the orphans without deleting. Runs against
    the local-dir/shared store regardless of ARTIFACT_STORE_SERVING.
    """
    from fabric_shortcut_proxy.runtime.artifact_store import build_store
    try:
        from enterprise.retention import gc_orphaned_data
    except ImportError as exc:
        raise HTTPException(
            status_code=501,
            detail="Retention GC requires the enterprise package "
                   "(pip install fabric-shortcut-proxy-enterprise).",
        ) from exc

    store = getattr(app.state, "gc_store", None) or build_store(
        config.ARTIFACT_STORE_BACKEND, local_dir=config.ARTIFACT_STORE_DIR)
    orphans = await asyncio.get_event_loop().run_in_executor(
        None, lambda: gc_orphaned_data(store, dry_run=dry_run))
    return {"deleted": len(orphans), "dry_run": dry_run, "orphans": orphans[:50]}


@app.post("/_admin/publish-image")
async def admin_publish_image():
    """Phase 6: publish a complete servable image (data + metadata) to the store
    so a stateless/C++ Agent can serve every object as opaque bytes."""
    from fabric_shortcut_proxy.runtime.artifact_store import build_store
    from fabric_shortcut_proxy.runtime.serving_image import publish_serving_image

    store = build_store(config.ARTIFACT_STORE_BACKEND, local_dir=config.ARTIFACT_STORE_DIR)
    result = await asyncio.get_event_loop().run_in_executor(None, publish_serving_image, store)
    return result


if __name__ == "__main__":
    import uvicorn
    # Run via an explicit Server (app object, not "main:app") so the in-process
    # Agent link can request a graceful drain by setting server.should_exit.
    _tls = {}
    if config.TLS_CERT_FILE and config.TLS_KEY_FILE:
        _tls = {"ssl_certfile": config.TLS_CERT_FILE, "ssl_keyfile": config.TLS_KEY_FILE}
        log.info("tls_enabled", cert=config.TLS_CERT_FILE)
    elif config.REQUIRE_SIGV4 or config.ENABLE_STORAGE_PROXY:
        # SigV4 read signatures give no confidentiality over plain HTTP.
        log.warning("tls_not_configured",
                    hint="set tls_cert_file + tls_key_file, or terminate TLS at a fronting LB")
    _uv_config = uvicorn.Config(app, **_uvicorn_kwargs(_tls))
    _server = uvicorn.Server(_uv_config)
    _set_uvicorn_server(_server)
    _server.run()
