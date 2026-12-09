"""
Audit logging for storage-proxy access (devplan/StorageProxy.md, Phase 4-C).

Emits one structured event per mounted-object access — identity, bucket, key,
backend, method, status, bytes — through a dedicated ``audit`` structlog channel
(and optionally an append-only file). Secrets are never included; free-text values
pass through the existing scrubber. A small in-memory ring keeps the most recent
events for the admin/monitor to surface.

Gated by ``config.ENABLE_AUDIT_LOG`` and only called for mounted buckets, so the
DB→Iceberg serving path is unaffected.
"""
from __future__ import annotations

import hashlib
import json
import threading
import time
from collections import deque

from fabric_shortcut_proxy.observability.logging import get_logger

try:
    from fabric_shortcut_proxy.security.credentials import scrub_secrets as _scrub
except Exception:  # noqa: BLE001 - scrubber is best-effort
    def _scrub(s: str) -> str:  # type: ignore
        return s

_log = get_logger("audit")

_lock = threading.Lock()
_buf: deque[dict] = deque(maxlen=512)
_fh_lock = threading.Lock()
_fh = None
_fh_path = ""
_governance: deque[dict] = deque(maxlen=_buf.maxlen)
_governance_health = {
    "events_evicted": 0, "sink_failures": 0, "lineage_truncated": 0,
    "events_recorded": 0, "collection_time_ms": 0.0, "missing_lineage": 0,
    "publication_collection_time_ms": 0.0, "delivery_collection_time_ms": 0.0,
}
_GOVERNANCE_FILE_TAIL_BYTES = 4 * 1024 * 1024


class AuditUnavailable(RuntimeError):
    """Raised when a required audit event cannot reach the configured file sink."""


def _file_handle():
    """Lazily open (and reopen on path change) the optional audit file."""
    global _fh, _fh_path
    from fabric_shortcut_proxy import config
    path = (getattr(config, "AUDIT_LOG_FILE", "") or "").strip()
    if not path:
        if _fh is not None:
            try:
                _fh.close()
            finally:
                _fh, _fh_path = None, ""
        return None
    if _fh is None or path != _fh_path:
        try:
            if _fh is not None:
                _fh.close()
            _fh = open(path, "a", encoding="utf-8")
            _fh_path = path
        except OSError as exc:  # noqa: BLE001
            _log.warning("audit_file_open_failed", path=path, error=str(exc))
            _fh, _fh_path = None, ""
    return _fh


def record(*, identity: str, bucket: str, key: str, backend: str, method: str,
           status: int, action: str = "access", bytes_: int = 0, client: str = "",
           reason: str = "", tenant_id: str = "") -> None:
    """Record one audit event (no-op when auditing is disabled)."""
    from fabric_shortcut_proxy import config
    if not getattr(config, "ENABLE_AUDIT_LOG", True):
        return
    event = {
        "ts": time.time(),
        "identity": identity or "-",
        "client": client or "-",
        "method": method,
        "action": action,
        "bucket": bucket,
        "key": _scrub(key or ""),
        "backend": backend,
        "status": status,
        "bytes": int(bytes_ or 0),
    }
    if reason:
        event["reason"] = _scrub(reason)
    if tenant_id:
        event["tenant_id"] = _scrub(tenant_id)
    with _lock:
        _buf.append(event)
    _log.info("audit", **event)
    with _fh_lock:
        fh = _file_handle()
        if fh is not None:
            try:
                import json
                fh.write(json.dumps(event, separators=(",", ":")) + "\n")
                fh.flush()
            except OSError as exc:  # noqa: BLE001
                _log.warning("audit_file_write_failed", error=str(exc))
def record_mount_operation(
    *, request_id: str, identity: str, operation: str, provider_id: str,
    destination: str, status: int, outcome: str, reason: str = "",
) -> None:
    """Record a mount test/inspection outcome without request bodies or provider output."""
    from fabric_shortcut_proxy import config
    if not getattr(config, "ENABLE_AUDIT_LOG", True):
        return
    event = {
        "ts": time.time(),
        "request_id": request_id,
        "identity": identity or "-",
        "action": "mount_operation",
        "operation": operation,
        "provider_id": _scrub(provider_id or "-"),
        "destination": _scrub(destination or "-"),
        "status": int(status),
        "outcome": outcome,
    }
    if reason:
        event["reason"] = _scrub(reason)
    with _lock:
        _buf.append(event)
    _log.info("audit", **event)
    with _fh_lock:
        fh = _file_handle()
        if fh is not None:
            try:
                import json
                fh.write(json.dumps(event, separators=(",", ":")) + "\n")
                fh.flush()
            except OSError as exc:  # noqa: BLE001
                _log.warning("audit_file_write_failed", error=str(exc))


def record_operator_auth(
    *, request_id: str, identity: str, path: str, method: str,
    status: int, outcome: str, reason: str = "",
) -> None:
    """Record an operator authentication decision without credential material."""
    from fabric_shortcut_proxy import config
    if not getattr(config, "ENABLE_AUDIT_LOG", True):
        return
    event = {
        "ts": time.time(),
        "request_id": request_id,
        "identity": identity or "-",
        "method": method,
        "action": "operator_auth",
        "path": path,
        "status": int(status),
        "outcome": outcome,
    }
    if reason:
        event["reason"] = _scrub(reason)
    with _lock:
        _buf.append(event)
    _log.info("audit", **event)
    with _fh_lock:
        fh = _file_handle()
        if fh is not None:
            try:
                import json
                fh.write(json.dumps(event, separators=(",", ":")) + "\n")
                fh.flush()
            except OSError as exc:  # noqa: BLE001
                _log.warning("audit_file_write_failed", error=str(exc))


def record_agent_auth(
    *, request_id: str, identity: str, path: str, method: str,
    status: int, outcome: str, reason: str,
) -> None:
    """Record an Agent authentication decision without credential material."""
    from fabric_shortcut_proxy import config

    if not getattr(config, "ENABLE_AUDIT_LOG", True):
        return
    event = {
        "ts": time.time(),
        "request_id": request_id,
        "identity": _scrub(identity or "unknown"),
        "method": method,
        "action": "agent_auth",
        "path": path,
        "status": int(status),
        "outcome": outcome,
        "reason": reason,
    }
    with _lock:
        _buf.append(event)
    _log.info("audit", **event)
    with _fh_lock:
        fh = _file_handle()
        if fh is not None:
            try:
                import json

                fh.write(json.dumps(event, separators=(",", ":")) + "\n")
                fh.flush()
            except OSError as exc:  # noqa: BLE001
                _log.warning("audit_file_write_failed", error=str(exc))


def record_queue_operation(
    *,
    request_id: str,
    identity: str,
    operation: str,
    target_id: str,
    status: int,
    outcome: str,
) -> None:
    """Record an operator queue mutation without task payload or claim data."""
    from fabric_shortcut_proxy import config

    if not getattr(config, "ENABLE_AUDIT_LOG", True):
        return
    event = {
        "ts": time.time(),
        "request_id": request_id,
        "identity": identity or "-",
        "action": "work_queue_operation",
        "operation": operation,
        "target_id": _scrub(target_id),
        "status": int(status),
        "outcome": outcome,
    }
    with _lock:
        _buf.append(event)
    _log.info("audit", **event)
    with _fh_lock:
        fh = _file_handle()
        if fh is not None:
            try:
                import json

                fh.write(json.dumps(event, separators=(",", ":")) + "\n")
                fh.flush()
            except OSError as exc:  # noqa: BLE001
                _log.warning("audit_file_write_failed", error=str(exc))


def record_placement_decision(
    *,
    task_id: str,
    request_id: str,
    dataset: str,
    tenant_id: str = "",
    pool_id: str,
    location: str,
    outcome: str,
    reason: str = "",
    fallback: bool = False,
) -> None:
    """Record a placement outcome without task payload or credential material."""
    from fabric_shortcut_proxy import config

    if not getattr(config, "ENABLE_AUDIT_LOG", True):
        return
    event = {
        "ts": time.time(),
        "action": "materializer_placement",
        "task_id": _scrub(task_id),
        "request_id": _scrub(request_id),
        "dataset": _scrub(dataset),
        "tenant_id": _scrub(tenant_id or "-"),
        "pool_id": _scrub(pool_id or "-"),
        "location": _scrub(location or "-"),
        "outcome": outcome,
        "fallback": bool(fallback),
    }
    if reason:
        event["reason"] = _scrub(reason)
    with _lock:
        _buf.append(event)
    _log.info("audit", **event)
    with _fh_lock:
        fh = _file_handle()
        if fh is not None:
            try:
                import json

                fh.write(json.dumps(event, separators=(",", ":")) + "\n")
                fh.flush()
            except OSError as exc:  # noqa: BLE001
                _log.warning("audit_file_write_failed", error=str(exc))


def record_directory_search(
    *, request_id: str, identity: str, object_type: str, query: str,
    result_count: int, status: int, outcome: str,
) -> None:
    """Record a bounded Entra directory search without storing the query text."""
    from fabric_shortcut_proxy import config

    if not getattr(config, "ENABLE_AUDIT_LOG", True):
        return
    fingerprint = hashlib.sha256(query.encode(), usedforsecurity=False).hexdigest()[:16]
    event = {
        "ts": time.time(),
        "request_id": request_id,
        "identity": identity or "-",
        "action": "entra_directory_search",
        "object_type": object_type,
        "query_length": len(query),
        "query_fingerprint": fingerprint,
        "result_count": int(result_count),
        "status": int(status),
        "outcome": outcome,
    }
    with _lock:
        _buf.append(event)
    _log.info("audit", **event)
    with _fh_lock:
        fh = _file_handle()
        if fh is not None:
            try:
                import json
                fh.write(json.dumps(event, separators=(",", ":")) + "\n")
                fh.flush()
            except OSError as exc:  # noqa: BLE001
                _log.warning("audit_file_write_failed", error=str(exc))


def record_reidentification(
    *,
    request_id: str,
    identity: str,
    method: str,
    status: int,
    outcome: str,
    reason: str,
    policy_id: str = "",
    table_id: str = "",
    column_id: str = "",
    token_fingerprint: str = "",
    case_reference: str = "",
    match_count: int | None = None,
    latency_ms: int | None = None,
) -> None:
    """Persist a required redacted re-identification audit event.

    This deliberately accepts no token, clear-text result, SQL, or credentials.
    ``AUDIT_LOG_FILE`` is required because the in-memory audit ring is not durable.
    """
    from fabric_shortcut_proxy import config

    if not getattr(config, "ENABLE_AUDIT_LOG", True):
        raise AuditUnavailable("re-identification requires ENABLE_AUDIT_LOG=1")
    if not (getattr(config, "AUDIT_LOG_FILE", "") or "").strip():
        raise AuditUnavailable("re-identification requires AUDIT_LOG_FILE")
    event = {
        "ts": time.time(),
        "request_id": request_id,
        "identity": identity or "-",
        "method": method,
        "action": "reidentification_request",
        "status": status,
        "outcome": _scrub(outcome),
        "reason": _scrub(reason),
    }
    for name, value in {
        "policy_id": policy_id,
        "table_id": table_id,
        "column_id": column_id,
        "token_fingerprint": token_fingerprint,
        "case_reference": case_reference,
    }.items():
        if value:
            event[name] = _scrub(value)
    if match_count is not None:
        event["match_count"] = int(match_count)
    if latency_ms is not None:
        event["latency_ms"] = int(latency_ms)
    with _fh_lock:
        fh = _file_handle()
        if fh is None:
            raise AuditUnavailable("re-identification audit file is unavailable")
        try:
            import json
            fh.write(json.dumps(event, separators=(",", ":")) + "\n")
            fh.flush()
        except OSError as exc:
            raise AuditUnavailable("re-identification audit write failed") from exc
    with _lock:
        _buf.append(event)
    _log.info("audit", **event)


def recent(limit: int = 100) -> list[dict]:
    """Return the most recent audit events (newest last)."""
    with _lock:
        items = list(_buf)
    return items[-limit:]


def record_governance(event: dict) -> None:
    """Use the audit sinks, but do not expose governance in the general audit ring."""
    from fabric_shortcut_proxy import config

    if not config.ENABLE_AUDIT_LOG:
        return
    started = time.perf_counter()
    failed = False
    try:
        _log.info("audit", **event)
        with _fh_lock:
            fh = _file_handle()
            if fh is not None:
                fh.write(json.dumps(event, separators=(",", ":")) + "\n")
                fh.flush()
            elif config.AUDIT_LOG_FILE.strip():
                failed = True
    except Exception:  # noqa: BLE001 - telemetry must not fail publication or serving
        failed = True
    with _lock:
        _governance_health["events_evicted"] += len(_governance) == _governance.maxlen
        _governance_health["sink_failures"] += failed
        _governance_health["lineage_truncated"] += bool(event.get("lineage_truncated"))
        _governance_health["events_recorded"] += 1
        elapsed = (time.perf_counter() - started) * 1000
        _governance_health["collection_time_ms"] += elapsed
        _governance_health[f"{event['activity']}_collection_time_ms"] += elapsed
        _governance.append(event)


def governance_snapshot() -> tuple[list[dict], dict]:
    from fabric_shortcut_proxy import config

    with _lock:
        events = list(_governance) if config.ENABLE_AUDIT_LOG else []
        health = dict(_governance_health)
    return events, {
        **health, "enabled": config.ENABLE_AUDIT_LOG,
        "audit_file_configured": bool(config.AUDIT_LOG_FILE.strip()),
        "ring_capacity": _governance.maxlen,
        "oldest_retained_at": min((event["ts"] for event in events), default=None),
    }


def note_missing_governance_lineage() -> None:
    with _lock:
        _governance_health["missing_lineage"] += 1


def read_governance_audit_tail() -> tuple[list[dict], dict]:
    """Read a bounded window of the configured audit file, never other audit entries."""
    from fabric_shortcut_proxy import config

    health = {
        "audit_file_available": False, "audit_file_window_truncated": False,
        "audit_file_read_failed": False, "audit_file_invalid_lines": 0,
    }
    path = config.AUDIT_LOG_FILE.strip()
    if not config.ENABLE_AUDIT_LOG or not path:
        return [], health
    try:
        with open(path, "rb") as fh:
            size = fh.seek(0, 2)
            offset = max(0, size - _GOVERNANCE_FILE_TAIL_BYTES)
            fh.seek(offset)
            payload = fh.read(size - offset)
    except FileNotFoundError:
        return [], health
    except OSError:
        health["audit_file_read_failed"] = True
        return [], health
    health["audit_file_available"] = True
    health["audit_file_window_truncated"] = bool(offset)
    if offset:
        payload = payload.partition(b"\n")[2]
    lines = payload.splitlines()
    found: deque[dict] = deque(maxlen=_governance.maxlen)
    for line in lines:
        try:
            row = json.loads(line)
        except (ValueError, RecursionError):
            health["audit_file_invalid_lines"] += 1
            continue
        if isinstance(row, dict) and row.get("action") == "tokenization_governance":
            if len(found) == found.maxlen:
                health["audit_file_window_truncated"] = True
            found.append(row)
    return list(found), health


def recent_for_tenant(
    tenant_id: str,
    limit: int = 100,
) -> list[dict]:
    """Return only audit events explicitly owned by one tenant."""
    normalized = str(tenant_id).strip()
    if not normalized:
        raise ValueError("tenant_id is required for tenant audit export")
    bounded_limit = max(1, min(int(limit), 512))
    with _lock:
        items = [
            item
            for item in _buf
            if item.get("tenant_id") == normalized
        ]
    return items[-bounded_limit:]
