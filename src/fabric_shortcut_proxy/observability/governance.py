"""Tokenization lineage and dataset-level publication/delivery audit events."""
from __future__ import annotations

import hashlib
import json
import re
import time
import uuid
from dataclasses import asdict, dataclass

from fabric_shortcut_proxy.observability import audit

_KINDS = {"durable_token", "deterministic_hash", "random_token", "static_mask", "partial_token"}
_IDENTIFIER = re.compile(r"""[\w ./:@$#\[\]"`-]{1,256}\Z""")
_OPAQUE = re.compile(r"(?:[0-9a-f]{32}|[0-9a-f]{64})\Z")
_STARTED = time.time()
MAX_EVENT_ASSIGNMENTS = 128


def opaque_id(*parts: str) -> str:
    return hashlib.sha256(json.dumps(parts, separators=(",", ":")).encode()).hexdigest()


def new_operation() -> str:
    return uuid.uuid4().hex


def _identifier(value, default="unavailable") -> str:
    if isinstance(value, str) and "://" not in value and _IDENTIFIER.fullmatch(value):
        return value
    return default


@dataclass(frozen=True, slots=True)
class Assignment:
    policy_id: str
    policy_version: str
    domain: str
    source_system: str
    source_table: str
    source_column: str
    dataset: str
    dataset_column: str
    publication_path: str

    @classmethod
    def from_dict(cls, raw: dict) -> Assignment:
        return cls(*(_identifier(raw.get(name)) for name in cls.__dataclass_fields__))


def assignments(columns, *, source_system, source_table, dataset, publication_path):
    result = []
    for column in columns or ():
        transform = column.transform
        if transform is None or transform.kind not in _KINDS:
            continue
        policy = getattr(transform, "segment_policy", None)
        explicit_id = getattr(column, "policy_id", None)
        policy_id = explicit_id or getattr(policy, "policy_id", None) or "legacy-inline"
        version = getattr(column, "policy_version", None) or getattr(policy, "policy_version", None)
        if version is None and not explicit_id:
            version = opaque_id(
                transform.kind, transform.domain or "", transform.normalization, transform.key_ref or "",
            )[:16]
        result.append(Assignment.from_dict({
            "policy_id": policy_id,
            "policy_version": str(version) if version is not None else None,
            "domain": (getattr(policy, "domain", None) or transform.domain
                       or (column.name if transform.kind == "deterministic_hash" else policy_id)),
            "source_system": source_system,
            "source_table": source_table,
            "source_column": column.source_name,
            "dataset": dataset,
            "dataset_column": column.name,
            "publication_path": publication_path,
        }))
    return tuple(result)


def sql_assignments(table):
    return assignments(getattr(table, "schema", None),
                       source_system=getattr(table, "connection_id", None),
                       source_table=getattr(table, "source_table", None), dataset=table.name,
                       publication_path="shortcut")


def mount_assignments(mount):
    # The configured mount ID is the stable source identity. Do not include its URL or root.
    ident = f"mount:{mount.bucket}"
    return assignments(mount.columns, source_system=ident, source_table=ident,
                       dataset=ident, publication_path="shortcut")


def mirror_assignments(target, table):
    dataset = ".".join(part for part in (table.schema, table.target_table) if part)
    return assignments(table.columns, source_system=target.connection_id,
                       source_table=table.source_table, dataset=f"mirror:{target.id}:{dataset}",
                       publication_path="open_mirror")


def split_generation(split):
    generation_id = getattr(split, "generation_id", "")
    if generation_id and generation_id != "legacy":
        return opaque_id(generation_id, split.table.name)
    staged_key = split.object_key.split("/", 2)
    if len(staged_key) == 3 and staged_key[0] == "generations":
        return opaque_id(staged_key[1], split.table.name)
    snapshot_id = getattr(split, "governance_snapshot_id", None)
    return opaque_id(split.table.name, str(snapshot_id if snapshot_id is not None else split.watermark_ms),
                     *(repr(item) for item in split_assignments(split)))


def sql_generation(table, snapshot_id):
    return opaque_id(table.name, str(snapshot_id), *(repr(item) for item in sql_assignments(table)))


def split_assignments(split):
    lineage = getattr(split, "governance_lineage", None)
    return sql_assignments(split.table) if lineage is None else lineage


def record_publication(lineage, generation, operation, *, rows=None, success=True):
    if lineage:
        _record("publication", lineage, generation, operation,
                outcome="success" if success else "failed", rows=rows)


def note_missing_lineage():
    audit.note_missing_governance_lineage()


def _record(kind, lineage, generation, operation, *, outcome, rows=None,
            bytes_=None, status=None, principal=None):
    event = {
        "ts": time.time(),
        "action": "tokenization_governance",
        "activity": kind,
        "event_id": opaque_id(kind, generation, operation, outcome),
        "generation": generation,
        "operation_id": operation,
        "outcome": outcome,
        "assignments": [asdict(item) for item in lineage[:MAX_EVENT_ASSIGNMENTS]],
    }
    if len(lineage) > MAX_EVENT_ASSIGNMENTS:
        event["lineage_truncated"] = True
    if any("unavailable" in item.values() for item in event["assignments"]):
        event["lineage_incomplete"] = True
    for field, val in (("rows", rows), ("bytes", bytes_), ("status", status),
                       ("principal_ref", principal)):
        if val is not None:
            event[field] = val
    audit.record_governance(event)


def observe_delivery(request, lineage, generation):
    if lineage:
        identity = getattr(request.state, "identity", "") or ""
        request.scope["fsp.tokenized_delivery"] = (
            lineage, generation, new_operation(),
            opaque_id(identity) if identity and identity != "-" else None,
        )


class DeliveryAuditMiddleware:
    """Count S3 body bytes accepted by ASGI, not bytes advertised by headers."""

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or scope["method"] != "GET":
            await self.app(scope, receive, send)
            return
        sent = 0
        finished = False
        status = None
        expected = None

        async def track(message):
            nonlocal sent, status, finished, expected
            await send(message)
            if "fsp.tokenized_delivery" not in scope:
                return
            if message["type"] == "http.response.start":
                status = message["status"]
                expected = next(
                    (int(value) for key, value in message.get("headers", ())
                     if key == b"content-length" and value.isdigit()),
                    None,
                )
            elif message["type"] == "http.response.body":
                if status in (200, 206):
                    sent += len(message.get("body", b""))
                finished = not message.get("more_body", False)

        try:
            await self.app(scope, receive, track)
        finally:
            delivery = scope.get("fsp.tokenized_delivery")
            if delivery is not None:
                lineage, generation, operation, principal = delivery
                if status in (200, 206):
                    outcome = "success" if finished and expected in (None, sent) else "incomplete"
                else:
                    outcome = "failed"
                _record("delivery", lineage, generation, operation, outcome=outcome,
                        bytes_=sent, status=status, principal=principal)


def inventory():
    from fabric_shortcut_proxy import config
    from fabric_shortcut_proxy.open_mirror.config import load_targets
    from fabric_shortcut_proxy.storage.mounts import get_mount, mount_ids

    return (
        [item for table in config.TABLES for item in sql_assignments(table)]
        + [item for name in mount_ids()
           if (mount := get_mount(name)) is not None and mount.format
           for item in mount_assignments(mount)]
        + [item for target in load_targets() if target.enabled
           for table in target.tables if table.enabled
           for item in mirror_assignments(target, table)]
    )


def _summarize(events):
    successes = [event for event in events if event["outcome"] == "success"]
    return {
        "publication_events": sum(event["activity"] == "publication" for event in successes),
        "publication_rows_measured": sum(event.get("rows", 0) for event in successes),
        "publication_events_with_measured_rows": sum("rows" in event for event in successes),
        "delivery_requests": sum(event["activity"] == "delivery" for event in events),
        "successful_deliveries": sum(event["activity"] == "delivery" for event in successes),
        "delivery_bytes_measured": sum(event.get("bytes", 0) for event in events),
        "failures": len(events) - len(successes),
        "last_observed_at": max((event["ts"] for event in events), default=None),
        "last_publication_at": max(
            (event["ts"] for event in events if event["activity"] == "publication"), default=None,
        ),
        "last_delivery_at": max(
            (event["ts"] for event in events if event["activity"] == "delivery"), default=None,
        ),
    }


def _safe_retained_event(raw):
    if not isinstance(raw, dict) or raw.get("action") != "tokenization_governance":
        return None
    if (raw.get("activity") not in ("publication", "delivery")
            or raw.get("outcome") not in ("success", "failed", "incomplete")):
        return None
    timestamp = raw.get("ts")
    if type(timestamp) not in (float, int) or not 0 <= timestamp <= 2**63 - 1:
        return None
    keys = ("event_id", "generation", "operation_id")
    if not all(isinstance(raw.get(key), str) and _OPAQUE.fullmatch(raw[key]) for key in keys):
        return None
    rows = raw.get("assignments")
    if not isinstance(rows, list) or not rows or len(rows) > MAX_EVENT_ASSIGNMENTS:
        return None
    if not all(isinstance(item, dict) for item in rows):
        return None
    event = {key: raw[key] for key in ("ts", "action", "activity", "outcome", *keys)}
    event["assignments"] = [asdict(Assignment.from_dict(item)) for item in rows]
    for field in ("rows", "bytes", "status"):
        if type(raw.get(field)) is int and 0 <= raw[field] <= 2**63 - 1:
            event[field] = raw[field]
    if isinstance(raw.get("principal_ref"), str) and _OPAQUE.fullmatch(raw["principal_ref"]):
        event["principal_ref"] = raw["principal_ref"]
    for field in ("lineage_truncated", "lineage_incomplete"):
        if raw.get(field) is True:
            event[field] = True
    return event


def report(*, start=None, end=None, policy_id=None, domain=None, source_system=None, dataset=None):
    filters = {key: value for key, value in (
        ("policy_id", policy_id), ("domain", domain), ("source_system", source_system),
        ("dataset", dataset),
    ) if value is not None}

    def matches(item):
        return all(item.get(key) == value for key, value in filters.items())

    retained, telemetry = audit.governance_snapshot()
    persisted, file_health = audit.read_governance_audit_tail()
    file_events = []
    invalid = 0
    for raw in persisted:
        valid = _safe_retained_event(raw)
        if valid is None:
            invalid += 1
        else:
            file_events.append(valid)
    inventory_available = True
    try:
        current = [asdict(item) for item in inventory()]
    except (ValueError, OSError, TypeError):
        current = []
        inventory_available = False
    current = [item for item in current if matches(item)]
    events = []
    seen = set()
    for event in sorted(file_events + retained, key=lambda event: event["ts"]):
        if event["event_id"] in seen or (start is not None and event["ts"] < start):
            continue
        if end is not None and event["ts"] >= end:
            continue
        lineage = [item for item in event["assignments"] if matches(item)]
        if lineage:
            events.append({**event, "assignments": lineage})
            seen.add(event["event_id"])

    observed_ids = {
        (key, item[key])
        for item in current + [item for event in events for item in event["assignments"]]
        for key in filters
    }
    incomplete = (
        not inventory_available or invalid or any(
            event.get("lineage_incomplete") or event.get("lineage_truncated") for event in events
        ) or any(telemetry[key] for key in (
            "sink_failures", "events_evicted", "lineage_truncated", "missing_lineage",
        )) or any(file_health[key] for key in (
            "audit_file_window_truncated", "audit_file_read_failed", "audit_file_invalid_lines",
        )) or (telemetry["audit_file_configured"] and not file_health["audit_file_available"])
        or (start is not None and start < _STARTED)
    )

    def grouped(dimensions):
        groups = {}

        def group(item):
            key = tuple(item[field] for field in dimensions)
            datasets, grouped_events = groups.setdefault(key, (set(), {}))
            datasets.add(item["dataset"])
            return grouped_events

        for item in current:
            group(item)
        for event in events:
            for item in event["assignments"]:
                group(item)[event["event_id"]] = event
        return [
            {**dict(zip(dimensions, key, strict=True)), "datasets": sorted(datasets),
             **_summarize(list(grouped_events.values()))}
            for key, (datasets, grouped_events) in sorted(groups.items())
        ]

    return {
        "schema_version": 1,
        "filters": {
            **{key: value if (key, value) in observed_ids else None
               for key, value in filters.items()},
            "start": start, "end": end,
        },
        "telemetry": {
            **telemetry, **file_health, "invalid_audit_events": invalid,
            "observed": bool(events), "process_started_at": _STARTED,
            "status": (
                "unavailable" if not telemetry["enabled"]
                else "incomplete" if incomplete
                else "observed" if events else "none_observed"
            ),
            "coverage": (
                "local_audit_window" if telemetry["enabled"] else "unavailable"
            ),
            "downstream_activity": "unobservable", "inventory_available": inventory_available,
        },
        "assignments": current,
        "totals": _summarize(events),
        "groups": grouped(("policy_id", "domain", "source_system")),
        "by_policy": grouped(("policy_id",)),
        "by_domain": grouped(("domain",)),
        "by_source_system": grouped(("source_system",)),
        "events": events,
    }
