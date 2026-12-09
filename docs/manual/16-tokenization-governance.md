# Tokenization governance

The governance report lists configured tokenized columns and the activity FSP
observed for them. It reads the existing tokenization assignments. It does not
create or modify policies.

## Report and export

Call `GET /_config/api/tokenization/governance` on a Python FSP server or
Manager. Use the normal operator login. The endpoint always requires
`audit.read`, even when global authorization enforcement is disabled. The
`auditor` and `system_administrator` roles have this permission. A monitor
viewer does not. The report is not tenant-filtered; grant the role only to
operators permitted to see audit data for the entire deployment.

The response is JSON. Add `download=true` to download the same report. The
following example uses an existing operator token stored in `FSP_ADMIN_TOKEN`:

```bash
curl -fsS -G https://fsp.example/_config/api/tokenization/governance \
  -H "X-Admin-Token: $FSP_ADMIN_TOKEN" \
  --data-urlencode "start=2026-12-01T00:00:00Z" \
  --data-urlencode "end=2026-12-02T00:00:00Z" \
  --data-urlencode "policy_id=customer-id" \
  --data-urlencode "download=true" \
  -o tokenization-governance.json
```

`start` is inclusive and `end` is exclusive. Time bounds require a time zone
and apply to events, not the current inventory. `policy_id`, `domain`,
`source_system`, and `dataset` are exact-match filters and can be combined.
Use `by_policy`, `by_domain`, `by_source_system`, or `groups` to find the
dataset ID. Query that ID to inspect the current assignments and matching audit
events. Event timestamps are UTC Unix seconds.

SQL source IDs are the configured connection IDs. For an object-store shortcut,
the mount ID identifies both the configured source and the served dataset. For
Open Mirror, the dataset ID uses the target ID and mirrored table name. Events
include the policy version, domain, source and output column IDs, and an opaque
generation ID. Mask and partial-token policies report their configured version.
Durable and random policies report a revision derived from their non-secret
settings; inline transforms use the ID `legacy-inline`. Tasks queued before
this upgrade can lack revision information. Events do not include object paths,
connection parameters, key
references, mask settings, source values, or tokens.

When rotating a SQL tokenization key, publish under a new policy version or
key reference. A secret changed in place without a corresponding policy
revision does not change the initial SQL shortcut snapshot identity.
On upgrade, SQL shortcut object keys change once for tokenized tables. Older
keys did not include the policy assignment. The new keys prevent a cached
file produced under an earlier configuration from being served and audited
as if the current assignment produced it. Untokenized SQL tables and
object-store mounts with only legacy inline transforms keep their existing
cache keys.

## What is counted

| Activity | What it measures |
| --- | --- |
| Publication | Materialized SQL splits, refresh candidates, tokenized mount copies, and finalized Open Mirror landing-zone batches. Counts are measured output rows when available, not counts of non-null transformed values. A failure may occur before FSP can assign a generation or measure rows. |
| Delivery | Python FSP GETs for known tokenized data objects, including range responses and FSP cache hits. FSP counts bytes accepted by its HTTP send path. This does not prove the client received or processed them. A rejected range or incomplete send contributes a failure; metadata, list, and HEAD operations are excluded. |

Publishing does not count as delivery. An event for a file with several
tokenized columns is associated with each applicable policy, but counts once
in the dataset total and once per matching group. Group counts overlap:
do not add them together to calculate dataset totals. Retransmission of the
same audit event ID is deduplicated; distinct HTTP requests, including
repeated reads of the same range, have different operation IDs. When S3
authentication exposes a verified principal, the event contains a hashed
principal reference. FSP generates the request operation ID instead of
storing client-supplied correlation headers.

An HTTP object or range delivery does not mean that any particular column or
row was queried. Fabric queries, direct OneLake access to Open Mirror files,
and reads from a downstream cache are unobservable to FSP. A zero in the
report means no matching observation in the reported window, not proof of no
usage. This endpoint does not collect C++ Agent delivery telemetry or combine
Python Agent-local rings across replicas.

## Retention and gaps

`ENABLE_AUDIT_LOG` controls collection. The report reads the process's last 512
governance events and, if `AUDIT_LOG_FILE` is configured, adds up to 512
governance events from the active file's last 4 MiB. The configured audit sink
can retain additional history outside this window. Use deployment log
rotation and retention controls for that file and the structured audit logs.
The report does not query rotated files or logs on other replicas. The
monitor log view excludes these events; restrict access to the audit file
and infrastructure logs to operators allowed to review audit data.

The `telemetry` object reports disabled collection, sink/read failures,
evictions, incomplete lineage, file-window limits, and local collection time.
Audit writes use the existing audit file sink and do not fail the publish or
read when that sink is unavailable. A process exit between committing output
and writing its audit event can leave a gap. Use `event_id` to deduplicate
exports collected from multiple audit sinks. Treat `none_observed`,
`incomplete`, and `unavailable` as different results.
