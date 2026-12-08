"""
Operator console — the Manager's ``/_manager`` admin page (SCALE_ARCHITECTURE_PLAN
§14, Phase 4).

Serves a **self‑contained** HTML page (no external assets) that monitors the Agent
fleet and lets an operator **start / stop / restart / drain** individual Agents
from a browser, plus a small JSON admin API that backs the page (and is scriptable):

    GET  /_manager                              -> the console HTML
    GET  /_manager/api/fleet                    -> fleet snapshot (JSON)
    POST /_manager/api/agents/{name}/{action}   -> start|stop|restart|drain

start/stop/restart act through the existing :class:`~enterprise.control.supervisor.AgentSupervisor`
(process control); drain queues a :class:`~enterprise.control.contract.Drain` command that the
Agent picks up on its next heartbeat (graceful recycle). Mutating actions are
guarded by ``ADMIN_TOKEN`` when set (``X-Admin-Token`` header or ``?token=``);
reads stay open. The whole router is gated behind ``ENABLE_ADMIN_UI`` and mounted
*before* the gateway catch‑all so it never touches the S3 data path.
"""
from __future__ import annotations

import asyncio
import hmac
from importlib.metadata import PackageNotFoundError, version as package_version
import time

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import HTMLResponse

from fabric_shortcut_proxy import config
from enterprise.control.contract import ControlCommand, Drain
from enterprise.control.registry import Registry
from enterprise.control.supervisor import AgentSupervisor
from enterprise.control.lifecycle import MaterializerLifecycle
from fabric_shortcut_proxy.observability.logging import get_logger

log = get_logger(__name__)

_MANAGER_STARTED_AT = time.time()


def _package_version() -> str:
  try:
    return package_version("fabric-shortcut-proxy")
  except PackageNotFoundError:
    return "3.2.4"

_ACTIONS = ("start", "stop", "restart", "drain")


def fleet_snapshot(
    registry: Registry,
    supervisors: list[AgentSupervisor],
    *,
    gateway: object | None = None,
    token_required: bool = False,
) -> dict:
    """Combine per‑Agent supervisor state (process) with the registry view
    (heartbeat/serving) into one JSON‑able fleet snapshot for the console."""
    public = {r["agent_id"]: r for r in registry.list_public()}
    dead = set(registry.dead_agents())

    agents: list[dict] = []
    alive_procs = 0
    supervised_ids = set()
    for sup in supervisors:
      supervised_ids.add(sup.name)
      env = sup.env or {}
      alive = sup.is_alive
      if alive:
        alive_procs += 1
      rec = public.get(sup.name)
      agents.append({
        "name": sup.name,
        "pid": sup.pid,
        "supervised": sup.is_running,
        "process_alive": alive,
        "crash_looped": sup.crash_looped,
        "restart_count": sup.restart_count,
        "port": int(env["PORT"]) if str(env.get("PORT", "")).isdigit() else None,
        "shard_index": int(env.get("AGENT_SHARD_INDEX", 0) or 0),
        "shard_count": int(env.get("AGENT_SHARD_COUNT", 1) or 1),
        "shard_strategy": str(env.get("SHARD_STRATEGY", "modulo") or "modulo"),
        "registered": rec is not None,
            "runtime": "python",
            "edition": "enterprise",
            "os": rec["os"] if rec else None,
            "version": rec["version"] if rec else None,
        "heartbeat_age": rec["seconds_since_heartbeat"] if rec else None,
        "serving_tables": rec["serving_tables"] if rec else [],
        "epochs": rec["epochs"] if rec else {},
        "pending_commands": rec["pending_commands"] if rec else 0,
        "dead": sup.name in dead,
        # Memory monitoring
        "rss_mb": round(sup.rss_mb, 2),
        "avg_rss_mb": round(sup.avg_rss_mb, 2),
        "peak_rss_mb": round(sup.peak_rss_mb, 2),
        "memory_alert_threshold_mb": sup.memory_alert_threshold_mb,
        "memory_restart_threshold_mb": sup.memory_restart_threshold_mb,
      })

    external_alive = 0
    for agent_id, rec in public.items():
      if agent_id in supervised_ids:
        continue
      is_dead = agent_id in dead
      alive = not is_dead
      if alive:
        external_alive += 1
      health = rec.get("health", {}) or {}
      rss_mb = int(health.get("mem_bytes", 0) or 0) / (1024 * 1024)
      agents.append({
        "name": agent_id,
        "pid": None,
        "supervised": False,
        "process_alive": alive,
        "crash_looped": False,
        "restart_count": 0,
        "port": rec.get("port"),
        "shard_index": None,
        "shard_count": None,
        "shard_strategy": "external",
        "registered": True,
            "runtime": "python",
            "edition": "enterprise",
            "os": rec.get("os"),
            "version": rec.get("version"),
        "heartbeat_age": rec["seconds_since_heartbeat"],
        "serving_tables": rec["serving_tables"],
        "epochs": rec["epochs"],
        "pending_commands": rec["pending_commands"],
        "dead": is_dead,
        "rss_mb": round(rss_mb, 2),
        "avg_rss_mb": round(rss_mb, 2),
        "peak_rss_mb": round(rss_mb, 2),
        "memory_alert_threshold_mb": 0,
        "memory_restart_threshold_mb": 0,
      })

    registered = registry.count()
    alive_registered = registered - len(dead)
    total_alive = alive_procs + external_alive
    ready = total_alive >= 1 and not any(s.crash_looped for s in supervisors)
    return {
        "role": "manager",
      "version": _package_version(),
      "manager_uptime_seconds": max(0, time.time() - _MANAGER_STARTED_AT),
        "ready": ready,
      "agents_total": len(agents),
      "agents_alive": total_alive,
        "agents_registered": registered,
        "agents_registered_alive": alive_registered,
        "gateway_enabled": gateway is not None,
        "gateway_targets": alive_registered if gateway is not None else 0,
        "admin_token_required": token_required,
        "agents": agents,
    }


def create_admin_router(
    registry: Registry,
    supervisors: list[AgentSupervisor],
    *,
    gateway: object | None = None,
    token: str = "",
    scale=None,
    shutdown=None,
    leadership_check=None,
    rolling_event=None,
    lifecycle: MaterializerLifecycle | None = None,
) -> APIRouter:
    """Build the ``/_manager`` console + admin‑API router."""
    router = APIRouter()
    token_required = bool(token)

    def _by_name(name: str):
        # Rebuild per request so a live-scaled fleet is always actionable.
        for s in supervisors:
            if s.name == name:
                return s
        return None

    def _check_token(request: Request) -> None:
        from fabric_shortcut_proxy.security.authorization import (
          authenticate_request,
          bearer_token,
        )
        from fabric_shortcut_proxy.security.authorization_middleware import (
          authorization_enforced,
        )

        user = getattr(request.state, "user", None)
        if user is None:
            user = authenticate_request(
                "", request.cookies.get("fsp_session", ""),
                bearer_token(request.headers.get("authorization", "")),
            )
        if user is not None:
            if not user.can("system.admin"):
                raise HTTPException(403, "system administrator permission required")
            origin = request.headers.get("origin")
            if (
                request.headers.get("sec-fetch-site") == "cross-site"
                or (origin and origin.rstrip("/") != str(request.base_url).rstrip("/"))
            ):
                raise HTTPException(403, "same-origin operator request required")
            request.state.user = user
            if lifecycle is not None:
                lifecycle.ensure_idle()
            return
        supplied = request.headers.get("x-admin-token") or request.query_params.get("token") or ""
        if token_required and hmac.compare_digest(supplied, token):
            if lifecycle is not None:
                lifecycle.ensure_idle()
            return
        if authorization_enforced(request.url.path):
            raise HTTPException(401, "administrator authentication required")
        if not token_required:
            return
        raise HTTPException(status_code=401, detail="admin token required")

    def _check_leader() -> None:
        if leadership_check is None:
            return
        try:
            leadership_check()
        except Exception as exc:
            raise HTTPException(
                status_code=503,
                detail=f"Manager is not primary: {exc}",
                headers={"Retry-After": "1"},
            ) from exc

    async def _respawn(sup: AgentSupervisor) -> None:
        await sup.stop()
        await sup.start()

    @router.get("/_manager/api/materializers")
    async def materializers() -> dict:
        if lifecycle is None:
            raise HTTPException(409, "materializer lifecycle control is unavailable")
        return await lifecycle.preview()

    @router.get("/_manager/api/materializers/operation")
    async def materializer_operation() -> dict:
        if lifecycle is None:
            raise HTTPException(409, "materializer lifecycle control is unavailable")
        return lifecycle.status()

    @router.post("/_manager/api/materializers/operations", status_code=202)
    async def operate_materializers(request: Request) -> dict:
        _check_token(request)
        _check_leader()
        if lifecycle is None:
            raise HTTPException(409, "materializer lifecycle control is unavailable")
        user = getattr(request.state, "user", None)
        if user is None and not token_required:
            raise HTTPException(401, "administrator authentication required")
        if request.headers.get("x-fsp-operation") != "materializer-lifecycle":
            raise HTTPException(400, "X-FSP-Operation: materializer-lifecycle is required")
        try:
            body = await request.json()
        except ValueError as exc:
            raise HTTPException(400, "JSON operation body required") from exc
        if not isinstance(body, dict) or not all(
            isinstance(body.get(key), str) for key in ("action", "target", "configuration_revision")
        ):
            raise HTTPException(400, "action, target and configuration_revision strings are required")
        return await lifecycle.start(
            body["action"], body["target"], body["configuration_revision"],
            user.user_id if user is not None else "admin-token",
        )

    @router.get("/_manager", response_class=HTMLResponse)
    async def manager_page() -> str:
      return _ADMIN_HTML.replace("__FSP_VERSION__", _package_version())

    @router.get("/_manager/api/authorization/me")
    async def manager_authorization(request: Request) -> dict:
      """Expose safe current-principal permissions for the Manager UI."""
      import os
      from fabric_shortcut_proxy.security.authorization import authenticate_request, bearer_token

      user = getattr(request.state, "user", None)
      if user is None:
        user = authenticate_request(
          request.headers.get("x-admin-token", ""),
          request.cookies.get("fsp_session", ""),
          bearer_token(request.headers.get("authorization", "")),
        )
      if user is None and os.environ.get("FSP_AUTHZ_ENFORCE", "0").strip() != "1":
        return {"ok": True, "enforced": False, "permissions": ["*"]}
      if user is None:
        raise HTTPException(status_code=401, detail="authentication required")
      return {"ok": True, "user": user.to_public(),
          "enforced": True, "permissions": sorted(user.permissions())}

    @router.get("/_manager/api/authorization/msal-config")
    async def manager_msal_config() -> dict:
      """Return non-secret MSAL browser configuration for the Manager UI."""
      enabled = bool(config.ENTRA_ENABLED and config.ENTRA_TENANT_ID and config.ENTRA_SPA_CLIENT_ID)
      scope_resource = (
        f"api://{config.ENTRA_API_CLIENT_ID}"
        if config.ENTRA_API_CLIENT_ID else str(config.ENTRA_API_AUDIENCE or "").rstrip("/")
      )
      authority = (
        f"https://login.microsoftonline.com/{config.ENTRA_TENANT_ID}/v2.0"
        if config.ENTRA_TENANT_ID else ""
      )
      return {"ok": True, "enabled": enabled, "client_id": config.ENTRA_SPA_CLIENT_ID,
          "authority": authority,
          "api_scope": (f"{scope_resource}/{config.ENTRA_API_SCOPE}"
                        if scope_resource and config.ENTRA_API_SCOPE else ""),
          "redirect_uri": config.ENTRA_REDIRECT_URI,
          "post_logout_redirect_uri": config.ENTRA_POST_LOGOUT_REDIRECT_URI}

    @router.get("/_manager/api/fleet")
    async def fleet() -> dict:
        return fleet_snapshot(registry, supervisors, gateway=gateway, token_required=token_required)

    @router.get("/_manager/api/health")
    async def health() -> dict:
        from enterprise.control.cluster_health import aggregate_health
        return aggregate_health(registry, supervisors)

    @router.get("/_manager/api/health/history")
    async def health_history(hours: float = 5) -> dict:
        from enterprise.control.cluster_health import health_history
        return {"history": health_history(limit=17280, hours=hours)}

    @router.get("/_manager/api/memory-history/{name}")
    async def memory_history(name: str) -> dict:
        """Get memory history (RSS samples in MB) for a specific agent."""
        sup = _by_name(name)
        if sup is None:
            raise HTTPException(status_code=404, detail=f"unknown agent {name!r}")
        # Return history as list of MB values (most recent at end)
        history_mb = [x / (1024 * 1024) for x in sup._memory_history]
        return {
            "agent": name,
            "history_mb": history_mb,
            "current_mb": sup.rss_mb,
            "peak_mb": sup.peak_rss_mb,
            "alert_threshold_mb": sup.memory_alert_threshold_mb,
            "restart_threshold_mb": sup.memory_restart_threshold_mb,
        }

    @router.post("/_manager/api/agents/{name}/{action}")
    async def agent_action(name: str, action: str, request: Request) -> dict:
        _check_token(request)
        _check_leader()
        action = action.lower()
        if action not in _ACTIONS:
            raise HTTPException(status_code=400, detail=f"unknown action {action!r}; expected one of {_ACTIONS}")
        if lifecycle is not None and action in {"drain", "restart"} and name in await lifecycle.targets():
            raise HTTPException(409, "use the materializer operations API to review and track this action")
        if config.MANAGER_SUPERVISION_MODE == "external" and action != "drain":
            raise HTTPException(
                status_code=409,
                detail="Kubernetes owns Agent lifecycle; use Deployment or StatefulSet replicas instead",
            )

        if action == "drain":
            ok = registry.queue_command(name, ControlCommand(kind="drain", drain=Drain()))
            log.info("admin_action", action="drain", agent=name, queued=ok)
            return {
                "ok": ok, "action": "drain", "agent": name,
                "note": "queued; the Agent drains on its next heartbeat" if ok
                        else "agent not registered — nothing queued",
            }

        sup = _by_name(name)
        if sup is None:
            raise HTTPException(status_code=404, detail=f"unknown agent {name!r}")

        if action == "stop":
            registry.remove(name)          # drop from gateway rotation immediately
            await sup.stop()
        elif action == "restart":
            registry.remove(name)          # drop from rotation; it re-registers on start
            await _respawn(sup)
        else:  # start
            if not sup.is_alive:
                await _respawn(sup)   # revive a stopped or crash‑looped Agent

        log.info("admin_action", action=action, agent=name, pid=sup.pid, alive=sup.is_alive)
        return {"ok": True, "action": action, "agent": name,
                "pid": sup.pid, "process_alive": sup.is_alive}

    @router.delete("/_manager/api/agents/{name}")
    async def forget_agent(name: str, request: Request) -> dict:
        """Remove a dead external Agent record from the Manager registry."""
        _check_token(request)
        _check_leader()
        rec = registry.get(name)
        if rec is None:
            raise HTTPException(status_code=404, detail=f"unknown agent {name!r}")
        if registry.is_alive(name):
            raise HTTPException(status_code=409, detail="refusing to forget an Agent with a live heartbeat")
        ok = registry.remove(name)
        log.info("admin_forget_agent", agent=name, removed=ok)
        return {"ok": ok, "action": "forget", "agent": name}

    @router.post("/_manager/api/rolling-restart")
    async def rolling_restart_action(request: Request) -> dict:
        _check_token(request)
        _check_leader()
        if lifecycle is not None:
            raise HTTPException(409, "use materializer operations to restart the complete cohort")
        if config.MANAGER_SUPERVISION_MODE == "external":
            raise HTTPException(
                status_code=409,
                detail="Kubernetes owns Agent lifecycle; use a Deployment rollout instead",
            )
        from enterprise.control.rolling import rolling_restart
        # Fire-and-forget: recycle Agents one at a time so >= N-1 keep serving.
        # The console's fleet poll shows them cycling.
        asyncio.create_task(rolling_restart(
            supervisors,
            is_healthy=registry.is_alive,
            health_timeout=config.ROLLING_RESTART_HEALTH_TIMEOUT,
            before_stop=registry.remove,
            on_event=rolling_event,
        ))
        log.info("admin_rolling_restart_started", agents=len(supervisors))
        return {"ok": True, "action": "rolling-restart", "agents": len(supervisors),
                "note": "restarting one Agent at a time; watch the fleet table"}

    if scale is not None:
        @router.post("/_manager/api/scale")
        async def scale_action(request: Request) -> dict:
            _check_token(request)
            _check_leader()
            if config.MANAGER_SUPERVISION_MODE == "external":
                raise HTTPException(
                    status_code=409,
                    detail="Kubernetes owns Agent lifecycle; scale the Deployment or StatefulSet instead",
                )
            body = await request.json()
            try:
                count = int(body.get("count"))
            except (TypeError, ValueError):
                raise HTTPException(status_code=400, detail="body must be {\"count\": <int >= 1>}")
            if count < 1:
                raise HTTPException(status_code=400, detail="count must be >= 1")
            try:
                result = await scale(count)
            except ValueError as exc:
                raise HTTPException(status_code=400, detail=str(exc))
            log.info("admin_scale", target=count, count=result.get("count"))
            return result

    if shutdown is not None:
        @router.post("/_manager/api/shutdown")
        async def shutdown_action(request: Request) -> dict:
            _check_token(request)
            _check_leader()
            log.info("admin_shutdown_requested")
            return await shutdown()

    return router


# ---------------------------------------------------------------------------
# Self‑contained console page with Fleet & Monitor tabs.
# ---------------------------------------------------------------------------
_ADMIN_HTML = r"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8"/>
<meta name="viewport" content="width=device-width, initial-scale=1"/>
<title>Fabric Shortcut Proxy — Manager</title>
<style>
  :root { color-scheme: dark; }
  * { box-sizing: border-box; }
  body { margin: 0; font: 14px/1.45 -apple-system, Segoe UI, Roboto, Helvetica, Arial, sans-serif;
         background: #0f1420; color: #e6e9ef; }
  header { padding: 12px 20px; border-bottom: 1px solid #232a3a; display: flex; align-items: center;
           gap: 12px; flex-wrap: wrap; background: #131a29; }
  h1 { font-size: 16px; margin: 0; font-weight: 650; letter-spacing: .2px; flex: 0 0 auto; }
  .tabs { display: flex; gap: 4px; margin-left: 0; border-bottom: none; }
  .tab-btn { background: transparent; border: none; border-bottom: 2px solid transparent; 
             padding: 8px 14px; cursor: pointer; color: #8a93a6; font-weight: 500; font-size: 13px;
             transition: all 0.2s; }
  .tab-btn.active { border-bottom-color: #3b82f6; color: #e6e9ef; }
  .tab-btn:hover { color: #c5cdd8; }
  .pill { padding: 3px 10px; border-radius: 999px; font-size: 12px; font-weight: 600; }
  .ok { background: #12351f; color: #6ee7a0; }
  .bad { background: #3a1620; color: #ff8098; }
  .muted { color: #8a93a6; }
  main { padding: 18px 20px; overflow-y: auto; height: calc(100vh - 52px); }
  .tab-content { display: none; }
  .tab-content.active { display: block; }
  .cards { display: flex; gap: 12px; flex-wrap: wrap; margin-bottom: 16px; }
  .card { background: #151c2c; border: 1px solid #232a3a; border-radius: 10px; padding: 12px 16px; min-width: 120px; }
  .card .n { font-size: 22px; font-weight: 700; }
  .card .l { font-size: 11px; text-transform: uppercase; letter-spacing: .6px; color: #8a93a6; }
  .card .sub { font-size: 11px; color: #8a93a6; margin-top: 4px; }
  table { border-collapse: collapse; width: 100%; }
  th, td { text-align: left; padding: 9px 12px; border-bottom: 1px solid #202737; white-space: nowrap; }
  th { font-size: 11px; text-transform: uppercase; letter-spacing: .5px; color: #8a93a6; font-weight: 600; }
  tr:hover td { background: #131a29; }
  .dot { display: inline-block; width: 9px; height: 9px; border-radius: 50%; margin-right: 7px; vertical-align: middle; }
  .green { background: #35d07f; } .red { background: #ff5c78; } .amber { background: #f5a623; }
  button { font: inherit; font-size: 12px; padding: 4px 10px; margin-right: 5px; border-radius: 7px;
           border: 1px solid #313a4f; background: #1c2740; color: #dfe6f2; cursor: pointer; }
  button:hover { background: #24365c; }
  button.stop { border-color: #5a2230; } button.stop:hover { background: #3a1622; }
  button:disabled { opacity: .4; cursor: not-allowed; }
  .hdr-right { margin-left: auto; display: flex; align-items: center; gap: 8px; }
  .version-badge { color: #8a93a6; font-size: 12px; white-space: nowrap; }
  .account-button { border-radius: 50%; width: 34px; height: 34px; padding: 0; font-size: 18px; }
  .account-popover { position: absolute; z-index: 20; right: 20px; top: 48px; width: 220px; padding: 12px; border: 1px solid #313a4f; border-radius: 8px; background: #151c2c; box-shadow: 0 12px 28px #0008; }
  .account-popover[hidden] { display: none; }
  .account-popover button { width: 100%; margin: 0 0 8px; }
  .navbtn { display: inline-block; font-size: 12px; font-weight: 600; text-decoration: none;
            padding: 5px 10px; border-radius: 7px; border: 1px solid #313a4f;
            background: #1c2740; color: #dfe6f2; }
  .navbtn:hover { background: #24365c; }
  input, select { font: inherit; padding: 4px 8px; border-radius: 7px; border: 1px solid #313a4f;
                  background: #0d1320; color: #e6e9ef; }
  #msg { margin: 0 0 12px; min-height: 18px; font-size: 13px; }
  .err { color: #ff8098; } .good { color: #6ee7a0; }
  code { color: #9fb4ff; }
  h2 { font-size: 13px; color: #8a93a6; text-transform: uppercase; letter-spacing: .05em;
       margin: 18px 0 8px; font-weight: 600; }
  .panel { background: #151c2c; border: 1px solid #232a3a; border-radius: 10px; overflow: hidden; margin-bottom: 16px; }
  .legend { display: flex; gap: 16px; color: #8a93a6; font-size: 12px; margin: 6px 2px 0; }
  .legend b { display: inline-block; width: 10px; height: 10px; border-radius: 2px; margin-right: 5px; vertical-align: middle; }
  .rq { display: grid; grid-template-columns: 150px 46px 1fr 90px; gap: 10px; align-items: center;
        padding: 6px 12px; border-bottom: 1px solid #202737; font-size: 12px; }
  .rq:hover { background: #131a29; }
  .rq .lag { font-variant-numeric: tabular-nums; }
  .empty { padding: 24px; color: #8a93a6; text-align: center; }
  .bar { height: 12px; border-radius: 3px; background: #202737; overflow: hidden; display: flex; min-width: 120px; }
  .bar > span { display: block; height: 100%; }
  .seg-sql { background: #8b5cf6; } .seg-gen { background: #22c55e; } .seg-cache { background: #38bdf8; }
  .tname { font-weight: 600; }
  .warnrow td { background: rgba(239,68,68,.06); }
  .monitor-controls { display: flex; gap: 12px; margin-bottom: 16px; align-items: center; }
  .monitor-controls label { color: #8a93a6; font-size: 12px; }
  .healthy { color: #4ade80; } .warning { color: #fcd34d; } .critical { color: #f87171; }
  .alert { padding: 10px 12px; border-bottom: 1px solid #2a3344; }
  .alert:last-child { border-bottom: 0; } .trend { display: flex; gap: 3px; padding: 12px; }
  .trend span { display: inline-block; width: 18px; height: 18px; border-radius: 3px;
    color: #111827; text-align: center; font-size: 11px; line-height: 18px; }
  .trend span.healthy { background: #4ade80; }
  .trend span.warning { background: #fcd34d; }
  .trend span.critical { background: #f87171; }
  .chart-wrap { position: relative; width: 100%; max-width: 760px; margin: 0 auto; }
  .chart-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(300px, 1fr)); gap: 10px; align-items: start; }
  .chart-panel { padding: 6px 8px 8px; }
  .health-chart { width: 100%; height: auto; aspect-ratio: 760 / 180; display: block; }
  .chart-label { fill: #8a93a6; font-size: 10px; }
  .chart-legend { display: flex; gap: 12px; padding: 6px 8px 0; font-size: 11px; flex-wrap: wrap; }
  .chart-tooltip { position: absolute; display: none; pointer-events: none; z-index: 2;
    background: #0b1220; border: 1px solid #526078; border-radius: 4px;
    padding: 7px 9px; color: #e5e7eb; font-size: 11px; white-space: nowrap; }
  .logbar { display: flex; align-items: center; gap: 10px; padding: 10px 12px; border-bottom: 1px solid #232a3a; flex-wrap: wrap; }
  .logbar .grow { flex: 1; min-width: 160px; }
  .logbar input[type=text] { width: 100%; }
  .logview { margin: 0; max-height: 440px; overflow: auto; padding: 10px 12px;
     font: 12px/1.5 "Cascadia Code", Consolas, Menlo, monospace; white-space: pre-wrap; word-break: break-word; }
  .logview .ln { display: block; padding: 0 2px; border-radius: 2px; }
  .logview .ln:hover { background: #131a29; }
  .logview .ln.lvl-err { color: #fca5a5; }
  .logview .ln.lvl-warn { color: #fcd34d; }
  .logview mark { background: #f5a623; color: #000; border-radius: 2px; padding: 0 1px; }
  .logmeta { color: #8a93a6; font-size: 12px; }
  details.section { margin: 18px 0 16px; }
  details.section > summary { cursor: pointer; color: #8a93a6; font-size: 13px;
    text-transform: uppercase; letter-spacing: .05em; font-weight: 600; }
  .mirror-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(260px, 1fr)); gap: 12px; padding: 12px; }
  .mirror-card { border: 1px solid #232a3a; border-radius: 8px; padding: 12px; background: #151c2c; }
  .mirror-card h3 { font-size: 14px; margin: 0 0 8px; }
  .mirror-meta { display: grid; grid-template-columns: auto 1fr; gap: 4px 10px; font-size: 12px; }
  .mirror-meta dt { color: #8a93a6; } .mirror-meta dd { margin: 0; text-align: right; overflow: hidden; text-overflow: ellipsis; }
  .mirror-tables { margin-top: 10px; border-top: 1px solid #232a3a; padding-top: 8px; }
  .mirror-table { display: flex; justify-content: space-between; gap: 8px; padding: 3px 0; font-size: 12px; }
</style>
</head>
<body>
<header>
  <h1>Fabric Shortcut Proxy · Manager</h1>
  <div class="tabs" id="tabs"></div>
  <span id="ready" class="pill muted">…</span>
  <span id="clock" class="muted" style="font-size:12px"></span>
  <span class="version-badge">v__FSP_VERSION__</span>
  <div class="hdr-right">
    <a class="navbtn" href="/_config">Config UI</a>
    <button class="account-button" id="accountButton" type="button" aria-expanded="false" aria-controls="accountPopover">&#128100; <span id="sessionIdentity">Not signed in</span></button>
    <div class="account-popover" id="accountPopover" hidden>
      <button id="btnEntraLogin">Sign in with Entra ID</button>
      <button id="btnLogout" style="display:none">Sign out</button>
      <div id="authMessage" class="muted"></div>
    </div>
    <label class="muted" id="toklabel" style="display:none">admin token
      <input id="token" type="password" size="16" placeholder="X-Admin-Token"/>
    </label>
    <label class="muted"><input id="auto" type="checkbox" checked/> auto‑refresh</label>
  </div>
</header>
<main>
  <!-- FLEET TAB -->
  <div id="fleetTab" class="tab-content active">
    <div class="cards" id="cards"></div>
    <p id="msg"></p>
    <div style="margin:0 0 12px">
      <div id="lifecycleActions">
        <button onclick="materializerAction('restart','all')">Restart materializers</button>
        <button onclick="materializerAction('drain','all')">Drain materializers</button>
        <button onclick="materializerAction('apply_configuration','all')">Apply saved configuration</button>
        <button class="stop" onclick="shutdownManager()">Shutdown Manager + all Agents</button>
      </div>
      <p class="muted" id="materializers">Drain gracefully recycles after current work finishes.
        Restart can recover stopped workers. Apply saved configuration restarts the full cohort.
        Environment or Helm overrides need a deployment change; Manager settings need a Manager restart.</p>
      <pre id="materializerStatus" role="status" style="white-space:pre-wrap"></pre>
    </div>
    <div style="margin:0 0 12px">
      <label><input type="checkbox" id="showMemoryTrends" onchange="toggleMemoryTrends()"/> Show memory trends</label>
    </div>
    <div id="memoryTrends" style="display:none; margin:12px 0">
      <h2>Agent Memory Trends</h2>
      <div id="memoryGraphs" style="display:grid; grid-template-columns: repeat(auto-fit, minmax(400px, 1fr)); gap: 12px; margin-bottom: 16px;"></div>
    </div>
    <div style="overflow-x:auto">
      <table>
        <thead><tr>
          <th>Agent</th><th>Type</th><th>State</th><th>PID</th><th>Port</th><th>Shard</th>
          <th>Restarts</th><th>Heartbeat</th><th>Memory (MB)</th><th>Serving</th><th>Actions</th>
        </tr></thead>
        <tbody id="rows"></tbody>
      </table>
    </div>
  </div>

  <!-- MONITOR TAB -->
  <div id="monitorTab" class="tab-content">
    <div class="monitor-controls">
      <label>Refresh every
        <select id="interval">
          <option value="2000">2s</option>
          <option value="5000" selected>5s</option>
          <option value="10000">10s</option>
          <option value="30000">30s</option>
        </select>
      </label>
      <button onclick="monitorRefresh()">Refresh</button>
      <button onclick="monitorReset()">Reset stats</button>
      <button onclick="pollOpenMirror(true)">Count landing-zone rows</button>
    </div>
    <div class="cards" id="monitorCards"></div>
    <div class="section">
      <h3>Cluster health</h3>
      <div class="cards" id="healthCards"></div>
      <h4>Manager host</h4>
      <div class="cards" id="hostCards"></div>
      <div id="healthAlerts" class="panel"></div>
      <label>History window
        <select id="healthHistoryLimit" onchange="monitorRefresh()">
          <option value="1">1 hour</option>
          <option value="5" selected>5 hours</option>
          <option value="24">24 hours</option>
        </select>
      </label>
      <div class="panel" id="healthTrend"></div>
    </div>
    <details class="section">
    <summary>Open Mirror publishing and mirroring</summary>
    <div class="cards" id="mirrorCards"></div>
    <div class="mirror-grid panel" id="mirrorGrid"><div class="empty">Loading Open Mirror status…</div></div>
    </details>

    <details class="section">
    <summary>Per-table read &amp; query statistics</summary>
    <div class="panel">
      <div style="overflow-x:auto">
        <table id="tbl">
          <thead><tr>
            <th>Table</th><th>Ver</th><th>Splits</th><th>Rows</th>
            <th>Requests</th><th id="thMeta">Meta</th><th id="thManifest">Manifest</th><th>Data</th><th>Errors</th>
            <th>Cache&nbsp;hit</th><th>Avg&nbsp;SQL</th><th>p95&nbsp;SQL</th>
            <th>Avg&nbsp;gen</th><th>Avg&nbsp;lag</th><th>p95&nbsp;lag</th><th>Bytes</th><th>Last&nbsp;read</th>
          </tr></thead>
          <tbody id="tblBody"></tbody>
        </table>
      </div>
    </div>
    </details>
    <details class="section">
    <summary>Query lag — Fabric → SQL → Parquet → Fabric</summary>
    <div class="legend">
      <span><b class="seg-sql"></b>SQL execution</span>
      <span><b class="seg-gen"></b>Parquet generation</span>
      <span><b class="seg-cache"></b>served from cache (no SQL)</span>
    </div>
    <div class="panel">
      <div class="rq muted"><div>Table</div><div>Cache</div><div>Avg Fabric→SQL→Parquet lag</div><div>Avg total</div></div>
      <div id="recentBody"></div>
    </div>

    </details>
    <details class="section">
    <summary>Fleet logs — last 1000 lines</summary>
    <div class="panel">
      <div class="logbar">
        <span class="grow"><input type="text" id="logSearch" placeholder="Search logs (case-insensitive substring)…" autocomplete="off" spellcheck="false"/></span>
        <label class="logmeta"><input type="checkbox" id="logTail" checked/> follow tail</label>
        <button onclick="pollLogs()">Refresh</button>
        <span class="logmeta" id="logMeta"></span>
      </div>
      </details>
      <pre class="logview" id="logView"></pre>
    </div>
  </div>
</main>

<script>
const $ = (id) => document.getElementById(id);
let tokenRequired = false;
let sessionAuthenticated = false;
let materializerTargets = new Set();
let materializerAgentTargets = new Map();
let materializerPoll = null;
let monitorTimer = null;
let fleetTimer = null;
let managerPermissions = new Set();
let managerAuthzEnforced = false;
let entraMsalConfig = null;
let entraMsalInstance = null;
const nativeFetch = window.fetch.bind(window);

async function loadEntraMsal() {
  const response = await nativeFetch("/_manager/api/authorization/msal-config", {cache:"no-store"});
  entraMsalConfig = await response.json();
  if (!entraMsalConfig.enabled) return;
  if (!window.msal) {
    await new Promise((resolve, reject) => {
      const script = document.createElement("script");
      script.src = "https://cdn.jsdelivr.net/npm/@azure/msal-browser@4.26.2/lib/msal-browser.min.js";
      script.onload = resolve;
      script.onerror = () => reject(new Error("Unable to load MSAL Browser"));
      document.head.appendChild(script);
    });
  }
  entraMsalInstance = new msal.PublicClientApplication({
    auth: {clientId: entraMsalConfig.client_id, authority: entraMsalConfig.authority,
      redirectUri: entraMsalConfig.redirect_uri || window.location.href,
      postLogoutRedirectUri: entraMsalConfig.post_logout_redirect_uri || window.location.href},
    cache: {cacheLocation:"sessionStorage"}
  });
  await entraMsalInstance.initialize();
  const result = await entraMsalInstance.handleRedirectPromise();
  if (result?.account) entraMsalInstance.setActiveAccount(result.account);
  if (!entraMsalInstance.getActiveAccount()) {
    const accounts = entraMsalInstance.getAllAccounts();
    if (accounts.length) entraMsalInstance.setActiveAccount(accounts[0]);
  }
}

async function entraAccessToken() {
  const account = entraMsalInstance?.getActiveAccount();
  if (!account || !entraMsalConfig?.api_scope) return "";
  try {
    const result = await entraMsalInstance.acquireTokenSilent({account, scopes:[entraMsalConfig.api_scope]});
    return result.accessToken || "";
  } catch (error) {
    if (error instanceof msal.InteractionRequiredAuthError) return "";
    throw error;
  }
}

window.fetch = async function(input, init = {}) {
  const url = typeof input === "string" ? input : input.url;
  const path = new URL(url, window.location.href).pathname;
  const bootstrap = ["/_manager/api/authorization/msal-config"];
  if (entraMsalInstance && (path.startsWith("/_manager/api/") || path.startsWith("/_monitor/api/")) && !bootstrap.includes(path)) {
    const token = await entraAccessToken();
    if (token) {
      const headers = new Headers(init.headers || ((typeof input !== "string") ? input.headers : undefined));
      headers.set("Authorization", "Bearer " + token);
      init = {...init, headers};
    }
  }
  return nativeFetch(input, init);
};

async function fetchJson(input, init = {}) {
  const response = await fetch(input, init);
  const contentType = response.headers.get("content-type") || "";
  const isJson = contentType.includes("application/json") || contentType.includes("+json");
  if (!response.ok) {
    let detail = "";
    if (isJson) {
      const body = await response.json().catch(() => ({}));
      detail = body.error || body.detail || "";
    }
    throw new Error(`HTTP ${response.status}${detail ? ": " + detail : ""}`);
  }
  if (!isJson) {
    throw new Error(`HTTP ${response.status}: expected JSON but received ${contentType || "unknown content type"}`);
  }
  return response.json();
}

function can(permission) {
  return !managerAuthzEnforced || managerPermissions.has("*") || managerPermissions.has(permission);
}

async function loadManagerAuthorization() {
  try {
    await loadEntraMsal();
    const response = await fetch("/_manager/api/authorization/me", { cache: "no-store" });
    const data = await response.json();
    managerAuthzEnforced = data.enforced === true;
    managerPermissions = new Set(data.permissions || []);
    sessionAuthenticated = !!data.user;
    const lifecycle = document.getElementById("lifecycleActions");
    if (lifecycle) lifecycle.style.display = can("system.admin") ? "" : "none";
    $("sessionIdentity").textContent = data.user?.display_name || data.user?.user_id || "Signed in";
    $("btnEntraLogin").style.display = "none";
    $("btnLogout").style.display = "inline-block";
    $("accountPopover").hidden = true;
    return true;
  } catch (_) {
    managerAuthzEnforced = true;
    managerPermissions = new Set();
    $("accountPopover").hidden = false;
    $("accountButton").setAttribute("aria-expanded", "true");
    return false;
  }
}

// ====== TAB MANAGEMENT ======
function switchTab(tabName) {
  document.querySelectorAll('.tab-content').forEach(t => t.classList.remove('active'));
  document.querySelectorAll('.tab-btn').forEach(b => b.classList.remove('active'));
  document.getElementById(tabName + 'Tab').classList.add('active');
  document.getElementById(tabName + 'Btn').classList.add('active');
  
  if (tabName === 'monitor') {
    scheduleMonitor();
    monitorRefresh();
  } else if (monitorTimer) {
    clearInterval(monitorTimer);
  }
}

const tabs = [{ id: 'fleet', label: 'Fleet' }, { id: 'monitor', label: 'Monitor' }];
$("tabs").innerHTML = tabs.map(t => 
  `<button class="tab-btn${t.id === 'fleet' ? ' active' : ''}" id="${t.id}Btn" onclick="switchTab('${t.id}')">${t.label}</button>`
).join('');

// ====== FLEET FUNCTIONS ======
function tok() { return $("token").value.trim(); }
function headers() {
  const h = { "Content-Type": "application/json" };
  const t = tok(); if (t) h["X-Admin-Token"] = t;
  return h;
}
function msg(text, cls) { const m = $("msg"); m.textContent = text || ""; m.className = cls || ""; }

async function refresh() {
  try {
    const d = await fetchJson("/_manager/api/fleet", { cache: "no-store" });
    render(d);
  } catch (e) { msg("failed to load fleet: " + e, "err"); }
}

function stateCell(a) {
  let dot = "green", label = "alive";
  if (a.crash_looped) { dot = "red"; label = "crash‑loop"; }
  else if (!a.process_alive) { dot = "red"; label = "stopped"; }
  else if (a.dead || !a.registered) { dot = "amber"; label = a.registered ? "no heartbeat" : "unregistered"; }
  else if (!a.supervised) { label = "external"; }
  return `<span class="dot ${dot}"></span>${label}`;
}

function render(d) {
  tokenRequired = !!d.admin_token_required;
  $("toklabel").style.display = tokenRequired && !sessionAuthenticated ? "" : "none";
  const ready = $("ready");
  ready.textContent = d.ready ? "READY" : "NOT READY";
  ready.className = "pill " + (d.ready ? "ok" : "bad");
  $("clock").textContent = "updated " + new Date().toLocaleTimeString()
    + " · uptime " + formatDuration(d.manager_uptime_seconds);

  // Aggregate memory stats
  const totalMem = d.agents.reduce((s, a) => s + (a.rss_mb || 0), 0);
  const avgMem = d.agents.length > 0 ? totalMem / d.agents.length : 0;
  const peakMem = Math.max(...d.agents.map(a => a.peak_rss_mb || 0));
  const maxThreshold = Math.max(...d.agents.map(a => a.memory_restart_threshold_mb || 0));

  const cards = [
    ["Agents alive", d.agents_alive + " / " + d.agents_total],
    ["Registered", d.agents_registered_alive + " / " + d.agents_registered],
    ["Gateway", d.gateway_enabled ? (d.gateway_targets + " targets") : "off"],
    ["Fleet memory", totalMem.toFixed(0) + " MB", "avg " + avgMem.toFixed(1) + " MB"],
    ["Peak memory", peakMem.toFixed(1) + " MB", maxThreshold > 0 ? "limit " + maxThreshold + " MB" : ""],
  ];
  $("cards").innerHTML = cards.map(c =>
    `<div class="card"><div class="n">${c[1]}</div><div class="l">${c[0]}</div>${c[2]?`<div class="sub">${c[2]}</div>`:"" }</div>`).join("");

  $("rows").innerHTML = d.agents.map(a => {
    const serving = (a.serving_tables && a.serving_tables.length)
      ? a.serving_tables.map(t => `${t}@${a.epochs[t] ?? "?"}`).join(", ")
      : '<span class="muted">—</span>';
    const hb = (a.heartbeat_age == null) ? '<span class="muted">—</span>' : a.heartbeat_age + "s";
    const memClass = a.memory_restart_threshold_mb > 0 && a.rss_mb >= a.memory_restart_threshold_mb 
      ? 'err' : (a.memory_alert_threshold_mb > 0 && a.rss_mb >= a.memory_alert_threshold_mb ? 'muted' : '');
    const memText = `<span class="${memClass}">${a.rss_mb.toFixed(1)} / ${a.peak_rss_mb.toFixed(1)}</span><span class="muted"> avg ${a.avg_rss_mb.toFixed(1)}</span>`;
    const lifecycleDisabled = !a.supervised ? "disabled" : "";
    const startDisabled = lifecycleDisabled || (a.process_alive && !a.crash_looped ? "disabled" : "");
    const stopDisabled = lifecycleDisabled || (a.process_alive ? "" : "disabled");
    const restartDisabled = materializerTargets.has(a.name) || materializerAgentTargets.has(a.name) ? "" : stopDisabled;
    const drainDisabled = a.registered && !a.dead ? "" : "disabled";
    const forgetDisabled = a.registered && a.dead ? "" : "disabled";
    const typeText = [a.runtime, a.edition, a.version].filter(Boolean).join(" / ") || '<span class="muted">—</span>';
    const osText = a.os ? `<div class="muted">${a.os}</div>` : "";
    return `<tr>
      <td><b>${a.name}</b></td>
      <td>${typeText}${osText}</td>
      <td>${stateCell(a)}</td>
      <td>${a.pid ?? '<span class="muted">—</span>'}</td>
      <td>${a.port ?? "—"}</td>
      <td>${a.shard_index == null ? '<span class="muted">external</span>' : `${a.shard_index}/${a.shard_count}${a.shard_strategy==="weighted"?' <span class="muted">(weighted)</span>':''}`}</td>
      <td>${a.restart_count}</td>
      <td>${hb}</td>
      <td>${memText}</td>
      <td>${serving}</td>
      <td>
        ${can("system.admin") ? `<button ${startDisabled} onclick="act('${a.name}','start')">Start</button>
        <button class="stop" ${stopDisabled} onclick="act('${a.name}','stop')">Stop</button>
        <button ${restartDisabled} onclick="act('${a.name}','restart')">Restart</button>
        <button ${drainDisabled} onclick="act('${a.name}','drain')">Drain</button>
        <button ${forgetDisabled} onclick="forgetAgent('${a.name}')">Forget</button>` : '<span class="muted">Read-only</span>'}
      </td></tr>`;
  }).join("");
}

async function act(name, action) {
  if ((materializerTargets.has(name) || materializerAgentTargets.has(name)) &&
      (action === "restart" || action === "drain")) {
    return materializerAction(action, materializerAgentTargets.get(name) || name);
  }
  if ((action === "stop" || action === "restart") &&
      !confirm(`${action} ${name}?`)) return;
  msg(`${action} ${name}…`);
  try {
    const r = await fetch(`/_manager/api/agents/${name}/${action}`, { method: "POST", headers: headers() });
    const d = await r.json();
    if (!r.ok) { msg(`${action} ${name} failed: ${d.detail || r.status}`, "err"); }
    else { msg(d.note || `${action} ${name}: ok`, "good"); }
  } catch (e) { msg(`${action} ${name} error: ${e}`, "err"); }
  setTimeout(refresh, 400);
}

function showMaterializerOperation(operation) {
  if (!operation.id) return;
  $("materializerStatus").textContent =
    `${operation.action} ${operation.target}: ${operation.status}\n` +
    `Ready: ${(operation.completed || []).join(", ") || "none"}\n` +
    `Operation: ${operation.id}\nConfiguration: ${operation.configuration_revision}` +
    (operation.error ? `\n${operation.error}` : "");
  const active = ["queued", "draining", "restarting", "waiting_ready"].includes(operation.status);
  if (active && !materializerPoll) {
    materializerPoll = setTimeout(async () => {
      materializerPoll = null;
      try {
        showMaterializerOperation(await fetchJson("/_manager/api/materializers/operation", {cache:"no-store"}));
      } catch (error) {
        $("materializerStatus").textContent = `Operation status unavailable: ${error.message}. Refresh to reconnect.`;
      }
    }, 1000);
  }
}

async function materializerAction(action, target) {
  try {
    const preview = await fetchJson("/_manager/api/materializers", {cache:"no-store"});
    materializerTargets = new Set(preview.targets || []);
    materializerAgentTargets = new Map(Object.entries(preview.agent_targets || {}));
    if (!preview.targets.length) throw new Error("Materializer lifecycle control is not configured.");
    const description = `${action} ${target === "all" ? preview.targets.join(", ") : target}?\n` +
      `Configuration: ${preview.configuration_revision}\n` +
      `Saved restart-bound settings: ${preview.restart_required.join(", ") || "none"}\n` +
      `Environment overrides (restart cannot change these): ${preview.environment_overrides.join(", ") || "none"}\n\n` +
      preview.note;
    if (!confirm(description)) return;
    showMaterializerOperation(await fetchJson("/_manager/api/materializers/operations", {
      method:"POST", headers:{...headers(), "X-FSP-Operation":"materializer-lifecycle"},
      body:JSON.stringify({action, target, configuration_revision:preview.configuration_revision}),
    }));
  } catch (error) {
    $("materializerStatus").textContent = `Materializer operation failed: ${error.message}`;
  }
}

async function loadMaterializerOperation() {
  try {
    const preview = await fetchJson("/_manager/api/materializers", {cache:"no-store"});
    materializerTargets = new Set(preview.targets || []);
    materializerAgentTargets = new Map(Object.entries(preview.agent_targets || {}));
    showMaterializerOperation(preview.operation || {});
  } catch (error) {
    $("materializerStatus").textContent = `Materializer controls unavailable: ${error.message}`;
  }
}

async function forgetAgent(name) {
  if (!confirm(`Forget dead Agent ${name}?`)) return;
  msg(`forget ${name}…`);
  try {
    const r = await fetch(`/_manager/api/agents/${name}`, { method: "DELETE", headers: headers() });
    const d = await r.json();
    if (!r.ok) { msg(`forget ${name} failed: ${d.detail || r.status}`, "err"); }
    else { msg(`forgot ${name}`, "good"); }
  } catch (e) { msg(`forget ${name} error: ${e}`, "err"); }
  setTimeout(refresh, 400);
}

async function rollingRestart() {
  if (!confirm("Rolling restart the whole fleet, one Agent at a time?")) return;
  msg("rolling restart started…");
  try {
    const r = await fetch("/_manager/api/rolling-restart", { method: "POST", headers: headers() });
    const d = await r.json();
    if (!r.ok) { msg(`rolling restart failed: ${d.detail || r.status}`, "err"); }
    else { msg(d.note || "rolling restart started", "good"); }
  } catch (e) { msg(`rolling restart error: ${e}`, "err"); }
  setTimeout(refresh, 400);
}

async function shutdownManager() {
  if (!confirm("Shut down the Manager AND kill all Agents? Reads through this Manager/gateway will stop.")) return;
  msg("shutting down…");
  try {
    const r = await fetch("/_manager/api/shutdown", { method: "POST", headers: headers() });
    const d = await r.json();
    if (!r.ok) { msg(`shutdown failed: ${d.detail || r.status}`, "err"); }
    else { msg(d.note || "shutting down…", "good"); if (fleetTimer) clearInterval(fleetTimer); }
  } catch (e) { msg(`shutdown error: ${e}`, "err"); }
}

$("auto").addEventListener("change", loop);
function loop() {
  if (fleetTimer) { clearInterval(fleetTimer); fleetTimer = null; }
  if ($("auto").checked && document.getElementById('fleetTab').classList.contains('active')) 
    fleetTimer = setInterval(refresh, 2000);
}

// ====== MONITOR FUNCTIONS ======
function fmtBytes(n){ if(n==null) return "–"; const u=["B","KB","MB","GB"]; let i=0,x=n;
  while(x>=1024&&i<u.length-1){x/=1024;i++;} return x.toFixed(x<10&&i>0?1:0)+u[i]; }
function formatDuration(seconds){
  if(seconds==null || !Number.isFinite(Number(seconds))) return "–";
  let remaining=Math.max(0,Math.floor(Number(seconds)));
  const days=Math.floor(remaining/86400); remaining%=86400;
  const hours=Math.floor(remaining/3600); remaining%=3600;
  const minutes=Math.floor(remaining/60); const secs=remaining%60;
  if(days) return `${days}d ${hours}h`;
  if(hours) return `${hours}h ${minutes}m`;
  if(minutes) return `${minutes}m ${secs}s`;
  return `${secs}s`;
}
function fmtNum(n){ return n==null? "–" : Intl.NumberFormat().format(n); }
function fmtMs(n){ if(n==null) return "–"; return n>=1000? (n/1000).toFixed(2)+"s" : Math.round(n)+"ms"; }
function ago(ts){ if(!ts) return "–"; const s=Math.max(0,Date.now()/1000-ts);
  if(s<60) return Math.round(s)+"s ago"; if(s<3600) return Math.round(s/60)+"m ago"; return Math.round(s/3600)+"h ago"; }
function pct(r){ return r==null? "–" : Math.round(r*100)+"%"; }

async function monitorRefresh(){
  try{
    const r = await fetch("/_monitor/api/summary", {cache:"no-store"});
    if(!r.ok) throw new Error("HTTP "+r.status);
    const d = await r.json();
    monitorRender(d);
    const h = await (await fetch("/_manager/api/health", {cache:"no-store"})).json();
    const hours = $("healthHistoryLimit").value;
    const history = await (await fetch("/_manager/api/health/history?hours="+hours,
      {cache:"no-store"})).json();
    renderHealth(h, history.history || []);
  }catch(e){
    console.error("Monitor error:", e);
  }
  pollOpenMirror();
  pollLogs();
}

function renderHealth(h, history){
  const status = h.status || "Unknown";
  const alerts = h.alerts || [];
  const host = h.host || {};
  $("healthCards").innerHTML = [
    ["Status", `<span class="${status.toLowerCase()}">${status}</span>`, `${(h.agents||[]).length} agents`],
    ["CPU", h.resources && h.resources.cpu_pct != null ? h.resources.cpu_pct.toFixed(1)+"%" : "–", "fleet average"],
    ["Memory", h.resources && h.resources.memory_bytes != null ? fmtBytes(h.resources.memory_bytes) : "–", "reported Agent memory"],
    ["Alerts", fmtNum(alerts.length), alerts.length ? "attention required" : "none active"],
  ].map(([k,v,s])=>`<div class="card"><div class="l">${k}</div><div class="n">${v}</div><div class="sub">${s}</div></div>`).join("");
  $("hostCards").innerHTML = [
    ["CPU", host.cpu_pct == null ? "–" : host.cpu_pct.toFixed(1)+"%", "Manager host"],
    ["Memory", host.memory_used_bytes == null ? "–" : fmtBytes(host.memory_used_bytes),
      host.memory_pct == null ? "" : host.memory_pct.toFixed(1)+"% used of "+fmtBytes(host.memory_total_bytes)],
    ["Disk", host.disk_used_bytes == null ? "–" : fmtBytes(host.disk_used_bytes),
      host.disk_pct == null ? "" : host.disk_pct.toFixed(1)+"% used of "+fmtBytes(host.disk_total_bytes)],
    ["Network RX", host.network_receive_bytes_per_sec == null ? "–" : fmtRate(host.network_receive_bytes_per_sec), "Manager host"],
    ["Network TX", host.network_transmit_bytes_per_sec == null ? "–" : fmtRate(host.network_transmit_bytes_per_sec), "Manager host"],
  ].map(([k,v,s])=>`<div class="card"><div class="l">${k}</div><div class="n">${v}</div><div class="sub">${s}</div></div>`).join("");
  $("healthAlerts").innerHTML = alerts.length
    ? alerts.map(a=>`<div class="alert ${a.severity.toLowerCase()}"><b>${a.severity}</b> ${a.message}<div class="sub">${a.remediation}</div></div>`).join("")
    : '<div class="empty">No active cluster alerts.</div>';
  const points = history.slice().reverse();
  window.healthChartPoints = points;
  $("healthTrend").innerHTML = points.length
    ? `<div class="sub">Host resource trend, ${points.length} samples</div><div class="chart-grid">${healthChart(points)}${networkChart(points)}</div>`
    : '<div class="empty">No health history collected yet.</div>';
  if(points.length) installHealthChartTooltips();
}

function fmtRate(bytes){ return fmtBytes(bytes)+"/s"; }

function healthChart(points){
  const width=760, height=180, left=52, right=12, top=14, bottom=24;
  const colors={cpu_pct:"#38bdf8", memory_pct:"#a78bfa", disk_pct:"#4ade80"};
  const labels={cpu_pct:"CPU", memory_pct:"Memory", disk_pct:"Disk"};
  const x=i=>left+(points.length<2?0:i*(width-left-right)/(points.length-1));
  const y=v=>top+(100-Math.max(0,Math.min(100,v)))*(height-top-bottom)/100;
  const lines=Object.keys(colors).map(key=>{
    const values=points.map(p=>p.host && p.host[key]).filter(v=>v!=null);
    if(!values.length) return "";
    const path=points.map((p,i)=>{
      const value=p.host && p.host[key];
      return value==null ? null : `${i?"L":"M"} ${x(i).toFixed(1)} ${y(value).toFixed(1)}`;
    }).filter(Boolean).join(" ");
    const dots=points.map((p,i)=>{
      const value=p.host && p.host[key];
      return value==null ? "" : `<circle cx="${x(i).toFixed(1)}" cy="${y(value).toFixed(1)}" r="4" fill="${colors[key]}" data-index="${i}" data-key="${key}"/>`;
    }).join("");
    return `<path d="${path}" fill="none" stroke="${colors[key]}" stroke-width="2"/>${dots}`;
  }).join("");
  const legend=Object.keys(colors).map(key=>`<span style="color:${colors[key]}">● ${labels[key]}</span>`).join(" ");
  const ticks=timeTicks(points, x, width, height, left, right, bottom);
  return `<div class="chart-panel"><div class="chart-legend">${legend}</div><div class="chart-wrap"><div class="chart-tooltip"></div><svg class="health-chart" viewBox="0 0 ${width} ${height}" role="img" aria-label="Host CPU, memory, and disk usage trend">
    <line x1="${left}" y1="${top}" x2="${left}" y2="${height-bottom}" stroke="#526078"/>
    <line x1="${left}" y1="${height-bottom}" x2="${width-right}" y2="${height-bottom}" stroke="#526078"/>
    <text x="18" y="${top+4}" class="chart-label">100%</text><text x="28" y="${height-bottom+4}" class="chart-label">0%</text>
    ${lines}${ticks}</svg></div></div>`;
}

function networkChart(points){
  const width=760, height=180, left=52, right=12, top=14, bottom=24;
  const colors={network_receive_bytes_per_sec:"#f59e0b", network_transmit_bytes_per_sec:"#f472b6"};
  const labels={network_receive_bytes_per_sec:"Network RX", network_transmit_bytes_per_sec:"Network TX"};
  const values=Object.keys(colors).flatMap(key=>points.map(p=>p.host && p.host[key] || 0));
  const max=Math.max(1, ...values);
  const x=i=>left+(points.length<2?0:i*(width-left-right)/(points.length-1));
  const y=v=>top+(max-v)*(height-top-bottom)/max;
  const lines=Object.keys(colors).map(key=>{
    const path=points.map((p,i)=>`${i?"L":"M"} ${x(i).toFixed(1)} ${y(p.host && p.host[key] || 0).toFixed(1)}`).join(" ");
    const dots=points.map((p,i)=>`<circle cx="${x(i).toFixed(1)}" cy="${y(p.host && p.host[key] || 0).toFixed(1)}" r="4" fill="${colors[key]}" data-index="${i}" data-key="${key}"/>`).join("");
    return `<path d="${path}" fill="none" stroke="${colors[key]}" stroke-width="2"/>${dots}`;
  }).join("");
  const legend=Object.keys(colors).map(key=>`<span style="color:${colors[key]}">● ${labels[key]}</span>`).join(" ");
  const ticks=timeTicks(points, x, width, height, left, right, bottom);
  return `<div class="chart-panel"><div class="chart-legend">${legend}</div><div class="chart-wrap"><div class="chart-tooltip"></div><svg class="health-chart" viewBox="0 0 ${width} ${height}" role="img" aria-label="Host network receive and transmit trend">
    <line x1="${left}" y1="${top}" x2="${left}" y2="${height-bottom}" stroke="#526078"/>
    <line x1="${left}" y1="${height-bottom}" x2="${width-right}" y2="${height-bottom}" stroke="#526078"/>
    <text x="4" y="${top+4}" class="chart-label">${fmtRate(max)}</text><text x="26" y="${height-bottom+4}" class="chart-label">0/s</text>
    ${lines}${ticks}</svg></div></div>`;
}

function timeTicks(points, x, width, height, left, right, bottom){
  if(!points.length) return "";
  const count=Math.min(5, points.length);
  return Array.from({length:count}, (_,n)=>{
    const index=count===1 ? 0 : Math.round(n*(points.length-1)/(count-1));
    const ts=points[index].generated_at;
    const label=new Date(ts*1000).toLocaleTimeString([], {hour:"2-digit", minute:"2-digit"});
    return `<text x="${x(index).toFixed(1)}" y="${height-7}" text-anchor="middle" class="chart-label">${label}</text>`;
  }).join("");
}

function installHealthChartTooltips(){
  document.querySelectorAll(".chart-wrap").forEach(wrap=>{
    const svg=wrap.querySelector("svg"), tooltip=wrap.querySelector(".chart-tooltip");
    const dots=wrap.querySelectorAll("circle[data-index]");
    dots.forEach(dot=>dot.addEventListener("mouseenter", ()=>{
      const index=parseInt(dot.dataset.index), point=window.healthChartPoints[index] || {};
      const host=point.host || {};
      const time=new Date((point.generated_at||0)*1000).toLocaleString();
      tooltip.innerHTML=`<b>${time}</b><br>CPU: ${host.cpu_pct == null ? "–" : host.cpu_pct.toFixed(1)+"%"} · Memory: ${host.memory_pct == null ? "–" : host.memory_pct.toFixed(1)+"%"} · Disk: ${host.disk_pct == null ? "–" : host.disk_pct.toFixed(1)+"%"}<br>RX: ${fmtRate(host.network_receive_bytes_per_sec||0)} · TX: ${fmtRate(host.network_transmit_bytes_per_sec||0)}`;
      tooltip.style.display="block";
      const r=svg.getBoundingClientRect(), d=dot.getBoundingClientRect();
      tooltip.style.left=Math.max(0, d.left-r.left+8)+"px";
      tooltip.style.top=Math.max(0, d.top-r.top-44)+"px";
    }));
    dots.forEach(dot=>dot.addEventListener("mouseleave", ()=>{ tooltip.style.display="none"; }));
  });
}

function monitorRender(d){
  const fmt = (d.table_format||'iceberg');
  const isDelta = fmt==='delta';
  $("thMeta").textContent = isDelta ? "Δ log" : "Meta";
  $("thManifest").textContent = isDelta ? "—" : "Manifest";
  
  const t = d.totals||{}, c = d.cache||{};
  const pinned = c.parquet_pinned||{};
  const cardData = [
    ["Tables", fmtNum(t.tables)],
    ["Data requests", fmtNum(t.data_requests), "cache hit "+pct(t.cache_hit_ratio)],
    ["Parquet gens", fmtNum(t.parquet_generations)],
    ["Bytes served", fmtBytes(t.bytes_served)],
    ["Pinned splits", fmtNum(pinned.entries)+" · "+fmtBytes(pinned.bytes)],
    ["SQL p (avg)", d.sql_latency? fmtMs((d.sql_latency.avg_seconds||0)*1000):"–", d.sql_latency? fmtNum(d.sql_latency.count)+" queries":""],
    ["Source errors", fmtNum(t.source_unavailable), (t.source_unavailable>0?"":"none")],
  ];
  const kv = d.key_vault;
  if(kv && kv.enabled){
    const kvcol = kv.status==='ok'?'#4ade80':(kv.status==='degraded'?'#fcd34d':'#9ca3af');
    cardData.push(["Key Vault", `<span style="color:${kvcol}">${kv.status||'ok'}</span>`,
      [kv.vault, kv.auth_mode, (kv.cached?'cached':null)].filter(Boolean).join(' · ')]);
  }
  $("monitorCards").innerHTML = cardData.map(([k,v,sub])=>`<div class="card"><div class="l">${k}</div><div class="n">${v}</div>${sub?`<div class="sub">${sub}</div>`:""}</div>`).join("");

  const rows = (d.tables||[]);
  $("tblBody").innerHTML = rows.length ? rows.map(x=>{
    const warn = !isDelta && (x.metadata_reads|0)>=3 && (x.data_reads|0)===0 && (x.manifest_reads|0)===0;
    const probes = (x.probe_404s|0)>0 ? ` <span class="muted" title="expected probes">(${fmtNum(x.probe_404s)}p)</span>` : '';
    const metaCol = isDelta ? fmtNum(x.delta_log_reads) : fmtNum(x.metadata_reads);
    const manifestCol = isDelta ? '<span class="muted">–</span>' : fmtNum(x.manifest_reads);
    return `<tr class="${warn?'warnrow':''}">
      <td class="tname">${x.table}${warn?' <span class="err">⚠</span>':''}</td>
      <td>${x.version??'–'}</td><td>${fmtNum(x.splits)}</td><td>${fmtNum(x.total_records)}</td>
      <td>${fmtNum(x.requests)}</td><td>${metaCol}</td><td>${manifestCol}</td>
      <td>${fmtNum(x.data_reads)}</td><td class="${(x.errors|0)>0?'err':''}">${fmtNum(x.errors)}${probes}</td>
      <td>${pct(x.cache_hit_ratio)}</td><td>${fmtMs(x.avg_sql_ms)}</td><td>${fmtMs(x.p95_sql_ms)}</td>
      <td>${fmtMs(x.avg_gen_ms)}</td><td>${fmtMs(x.avg_total_ms)}</td><td>${fmtMs(x.p95_total_ms)}</td>
      <td>${fmtBytes(x.bytes_served)}</td><td class="muted">${ago(x.last_read_ts)}</td>
    </tr>`;
  }).join("") : `<tr><td colspan="17" class="empty">No table activity yet.</td></tr>`;

  const qtabs = (d.tables||[]).filter(t=>(t.data_requests|0)>0);
  const maxLag = Math.max(1, ...qtabs.map(t=>t.avg_total_ms||0));
  $("recentBody").innerHTML = qtabs.length ? qtabs.map(t=>{
    const sqlW = Math.round(100*(t.avg_sql_ms||0)/maxLag);
    const genW = Math.round(100*(t.avg_gen_ms||0)/maxLag);
    const allCache = (t.avg_sql_ms||0)===0 && (t.avg_gen_ms||0)===0;
    const seg = allCache
      ? `<span class="seg-cache" style="width:${Math.max(4,Math.round(100*(t.avg_total_ms||0)/maxLag))}%"></span>`
      : `<span class="seg-sql" style="width:${sqlW}%" title="avg SQL ${fmtMs(t.avg_sql_ms)}"></span><span class="seg-gen" style="width:${genW}%" title="avg gen ${fmtMs(t.avg_gen_ms)}"></span>`;
    return `<div class="rq">
      <div class="tname">${t.table}</div>
      <div class="muted">${pct(t.cache_hit_ratio)}</div>
      <div><div class="bar">${seg}</div></div>
      <div class="lag">${fmtMs(t.avg_total_ms)} <span class="muted">${t.data_requests}×</span></div>
    </div>`;
  }).join("") : `<div class="empty">No data requests captured yet.</div>`;
}

function renderOpenMirror(d){
  const t = d.totals || {};
  $("mirrorCards").innerHTML = [
    ["Mirrors", fmtNum(t.targets)],
    ["Enabled", fmtNum(t.enabled_targets)],
    ["Initialized tables", fmtNum(t.initialized_tables)],
    ["Pending recovery", fmtNum(t.pending_tables)],
    ["Total rows published", fmtNum(t.published_rows)],
    ["Rows in last batch", fmtNum(t.last_batch_rows)],
    ["Last publish", esc(t.last_published_at || "not published")]
  ].map(([k,v]) => `<div class="card"><div class="l">${k}</div><div class="n">${v}</div></div>`).join("");
  $("mirrorGrid").innerHTML = (d.targets || []).length ? d.targets.map(target => `
    <div class="mirror-card">
      <h3>${esc(target.id)} <span class="pill ${target.status === "Running" ? "ok" : "bad"}">${esc(target.status || "unknown")}</span></h3>
      <dl class="mirror-meta">
        <dt>Landing zone</dt><dd title="${esc(target.landing_zone || "")}">${esc(target.landing_zone || "local")}</dd>
        <dt>Agents reporting</dt><dd>${fmtNum(target.agent_count)}</dd>
        <dt>Self-healing</dt><dd>${target.self_healing === false ? "off" : "on/default"}</dd>
        <dt>Published tables</dt><dd>${fmtNum(target.published_tables)}</dd>
        <dt>Published rows</dt><dd>${fmtNum(target.published_rows)}</dd>
        <dt>Last publish</dt><dd>${esc(target.last_published_at || "not published")}</dd>
      </dl>
      <div class="mirror-actions">
        <button onclick="inspectMirrorCleanup('${esc(target.id)}')">Inspect file cleanup</button>
        <button onclick="executeMirrorCleanup('${esc(target.id)}')">Delete eligible files</button>
      </div>
      ${target.status_error ? `<div class="err">${esc(target.status_error)}</div>` : ""}
      <div class="mirror-tables">${(target.tables || []).map(table => `
        <div class="mirror-table">
          <span>${esc(table.table)} <span class="pill">${esc(table.strategy || "unknown")}</span></span>
          <span class="${table.state_status === "valid" ? "" : "err"}">
            ${esc(table.state_status || "unknown")} · ${table.initialized ? "ready" : "initial"}
            · total ${fmtNum(table.published_rows_total)}
            · last ${fmtNum(table.last_batch_rows)}
            · ${esc(table.last_published_at || "not published")}
            ${table.landing_zone_rows == null ? "" : ` · landing zone ${fmtNum(table.landing_zone_rows)}`}
          </span>
        </div>`).join("")}</div>
    </div>`).join("") : `<div class="empty">No Open Mirror targets configured.</div>`;
}

async function inspectMirrorCleanup(targetId, execute = false) {
  try {
    const r = await fetch("/_monitor/api/open-mirror/cleanup", {
      method: "POST",
      headers: {"Content-Type": "application/json"},
      body: JSON.stringify({target_id: targetId, execute})
    });
    const d = await r.json();
    if (!r.ok) throw new Error(d.error || "HTTP " + r.status);
    const candidates = (d.candidates || []).map(c =>
      `${c.table}: ${c.file_count} files, ${fmtNum(c.bytes)} bytes, `
      + `${c.eligible_file_paths ? c.eligible_file_paths.length : 0} eligible, `
      + `${c.retained_file_count || 0} retained, `
      + `${c.reason} (retention ${c.retention_days} days)`
    );
    alert((execute ? "Cleanup complete.\n" : "Cleanup is dry-run only.\n")
      + (candidates.join("\n") || "No ready files found.")
      + (execute && d.deleted && d.deleted.length ? `\nDeleted: ${d.deleted.join(", ")}` : ""));
    pollOpenMirror();
  } catch (e) {
    alert("Open Mirror cleanup failed: " + e.message);
  }
}

function executeMirrorCleanup(targetId) {
  if (confirm("Delete only files in eligible _FilesReadyToDelete folders?")) {
    inspectMirrorCleanup(targetId, true);
  }
}

async function pollOpenMirror(includeLandingZoneCount = false){
  try{
    const r = await fetch(
      "/_monitor/api/open-mirror"
      + (includeLandingZoneCount ? "?include_landing_zone_count=true" : ""),
      {cache:"no-store"}
    );
    if(!r.ok) throw new Error("HTTP "+r.status);
    renderOpenMirror(await r.json());
  }catch(e){
    $("mirrorGrid").innerHTML = `<div class="empty err">Open Mirror status unavailable: ${esc(e.message)}</div>`;
  }
}

async function monitorReset() {
  try {
    await fetch("/_monitor/api/reset", {method:"POST"});
    monitorRefresh();
  } catch (e) {
    console.error("Reset error:", e);
  }
}

function scheduleMonitor(){
  if(monitorTimer) clearInterval(monitorTimer);
  if($("auto").checked) monitorTimer = setInterval(monitorRefresh, parseInt($("interval").value));
}
$("interval").onchange = scheduleMonitor;

// ====== LOG VIEWER ======
function esc(s){ return s.replace(/[&<>"']/g, c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c])); }
function logLevel(line){
  if(/\b(error|critical|exception|traceback|failed)\b/i.test(line)) return "lvl-err";
  if(/\bwarn/i.test(line)) return "lvl-warn";
  return "";
}
function highlight(escaped, q){
  if(!q) return escaped;
  const rq = q.replace(/[.*+?^${}()|[\]\\]/g,"\\$&");
  return escaped.replace(new RegExp("("+rq+")","ig"), "<mark>$1</mark>");
}
async function pollLogs(){
  try{
    const q = $("logSearch").value.trim();
    const url = "/_monitor/api/logs?limit=1000" + (q ? "&q="+encodeURIComponent(q) : "");
    const r = await fetch(url, {cache:"no-store"});
    if(!r.ok) throw new Error("HTTP "+r.status);
    const d = await r.json();
    const view = $("logView");
    const follow = $("logTail").checked;
    view.innerHTML = (d.lines||[]).length
      ? d.lines.map(ln => `<span class="ln ${logLevel(ln)}">${highlight(esc(ln), d.query)}</span>`).join("\n")
      : `<span class="muted">No log lines captured yet.</span>`;
    $("logMeta").textContent = d.query
      ? `${d.returned} match${d.returned===1?"":"es"} · ${d.total} buffered`
      : `${d.total} buffered`;
    if(follow) view.scrollTop = view.scrollHeight;
  }catch(e){
    $("logMeta").textContent = "✗ "+e.message;
  }
}
let logSearchTimer = null;
$("logSearch").oninput = () => { clearTimeout(logSearchTimer); logSearchTimer = setTimeout(pollLogs, 250); };

// ====== MEMORY TRENDS ======
function toggleMemoryTrends() {
  $("memoryTrends").style.display = $("showMemoryTrends").checked ? "block" : "none";
  if ($("showMemoryTrends").checked) updateMemoryTrends();
}

async function updateMemoryTrends() {
  try {
    const agents = (lastFleetData?.agents || []).filter(a => a.process_alive);
    const graphs = $("memoryGraphs");
    graphs.innerHTML = "";
    for (const agent of agents) {
      const r = await fetch(`/_manager/api/memory-history/${agent.name}`, {cache:"no-store"});
      if (!r.ok) continue;
      const d = await r.json();
      if (!d.history_mb || d.history_mb.length === 0) continue;
      graphs.innerHTML += renderMemoryGraph(d);
    }
  } catch (e) {
    console.error("Memory trends error:", e);
  }
}

function renderMemoryGraph(d) {
  const hist = d.history_mb || [];
  if (hist.length === 0) return '';
  const maxMB = Math.max(...hist, d.restart_threshold_mb || 0) * 1.1;
  const h = 120, w = 350;
  const pts = hist.map((v, i) => {
    const x = (i / Math.max(1, hist.length - 1)) * (w - 20);
    const y = h - (v / maxMB) * (h - 20);
    return `${x + 10},${y + 10}`;
  }).join(" ");
  const svg = `<svg viewBox="0 0 ${w} ${h + 30}" style="width:100%; height:150px; border:1px solid #232a3a; border-radius:8px">
    <defs>
      <linearGradient id="g${d.agent}" x1="0%" y1="0%" x2="0%" y2="100%">
        <stop offset="0%" style="stop-color:#3b82f6;stop-opacity:0.3" />
        <stop offset="100%" style="stop-color:#3b82f6;stop-opacity:0" />
      </linearGradient>
    </defs>
    ${d.alert_threshold_mb > 0 ? `<line x1="10" y1="${h - (d.alert_threshold_mb/maxMB) * (h-20) + 10}" x2="${w - 10}" y2="${h - (d.alert_threshold_mb/maxMB) * (h-20) + 10}" stroke="#f59e0b" stroke-dasharray="2,2" stroke-width="1" opacity="0.5"/>` : ''}
    ${d.restart_threshold_mb > 0 ? `<line x1="10" y1="${h - (d.restart_threshold_mb/maxMB) * (h-20) + 10}" x2="${w - 10}" y2="${h - (d.restart_threshold_mb/maxMB) * (h-20) + 10}" stroke="#ef4444" stroke-dasharray="2,2" stroke-width="1" opacity="0.5"/>` : ''}
    <polyline points="${pts}" fill="url(#g${d.agent})" stroke="#3b82f6" stroke-width="2" stroke-linejoin="round"/>
    <text x="10" y="${h + 25}" font-size="11" fill="#8a93a6">${hist.length} samples</text>
    <text x="${w - 80}" y="${h + 25}" font-size="11" fill="#e6e9ef" text-anchor="end">${d.current_mb.toFixed(1)} MB</text>
  </svg>`;
  return `<div class="panel" style="padding: 12px"><div style="color:#e6e9ef; font-weight:600; margin-bottom:8px">${d.agent}</div>${svg}</div>`;
}

// Initial load
let lastFleetData = null;
async function refreshAndMem() {
  try {
    const d = await fetchJson("/_manager/api/fleet", { cache: "no-store" });
    lastFleetData = d;
    render(d);
    if ($("showMemoryTrends").checked) updateMemoryTrends();
  } catch (e) { msg("failed to load fleet: " + e, "err"); }
}
refresh = refreshAndMem;

$("accountButton").onclick = () => {
  const popover = $("accountPopover");
  const open = popover.hidden;
  popover.hidden = !open;
  $("accountButton").setAttribute("aria-expanded", String(open));
};
$("btnEntraLogin").onclick = async () => {
  await entraMsalInstance.loginRedirect({scopes:[entraMsalConfig.api_scope]});
};
$("btnLogout").onclick = async () => {
  await entraMsalInstance.logoutRedirect({postLogoutRedirectUri:entraMsalConfig.post_logout_redirect_uri || window.location.href});
};
document.addEventListener("click", event => {
  if (!$("accountButton").contains(event.target) && !$("accountPopover").contains(event.target)) {
    $("accountPopover").hidden = true;
    $("accountButton").setAttribute("aria-expanded", "false");
  }
});

loadManagerAuthorization().then(authenticated => {
  if (authenticated) { loadMaterializerOperation(); refresh(); loop(); }
});
</script>
</body>
</html>
"""
