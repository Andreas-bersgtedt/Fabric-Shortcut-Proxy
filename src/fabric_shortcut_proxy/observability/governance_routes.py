"""The authorized tokenization governance report and JSON export."""
from datetime import datetime
from typing import Annotated

from fastapi import APIRouter, Query, Request
from fastapi.responses import JSONResponse

from fabric_shortcut_proxy.observability.governance import report
from fabric_shortcut_proxy.security.authorization import (
    AuthorizationError,
    authenticate_request,
    bearer_token,
    require,
)

router = APIRouter()
Filter = Annotated[str | None, Query(max_length=256)]


@router.get("/_config/api/tokenization/governance")
def governance_report(
    request: Request, start: datetime | None = None, end: datetime | None = None,
    policy_id: Filter = None, domain: Filter = None, source_system: Filter = None,
    dataset: Filter = None, download: bool = False,
) -> JSONResponse:
    headers = {"Cache-Control": "no-store"}
    user = getattr(request.state, "user", None) or authenticate_request(
        request.headers.get("x-admin-token", ""),
        request.cookies.get("fsp_session", ""),
        bearer_token(request.headers.get("authorization", "")),
    )
    if user is None:
        return JSONResponse({"error": "authentication required"}, 401, headers=headers)
    try:
        require(user, "audit.read")
    except AuthorizationError:
        return JSONResponse({"error": "permission denied"}, 403, headers=headers)
    if (any(value is not None and value.tzinfo is None for value in (start, end))
            or (start is not None and end is not None and start >= end)):
        return JSONResponse(
            {"error": "start and end must be timezone-aware and start must precede end"},
            422, headers=headers,
        )
    if download:
        headers["Content-Disposition"] = 'attachment; filename="tokenization-governance.json"'
    return JSONResponse(report(
        start=start.timestamp() if start is not None else None,
        end=end.timestamp() if end is not None else None,
        policy_id=policy_id, domain=domain, source_system=source_system, dataset=dataset,
    ), headers=headers)
