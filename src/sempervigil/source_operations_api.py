"""Application API for the dedicated source operator identity."""

from collections.abc import Callable
from contextlib import closing
from hmac import compare_digest
import os
import re

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response
from pydantic import BaseModel, ConfigDict

from .storage import list_source_health_events, list_tactics_for_source
from .utils import utc_now_iso


class Activation(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    enabled: bool


class TacticSettings(Activation):
    priority: int


def authorize(request: Request, response: Response) -> None:
    token = os.environ.get("SV_SOURCE_OPERATOR_TOKEN")
    if not token:
        raise HTTPException(404)
    header = request.headers.get("Authorization", "")
    if not compare_digest(header.encode(), f"Bearer {token}".encode()):
        raise HTTPException(401, "unauthorized")
    response.headers["Cache-Control"] = "no-store"


def _sources(conn, source_id: str | None = None):
    sql = """SELECT id, name, kind, enabled, paused_reason, pause_until, last_ok_at
             FROM sources"""
    fields = ("id", "name", "kind", "enabled", "paused_reason", "pause_until", "last_ok_at")
    rows = conn.execute(sql + " ORDER BY id").fetchall() if source_id is None else conn.execute(
        sql + " WHERE id = %s", (source_id,),
    ).fetchall()
    return [{**dict(zip(fields, row)), "enabled": bool(row[3])} for row in rows]


def _source(conn, source_id):
    rows = _sources(conn, source_id)
    if not rows:
        raise HTTPException(404, "source_not_found")
    return rows[0]


def _tactics(conn, source_id):
    fields = ("id", "tactic_type", "enabled", "priority", "last_success_at", "last_error_at", "error_streak")
    return [{field: getattr(tactic, field) for field in fields}
            for tactic in list_tactics_for_source(conn, source_id)]


def _health(event):
    error = str(event.get("last_error") or "").lower()
    status = re.search(r"\b(?:http(?: error)?[ :]+|tunnel connection failed: )([45]\d\d)\b", error)
    if not error:
        failure = None
    elif "tunnel connection failed" in error:
        failure = "proxy_connect"
    elif "timed out" in error or "timeout" in error:
        failure = "timeout"
    elif status:
        failure = "http_error"
    else:
        failure = "acquisition_error"
    return {**{key: value for key, value in event.items() if key != "last_error"},
            "failure": failure, "http_status": int(status[1]) if status else None}


def set_activation(conn, source_id: str, enabled: bool):
    changed = conn.execute(
        """UPDATE sources SET enabled = %s,
               pause_until = CASE WHEN %s THEN NULL ELSE pause_until END,
               paused_reason = CASE WHEN %s THEN NULL ELSE paused_reason END,
               updated_at = %s WHERE id = %s RETURNING id""",
        (int(enabled), enabled, enabled, utc_now_iso(), source_id),
    ).fetchone()
    if not changed:
        raise HTTPException(404, "source_not_found")
    item = _source(conn, source_id)
    conn.commit()
    return item


def router(connect: Callable) -> APIRouter:
    api = APIRouter(prefix="/api/v1/source-operations", dependencies=[Depends(authorize)])

    @api.get("/sources")
    def sources():
        with closing(connect()) as conn:
            return {"sources": _sources(conn)}

    @api.get("/sources/{source_id}")
    def source(source_id: str, limit: int = Query(default=10, ge=1, le=50)):
        with closing(connect()) as conn:
            item = _source(conn, source_id)
            events = list_source_health_events(conn, source_id, limit)
            return {
                **item,
                "tactics": _tactics(conn, source_id),
                "health": [_health(event) for event in events],
            }

    @api.put("/sources/{source_id}/activation")
    def activate(source_id: str, payload: Activation):
        with closing(connect()) as conn:
            return set_activation(conn, source_id, payload.enabled)

    @api.put("/sources/{source_id}/tactics/{tactic_id}")
    def update_tactic(source_id: str, tactic_id: int, payload: TacticSettings):
        with closing(connect()) as conn:
            changed = conn.execute(
                """UPDATE source_tactics SET enabled = %s, priority = %s, updated_at = %s
                   WHERE source_id = %s AND id = %s RETURNING id""",
                (int(payload.enabled), payload.priority, utc_now_iso(), source_id, tactic_id),
            ).fetchone()
            if not changed:
                raise HTTPException(404, "source_tactic_not_found")
            tactics = _tactics(conn, source_id)
            conn.commit()
            return {"tactics": tactics}

    return api
