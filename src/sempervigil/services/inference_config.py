"""Immutable inference configuration snapshots and their per-route activation history.

Callers own transaction boundaries. A null current revision selects the existing
runtime configuration. Provider IDs are references for runtime credential lookup.
"""

from __future__ import annotations

import json
import re
from hashlib import sha256
from typing import Any
from urllib.parse import urlsplit
from uuid import uuid4

from jsonschema.exceptions import SchemaError
from jsonschema.validators import validator_for


class RevisionNotFound(LookupError):
    """The revision does not exist on the requested route."""


class RevisionConflict(ValueError):
    """The expected route state is stale."""


_REVISION_FIELDS = ("revision_id", "route_key", "snapshot", "created_by", "created_at")
_AUDIT_FIELDS = (
    "route_key", "generation", "action", "from_revision_id", "to_revision_id",
    "actor", "reason", "created_at",
)
_CREDENTIAL_FIELD = re.compile(
    r"apikey|secret|credential|password|authorization|headers|cookie|"
    r"accesstoken|refreshtoken|bearertoken|privatekey|clientkey|encryptionkey"
)


def _object(value, field, required, optional=()):
    if not isinstance(value, dict) or set(required) - value.keys() or (
        value.keys() - set(required) - set(optional)
    ):
        raise ValueError(f"invalid {field} fields")
    return value


def _text(value, field):
    if not isinstance(value, str) or not value.strip() or "\x00" in value:
        raise ValueError(f"{field} must be nonempty text")


def _options(value, field):
    if not isinstance(value, dict):
        raise ValueError(f"{field} must be an object")
    stack = [value]
    while stack:
        item = stack.pop()
        if isinstance(item, dict):
            for key, child in item.items():
                if not isinstance(key, str) or _CREDENTIAL_FIELD.search(
                    re.sub(r"[^a-z0-9]", "", key.lower())
                ) or key.lower() == "token":
                    raise ValueError(f"invalid or credential-bearing field in {field}")
                stack.append(child)
        elif isinstance(item, list):
            stack.extend(item)
        elif item is not None and type(item) not in (str, int, float, bool):
            raise ValueError(f"{field} must contain JSON values")


def _validate_snapshot(snapshot: dict[str, Any]) -> str:
    _object(snapshot, "snapshot", ("prompt", "schema", "profile", "route"))
    # Serialize first to reject cycles before walking nested options. Keep schema
    # property order, which can determine structured output order.
    encoded = json.dumps(snapshot, allow_nan=False, separators=(",", ":"))
    prompt = _object(
        snapshot["prompt"], "prompt", ("system_template", "user_template"),
        ("id", "name", "version"),
    )
    if any(not isinstance(value, str) for value in prompt.values()):
        raise ValueError("prompt values must be strings")
    schema = snapshot["schema"]
    if schema is not None:
        if not isinstance(schema, dict):
            raise ValueError("schema must be a JSON Schema object or null")
        try:
            validator_for(schema).check_schema(schema)
        except SchemaError as exc:
            raise ValueError("invalid JSON Schema") from exc

    profile = _object(snapshot["profile"], "profile", ("params",), ("id", "name"))
    _options(profile["params"], "profile params")
    route = _object(snapshot["route"], "route", ("attempts",), ("rules",))
    _options(route.get("rules", {}), "route rules")
    for key in ("id", "name"):
        if key in profile:
            _text(profile[key], f"profile {key}")
    attempts = route["attempts"]
    if not isinstance(attempts, list) or not attempts:
        raise ValueError("route attempts must be a nonempty list")
    for attempt in attempts:
        _object(attempt, "route attempt", ("provider", "model"))
        provider = _object(
            attempt["provider"], "provider", ("id", "type"),
            ("name", "base_url", "timeout_s", "retries"),
        )
        for key in ("id", "type", "name"):
            if key in provider:
                _text(provider[key], f"provider {key}")
        url = provider.get("base_url")
        if url is not None:
            _text(url, "provider base_url")
            parts = urlsplit(url)
            if (any(char.isspace() for char in url) or "\\" in url
                    or parts.scheme not in {"http", "https"} or not parts.hostname
                    or parts.username is not None or "?" in url or "#" in url):
                raise ValueError("provider base_url must be an HTTP(S) URL without credentials")
        model = _object(
            attempt["model"], "model", ("model_name",),
            ("id", "default_params", "max_context"),
        )
        for key in ("id", "model_name"):
            if key in model:
                _text(model[key], f"model {key}")
        _options(model.get("default_params", {}), "model default params")
        for key, value, minimum in (
            ("timeout_s", provider.get("timeout_s", 1), 1),
            ("retries", provider.get("retries", 0), 0),
            ("max_context", model.get("max_context"), 1),
        ):
            if key == "max_context" and value is None:
                continue
            if type(value) is not int or value < minimum:
                raise ValueError(f"invalid {key}")
    return encoded


def _record(fields, row):
    result = dict(zip(fields, row, strict=True))
    result["created_at"] = result["created_at"].isoformat()
    return result


def create_draft(conn, route_key: str, snapshot: dict[str, Any], *, actor: str) -> dict:
    """Persist a full immutable draft. Editing a draft creates another revision."""
    _text(route_key, "route_key")
    _text(actor, "actor")
    encoded = _validate_snapshot(snapshot)
    row = conn.execute(
        """
        WITH initialize AS (
            INSERT INTO inference_config_current(route_key) VALUES (%s)
            ON CONFLICT (route_key) DO NOTHING
        )
        INSERT INTO inference_config_revisions(revision_id, route_key, snapshot, created_by)
        VALUES (%s, %s, %s::json, %s)
        RETURNING revision_id, route_key, snapshot, created_by, created_at
        """,
        (route_key, uuid4().hex, route_key, encoded, actor),
    ).fetchone()
    return _record(_REVISION_FIELDS, row)


def get_revision(conn, revision_id: str) -> dict:
    row = conn.execute(
        """
        SELECT revision_id, route_key, snapshot, created_by, created_at
        FROM inference_config_revisions WHERE revision_id=%s
        """,
        (revision_id,),
    ).fetchone()
    if row is None:
        raise RevisionNotFound("inference configuration revision not found")
    return _record(_REVISION_FIELDS, row)


def record_evaluation(conn, revision, input_digest, result, *, expected=None,
                      baseline=None, article_id=None, replace=True):
    from .extraction_qualification import normalize_items

    valid = result["schema_valid"] and bool(result["raw"].strip())
    receipt = {"raw": result["raw"], "baseline": baseline, "article_id": article_id}
    if expected is not None:
        try:
            actual = normalize_items(revision["route_key"], result["parsed"])
        except ValueError:
            actual = None
        receipt["qualification_passed"] = valid and actual == expected
        receipt["expected_items_empty"] = not expected
        receipt["expected_items_sha256"] = sha256(
            json.dumps(expected, separators=(",", ":")).encode("utf-8")
        ).hexdigest()
    insert = """
        INSERT INTO inference_config_evaluations(revision_id,input_sha256,schema_valid,result_json)
        VALUES (%s,%s,%s,%s::jsonb)
    """
    if replace:
        insert += """
            ON CONFLICT (revision_id,input_sha256) DO UPDATE
            SET schema_valid=EXCLUDED.schema_valid, result_json=EXCLUDED.result_json,
                created_at=clock_timestamp()
        """
    conn.execute(insert, (revision["revision_id"], input_digest, valid, json.dumps(receipt)))
    conn.commit()
    return {**result, **receipt, "input_sha256": input_digest, "schema_valid": valid}


def _limit(limit):
    if type(limit) is not int or not 1 <= limit <= 500:
        raise ValueError("limit must be an integer from 1 through 500")
    return limit


def list_revisions(conn, route_key: str, *, limit: int = 50) -> list[dict]:
    rows = conn.execute(
        """
        SELECT revision_id, route_key, snapshot, created_by, created_at
        FROM inference_config_revisions WHERE route_key=%s
        ORDER BY created_at DESC, revision_id LIMIT %s
        """,
        (route_key, _limit(limit)),
    ).fetchall()
    return [_record(_REVISION_FIELDS, row) for row in rows]


def pin_job_revision(conn, job_id: str, route_key: str, input_sha256: str) -> dict | None:
    conn.execute("""
        INSERT INTO inference_job_inputs(job_id,route_key,revision_id,input_sha256)
        SELECT %s,route_key,revision_id,%s FROM inference_config_current
        WHERE route_key=%s AND revision_id IS NOT NULL
        ON CONFLICT (job_id,route_key) DO NOTHING
    """, (job_id, input_sha256, route_key))
    row = conn.execute("""
        SELECT revision_id,input_sha256 FROM inference_job_inputs
        WHERE job_id=%s AND route_key=%s
    """, (job_id, route_key)).fetchone()
    if row is None:
        return None
    if row[1] != input_sha256:
        raise RevisionConflict("inference_job_input_changed")
    return get_revision(conn, row[0])


def get_current(conn, route_key: str) -> dict:
    row = conn.execute(
        "SELECT revision_id, generation FROM inference_config_current WHERE route_key=%s",
        (route_key,),
    ).fetchone()
    revision_id, generation = row if row is not None else (None, 0)
    return {"revision_id": revision_id, "generation": generation}


def activate(conn, route_key: str, revision_id: str, *, expected_current: dict,
             actor: str, reason: str) -> dict:
    _text(revision_id, "revision_id")
    return _transition(conn, route_key, revision_id, expected_current, actor, reason, "activate")


def rollback(conn, route_key: str, revision_id: str | None, *, expected_current: dict,
             actor: str, reason: str) -> dict:
    """Restore a previously active revision or return to legacy configuration."""
    return _transition(conn, route_key, revision_id, expected_current, actor, reason, "rollback")


def _transition(conn, route_key, target, expected, actor, reason, action):
    _text(route_key, "route_key")
    _text(actor, "actor")
    _text(reason, "reason")
    _object(expected, "expected_current", ("revision_id", "generation"))
    if type(expected["generation"]) is not int or expected["generation"] < 0:
        raise ValueError("invalid expected generation")
    previous = expected["revision_id"]
    if previous is not None:
        _text(previous, "expected revision_id")
    if get_current(conn, route_key) != expected:
        raise RevisionConflict("inference configuration has changed")
    if target == previous:
        raise ValueError("target revision is already current")
    if target is not None:
        _text(target, "revision_id")
        if not conn.execute(
            "SELECT 1 FROM inference_config_revisions WHERE route_key=%s AND revision_id=%s",
            (route_key, target),
        ).fetchone():
            raise RevisionNotFound("inference configuration revision not found on route")
        if action == "rollback" and not conn.execute(
            "SELECT 1 FROM inference_config_audit WHERE route_key=%s AND to_revision_id=%s LIMIT 1",
            (route_key, target),
        ).fetchone():
            raise ValueError("rollback target has never been active")

    row = conn.execute(
        """
        WITH changed AS (
            UPDATE inference_config_current
            SET revision_id=%s, generation=generation + 1
            WHERE route_key=%s AND generation=%s
              AND revision_id IS NOT DISTINCT FROM %s
            RETURNING route_key, generation, revision_id
        )
        INSERT INTO inference_config_audit (
            route_key, generation, action, from_revision_id, to_revision_id, actor, reason
        )
        SELECT route_key, generation, %s, %s, revision_id, %s, %s FROM changed
        RETURNING route_key, generation, action, from_revision_id, to_revision_id,
                  actor, reason, created_at
        """,
        (target, route_key, expected["generation"], previous, action, previous, actor, reason),
    ).fetchone()
    if row is None:
        raise RevisionConflict("inference configuration has changed")
    return _record(_AUDIT_FIELDS, row)


def list_audit(conn, route_key: str, *, limit: int = 50) -> list[dict]:
    rows = conn.execute(
        """
        SELECT route_key, generation, action, from_revision_id, to_revision_id,
               actor, reason, created_at
        FROM inference_config_audit WHERE route_key=%s
        ORDER BY generation DESC LIMIT %s
        """,
        (route_key, _limit(limit)),
    ).fetchall()
    return [_record(_AUDIT_FIELDS, row) for row in rows]
