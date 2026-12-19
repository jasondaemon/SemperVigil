"""Single-attempt hosted composition jobs for accepted Event ledgers."""
import os
import time
import json

from . import event_composition as composition
from .investigation import _version
from .llm.router import require_official_connection
from .services.ai_service import (
    get_active_profile_for_stage,
    get_model,
    get_provider,
    load_provider_secret,
)
from .storage import enqueue_job, insert_llm_run, update_job_result

JOB_TYPE = "event_ledger_compose"
PARAMS = {"max_completion_tokens": 3200, "reasoning_effort": "low"}
TRANSIENT_BASELINE_ERRORS = {
    "event_composition_baseline_changed",
    "event_composition_configuration_changed",
    "event_composition_overview_incomplete",
}
INTERRUPTED_ERROR = "event_composition_interrupted_after_start"


def _interrupted_result(value, *, revision_id: str, generation: str,
                        request_version: str) -> bool:
    try:
        result = json.loads(value) if isinstance(value, str) else value
    except (TypeError, ValueError):
        return False
    return (isinstance(result, dict)
            and set(result) == {"workflow", "ledger_revision_id", "generation",
                                "request_version", "attempts", "status",
                                "public_eligible"}
            and result.get("workflow") == composition.WORKFLOW
            and result.get("ledger_revision_id") == revision_id
            and result.get("generation") == generation
            and result.get("request_version") == request_version
            and result.get("attempts") == 1
            and result.get("status") == "started"
            and result.get("public_eligible") is False)


def require_enabled() -> None:
    if os.environ.get("SV_EVENT_LEDGER_COMPOSITION_ENABLED", "0") != "1":
        raise PermissionError("event_composition_disabled")


def resolve_event_profile(conn, stage: str) -> tuple[dict, dict, dict]:
    """Resolve the catalog binding for a workflow-owned strict chat request."""
    profile, reason = get_active_profile_for_stage(conn, stage)
    if profile is None:
        raise ValueError(f"{stage}_{reason}")
    if profile.get("fallback"):
        raise ValueError(f"{stage}_fallback_not_allowed")
    provider = get_provider(conn, profile["primary_provider_id"])
    model = get_model(conn, profile["primary_model_id"])
    if not provider or not model or not model["is_enabled"]:
        raise ValueError(f"{stage}_connection_unavailable")
    if model["provider_id"] != provider["id"]:
        raise ValueError(f"{stage}_model_provider_mismatch")
    # These reasoning models use the workflow's existing strict chat parameters
    # and have rates in the canonical budget ledger.
    if model["model_name"] not in {"gpt-5.6", "gpt-5.6-luna", "gpt-5.6-sol", "gpt-5.6-terra"}:
        raise ValueError(f"{stage}_unsupported_model")
    return profile, model, provider


def configuration(conn) -> tuple[dict, dict, str]:
    profile, model, provider = resolve_event_profile(conn, JOB_TYPE)
    generation = _version({
        "workflow": composition.WORKFLOW,
        "profile": profile["id"],
        "provider": provider["id"],
        "model": model["id"],
        "model_name": model["model_name"],
        "base_url": require_official_connection(provider),
        "timeout_s": provider.get("timeout_s"),
        "params": PARAMS,
        "system": composition.SYSTEM_PROMPT,
        "schema": composition.schema(),
    })
    return model, provider, generation


def ledger_revision(conn, revision_id: str) -> dict:
    from .event_ledger import get_revision
    try:
        return get_revision(conn, revision_id, require_status="accepted")
    except ValueError as exc:
        raise ValueError("event_composition_ledger_missing") from exc


def submit(conn, revision_id: str) -> str:
    require_enabled()
    _, _, generation = configuration(conn)
    req = composition.request(ledger_revision(conn, revision_id), generation)
    key = "event-ledger-compose:" + _version({"revision": revision_id,
                                               "request": req["request_version"]})
    conn.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (key,))
    existing = conn.execute(
        """SELECT id,status,COALESCE(error,''),result_json FROM jobs
            WHERE job_type=%s AND dedupe_key=%s ORDER BY requested_at LIMIT 1""",
        (JOB_TYPE, key),
    ).fetchone()
    if existing:
        interrupted = (existing[1] == "failed"
            and existing[2] in {INTERRUPTED_ERROR, "event_composition_invalid_or_replayed_job"}
            and _interrupted_result(existing[3], revision_id=revision_id,
                                    generation=generation,
                                    request_version=req["request_version"]))
        if existing[1] == "failed" and (existing[2] in TRANSIENT_BASELINE_ERRORS or interrupted):
            recovery_key = key + ":transient-recovery"
            recovery = conn.execute(
                """SELECT id,status,COALESCE(error,''),result_json FROM jobs WHERE job_type=%s AND dedupe_key=%s
                    ORDER BY requested_at LIMIT 1""", (JOB_TYPE, recovery_key),
            ).fetchone()
            if recovery:
                final_key = recovery_key + ":interrupted-recovery"
                recover_interrupted = (recovery[1] == "failed"
                    and recovery[2] == INTERRUPTED_ERROR
                    and _interrupted_result(recovery[3], revision_id=revision_id,
                                            generation=generation,
                                            request_version=req["request_version"]))
                if not recover_interrupted:
                    conn.commit()
                    return recovery[0]
                final = conn.execute(
                    """SELECT id FROM jobs WHERE job_type=%s AND dedupe_key=%s
                        ORDER BY requested_at LIMIT 1""", (JOB_TYPE, final_key),
                ).fetchone()
                if final:
                    conn.commit()
                    return final[0]
                payload = {"workflow": composition.WORKFLOW,
                           "ledger_revision_id": revision_id,
                           "generation": generation,
                           "request_version": req["request_version"]}
                return enqueue_job(
                    conn, JOB_TYPE, payload, priority=-10, queue_name="openai",
                    max_attempts=1, parent_job_id=recovery[0], dedupe_key=final_key,
                )
            payload = {"workflow": composition.WORKFLOW,
                       "ledger_revision_id": revision_id,
                       "generation": generation,
                       "request_version": req["request_version"]}
            return enqueue_job(
                conn, JOB_TYPE, payload, priority=-10, queue_name="openai",
                max_attempts=1, parent_job_id=existing[0],
                dedupe_key=recovery_key,
            )
        conn.commit()
        return existing[0]
    payload = {"workflow": composition.WORKFLOW, "ledger_revision_id": revision_id,
               "generation": generation, "request_version": req["request_version"]}
    return enqueue_job(conn, JOB_TYPE, payload, priority=-10, queue_name="openai",
                       max_attempts=1, dedupe_key=key)


def complete(conn, job_id: str, req: dict) -> str:
    from .llm.router import _http_request, _auth_headers, _join_url, _read_openai
    require_enabled()
    model, provider, generation = configuration(conn)
    if generation != req["generation"]:
        raise ValueError("event_composition_configuration_changed")
    response_format = {"type": "json_schema", "json_schema": {
        "name": "event_ledger_composition", "strict": True, "schema": req["schema"]}}
    payload = {"model": model["model_name"], **PARAMS, "store": False,
               "messages": [{"role": "system", "content": composition.SYSTEM_PROMPT},
                            {"role": "user", "content": req["input"]}],
               "response_format": response_format}
    started, raw, error = time.monotonic(), "", None
    try:
        base_url = require_official_connection(provider)
        secret = load_provider_secret(conn, provider["id"])
        if not secret:
            raise ValueError("official_openai_secret_required")
        raw = _read_openai(_http_request(
            "POST", _join_url(base_url, "/chat/completions"),
            _auth_headers(provider["type"], secret),
            payload, provider, context={"stage": JOB_TYPE, "job_id": job_id, "private_evidence": True},
        ))
        if configuration(conn)[2] != generation:
            raise ValueError("event_composition_configuration_changed")
        return raw
    except Exception as exc:
        error = type(exc).__name__
        raise
    finally:
        insert_llm_run(conn, job_id=job_id, provider_id=provider["id"], model_id=model["id"],
            prompt_name="event-ledger-composition", input_chars=len(req["input"]),
            output_chars=len(raw), latency_ms=int((time.monotonic()-started)*1000),
            ok=error is None, error=error)


def run(conn, job, *, generate=None) -> dict:
    require_enabled()
    payload = job.payload or {}
    if (job.job_type == JOB_TYPE and job.status == "running"
            and job.queue_name == "openai" and job.attempt_count == 0
            and job.max_attempts == 1 and getattr(job, "error", None) == "stale_lock_requeued"
            and set(payload) == {"workflow", "ledger_revision_id", "generation", "request_version"}
            and _interrupted_result(job.result,
                revision_id=payload["ledger_revision_id"],
                generation=payload["generation"],
                request_version=payload["request_version"])):
        raise ValueError(INTERRUPTED_ERROR)
    if (job.job_type != JOB_TYPE or job.result or job.attempt_count != 0 or job.max_attempts != 1
            or job.queue_name != "openai" or job.status != "running"
            or set(payload) != {"workflow", "ledger_revision_id", "generation", "request_version"}
            or payload["workflow"] != composition.WORKFLOW):
        raise ValueError("event_composition_invalid_or_replayed_job")
    ledger = ledger_revision(conn, payload["ledger_revision_id"])
    req = composition.request(ledger, payload["generation"])
    if req["request_version"] != payload["request_version"]:
        raise ValueError("event_composition_baseline_changed")
    result = {"workflow": composition.WORKFLOW, "ledger_revision_id": ledger["revision_id"],
              "generation": payload["generation"], "request_version": req["request_version"],
              "attempts": 1, "status": "started", "public_eligible": False}
    if not update_job_result(conn, job.id, result):
        raise ValueError("event_composition_job_not_running")
    raw = (generate or (lambda request: complete(conn, job.id, request)))(req)
    result.update(raw=raw[:composition.MAX_OUTPUT_BYTES], output_chars=len(raw))
    if not update_job_result(conn, job.id, result):
        raise ValueError("event_composition_job_not_running")
    current = ledger_revision(conn, payload["ledger_revision_id"])
    if current["revision_id"] != ledger["revision_id"] or not current["lineage_current"]:
        raise ValueError("event_composition_baseline_changed")
    record = composition.validate(raw.encode(), current, payload["generation"])
    result.update(status="review_required", composition_id=composition.store_unreviewed(conn, record))
    if not update_job_result(conn, job.id, result):
        raise ValueError("event_composition_job_not_running")
    return result
