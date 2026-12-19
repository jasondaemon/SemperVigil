from __future__ import annotations

import hashlib
import json
import logging
import os
import socket
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from typing import Any

import jsonschema

from ..services.ai_service import (
    get_active_profile_for_stage,
    get_model,
    get_profile,
    get_provider,
    get_prompt,
    get_schema,
    load_provider_secret,
)
from ..config import load_runtime_config
from ..utils import build_json_handler, build_json_formatter, log_event

STAGE_NAMES = [
    "summarize_article",
    "article_context_pack",
    "daily_brief_overall_synthesis",
    "cve_enrich_products",
    "cve_enrich_threat_actors",
    "article_enrich_products",
    "article_enrich_threat_actors",
    "derive_events_from_articles",
    "event_web_validate",
    "event_report_llm",
]

OFFICIAL_OPENAI_BASE = "https://api.openai.com/v1"
REVISION_MAX_INPUT_CHARS = 60_000
_OPENAI_PAID_PATHS = {"/v1/chat/completions", "/v1/responses"}


def require_official_connection(provider: dict[str, Any]) -> str:
    """Validate an explicit official connection before retrieving its credential."""
    if (provider.get("is_enabled") is False
            or provider.get("type") != "openai_compatible"
            or str(provider.get("base_url") or "").rstrip("/") != OFFICIAL_OPENAI_BASE):
        raise ValueError("official_openai_connection_required")
    return OFFICIAL_OPENAI_BASE


def resolve_connection(
    conn, provider_id: str, *, official_only: bool = False,
) -> tuple[dict[str, Any], str, str | None]:
    provider = get_provider(conn, provider_id)
    if not provider:
        raise ValueError("provider_not_found")
    if provider.get("is_enabled") is False:
        raise ValueError("provider_disabled")
    provider_type = provider["type"]
    default_url = _default_base_url(provider_type)
    if not default_url:
        raise ValueError("unsupported_provider_type")
    base_url = (
        require_official_connection(provider) if official_only
        else provider.get("base_url") or default_url
    ).rstrip("/")
    endpoint = urllib.parse.urlsplit(base_url)
    if (endpoint.scheme not in {"http", "https"} or not endpoint.hostname
            or endpoint.username is not None or endpoint.password is not None
            or endpoint.query or endpoint.fragment
            or (endpoint.hostname.rstrip(".") == "api.openai.com"
                and base_url != OFFICIAL_OPENAI_BASE)):
        raise ValueError("invalid_provider_endpoint")
    secret = load_provider_secret(conn, provider_id)
    if base_url == OFFICIAL_OPENAI_BASE and not secret:
        raise ValueError("official_openai_secret_required")
    return provider, base_url, secret


def _commit_before_provider_io(conn) -> None:
    try:
        conn.commit()
    except Exception:
        pass


def run_pipeline_stage(
    conn,
    stage_name: str,
    input_payload: str,
    logger: logging.Logger,
    profile_id: str | None = None,
    context: dict[str, Any] | None = None,
) -> dict[str, Any]:
    profile = None
    reason = ""
    if profile_id:
        profile = get_profile(conn, profile_id)
        if not profile:
            raise ValueError("profile_not_found")
    else:
        profile, reason = get_active_profile_for_stage(conn, stage_name)
        if not profile:
            raise ValueError(f"llm_stage_{reason}")
        profile_id = profile["id"]
    ctx = dict(context or {})
    ctx["stage"] = stage_name
    result = run_profile(conn, profile_id, input_payload, logger, context=ctx)
    return {"profile_id": profile_id, "stage": stage_name, **result}


def test_provider(conn, provider_id: str, logger: logging.Logger) -> dict[str, Any]:
    provider, base_url, api_key = resolve_connection(conn, provider_id)
    if provider["type"] == "openai_compatible":
        path = _join_url(base_url, "/models")
        headers = _auth_headers(provider["type"], api_key)
        response = _http_request("GET", path, headers, None, provider)
        return {"ok": True, "response": response}
    if provider["type"] == "ollama_native":
        path = _join_url(base_url, "/api/tags")
        response = _http_request("GET", path, {}, None, provider)
        return {"ok": True, "response": response}
    if provider["type"] == "anthropic":
        path = _join_url(base_url, "/messages")
        payload = {
            "model": "claude-3-5-sonnet-20240620",
            "max_tokens": 1,
            "messages": [{"role": "user", "content": "ping"}],
        }
        headers = _auth_headers(provider["type"], api_key)
        response = _http_request("POST", path, headers, payload, provider)
        return {"ok": True, "response": response}
    if provider["type"] == "google":
        model_name = "gemini-1.5-flash"
        path = _join_url(
            base_url,
            f"/models/{urllib.parse.quote(model_name)}:generateContent",
        )
        path = _append_key(path, api_key)
        payload = {"contents": [{"parts": [{"text": "ping"}]}]}
        response = _http_request("POST", path, {}, payload, provider)
        return {"ok": True, "response": response}
    raise ValueError("unsupported_provider_type")


def _prepare_inference_revision(conn, revision: dict[str, Any], text: str):
    """Resolve a pinned revision without loading its credential."""
    from .. import openai_budget
    from ..services.extraction_qualification import EXTRACTION_ROUTES, require_local_schema

    snapshot = revision["snapshot"]
    extraction = revision["route_key"] in EXTRACTION_ROUTES
    attempts = snapshot["route"]["attempts"]
    if len(attempts) != 1:
        raise ValueError("revision_requires_single_openai_attempt")
    provider = attempts[0]["provider"]
    model = attempts[0]["model"]
    if model["model_name"] != "gpt-6-luna":
        raise ValueError("revision_requires_official_luna")
    try:
        base_url = require_official_connection(
            {**provider, "base_url": provider.get("base_url") or OFFICIAL_OPENAI_BASE},
        )
    except ValueError as exc:
        raise ValueError("revision_requires_official_luna") from exc
    if openai_budget.configured_cap() is None:
        raise ValueError("revision_requires_openai_budget")
    current_provider = get_provider(conn, provider["id"])
    if (not current_provider or not current_provider.get("is_enabled")
            or current_provider.get("type") != "openai_compatible"
            or (current_provider.get("base_url") or base_url).rstrip("/") != base_url.rstrip("/")):
        raise ValueError("revision_provider_unavailable")
    params = {**model.get("default_params", {}), **snapshot["profile"]["params"]}
    input_limit = params.pop("max_input_chars", REVISION_MAX_INPUT_CHARS)
    if type(input_limit) is not int or not 1 <= input_limit <= REVISION_MAX_INPUT_CHARS or len(text) > input_limit:
        raise ValueError("revision_input_over_limit")
    if "max_completion_tokens" in params:
        if "max_tokens" in params:
            raise ValueError("revision_conflicting_output_limits")
        params["max_tokens"] = params.pop("max_completion_tokens")
    messages = _render_messages(snapshot["prompt"], text)
    schema = snapshot["schema"]
    if extraction:
        require_local_schema(schema)
        if sum(len(message["content"].encode("utf-8")) for message in messages) > 64_000:
            raise ValueError("extraction_rendered_input_over_limit")
        provider = {**provider, "timeout_s": min(provider.get("timeout_s", 60), 120)}
    return provider, base_url, model["model_name"], messages, params, schema


def run_inference_revision(
    conn, revision: dict[str, Any], text: str, *, admission_stage: str | None = None,
    expected_payload_sha256: str | None = None, job_id: str | None = None,
) -> dict[str, Any]:
    """Execute a pinned, single-attempt Luna snapshot through the budgeted transport."""
    provider, base_url, model_name, messages, params, schema = _prepare_inference_revision(
        conn, revision, text,
    )
    context = {"stage": admission_stage or revision["route_key"], "private_evidence": True, "no_retry": True,
               "json_response_format_enabled": schema is not None, "job_id": job_id}
    if revision["route_key"] == "article_metadata":
        context["strict_metadata_schema"] = schema
    if expected_payload_sha256 is not None:
        from .. import openai_budget

        payload = _openai_chat_payload(base_url + "/chat/completions", model_name, messages, params, context)
        if hashlib.sha256(openai_budget.serialized_payload(payload)).hexdigest() != expected_payload_sha256:
            raise ValueError("revision_payload_pin_mismatch")
    secret = load_provider_secret(conn, provider["id"])
    if not secret:
        raise ValueError("revision_provider_secret_unavailable")
    _commit_before_provider_io(conn)
    raw = _call_provider(
        provider["type"], base_url, secret, model_name, messages, params, provider,
        context=context,
    )
    parsed = _maybe_parse_json(raw)
    validation = _validate_json(schema, parsed) if schema is not None else {"ok": True}
    return {"revision_id": revision["revision_id"], "raw": raw, "parsed": parsed,
            "schema_valid": validation["ok"]}


def test_profile(
    conn, profile_id: str, text: str, logger: logging.Logger
) -> dict[str, Any]:
    result = run_profile(conn, profile_id, text, logger)
    return result


def test_model(
    conn,
    provider_id: str,
    model_id: str,
    text: str,
    logger: logging.Logger,
) -> dict[str, Any]:
    model = get_model(conn, model_id)
    if not model:
        raise ValueError("model_not_found")
    _require_model_connection(model, provider_id)
    provider, base_url, api_key = resolve_connection(
        conn, provider_id, official_only=model["model_name"] == "gpt-6-luna",
    )
    messages = [
        {"role": "system", "content": "You are a concise assistant."},
        {"role": "user", "content": text},
    ]
    start = time.time()
    raw = _call_provider(
        provider["type"],
        base_url,
        api_key,
        model["model_name"],
        messages,
        {},
        provider,
    )
    latency_ms = int((time.time() - start) * 1000)
    return {"ok": True, "latency_ms": latency_ms, "output": raw[:800]}


def run_profile(
    conn, profile_id: str, text: str, logger: logging.Logger, context: dict[str, Any] | None = None
) -> dict[str, Any]:
    profile = get_profile(conn, profile_id)
    if not profile:
        raise ValueError("profile_not_found")
    if profile.get("is_enabled") is False:
        raise ValueError("profile_disabled")
    safe_text = str(text or "")
    params = profile.get("params") or {}
    max_input_chars = params.get("max_input_chars") or os.environ.get("SV_LLM_MAX_INPUT_CHARS", "50000")
    try:
        max_input_chars = int(max_input_chars)
    except Exception:
        max_input_chars = 50000
    if max_input_chars <= 0:
        max_input_chars = 50000
    max_input_chars = min(max_input_chars, 800000)
    logger.debug("llm_input_limit profile_id=%s max_input_chars=%s", profile_id, max_input_chars)
    if len(safe_text) > max_input_chars:
        safe_text = safe_text[:max_input_chars] + f"\n\n[TRUNCATED: input exceeded {max_input_chars} chars]"
    prompt = get_prompt(conn, profile["prompt_id"])
    if not prompt:
        raise ValueError("prompt_not_found")
    schema = get_schema(conn, profile["schema_id"]) if profile.get("schema_id") else None
    attempts = _resolve_profile_chain(profile)
    if (context or {}).get("private_evidence") is True:
        attempts = attempts[:1]
    errors: list[str] = []
    for attempt in attempts:
        try:
            attempt_ctx = dict(context or {})
            attempt_ctx.setdefault("profile_name", profile.get("name") or "")
            output = _call_with_profile(
                conn,
                profile_id,
                attempt["provider_id"],
                attempt["model_id"],
                prompt,
                schema,
                params,
                safe_text,
                logger,
                context=attempt_ctx,
            )
            return output
        except Exception as exc:  # noqa: BLE001
            errors.append(str(exc))
    raise ValueError("all_providers_failed: " + "; ".join(errors))


def _call_with_profile(
    conn,
    profile_id: str,
    provider_id: str,
    model_id: str,
    prompt: dict[str, Any],
    schema: dict[str, Any] | None,
    params: dict[str, Any],
    text: str,
    logger: logging.Logger,
    context: dict[str, Any] | None = None,
) -> dict[str, Any]:
    model = get_model(conn, model_id)
    if not model:
        raise ValueError("model_not_found")
    _require_model_connection(model, provider_id)
    ctx = dict(context or {})
    private_evidence = ctx.get("private_evidence") is True
    provider, base_url, api_key = resolve_connection(
        conn, provider_id, official_only=private_evidence or model["model_name"] == "gpt-6-luna",
    )
    params = {**(model.get("default_params") or {}), **params}
    messages = _render_messages(prompt, text)
    start = time.time()
    prompt_name = prompt.get("name") if isinstance(prompt, dict) else ""
    ctx.setdefault("profile_name", "")
    ctx.setdefault("prompt_name", prompt_name)
    ctx.setdefault("provider_name", provider.get("name") or "")
    ctx.setdefault("model_name", model.get("model_name") or "")
    if provider["type"] == "ollama_native" and schema:
        ctx["ollama_response_schema"] = schema["json_schema"]
    if "openai_background_enabled" not in ctx:
        try:
            runtime = load_runtime_config(conn)
            llm_cfg = runtime.llm or {}
            ctx["openai_background_enabled"] = bool(llm_cfg.get("openai_background_enabled"))
            ctx["openai_background_poll_seconds"] = llm_cfg.get("openai_background_poll_seconds")
            ctx["openai_background_max_seconds"] = llm_cfg.get("openai_background_max_seconds")
            stage_name = str(ctx.get("stage") or "")
            json_mode_enabled = bool(llm_cfg.get("json_response_format_enabled", True))
            json_mode_stages_raw = llm_cfg.get("json_response_format_stages") or [
                "cve_enrich_products"
            ]
            json_mode_stages = {
                str(item).strip()
                for item in json_mode_stages_raw
                if str(item).strip()
            }
            ctx["json_response_format_enabled"] = json_mode_enabled and (
                stage_name in json_mode_stages
            )
        except Exception:
            pass
    if model.get("model_name") == "gpt-6-luna" and schema:
        ctx["json_response_format_enabled"] = True
    log_event(
        logger,
        logging.INFO,
        "llm_request_start",
        profile_name=ctx.get("profile_name") or "",
        prompt_name=ctx.get("prompt_name") or "",
        provider_name=ctx.get("provider_name") or "",
        model_name=ctx.get("model_name") or "",
        stage=ctx.get("stage") or "",
        job_type=ctx.get("job_type") or "",
    )
    _commit_before_provider_io(conn)
    raw = _call_provider(
        provider["type"],
        base_url,
        api_key,
        model["model_name"],
        messages,
        params,
        provider,
        context=ctx,
    )
    latency_ms = int((time.time() - start) * 1000)
    log_event(
        logger,
        logging.INFO,
        "llm_request_done",
        profile_name=ctx.get("profile_name") or "",
        prompt_name=ctx.get("prompt_name") or "",
        provider_name=ctx.get("provider_name") or "",
        model_name=ctx.get("model_name") or "",
        stage=ctx.get("stage") or "",
        job_type=ctx.get("job_type") or "",
        latency_ms=latency_ms,
    )
    parsed = _maybe_parse_json(raw)
    if schema:
        validation = _validate_json(schema["json_schema"], parsed)
        if not validation["ok"] and not private_evidence and model.get("model_name") != "gpt-6-luna":
            repair_messages = _render_messages(
                prompt,
                text + "\n\nReturn valid JSON only. Fix schema violations.",
            )
            _commit_before_provider_io(conn)
            raw = _call_provider(
                provider["type"],
                base_url,
                api_key,
                model["model_name"],
                repair_messages,
                params,
                provider,
                context=ctx,
            )
            parsed = _maybe_parse_json(raw)
            validation = _validate_json(schema["json_schema"], parsed)
        return {
            "raw": raw,
            "parsed": parsed,
            "schema_valid": validation["ok"],
            "schema_error": validation.get("error"),
        }
    return {"raw": raw, "parsed": parsed, "schema_valid": True, "schema_error": None}


def _require_model_connection(model: dict[str, Any], provider_id: str) -> None:
    if model.get("is_enabled") is False:
        raise ValueError("model_disabled")
    if model.get("provider_id", provider_id) != provider_id:
        raise ValueError("model_provider_mismatch")


def _render_messages(prompt: dict[str, Any], text: str) -> list[dict[str, str]]:
    system = prompt["system_template"].replace("{{input}}", text)
    user = prompt["user_template"].replace("{{input}}", text)
    return [{"role": "system", "content": system}, {"role": "user", "content": user}]


def _resolve_profile_chain(profile: dict[str, Any]) -> list[dict[str, str]]:
    chain = [
        {"provider_id": profile["primary_provider_id"], "model_id": profile["primary_model_id"]}
    ]
    fallback = profile.get("fallback") or []
    for item in fallback:
        if isinstance(item, dict) and item.get("provider_id") and item.get("model_id"):
            chain.append({"provider_id": item["provider_id"], "model_id": item["model_id"]})
    return chain


def _openai_chat_payload(path, model_name, messages, params, context=None):
    payload = {
        "model": model_name,
        "messages": messages,
        **_filter_params(params),
    }
    if model_name == "gpt-6-luna":
        if path != OFFICIAL_OPENAI_BASE + "/chat/completions":
            raise ValueError("luna_requires_official_openai_chat")
        maximum = payload.pop("max_tokens", 1000)
        if type(maximum) is not int or not 1 <= maximum <= 2048:
            raise ValueError("luna_invalid_output_cap")
        payload.pop("seed", None)
        payload.update(max_completion_tokens=maximum, reasoning_effort="none",
                       store=False, service_tier="default")
    if (context or {}).get("private_evidence") is True:
        payload["store"] = False
    if (context or {}).get("strict_metadata_schema") is not None:
        payload["response_format"] = {"type": "json_schema", "json_schema": {
            "name": "article_metadata", "strict": True, "schema": context["strict_metadata_schema"],
        }}
    elif bool((context or {}).get("json_response_format_enabled")):
        payload["response_format"] = {"type": "json_object"}
    return payload


def _call_provider(
    provider_type: str,
    base_url: str,
    api_key: str | None,
    model_name: str,
    messages: list[dict[str, str]],
    params: dict[str, Any],
    provider: dict[str, Any],
    context: dict[str, Any] | None = None,
) -> str:
    assessment_ids = (context or {}).get("event_assessment_ids")
    deconstruction_source = (context or {}).get("event_deconstruction_source")
    support_phase = (context or {}).get("event_claim_support_phase")
    local_ollama = provider_type == "ollama_native" or (
        provider_type == "openai_compatible" and model_name.startswith("ollama/")
    )
    if support_phase is not None:
        if (type(support_phase) is not str or support_phase not in {"quotation", "context"}
                or assessment_ids is not None or deconstruction_source is not None
                or not local_ollama
                or (context or {}).get("stage") != "event_review_private"):
            raise ValueError("unsupported_private_support_format")
        from ..event_claim_support import response_format as support_format
        assessment_format = support_format()
    if deconstruction_source is not None:
        if (type(deconstruction_source) is not str or not 0 < len(deconstruction_source) <= 32000
                or assessment_ids is not None or not local_ollama
                or (context or {}).get("stage") != "event_review_private"):
            raise ValueError("unsupported_private_deconstruction_format")
        from ..event_deconstruction import response_format as deconstruction_format
        assessment_format = deconstruction_format(deconstruction_source)
    if assessment_ids is not None:
        if (not local_ollama
                or (context or {}).get("stage") != "event_review_private"):
            raise ValueError("unsupported_private_assessment_format")
        from ..event_assessment import response_format
        assessment_format = response_format(assessment_ids)
    if provider_type == "ollama_native":
        response_format = None
        if assessment_ids is not None or deconstruction_source is not None or support_phase is not None:
            response_format = assessment_format
        elif isinstance((context or {}).get("ollama_response_schema"), dict):
            response_format = {
                "type": "json_schema",
                "json_schema": {"schema": (context or {})["ollama_response_schema"]},
            }
        elif bool((context or {}).get("json_response_format_enabled")):
            response_format = {"type": "json_object"}
        return _call_ollama_native(
            base_url,
            model_name,
            messages,
            params,
            provider,
            context=context,
            response_format=response_format,
        )
    if provider_type == "openai_compatible":
        if (assessment_ids is not None or deconstruction_source is not None or support_phase is not None) and _use_openai_background(provider, base_url, context):
            raise ValueError("unsupported_private_assessment_format")
        if model_name != "gpt-6-luna" and _use_openai_background(provider, base_url, context):
            response = _call_openai_responses_background(
                provider,
                base_url,
                api_key,
                model_name,
                messages,
                params,
                context=context,
            )
            return _read_openai(response)
        path = _join_url(base_url, "/chat/completions")
        payload = _openai_chat_payload(path, model_name, messages, params, context)
        if assessment_ids is not None or deconstruction_source is not None or support_phase is not None:
            payload["response_format"] = assessment_format
        headers = _auth_headers(provider_type, api_key)
        response = _http_request("POST", path, headers, payload, provider, context=context)
        return _read_openai(
            response,
            require_complete=model_name == "gpt-6-luna" or (context or {}).get("require_complete") is True,
        )
    if provider_type == "anthropic":
        path = _join_url(base_url, "/messages")
        payload = {
            "model": model_name,
            "max_tokens": int(params.get("max_tokens", 256)),
            "system": messages[0]["content"],
            "messages": [{"role": "user", "content": messages[1]["content"]}],
        }
        headers = _auth_headers(provider_type, api_key)
        response = _http_request("POST", path, headers, payload, provider, context=context)
        return _read_anthropic(response)
    if provider_type == "google":
        path = _join_url(
            base_url,
            f"/models/{urllib.parse.quote(model_name)}:generateContent",
        )
        path = _append_key(path, api_key)
        payload = {
            "contents": [{"parts": [{"text": messages[1]["content"]}]}],
            "generationConfig": _filter_params(params),
        }
        response = _http_request("POST", path, {}, payload, provider, context=context)
        return _read_google(response)
    raise ValueError("unsupported_provider_type")


def _call_ollama_native(
    base_url: str,
    model_name: str,
    messages: list[dict[str, str]],
    params: dict[str, Any],
    provider: dict[str, Any],
    *,
    context: dict[str, Any] | None = None,
    response_format: dict[str, Any] | None = None,
) -> str:
    """Call Ollama's chat API so thinking can be disabled deterministically."""
    options: dict[str, Any] = {}
    for key, value in _filter_params(params).items():
        options["num_predict" if key == "max_tokens" else key] = value
    payload: dict[str, Any] = {
        "model": model_name.removeprefix("ollama/"),
        "messages": messages,
        "stream": False,
        "think": False,
        "options": options,
    }
    if response_format:
        if response_format.get("type") == "json_object":
            payload["format"] = "json"
        elif response_format.get("type") == "json_schema":
            json_schema = response_format.get("json_schema") or {}
            schema = json_schema.get("schema")
            if not isinstance(schema, dict):
                raise ValueError("ollama_native_schema_required")
            payload["format"] = schema
        else:
            raise ValueError("ollama_native_response_format_unsupported")
    response = _http_request(
        "POST",
        _join_url(base_url, "/api/chat"),
        {},
        payload,
        provider,
        context=context,
    )
    message = response.get("message") if isinstance(response, dict) else None
    content = message.get("content") if isinstance(message, dict) else None
    if not isinstance(content, str) or not content.strip():
        raise ValueError("ollama_native_missing_content")
    return content


class PreHTTPDeadlineExpired(ValueError):
    """Local last-boundary proof that this invocation sent no HTTP."""


@dataclass(frozen=True)
class OpenAIAdmission:
    """Internal receipt for a single bounded report subprocess invocation."""

    call_id: str
    request_digest: str


def _request_digest(url: str, payload: dict[str, Any], stage: str) -> str:
    data = json.dumps([url, payload, stage], sort_keys=True, allow_nan=False)
    return hashlib.sha256(data.encode("utf-8")).hexdigest()


def reserve_openai_request(url: str, payload: dict[str, Any], stage: str) -> OpenAIAdmission:
    from .. import openai_budget

    if url not in {OFFICIAL_OPENAI_BASE + "/chat/completions", OFFICIAL_OPENAI_BASE + "/responses"}:
        raise ValueError("openai_budget_endpoint_required")
    digest = _request_digest(url, payload, stage)
    call_id = openai_budget.reserve(payload, stage)
    if not call_id:
        raise openai_budget.BudgetExceeded("openai_monthly_budget_required")
    return OpenAIAdmission(call_id, digest)


class _RejectRedirects(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def _open_official_request(request: urllib.request.Request, *, timeout: int):
    return urllib.request.build_opener(_RejectRedirects()).open(request, timeout=timeout)


def _http_request(
    method: str,
    url: str,
    headers: dict[str, str],
    payload: dict[str, Any] | None,
    provider: dict[str, Any],
    context: dict[str, Any] | None = None,
    *,
    admission: OpenAIAdmission | None = None,
) -> dict[str, Any]:
    from .. import openai_budget

    data = None
    if payload is not None:
        data = (openai_budget.serialized_payload(payload) if url.startswith(OFFICIAL_OPENAI_BASE + "/")
                else json.dumps(payload).encode("utf-8"))
    request = urllib.request.Request(url, data=data, method=method)
    request.add_header("Content-Type", "application/json")
    for key, value in headers.items():
        request.add_header(key, value)
    timeout = int(provider.get("timeout_s", 1200))
    backoff = [] if ((context or {}).get("stage") == "article_review_private"
                     or (context or {}).get("no_retry") is True) else [1, 2]
    attempts = 0
    endpoint = urllib.parse.urlsplit(url)
    official_openai = (endpoint.hostname or "").rstrip(".") == "api.openai.com"
    if official_openai and url != "https://api.openai.com" + endpoint.path:
        raise ValueError("official_openai_endpoint_required")
    paid = official_openai and method == "POST" and endpoint.path in _OPENAI_PAID_PATHS
    if official_openai and method == "POST" and not paid:
        raise ValueError("openai_budget_endpoint_required")
    logger = _ensure_openai_http_logger()
    log_http = bool(os.environ.get("SV_LLM_LOG_HTTP")) or official_openai
    private_evidence = (context or {}).get("private_evidence") is True
    if private_evidence:
        if not paid or provider.get("type") != "openai_compatible":
            raise ValueError("official_openai_connection_required")
        if not isinstance(payload, dict) or payload.get("store") is not False or endpoint.path != "/v1/chat/completions":
            raise ValueError("private_openai_requires_unstored_chat")
        log_http = False
        backoff = []
    provider_label = provider.get("name") or provider.get("id") or "provider"
    started_at = time.time()
    context = dict(context or {})
    request_metrics = _estimate_request_metrics(payload)
    budget_call = None
    stage = str(context.get("stage") or "unknown")
    if admission is not None:
        if (type(admission) is not OpenAIAdmission or not admission.call_id or not paid
                or not isinstance(payload, dict)
                or admission.request_digest != _request_digest(url, payload, stage)):
            raise ValueError("openai_budget_admission_mismatch")
        backoff = []
    elif paid:
        if not isinstance(payload, dict):
            raise ValueError("openai_budget_payload_required")
        budget_call = reserve_openai_request(url, payload, stage).call_id
        # A timeout or 5xx can be billed. A second POST needs a new reservation.
        backoff = []
    if isinstance(payload, dict) and payload.get("model") == "gpt-6-luna":
        log_http = False
        backoff = []
    if log_http:
        log_event(
            logger,
            logging.INFO,
            "llm_http_start",
            provider=provider_label,
            provider_name=context.get("provider_name") or provider_label,
            model_name=context.get("model_name") or "",
            profile_name=context.get("profile_name") or "",
            prompt_name=context.get("prompt_name") or "",
            stage=context.get("stage") or "",
            job_type=context.get("job_type") or "",
            url=url,
            timeout_s=timeout,
            payload_bytes=len(data) if data else 0,
            request_chars=request_metrics["request_chars"],
            request_tokens_estimate=request_metrics["request_tokens_estimate"],
        )
    while True:
        try:
            deadline = context.get('authorized_start_deadline')
            if deadline is not None:
                import math
                if (type(deadline) not in (int, float) or not math.isfinite(deadline)
                    or time.time() >= deadline):
                    if budget_call:
                        openai_budget.finish(budget_call, None, definitive_failure=True)
                    raise PreHTTPDeadlineExpired('authorization expired before HTTP')
            opener = _open_official_request if official_openai else urllib.request.urlopen
            with opener(request, timeout=timeout) as response:
                raw = response.read().decode("utf-8")
                status_code = response.getcode()
                resp_headers = dict(response.headers.items())
            break
        except urllib.error.HTTPError as exc:
            if exc.code in {429, 503} and attempts < len(backoff):
                time.sleep(backoff[attempts])
                attempts += 1
                continue
            raw = exc.read().decode("utf-8", errors="ignore")
            status_code = exc.code
            resp_headers = dict(exc.headers.items()) if exc.headers else {}
            if budget_call and 400 <= exc.code < 500:
                openai_budget.finish(budget_call, None, definitive_failure=True)
            if log_http:
                redacted_headers = {
                    k: ("REDACTED" if k.lower() == "authorization" else v)
                    for k, v in headers.items()
                }
                log_event(
                    logger,
                    logging.INFO,
                    "OpenAI_prompts",
                    method=method,
                    url=url,
                    model=(payload or {}).get("model") if isinstance(payload, dict) else "",
                    provider_name=context.get("provider_name") or provider_label,
                    model_name=context.get("model_name") or "",
                    profile_name=context.get("profile_name") or "",
                    prompt_name=context.get("prompt_name") or "",
                    stage=context.get("stage") or "",
                    job_type=context.get("job_type") or "",
                    request_headers=json.dumps(redacted_headers, ensure_ascii=False),
                    request_body=json.dumps(payload, ensure_ascii=False) if payload is not None else "",
                    response_status=status_code,
                    response_headers=json.dumps(resp_headers, ensure_ascii=False),
                    response_body=raw,
                    elapsed_ms=int((time.time() - started_at) * 1000),
                )
                log_event(
                    logger,
                    logging.INFO,
                    "llm_http_error",
                    provider=provider_label,
                    url=url,
                    status=status_code,
                    elapsed_ms=int((time.time() - started_at) * 1000),
                )
            if private_evidence:
                raise ValueError(f"http_error {exc.code}") from None
            raise ValueError(f"http_error {exc.code}: {raw[:500]}") from exc
        except urllib.error.URLError as exc:
            is_timeout = isinstance(exc.reason, (TimeoutError, socket.timeout))
            if is_timeout and attempts < len(backoff):
                time.sleep(backoff[attempts])
                attempts += 1
                continue
            if log_http:
                redacted_headers = {
                    k: ("REDACTED" if k.lower() == "authorization" else v)
                    for k, v in headers.items()
                }
                log_event(
                    logger,
                    logging.INFO,
                    "OpenAI_prompts",
                    method=method,
                    url=url,
                    model=(payload or {}).get("model") if isinstance(payload, dict) else "",
                    provider_name=context.get("provider_name") or provider_label,
                    model_name=context.get("model_name") or "",
                    profile_name=context.get("profile_name") or "",
                    prompt_name=context.get("prompt_name") or "",
                    stage=context.get("stage") or "",
                    job_type=context.get("job_type") or "",
                    request_headers=json.dumps(redacted_headers, ensure_ascii=False),
                    request_body=json.dumps(payload, ensure_ascii=False) if payload is not None else "",
                    response_status="network_error",
                    response_headers="{}",
                    response_body=str(exc),
                    elapsed_ms=int((time.time() - started_at) * 1000),
                )
                log_event(
                    logger,
                    logging.INFO,
                    "llm_http_error",
                    provider=provider_label,
                    url=url,
                    status="network_error",
                    elapsed_ms=int((time.time() - started_at) * 1000),
                )
            if private_evidence:
                raise ValueError("network_error") from None
            raise ValueError(f"network_error: {exc}") from exc
        except socket.timeout as exc:
            if attempts < len(backoff):
                time.sleep(backoff[attempts])
                attempts += 1
                continue
            if log_http:
                redacted_headers = {
                    k: ("REDACTED" if k.lower() == "authorization" else v)
                    for k, v in headers.items()
                }
                log_event(
                    logger,
                    logging.INFO,
                    "OpenAI_prompts",
                    method=method,
                    url=url,
                    model=(payload or {}).get("model") if isinstance(payload, dict) else "",
                    provider_name=context.get("provider_name") or provider_label,
                    model_name=context.get("model_name") or "",
                    profile_name=context.get("profile_name") or "",
                    prompt_name=context.get("prompt_name") or "",
                    stage=context.get("stage") or "",
                    job_type=context.get("job_type") or "",
                    request_headers=json.dumps(redacted_headers, ensure_ascii=False),
                    request_body=json.dumps(payload, ensure_ascii=False) if payload is not None else "",
                    response_status="timeout",
                    response_headers="{}",
                    response_body=str(exc),
                    elapsed_ms=int((time.time() - started_at) * 1000),
                )
                log_event(
                    logger,
                    logging.INFO,
                    "llm_http_error",
                    provider=provider_label,
                    url=url,
                    status="timeout",
                    elapsed_ms=int((time.time() - started_at) * 1000),
                )
            if private_evidence:
                raise ValueError("timeout") from None
            raise ValueError(f"timeout: {exc}") from exc
    response_metrics = _extract_response_metrics(raw)
    if log_http:
        redacted_headers = {
            k: ("REDACTED" if k.lower() == "authorization" else v) for k, v in headers.items()
        }
        log_event(
            logger,
            logging.INFO,
            "OpenAI_prompts",
            method=method,
            url=url,
            model=(payload or {}).get("model") if isinstance(payload, dict) else "",
            provider_name=context.get("provider_name") or provider_label,
            model_name=context.get("model_name") or "",
            profile_name=context.get("profile_name") or "",
            prompt_name=context.get("prompt_name") or "",
            stage=context.get("stage") or "",
            job_type=context.get("job_type") or "",
            request_headers=json.dumps(redacted_headers, ensure_ascii=False),
            request_body=json.dumps(payload, ensure_ascii=False) if payload is not None else "",
            response_status=status_code,
            response_headers=json.dumps(resp_headers, ensure_ascii=False),
            response_body=raw,
            elapsed_ms=int((time.time() - started_at) * 1000),
            request_chars=request_metrics["request_chars"],
            request_tokens_estimate=request_metrics["request_tokens_estimate"],
            response_prompt_tokens=response_metrics["prompt_tokens"],
            response_completion_tokens=response_metrics["completion_tokens"],
            response_total_tokens=response_metrics["total_tokens"],
        )
        log_event(
            logger,
            logging.INFO,
            "llm_http_done",
            provider=provider_label,
            provider_name=context.get("provider_name") or provider_label,
            model_name=context.get("model_name") or "",
            profile_name=context.get("profile_name") or "",
            prompt_name=context.get("prompt_name") or "",
            stage=context.get("stage") or "",
            job_type=context.get("job_type") or "",
            url=url,
            status=status_code,
            elapsed_ms=int((time.time() - started_at) * 1000),
            response_bytes=len(raw.encode("utf-8", errors="ignore")),
            request_tokens_estimate=request_metrics["request_tokens_estimate"],
            response_prompt_tokens=response_metrics["prompt_tokens"],
            response_completion_tokens=response_metrics["completion_tokens"],
            response_total_tokens=response_metrics["total_tokens"],
        )
    try:
        parsed = json.loads(raw)
        if official_openai and isinstance(parsed, dict):
            if budget_call:
                openai_budget.finish(budget_call, parsed, job_id=context.get("job_id"),
                                     duration_ms=round((time.time() - started_at) * 1000))
            elif method == "GET" and endpoint.path.startswith("/v1/responses/"):
                openai_budget.finish(None, parsed, response_id=endpoint.path.rsplit("/", 1)[-1])
        return parsed
    except json.JSONDecodeError:
        return {"raw": raw}


def _estimate_request_metrics(payload: dict[str, Any] | None) -> dict[str, int]:
    text_parts: list[str] = []
    if isinstance(payload, dict):
        messages = payload.get("messages")
        if isinstance(messages, list):
            for item in messages:
                if isinstance(item, dict):
                    content = item.get("content")
                    if isinstance(content, str) and content.strip():
                        text_parts.append(content)
        contents = payload.get("contents")
        if isinstance(contents, list):
            for item in contents:
                if not isinstance(item, dict):
                    continue
                parts = item.get("parts")
                if isinstance(parts, list):
                    for part in parts:
                        if isinstance(part, dict):
                            text = part.get("text")
                            if isinstance(text, str) and text.strip():
                                text_parts.append(text)
    text = "\n".join(text_parts)
    request_chars = len(text)
    if not text:
        return {"request_chars": 0, "request_tokens_estimate": 0}
    request_tokens_estimate = max(1, int(round(request_chars / 4)))
    return {
        "request_chars": request_chars,
        "request_tokens_estimate": request_tokens_estimate,
    }


def _extract_response_metrics(raw: str) -> dict[str, int]:
    try:
        response = json.loads(raw)
    except json.JSONDecodeError:
        return {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0}
    if not isinstance(response, dict):
        return {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0}
    usage = response.get("usage")
    if not isinstance(usage, dict):
        prompt_tokens = int(response.get("prompt_eval_count") or 0)
        completion_tokens = int(response.get("eval_count") or 0)
        return {
            "prompt_tokens": prompt_tokens,
            "completion_tokens": completion_tokens,
            "total_tokens": prompt_tokens + completion_tokens,
        }
    return {
        "prompt_tokens": int(usage.get("prompt_tokens") or 0),
        "completion_tokens": int(usage.get("completion_tokens") or 0),
        "total_tokens": int(usage.get("total_tokens") or 0),
    }


def _read_openai(response: dict[str, Any], *, require_complete: bool = False) -> str:
    if "output" in response:
        text = _extract_openai_output_text(response)
        if not text:
            raise ValueError("openai_missing_output_text")
        return text
    choices = response.get("choices") or []
    if not choices:
        raise ValueError("openai_missing_choices")
    choice = choices[0]
    message = choice["message"]
    if require_complete and (
        len(choices) != 1 or choice.get("finish_reason") != "stop"
        or message.get("refusal") or not isinstance(message.get("content"), str)
        or not message["content"].strip()
    ):
        raise ValueError("openai_incomplete_or_refused")
    return message["content"]


def _extract_openai_output_text(response: dict[str, Any]) -> str:
    output_text = response.get("output_text")
    if isinstance(output_text, str) and output_text.strip():
        return output_text
    output = response.get("output") or []
    parts: list[str] = []
    for item in output:
        if not isinstance(item, dict):
            continue
        if item.get("type") == "message":
            content = item.get("content")
            if isinstance(content, str):
                if content.strip():
                    parts.append(content)
                continue
            if isinstance(content, list):
                for part in content:
                    if not isinstance(part, dict):
                        continue
                    part_type = part.get("type")
                    if part_type in {"output_text", "text"}:
                        text = part.get("text")
                        if isinstance(text, str) and text.strip():
                            parts.append(text)
    return "\n".join(parts).strip()


def _use_openai_background(
    provider: dict[str, Any],
    base_url: str,
    context: dict[str, Any] | None = None,
) -> bool:
    if str(provider.get("type") or "").lower() != "openai_compatible":
        return False
    if base_url.rstrip("/") != OFFICIAL_OPENAI_BASE:
        return False
    ctx = context or {}
    if ctx.get("private_evidence") is True:
        return False
    if isinstance(ctx.get("openai_background_enabled"), bool):
        return bool(ctx.get("openai_background_enabled"))
    flag = os.environ.get("SV_OPENAI_BACKGROUND", "").strip().lower()
    return flag in {"1", "true", "yes", "on"}


def _call_openai_responses_background(
    provider: dict[str, Any],
    base_url: str,
    api_key: str | None,
    model_name: str,
    messages: list[dict[str, str]],
    params: dict[str, Any],
    context: dict[str, Any] | None = None,
) -> dict[str, Any]:
    headers = _auth_headers(provider["type"], api_key)
    response_params = _filter_params(params)
    response_params.pop("max_tokens", None)
    payload = {
        "model": model_name,
        "input": messages,
        "background": True,
        "store": True,
        **response_params,
    }
    if "max_tokens" in params and "max_output_tokens" not in payload:
        try:
            payload["max_output_tokens"] = int(params["max_tokens"])
        except Exception:
            pass
    create_path = _join_url(base_url, "/responses")
    response = _http_request("POST", create_path, headers, payload, provider, context=context)
    resp_id = response.get("id")
    if not resp_id:
        return response
    status = response.get("status") or ""
    poll_seconds = _get_int_env("SV_OPENAI_BACKGROUND_POLL_SECONDS", 2, minimum=1)
    max_wait = _get_int_env("SV_OPENAI_BACKGROUND_MAX_SECONDS", 3600, minimum=60)
    ctx = context or {}
    poll_override = ctx.get("openai_background_poll_seconds")
    max_override = ctx.get("openai_background_max_seconds")
    if isinstance(poll_override, int) and poll_override > 0:
        poll_seconds = poll_override
    if isinstance(max_override, int) and max_override >= 60:
        max_wait = max_override
    started_at = time.time()
    while status in {"queued", "in_progress"}:
        if time.time() - started_at > max_wait:
            raise ValueError("openai_background_timeout")
        time.sleep(poll_seconds)
        get_path = _join_url(base_url, f"/responses/{resp_id}")
        response = _http_request("GET", get_path, headers, None, provider, context=context)
        status = response.get("status") or ""
    return response


def _get_int_env(name: str, default: int, minimum: int | None = None) -> int:
    raw = os.environ.get(name)
    try:
        value = int(raw) if raw is not None else int(default)
    except Exception:
        value = int(default)
    if minimum is not None and value < minimum:
        value = minimum
    return value


def _read_anthropic(response: dict[str, Any]) -> str:
    content = response.get("content") or []
    if not content:
        raise ValueError("anthropic_missing_content")
    return content[0].get("text") or ""


def _read_google(response: dict[str, Any]) -> str:
    candidates = response.get("candidates") or []
    if not candidates:
        raise ValueError("google_missing_candidates")
    parts = candidates[0].get("content", {}).get("parts", [])
    if not parts:
        raise ValueError("google_missing_parts")
    return parts[0].get("text") or ""


def _ensure_openai_http_logger() -> logging.Logger:
    logger = logging.getLogger("sempervigil.llm.http")
    if getattr(logger, "_sv_openai_log_ready", False):
        return logger
    log_path = os.environ.get("SV_OPENAI_LOG_FILE", "").strip()
    logger.setLevel(logging.INFO)
    stdout_handler = logging.StreamHandler(sys.stdout)
    stdout_handler.setLevel(logging.INFO)
    if log_path:
        file_handler = build_json_handler(log_path)
        stdout_handler.setFormatter(file_handler.formatter)
        logger.addHandler(file_handler)
    else:
        stdout_handler.setFormatter(build_json_formatter())
    logger.addHandler(stdout_handler)
    logger.propagate = False
    logger._sv_openai_log_ready = True
    return logger


def _filter_params(params: dict[str, Any]) -> dict[str, Any]:
    allowed = {"temperature", "max_tokens", "top_p", "seed"}
    return {key: value for key, value in params.items() if key in allowed}


def _auth_headers(provider_type: str, api_key: str | None) -> dict[str, str]:
    if not api_key:
        return {}
    if provider_type == "openai_compatible":
        return {"Authorization": f"Bearer {api_key}"}
    if provider_type == "anthropic":
        return {"x-api-key": api_key, "anthropic-version": "2023-06-01"}
    return {}


def _default_base_url(provider_type: str) -> str:
    if provider_type == "openai_compatible":
        return OFFICIAL_OPENAI_BASE
    if provider_type == "anthropic":
        return "https://api.anthropic.com/v1"
    if provider_type == "google":
        return "https://generativelanguage.googleapis.com/v1beta"
    if provider_type == "ollama_native":
        return "http://localhost:11434"
    return ""


def _append_key(url: str, api_key: str | None) -> str:
    if not api_key:
        return url
    parsed = urllib.parse.urlsplit(url)
    query = urllib.parse.parse_qsl(parsed.query, keep_blank_values=True)
    query.append(("key", api_key))
    return urllib.parse.urlunsplit(
        (parsed.scheme, parsed.netloc, parsed.path, urllib.parse.urlencode(query), parsed.fragment)
    )


def _join_url(base: str, path: str) -> str:
    return base.rstrip("/") + path


def _maybe_parse_json(raw: str) -> Any:
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        extracted = _extract_json_payload(raw)
        if extracted:
            try:
                return json.loads(extracted)
            except json.JSONDecodeError:
                return raw
        return raw


def _extract_json_payload(raw: str) -> str | None:
    if not raw:
        return None
    text = raw.strip()
    if not text:
        return None
    start_obj = text.find("{")
    start_arr = text.find("[")
    starts = [s for s in (start_obj, start_arr) if s != -1]
    if not starts:
        return None
    start = min(starts)
    end_obj = text.rfind("}")
    end_arr = text.rfind("]")
    end = max(end_obj, end_arr)
    if end == -1 or end <= start:
        return None
    return text[start : end + 1].strip()


def _validate_json(schema: dict[str, Any], payload: Any) -> dict[str, Any]:
    try:
        jsonschema.validate(payload, schema)
        return {"ok": True}
    except jsonschema.ValidationError as exc:
        return {"ok": False, "error": str(exc)}
