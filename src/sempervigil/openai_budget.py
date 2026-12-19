"""Fail-closed monthly reservation ledger for the official OpenAI transport."""

import json
import os
import uuid
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, ROUND_CEILING


SCHEMA = """
CREATE TABLE IF NOT EXISTS openai_budget_periods (
    period TEXT PRIMARY KEY,
    cap_usd NUMERIC(12, 6) NOT NULL,
    reserved_usd NUMERIC(12, 6) NOT NULL DEFAULT 0,
    charged_usd NUMERIC(12, 6) NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS openai_budget_calls (
    id UUID PRIMARY KEY,
    period TEXT NOT NULL REFERENCES openai_budget_periods(period),
    model TEXT NOT NULL,
    stage TEXT NOT NULL,
    reserved_usd NUMERIC(12, 6) NOT NULL,
    charged_usd NUMERIC(12, 6) NOT NULL DEFAULT 0,
    status TEXT NOT NULL,
    response_id TEXT UNIQUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    usage_metrics JSONB
);
"""

# USD per million text tokens. Unknown models fail closed when the guard is on.
PRICES = {
    # Conservatively price every Luna input token at the 30-minute cache-write rate.
    "gpt-6-luna": (Decimal("0.125"), Decimal("0.50")),
    "gpt-4o-mini": (Decimal("0.15"), Decimal("0.60")),
    "gpt-4o-mini-2024-07-18": (Decimal("0.15"), Decimal("0.60")),
    "gpt-5.6-luna": (Decimal("0.20"), Decimal("1.20")),
    "gpt-5.6-terra": (Decimal("2.00"), Decimal("12.00")),
    "gpt-5.6-sol": (Decimal("4.00"), Decimal("20.00")),
    "gpt-5.6": (Decimal("4.00"), Decimal("20.00")),
}
IMAGE_MODEL = "gpt-image-2.5-flare"
IMAGE_STAGE = "article_illustration"
IMAGE_SIZE = "1200x800"
IMAGE_INPUT_PRICE = Decimal("5")
IMAGE_RASTER_INPUT_PRICE = Decimal("8")
IMAGE_OUTPUT_PRICE = Decimal("30")


class BudgetExceeded(RuntimeError):
    pass


def configured_cap() -> Decimal | None:
    raw = os.environ.get("SV_OPENAI_MONTHLY_BUDGET_USD", "").strip()
    if not raw:
        return None
    try:
        value = Decimal(raw)
    except InvalidOperation as exc:
        raise ValueError("invalid_openai_monthly_budget") from exc
    if not value.is_finite() or value <= 0:
        raise ValueError("invalid_openai_monthly_budget")
    return value


def _connect():
    import psycopg

    from .db import get_db_url

    return psycopg.connect(get_db_url(), application_name="sempervigil-openai-budget")


def serialized_payload(payload: dict) -> bytes:
    return json.dumps(payload, ensure_ascii=False).encode("utf-8")


def _reserved_cost(payload: dict) -> Decimal:
    model = str(payload.get("model") or "")
    if model == IMAGE_MODEL:
        if (payload.get("size"), payload.get("quality"), payload.get("n")) != (IMAGE_SIZE, "low", 1):
            raise ValueError("openai_budget_unsupported_image_request")
        input_tokens = len(serialized_payload(payload)) + 1024
        # Keep the conservative hold until production reports usage at this size.
        return ((IMAGE_INPUT_PRICE * input_tokens + IMAGE_OUTPUT_PRICE * 4096)
                / Decimal(1000000)).quantize(Decimal("0.000001"), rounding=ROUND_CEILING)
    if model not in PRICES:
        raise ValueError("openai_budget_unknown_model")
    default_maximum = 16384 if model.startswith("gpt-4o-mini") else 128000
    maximum = payload.get(
        "max_completion_tokens", payload.get("max_output_tokens", payload.get("max_tokens", default_maximum))
    )
    if type(maximum) is not int or maximum < 1 or maximum > 128000:
        raise ValueError("openai_budget_invalid_output_cap")
    # UTF-8 request bytes plus framing allowance is a conservative input-token bound.
    input_tokens = len(serialized_payload(payload)) + 1024
    input_price, output_price = PRICES[model]
    if input_tokens > 272000 and (model == "gpt-6-luna" or model.startswith("gpt-5.6")):
        input_price *= 2
        output_price *= Decimal("1.5")
    return ((input_price * input_tokens + output_price * maximum)
            / Decimal(1000000)).quantize(Decimal("0.000001"), rounding=ROUND_CEILING)


def reserve(payload: dict, stage: str, *, image_cap: Decimal | None = None) -> str | None:
    cap = configured_cap()
    is_image = payload.get("model") == IMAGE_MODEL
    if is_image and (stage != IMAGE_STAGE or image_cap is None or not image_cap.is_finite()
                     or cap is None or not 0 < image_cap < cap):
        raise BudgetExceeded("openai_image_budget_required")
    if cap is None:
        if payload.get("model") == "gpt-6-luna":
            raise BudgetExceeded("openai_monthly_budget_required")
        return None
    cost = _reserved_cost(payload)
    period = datetime.now(timezone.utc).strftime("%Y-%m")
    call_id = str(uuid.uuid4())
    with _connect() as conn:
        with conn.cursor() as cur:
            cur.execute("""INSERT INTO openai_budget_periods(period,cap_usd)
                VALUES (%s,%s) ON CONFLICT(period) DO NOTHING""", (period, cap))
            cur.execute("""UPDATE openai_budget_periods
                SET cap_usd=%s, reserved_usd=reserved_usd+%s
                WHERE period=%s AND charged_usd+reserved_usd+%s<=%s
                RETURNING period""", (cap, cost, period, cost, cap))
            if cur.fetchone() is None:
                raise BudgetExceeded("openai_monthly_budget_exhausted")
            if is_image:
                # The period update serializes image reservations with all other calls.
                cur.execute("""SELECT COALESCE(SUM(CASE WHEN status='reserved'
                    THEN reserved_usd ELSE charged_usd END),0) FROM openai_budget_calls
                    WHERE period=%s AND stage=%s""", (period, IMAGE_STAGE))
                if cur.fetchone()[0] + cost > image_cap:
                    raise BudgetExceeded("openai_image_monthly_budget_exhausted")
            cur.execute("""INSERT INTO openai_budget_calls
                (id,period,model,stage,reserved_usd,status)
                VALUES (%s,%s,%s,%s,%s,'reserved')""",
                (call_id, period, payload["model"], stage[:100], cost))
    return call_id


def _actual_cost(model: str, usage: dict) -> Decimal | None:
    if model not in PRICES and model != IMAGE_MODEL:
        return None
    prompt = usage.get("prompt_tokens", usage.get("input_tokens"))
    completion = usage.get("completion_tokens", usage.get("output_tokens"))
    if type(prompt) is not int or type(completion) is not int or prompt < 0 or completion < 0:
        return None
    input_price, output_price = ((IMAGE_INPUT_PRICE, IMAGE_OUTPUT_PRICE)
                                 if model == IMAGE_MODEL else PRICES[model])
    if model == IMAGE_MODEL:
        details = usage.get("input_tokens_details") or {}
        if not isinstance(details, dict):
            return None
        image_tokens = details.get("image_tokens", 0)
        if type(image_tokens) is not int or not 0 <= image_tokens <= prompt:
            return None
        return ((input_price * (prompt - image_tokens) + IMAGE_RASTER_INPUT_PRICE * image_tokens
                 + output_price * completion) / Decimal(1000000)).quantize(Decimal("0.000001"))
    if prompt > 272000 and (model == "gpt-6-luna" or model.startswith("gpt-5.6")):
        input_price *= 2
        output_price *= Decimal("1.5")
    return ((input_price * prompt + output_price * completion)
            / Decimal(1000000)).quantize(Decimal("0.000001"))


def _reported_usage(response: dict | None) -> dict:
    usage = response.get("usage") if isinstance(response, dict) else None
    if not isinstance(usage, dict):
        return {}
    input_details = usage.get("prompt_tokens_details") or usage.get("input_tokens_details")
    output_details = usage.get("completion_tokens_details") or usage.get("output_tokens_details")
    values = {
        "input_tokens": usage.get("prompt_tokens", usage.get("input_tokens")),
        "output_tokens": usage.get("completion_tokens", usage.get("output_tokens")),
        "cached_tokens": input_details.get("cached_tokens") if isinstance(input_details, dict) else None,
        "reasoning_tokens": output_details.get("reasoning_tokens") if isinstance(output_details, dict) else None,
    }
    if isinstance(input_details, dict) and "image_tokens" in input_details:
        values["input_image_tokens"] = input_details["image_tokens"]
    return {key: value for key, value in values.items() if type(value) is int and value >= 0}


def finish(call_id: str | None, response: dict | None, *, definitive_failure: bool = False,
           response_id: str | None = None, job_id: str | None = None,
           duration_ms: int | None = None) -> None:
    """Keep an ambiguous call reserved; release only a definitive provider rejection."""
    if not call_id and not response_id:
        return
    with _connect() as conn:
        with conn.cursor() as cur:
            if response_id and not call_id:
                cur.execute("""SELECT id,period,model,reserved_usd,status FROM openai_budget_calls
                    WHERE response_id=%s FOR UPDATE""", (response_id,))
            else:
                cur.execute("""SELECT id,period,model,reserved_usd,status FROM openai_budget_calls
                    WHERE id=%s FOR UPDATE""", (call_id,))
            row = cur.fetchone()
            if not row or row[4] != "reserved":
                return
            identity, period, model, reserved, _ = row
            if definitive_failure:
                actual = Decimal(0)
            elif isinstance(response, dict):
                actual = _actual_cost(model, response.get("usage") or {})
            else:
                actual = None
            if actual is None:
                if model == IMAGE_MODEL and not definitive_failure:
                    usage = _reported_usage(response)
                    if job_id:
                        usage["job_id"] = job_id
                    if duration_ms is not None:
                        usage["duration_ms"] = duration_ms
                    cur.execute("""UPDATE openai_budget_calls SET
                        response_id=COALESCE(response_id,%s),usage_metrics=%s::jsonb WHERE id=%s""",
                        (response_id, json.dumps(usage) if usage else None, identity))
                    return
                if isinstance(response, dict) and response.get("status") in {
                    "queued", "in_progress"
                } and response.get("id"):
                    cur.execute("UPDATE openai_budget_calls SET response_id=%s WHERE id=%s",
                                (str(response["id"]), identity))
                    return
                if response is None:
                    return
                actual = reserved
            cur.execute("""UPDATE openai_budget_periods SET
                reserved_usd=reserved_usd-%s, charged_usd=charged_usd+%s WHERE period=%s""",
                (reserved, actual, period))
            usage = _reported_usage(response)
            if job_id:
                usage["job_id"] = job_id
            if duration_ms is not None:
                usage["duration_ms"] = duration_ms
            cur.execute("""UPDATE openai_budget_calls SET charged_usd=%s,
                status=%s, response_id=COALESCE(response_id,%s), usage_metrics=%s::jsonb WHERE id=%s""",
                (actual, "rejected" if definitive_failure else "charged",
                 response_id or (str(response.get("id")) if isinstance(response, dict) and response.get("id") else None),
                 json.dumps(usage) if usage else None, identity))


def status(conn) -> dict:
    period = datetime.now(timezone.utc).strftime("%Y-%m")
    row = conn.execute("""SELECT cap_usd,reserved_usd,charged_usd FROM openai_budget_periods
        WHERE period=%s""", (period,)).fetchone()
    cap = configured_cap()
    return {"period": period, "configured_cap_usd": str(cap) if cap else None,
            "reserved_usd": str(row[1]) if row else "0",
            "charged_usd": str(row[2]) if row else "0"}
