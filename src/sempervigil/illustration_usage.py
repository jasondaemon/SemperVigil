"""Read the private illustration checker's bounded, sanitized usage snapshot."""

import json
import math
import os
import re
from datetime import datetime

_MAX_BYTES = 1_000_000
_TOKEN_KEYS = ("input_tokens", "output_tokens", "cached_tokens", "reasoning_tokens")
_IMAGE_TOKEN_KEYS = (*_TOKEN_KEYS, "input_image_tokens", "output_image_tokens")
_JOB = re.compile(r"(dev|prod)-illustration:[0-9]+:[a-zA-Z0-9_-]+:[0-9]+")


def _metrics(value, keys):
    if not isinstance(value, dict):
        return {key: None for key in keys}
    return {
        key: value[key] if type(value.get(key)) is int and value[key] >= 0 else None
        for key in keys
    }


def _normalize(row, since, environment):
    if not isinstance(row, dict):
        return None
    job_id = row.get("job_id")
    article_id = row.get("article_id")
    status = row.get("status")
    stamp = row.get("updated_at")
    if (not isinstance(job_id, str) or len(job_id) > 160 or not _JOB.fullmatch(job_id)
            or not job_id.startswith(f"{environment}-illustration:")
            or type(article_id) is not int or article_id <= 0
            or int(job_id.split(":")[1]) != article_id
            or status not in ("inflight", "ready", "failed")
            or type(stamp) is not int or not since.timestamp() <= stamp <= 253402300799):
        return None

    generation = row.get("generation")
    generation = generation if isinstance(generation, dict) else {}
    attempt = int(job_id.rsplit(":", 1)[1])
    if attempt < 1:
        return None
    allowance = row.get("subscription_allowance")
    allowance = allowance if isinstance(allowance, dict) else {}
    consumed, unit = allowance.get("consumed"), allowance.get("unit")
    if (type(consumed) not in (int, float) or not 0 <= consumed < 1_000_000_000
            or not math.isfinite(consumed) or not isinstance(unit, str)
            or not re.fullmatch(r"[A-Za-z][A-Za-z _-]{0,39}|%", unit)):
        allowance = None
    else:
        allowance = {"consumed": consumed, "unit": unit}
    out = row.get("output")
    return {
        "job_id": job_id, "article_id": article_id, "status": status, "attempt": attempt,
        "at": datetime.fromtimestamp(stamp, since.tzinfo).isoformat(),
        "provider": generation.get("provider")[:100] if isinstance(generation.get("provider"), str) else None,
        "model": generation.get("model")[:100] if isinstance(generation.get("model"), str) else None,
        "generation": _metrics(generation, (*_IMAGE_TOKEN_KEYS, "duration_ms", "image_count")),
        "subscription_allowance": allowance,
        "orchestration": _metrics(row.get("orchestration"), _TOKEN_KEYS),
        "output": _metrics(out, ("bytes", "width", "height", "optimization_ms")),
    }


def read_illustration_usage(since):
    """Keep unavailable measurements null and never expose private paths or raw errors."""
    path = os.environ.get("SV_PROD_ILLUSTRATION_USAGE_SNAPSHOT", "").strip()
    environment = "prod"
    if not path:
        path = os.environ.get("SV_DEV_ILLUSTRATION_USAGE_SNAPSHOT", "").strip()
        environment = "dev"
    if not path:
        return {"available": False, "jobs": []}
    try:
        with open(path, "rb") as snapshot:
            content = snapshot.read(_MAX_BYTES + 1)
        if len(content) > _MAX_BYTES:
            return {"available": False, "jobs": []}
        payload = json.loads(content)
    except (OSError, ValueError):
        return {"available": False, "jobs": []}
    if not isinstance(payload, dict) or not isinstance(payload.get("jobs"), list):
        return {"available": False, "jobs": []}
    jobs = {}
    for raw in payload["jobs"]:
        row = _normalize(raw, since, environment)
        if row and (row["job_id"] not in jobs or row["at"] > jobs[row["job_id"]]["at"]):
            jobs[row["job_id"]] = row
    return {"available": True, "jobs": sorted(jobs.values(), key=lambda row: row["at"], reverse=True)[:100]}
