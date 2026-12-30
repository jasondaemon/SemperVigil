"""Summarize published editions for the newspaper calendar."""

import json
from pathlib import Path


def _has_calendar_content(items: list) -> bool:
    for item in items:
        if not isinstance(item, dict):
            continue
        if item.get("kind") == "article":
            summary = item.get("summary")
            if isinstance(summary, str) and summary.strip():
                return True
        elif item.get("kind") == "cve":
            severity = item.get("severity") or item.get("cvss_severity") or ""
            if str(severity).upper() in {"HIGH", "CRITICAL"}:
                return True
    return False


def calendar_days(days_dir: Path, day_keys: list[str], cache_path: Path) -> list[str]:
    """Read edition payloads only when they are new or have changed."""
    try:
        previous = json.loads(cache_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        previous = {}
    if not isinstance(previous, dict):
        previous = {}

    current = {}
    available = []
    for day in day_keys:
        path = days_dir / f"{day}.json"
        try:
            stat = path.stat()
            signature = [stat.st_mtime_ns, stat.st_size]
            cached = previous.get(day)
            if isinstance(cached, list) and len(cached) == 3 and cached[:2] == signature:
                has_content = cached[2] is True
            else:
                payload = json.loads(path.read_text(encoding="utf-8"))
                if not isinstance(payload, dict) or not isinstance(payload.get("items"), list):
                    continue
                has_content = _has_calendar_content(payload["items"])
        except (OSError, ValueError):
            continue
        current[day] = [*signature, has_content]
        if has_content:
            available.append(day)

    if current != previous:
        temp = cache_path.with_suffix(".tmp")
        temp.write_text(json.dumps(current, separators=(",", ":")), encoding="utf-8")
        temp.replace(cache_path)
    return available
