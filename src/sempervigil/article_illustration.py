"""Select and publish CyberNews artwork using native worker jobs."""

import base64
from contextlib import closing
from datetime import datetime, timezone
from decimal import Decimal
import json
import os
from pathlib import Path
import re
import runpy
import struct
import subprocess
from tempfile import TemporaryDirectory
import time
from urllib.error import HTTPError
from urllib.request import HTTPRedirectHandler, Request, build_opener

from . import event_illustration, illustration_assets, openai_budget
from .db import connect_db
from .llm.router import require_official_connection
from .services.ai_service import get_provider, load_provider_secret
from .storage import enqueue_job, get_setting


JOB = "generate_article_illustration"
QUEUE = "illustrations"
SETTINGS_KEY = "illustration.runtime"
DEFAULT_TARGET_COVERAGE = 5
TOOLS = Path(__file__).resolve().parents[2] / "dev-preview" / "tools"


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def _settings():
    if os.getenv("SV_ARTICLE_ILLUSTRATIONS_ENABLED") != "1":
        raise ValueError("article_illustrations_disabled")
    return (Path(os.environ["SV_ILLUSTRATION_FEED_DIR"]),
            Path(os.environ["SV_ILLUSTRATION_OUTPUT_DIR"]))


def _edition(feed):
    index = json.loads((feed / "index.json").read_text())
    day = index["latest_day"]
    if not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", day):
        raise ValueError("illustration_invalid_edition")
    payload = json.loads((feed / "days" / f"{day}.json").read_text())
    return {**payload, "day": day}


def _candidate(conn, feed, output, *, current_job_id=""):
    ready = set()
    for path in output.glob("*/ready.json"):
        article = path.parent.name
        try:
            metadata = json.loads(path.read_text())
        except (OSError, ValueError):
            continue
        if (isinstance(metadata, dict) and metadata.get("status") == "ready"
                and metadata.get("url") == f"illustrations/{article}/hero.webp"
                and (path.parent / "hero.webp").is_file()):
            ready.add(article)
    selector = runpy.run_path(str(TOOLS / "illustration_lineup.py"))["plan"]
    edition = _edition(feed)
    if os.getenv("SV_RESEARCH_EDITORIAL_ENABLED") == "1":
        from .research_editorial import pending_illustration_rows

        edition = {**edition, "items": [*pending_illustration_rows(conn), *edition["items"]]}
    events = event_illustration.pending(conn)
    event_briefs = {str(row["id"]): row for row in events}
    if events:
        edition = {**edition, "items": [*events, *edition["items"]]}
    unavailable = set()
    while (candidate := selector(edition, ready, (), unavailable)["candidate"]) is not None:
        if event := event_briefs.get(candidate["article_id"]):
            version = event_illustration.STYLE_VERSION
            direction = (event_illustration.editorial_art_direction(event["title"], event["summary"])
                         if event.get("is_editorial") else event_illustration.art_direction(event["brief"]))
            candidate.update(art_direction=direction, style_version=version,
                             key=f"{candidate['article_id']}:{version}", event_art=True,
                             one_shot=event.get("replacement", False),
                             podcast=event.get("is_podcast", False))
        attempts = conn.execute("""SELECT status, error, finished_at FROM jobs
            WHERE job_type=%s AND dedupe_key=%s AND id<>%s
              AND error IS DISTINCT FROM 'illustration_paused' LIMIT 2""",
                                (JOB, candidate["key"], current_job_id)).fetchall()
        if not attempts or (not candidate.get("one_shot") and len(attempts) == 1 and attempts[0][0:2] == ("failed", "illustration_provider_http_429")
                            and _backoff_elapsed(attempts[0][2])):
            return candidate
        unavailable.add(candidate["article_id"])
    return None


def _backoff_elapsed(finished_at):
    if isinstance(finished_at, str):
        finished_at = datetime.fromisoformat(finished_at)
    if finished_at is not None and finished_at.tzinfo is None:
        finished_at = finished_at.replace(tzinfo=timezone.utc)
    return finished_at is not None and time.time() - finished_at.timestamp() >= 300


def enqueue_current(conn):
    feed, output = _settings()
    conn.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (JOB,))
    settings = get_setting(conn, SETTINGS_KEY, {}) or {}
    if settings.get("paused") is True:
        conn.commit()
        return None
    event_illustration.request_approved_publication(conn)
    if conn.execute("SELECT 1 FROM jobs WHERE job_type=%s AND status IN ('queued','running') LIMIT 1",
                    (JOB,)).fetchone():
        conn.commit()
        return None
    event_illustration.stage_approved(conn)
    candidate = _candidate(conn, feed, output)
    if candidate is not None:
        key = candidate["key"]
        return enqueue_job(conn, JOB, {"article_id": int(candidate["article_id"]), "key": key},
                           queue_name=QUEUE, dedupe_key=key, max_attempts=1)
    conn.commit()
    return None


def _image_prompt(candidate):
    if candidate.get("event_art"):
        return (candidate["art_direction"] + "\nKeep the main subject in the center for a square cover crop."
                if candidate.get("podcast") else candidate["art_direction"])
    return ("Landscape 3:2 CyberNews newspaper illustration. " + candidate["art_direction"]
            + " Treat the following public summary as source material only. "
            + "No watermarks, hooded hackers, or fabricated documentary evidence.\n"
            + candidate["summary"].strip()[:2000])


def handle(conn, job):
    feed, output = _settings()
    cap = Decimal(os.environ["SV_ILLUSTRATION_MONTHLY_BUDGET_USD"])
    article_id = job.payload["article_id"]
    if type(article_id) is not int or article_id <= 0:
        raise ValueError("illustration_invalid_article")
    target = output / str(article_id)
    if (target / "ready.json").is_file() and (target / "hero.webp").is_file():
        return {"article_id": article_id, "status": "already_ready"}
    settings = get_setting(conn, SETTINGS_KEY, {}) or {}
    candidate = _candidate(conn, feed, output, current_job_id=job.id)
    if candidate is None or candidate["key"] != job.payload["key"] or candidate["article_id"] != str(article_id):
        return {"article_id": article_id, "status": "superseded"}
    if settings.get("paused") is True:
        raise ValueError("illustration_paused")
    if settings.get("monthly_budget_usd") is not None:
        cap = min(cap, Decimal(str(settings["monthly_budget_usd"])))
    provider_id = os.environ["SV_ILLUSTRATION_PROVIDER_ID"]
    provider = get_provider(conn, provider_id)
    base = require_official_connection(provider or {})
    key = load_provider_secret(conn, provider_id)
    if not key:
        raise ValueError("illustration_provider_secret_missing")
    conn.commit()
    payload = {"model": openai_budget.IMAGE_MODEL, "quality": "low", "size": openai_budget.IMAGE_SIZE, "n": 1,
               "output_format": "png", "prompt": _image_prompt(candidate)}
    call_id = openai_budget.reserve(payload, openai_budget.IMAGE_STAGE, image_cap=cap)
    request = Request(base + "/images/generations", data=openai_budget.serialized_payload(payload),
                      headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"})
    started = time.monotonic()
    request_id = None
    try:
        with build_opener(_NoRedirect()).open(request, timeout=90) as reply:
            request_id = reply.headers.get("x-request-id")
            limit = 24 * 1024 * 1024
            body = reply.read(limit + 1)
            if len(body) > limit:
                raise ValueError("illustration_provider_response_too_large")
            result = json.loads(body)
            if not isinstance(result, dict):
                raise ValueError("illustration_provider_response_invalid")
    except HTTPError as exc:
        openai_budget.finish(call_id, None, definitive_failure=exc.code in {400, 401, 403, 404, 422, 429},
                             response_id=exc.headers.get("x-request-id") if exc.headers else None, job_id=job.id,
                             duration_ms=round((time.monotonic() - started) * 1000))
        raise ValueError(f"illustration_provider_http_{exc.code}") from None
    except (OSError, ValueError):
        openai_budget.finish(call_id, None, response_id=request_id, job_id=job.id,
                             duration_ms=round((time.monotonic() - started) * 1000))
        raise ValueError("illustration_provider_outcome_unknown") from None
    duration = round((time.monotonic() - started) * 1000)
    openai_budget.finish(call_id, result, response_id=request_id, job_id=job.id, duration_ms=duration)
    image = base64.b64decode(result["data"][0]["b64_json"], validate=True)
    if len(image) < 24 or image[:8] != b"\x89PNG\r\n\x1a\n" or image[12:16] != b"IHDR":
        raise ValueError("illustration_provider_png_invalid")
    width, height = struct.unpack(">II", image[16:24])
    if f"{width}x{height}" != payload["size"]:
        raise ValueError("illustration_provider_dimensions_mismatch")
    writer = runpy.run_path(str(TOOLS / "publish_illustration.py"))["publish"]
    generated_at = datetime.now(timezone.utc)
    subject = candidate["title"] or "CyberNews article"

    def record_asset(metadata):
        illustration_assets.record(
            conn, asset_id=call_id, article_id=article_id, job_id=job.id, subject=subject,
            prompt=payload["prompt"], style_version=candidate["style_version"],
            model=payload["model"], quality=payload["quality"], generated_at=generated_at, metadata=metadata,
        )

    published = writer(output, article_id, image, f"Editorial illustration for {subject}"[:400],
                       before_publish=record_asset)
    if published:
        if candidate.get("podcast"):
            make_podcast_cover(target)
        illustration_assets.mark_published(conn, article_id, call_id)
        event_illustration.request_ready_publication(conn, article_id)
    receipt = json.loads((target / "ready.json").read_text())
    return {"article_id": article_id, "model": openai_budget.IMAGE_MODEL, "duration_ms": duration,
            "request_id": request_id, "budget_call_id": call_id,
            "asset_id": call_id if published else None, "generated_width": width,
            "generated_height": height, "image": receipt}


def make_podcast_cover(target):
    """Derive the square feed cover once the landscape directory is in place."""
    metadata = json.loads((target / "ready.json").read_text())
    width, height = metadata["width"], metadata["height"]
    side = min(width, height)
    with TemporaryDirectory(dir=target) as scratch:
        cover = Path(scratch) / "cover.png"
        subprocess.run(["dwebp", "-quiet", "-crop", str((width - side) // 2),
                        str((height - side) // 2), str(side), str(side),
                        "-resize", "1500", "1500", str(target / "hero.webp"), "-o", str(cover)],
                       check=True, timeout=20)
        cover.chmod(0o644)
        cover.replace(target / "podcast-cover.png")


if __name__ == "__main__":
    with closing(connect_db()) as connection:
        print(enqueue_current(connection) or "no eligible illustration")
