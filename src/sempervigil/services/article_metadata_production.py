"""Pinned article classification and incident verification for publication."""

import json
import logging
from decimal import Decimal
from hashlib import sha256

from .. import article_metadata, openai_budget, storage
from ..llm.router import run_inference_revision
from . import inference_config
from .article_metadata_publication_read import ROUTE, publication_key
from .metadata_incident_review import apply_incident_reviews, verifier_request

JOB_TYPE = "article_metadata_publish"
AUTOMATIC_KEY = "inference.article_metadata_automatic_generation"


def _request(article, revision):
    prompt = article_metadata.evaluation_prompt(revision["snapshot"])
    generation = sha256(revision["revision_id"].encode()).hexdigest()
    return generation, prompt, article_metadata.request(article, generation, prompt=prompt)


def enqueue(conn, article_id, *, current=None):
    if current is None:
        current = inference_config.get_current(conn, ROUTE)
    if current["revision_id"] is None:
        return None
    article = storage.get_article_by_id(conn, article_id)
    if not article or article.get("suppressed") or not article.get("summary_llm"):
        return None
    revision = inference_config.get_revision(conn, current["revision_id"])
    _, _, request = _request(article, revision)
    prior = storage.get_setting(conn, publication_key(article_id), None)
    if prior and prior.get("current") == current and prior.get("request_id") == request["request_version"]:
        return None
    return storage.enqueue_job(conn, JOB_TYPE, {
        "article_id": article_id, "current": current, "request_id": request["request_version"],
    }, queue_name="llm_local", dedupe=True, max_attempts=1)


def enqueue_automatic(conn, article_id):
    generation = storage.get_setting(conn, AUTOMATIC_KEY, None)
    if generation is None:
        return None
    current = inference_config.get_current(conn, ROUTE)
    return enqueue(conn, article_id, current=current) if current["generation"] == generation else None


def _call_once(conn, revision, text, stage):
    if conn.execute("SELECT 1 FROM openai_budget_calls WHERE stage=%s", (stage,)).fetchone():
        raise ValueError("metadata_publication_stage_already_attempted")
    return run_inference_revision(conn, revision, text, admission_stage=stage)


def run(conn, job):
    payload = job.payload
    article_id = payload["article_id"]
    lock = publication_key(article_id)
    if not storage.try_acquire_lease(conn, lock, job.id, 180):
        return {"status": "held", "reason": "article_metadata_busy"}
    try:
        return _run_locked(conn, job, article_id, lock)
    finally:
        storage.release_lease(conn, lock, job.id)


def _run_locked(conn, job, article_id, key):
    payload = job.payload
    current = inference_config.get_current(conn, ROUTE)
    if current != payload["current"] or not current["revision_id"]:
        return {"status": "stale_revision"}
    if openai_budget.configured_cap() != Decimal("90"):
        raise ValueError("metadata_publication_budget_required")
    article = storage.get_article_by_id(conn, article_id)
    if not article or article.get("suppressed") or not article.get("summary_llm"):
        return {"status": "ineligible"}
    revision = inference_config.get_revision(conn, current["revision_id"])
    generation, prompt, request = _request(article, revision)
    request_id = request["request_version"]
    if request_id != payload["request_id"]:
        return {"status": "stale_source"}
    prior = storage.get_setting(conn, key, None)
    if prior and prior.get("request_id") == request_id and prior.get("current") == current:
        return {"status": "already_published", "tags": prior["tags"]}
    stage = f"{JOB_TYPE}:{article_id}:{current['generation']}:{request_id}"
    checkpoint_key = f"{key}.candidate"
    checkpoint = storage.get_setting(conn, checkpoint_key, None)
    if checkpoint and checkpoint.get("stage") == stage:
        original = checkpoint["raw"]
    else:
        original = _call_once(conn, revision, request["input"], stage)["raw"]
    raw = article_metadata.validate(original, article, generation, prompt=prompt)["result"]
    if raw["incidents"]:
        storage.set_setting(conn, checkpoint_key, {"stage": stage, "raw": original})
    gated = raw
    dispositions = {}
    if raw["incidents"]:
        source = {"article_id": article_id, "revision_id": revision["revision_id"],
                  "source_version": request["source_version"], "request_id": request_id,
                  "passages": json.loads(request["input"])["passages"]}
        verifier, text = verifier_request(revision, source, raw)
        review = _call_once(conn, verifier, text, f"{stage}:incident_review")
        if not review["schema_valid"]:
            raise ValueError("metadata_publication_invalid_review")
        rows = review["parsed"]["reviews"]
        decisions = {row["claim_id"]: row for row in rows}
        if len(decisions) != len(rows):
            raise ValueError("metadata_publication_duplicate_review")
        checked = apply_incident_reviews(source, raw, decisions)
        gated, dispositions = checked["gated"], checked["dispositions"]
    latest = storage.get_article_by_id(conn, article_id)
    if (inference_config.get_current(conn, ROUTE) != current or not latest
            or latest.get("suppressed") or not latest.get("summary_llm")
            or _request(latest, revision)[2]["request_version"] != request_id):
        return {"status": "stale_before_publication"}
    # The public tag list has no certainty field. Keep allegations in the
    # structured metadata receipt without turning them into bare incident tags.
    tags = sorted({row["type"] for row in gated["labels"]}
                  | {row["type"] for row in gated["incidents"] if row["status"] == "confirmed"})
    storage.set_setting(conn, key, {
        "current": current, "request_id": request_id, "tags": tags,
        "source_version": request["source_version"], "job_id": job.id, "ledger_stage": stage,
        "metadata": gated, "dispositions": dispositions,
    })
    from ..content_topics import tag_article

    try:
        tag_article(conn, latest, revision)
    except (OSError, ValueError, RuntimeError):
        logging.getLogger(__name__).warning("Topic assignment deferred for article %s", article_id)
    return {"status": "published", "tags": tags}
