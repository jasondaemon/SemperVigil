"""Claim one pre-pinned private summary validation job without scheduler hooks."""
import argparse
import hashlib
import json
import logging
import os
from decimal import Decimal

import psycopg

from sempervigil import openai_budget, storage, worker
from sempervigil.db import DBConn, get_db_url
from sempervigil.services.inference_config import get_revision

QUEUE = "issue25-private-summary"
TYPE = "summarize_article_llm"
ROUTE = "summarize_article"
SOURCE = "bleepingcomputer"
STABLE_ID = "issue25-private-summary-38862"


def run(conn, *, job_id, article_id, revision_id, snapshot_hash, input_hash, role):
    if conn.execute("SELECT current_database(),current_user").fetchone() != ("sempervigil_darkstart", role):
        raise ValueError("canonical_database_identity_required")
    if (openai_budget.configured_cap() != Decimal("90")
            or os.environ.get("SV_INFERENCE_REVISIONS_ENABLED") != "1"):
        raise ValueError("guarded_revision_runtime_required")
    job = storage.get_job(conn, job_id)
    article = storage.get_article_by_id(conn, article_id)
    original = storage.get_article_by_id(conn, 38862)
    if (article_id == 38862 or not job or job.job_type != TYPE or job.queue_name != QUEUE or job.status != "queued"
            or job.payload != {"article_id": article_id} or job.result is not None
            or not article or article["source_id"] != SOURCE or article.get("stable_id") != STABLE_ID
            or not article.get("suppressed") or article.get("published_at") or article.get("brief_day")
            or article.get("ingested_at") or article.get("content_text")
            or article.get("content_error") != "stale_older_than_week"
            or not original or original["source_id"] != SOURCE
            or not original.get("content_text")):
        raise ValueError("isolated_job_and_article_required")
    if conn.execute("""
        SELECT 1 FROM articles
        WHERE id=%s AND has_full_content=0
          AND COALESCE(content_text, '')='' AND COALESCE(extracted_text_path, '')=''
    """, (article_id,)).fetchone() is None:
        raise ValueError("bodyless_validation_target_required")
    revision = get_revision(conn, revision_id)
    snapshot = revision["snapshot"]
    encoded = json.dumps(snapshot, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode()
    if (revision["route_key"] != ROUTE or hashlib.sha256(encoded).hexdigest() != snapshot_hash
            or snapshot["profile"]["params"] != {"max_completion_tokens": 1000}
            or snapshot["schema"] is not None):
        raise ValueError("reviewed_summary_snapshot_required")
    if conn.execute("""
        SELECT revision_id,input_sha256 FROM inference_job_inputs WHERE job_id=%s AND route_key=%s
    """, (job_id, ROUTE)).fetchone() != (revision_id, input_hash):
        raise ValueError("isolated_job_pin_required")
    claimed = storage.claim_next_job(
        conn, "issue25-private-summary", allowed_types=[TYPE], allowed_queues=[QUEUE],
        only_job_id=job_id, lease_seconds=600,
    )
    conn.commit()
    if claimed is None:
        raise ValueError("isolated_job_claim_failed")
    try:
        result = worker._handle_summarize_article_llm(
            conn, None, claimed, logging.getLogger(__name__), validation_input_article=original,
        )
        if not storage.complete_job(conn, job_id, result):
            raise ValueError("isolated_job_completion_failed")
    except Exception:
        conn.rollback()
        storage.fail_job(conn, job_id, "isolated_summary_validation_failed")
        conn.commit()
        raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--job-id", required=True)
    parser.add_argument("--article-id", required=True, type=int)
    parser.add_argument("--revision-id", required=True)
    parser.add_argument("--snapshot-hash", required=True)
    parser.add_argument("--input-hash", required=True)
    parser.add_argument("--canonical-role", required=True)
    args = parser.parse_args()
    try:
        with psycopg.connect(get_db_url()) as raw:
            run(DBConn(raw, "postgres"), role=args.canonical_role, job_id=args.job_id,
                article_id=args.article_id, revision_id=args.revision_id,
                snapshot_hash=args.snapshot_hash, input_hash=args.input_hash)
    except Exception as exc:
        parser.exit(1, f"Isolated summary validation stopped ({type(exc).__name__}).\n")
    print("Isolated summary validation completed.")


if __name__ == "__main__":
    main()
