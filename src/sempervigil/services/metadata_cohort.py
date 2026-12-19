"""Operator-managed selection for private article metadata evaluations."""

import json
import os
import re
from decimal import Decimal
from hashlib import sha256

from .. import article_metadata, openai_budget, storage
from ..utils import utc_now_iso
from . import inference_config

KEY = "inference.article_metadata_cohort"
ROUTE = "article_metadata"


def current(conn) -> dict:
    saved = storage.get_setting(conn, KEY, None)
    if saved is not None:
        return saved
    revision = os.environ.get("SV_ANALYST_METADATA_REVISION", "")
    ids = os.environ.get("SV_ANALYST_METADATA_ARTICLE_IDS", "").split(",")
    if (not re.fullmatch(r"[0-9a-f]{32}", revision) or not 1 <= len(ids) <= 4
            or len(set(ids)) != len(ids)
            or any(not re.fullmatch(r"[1-9][0-9]{0,18}", item) for item in ids)):
        return {"generation": 0, "revision_id": None, "articles": {}}
    return {"generation": 0, "revision_id": revision, "articles": dict.fromkeys(ids)}


def replace(conn, *, revision_id, article_ids, expected_generation, actor, reason) -> dict:
    if not storage.try_acquire_lease(conn, KEY, actor, 180):
        raise inference_config.RevisionConflict("metadata cohort busy")
    previous = current(conn)
    if previous["generation"] != expected_generation:
        raise inference_config.RevisionConflict("metadata cohort changed")
    articles = {}
    if revision_id is not None:
        revision = inference_config.get_revision(conn, revision_id)
        if (revision["route_key"] != ROUTE
                or inference_config.get_current(conn, ROUTE)["revision_id"] == revision_id
                or openai_budget.configured_cap() != Decimal("90")):
            raise ValueError("inactive_metadata_candidate_required")
        prompt = article_metadata.evaluation_prompt(revision["snapshot"])
        from ..llm.router import _prepare_inference_revision

        generation = sha256(revision_id.encode()).hexdigest()
        for article_id in article_ids:
            article = storage.get_article_by_id(conn, article_id)
            if not article or not (article.get("content_text") or "").strip():
                raise ValueError("metadata_article_text_required")
            request = article_metadata.request(article, generation, prompt=prompt)
            _prepare_inference_revision(conn, revision, request["input"])
            articles[str(article_id)] = request["source_version"]
    next_scope = {"generation": expected_generation + 1, "revision_id": revision_id, "articles": articles}
    stamp = utc_now_iso()
    conn.execute("""
        INSERT INTO settings (key, value, updated_at) VALUES (%s, %s, %s)
        ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value, updated_at=EXCLUDED.updated_at
    """, (KEY, json.dumps(next_scope), stamp))
    conn.execute("INSERT INTO settings (key, value, updated_at) VALUES (%s, %s, %s)",
                 (f"{KEY}.audit.{next_scope['generation']}",
                  json.dumps({"actor": actor, "reason": reason, "from": previous, "to": next_scope}), stamp))
    conn.commit()
    return next_scope
