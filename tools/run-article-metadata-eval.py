"""Run a bounded private metadata evaluation in the configured application runtime."""

import argparse
from contextlib import closing
from decimal import Decimal
import json

from sempervigil import article_applicability_jobs, article_metadata, openai_budget
from sempervigil import private_review_transport
from sempervigil.db import connect_db
from sempervigil.investigation import _version
from sempervigil.services import ai_service, inference_config


def run(conn, article_ids):
    if openai_budget.configured_cap() != Decimal("90"):
        raise ValueError("canonical_openai_budget_required")
    current = inference_config.get_current(conn, "summarize_article")
    revision = inference_config.get_revision(conn, current["revision_id"])
    attempts = revision["snapshot"]["route"]["attempts"]
    if len(attempts) != 1 or attempts[0]["model"]["model_name"] != "gpt-6-luna":
        raise ValueError("current_official_luna_summary_required")
    provider = ai_service.get_provider(conn, attempts[0]["provider"]["id"]) or {}
    models = [
        model for model in ai_service.list_models(conn)
        if model["provider_id"] == provider.get("id") and model["model_name"] == "gpt-6-luna"
        and model.get("is_enabled")
    ]
    if len(models) != 1:
        raise ValueError("current_luna_model_registry_entry_required")
    model = models[0]
    private_review_transport.require_configuration({"is_enabled": True}, model, provider)
    generation = _version({"revision": revision["revision_id"], "provider": provider["id"], "model": model["id"]})
    for article_id in article_ids:
        article = article_applicability_jobs.snapshot(conn, article_id)
        if not (article.get("content_text") or "").strip():
            raise ValueError(f"retained_article_text_required:{article_id}")
        request = article_metadata.request(article, generation)
        stage = f"article_metadata_eval:{request['request_version']}"
        if conn.execute("SELECT 1 FROM openai_budget_calls WHERE stage=%s LIMIT 1", (stage,)).fetchone():
            raise ValueError(f"metadata_evaluation_already_attempted:{article_id}")
        raw = private_review_transport.complete(
            conn, job_id=f"article-metadata-eval:{article_id}", stage=stage,
            model=model, provider=provider, system=request["prompt"], text=request["input"],
            max_tokens=1800,
            response_format={"type": "json_schema", "json_schema": {
                "name": "article_metadata", "strict": True, "schema": request["schema"],
            }},
        )
        receipt = article_metadata.validate(raw, article, generation)
        print(json.dumps({"article_id": article_id, "model": model["model_name"], **receipt}), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("article_ids", type=int, nargs="+")
    args = parser.parse_args()
    if (len(args.article_ids) > 4 or len(set(args.article_ids)) != len(args.article_ids)
            or any(article_id <= 0 for article_id in args.article_ids)):
        parser.error("supply one to four unique retained article IDs")
    with closing(connect_db()) as conn:
        run(conn, args.article_ids)


if __name__ == "__main__":
    main()
