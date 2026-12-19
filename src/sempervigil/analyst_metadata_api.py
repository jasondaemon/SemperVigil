"""Cohort-scoped metadata evaluation for the existing analyst credential."""

from contextlib import closing
import hmac
from hashlib import sha256
import json
import os
import re

from fastapi import APIRouter, Depends, HTTPException, Request, Response
from pydantic import BaseModel, ConfigDict, Field

from . import article_metadata, openai_budget, storage
from .inference_config_api import (
    ARTICLE_METADATA_ROUTE, EvaluationRequest, _article_evaluation_input,
    _evaluate_article_metadata,
)
from .services import inference_config, metadata_cohort


class ArticleRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    article_id: int = Field(ge=1, le=9223372036854775807)


class PinnedRequest(ArticleRequest):
    revision_id: str = Field(pattern=r"^[0-9a-f]{32}$")
    source_version: str = Field(pattern=r"^[0-9a-f]{64}$")
    request_id: str = Field(pattern=r"^[0-9a-f]{64}$")


def router(connect) -> APIRouter:
    api = APIRouter(prefix="/v1/analyst")

    def authorize(request: Request) -> None:
        token = os.environ.get("SV_ANALYST_SERVICE_AGENT_TOKEN", "")
        if not re.fullmatch(r"[A-Za-z0-9._~+/-]{32,256}={0,2}", token):
            raise HTTPException(404, "tool_unavailable")
        auth = request.headers.getlist("authorization")
        if len(auth) != 1 or not hmac.compare_digest(auth[0].encode(), ("Bearer " + token).encode()):
            raise HTTPException(401, "unauthorized")
    def pinned_article(conn, payload):
        scope = metadata_cohort.current(conn)
        revision_id = scope["revision_id"]
        if revision_id is None:
            raise HTTPException(404, "tool_unavailable")
        article_id = str(payload.article_id)
        if article_id not in scope["articles"]:
            raise HTTPException(403, "not_permitted")
        article, _ = _article_evaluation_input(conn, payload.article_id)
        revision = inference_config.get_revision(conn, revision_id)
        if revision["route_key"] != ARTICLE_METADATA_ROUTE:
            raise HTTPException(409, "metadata_revision_mismatch")
        try:
            prompt = article_metadata.evaluation_prompt(revision["snapshot"])
            candidate = article_metadata.request(article, sha256(revision_id.encode()).hexdigest(), prompt=prompt)
        except ValueError as exc:
            raise HTTPException(422, "metadata_evaluation_failed") from exc
        pinned_version = scope["articles"][article_id]
        if pinned_version is not None and pinned_version != candidate["source_version"]:
            raise HTTPException(409, "stale_snapshot")
        if isinstance(payload, PinnedRequest) and (
                payload.revision_id != revision_id
                or payload.source_version != candidate["source_version"]
                or payload.request_id != candidate["request_version"]):
            raise HTTPException(409, "stale_snapshot")
        return article, candidate, revision

    def receipt(conn, revision_id, article_id, candidate):
        digest = sha256(candidate["input"].encode()).hexdigest()
        stage = f"article_metadata_eval:{revision_id}:{article_id}"
        evaluation = conn.execute("""
            SELECT schema_valid, result_json FROM inference_config_evaluations
            WHERE revision_id=%s AND input_sha256=%s
        """, (revision_id, digest)).fetchone()
        settlement = conn.execute("""
            SELECT status, charged_usd FROM openai_budget_calls WHERE stage=%s
        """, (stage,)).fetchone()
        return {
            "article_id": article_id, "revision_id": revision_id,
            "source_version": candidate["source_version"], "request_id": candidate["request_version"],
            "status": "completed" if evaluation else ("attempted" if settlement else "unspent"),
            "schema_valid": evaluation[0] if evaluation else None,
            "output": evaluation[1]["raw"] if evaluation else None,
            "settlement": {"status": settlement[0], "charged_usd": str(settlement[1])} if settlement else None,
        }

    @api.post("/metadata_source", dependencies=[Depends(authorize)])
    def source(payload: ArticleRequest, response: Response):
        response.headers["Cache-Control"] = "no-store"
        with closing(connect()) as conn:
            article, candidate, revision = pinned_article(conn, payload)
            return {"result": {"article_id": payload.article_id, "title": article.get("title"),
                               "revision_id": revision["revision_id"], "source_version": candidate["source_version"],
                               "request_id": candidate["request_version"],
                               "passages": json.loads(candidate["input"])["passages"]}}

    @api.post("/metadata_receipt", dependencies=[Depends(authorize)])
    def read(payload: PinnedRequest, response: Response):
        response.headers["Cache-Control"] = "no-store"
        with closing(connect()) as conn:
            _, candidate, revision = pinned_article(conn, payload)
            return {"result": receipt(conn, revision["revision_id"], payload.article_id, candidate)}

    @api.post("/metadata_submit", dependencies=[Depends(authorize)])
    def submit(payload: PinnedRequest, response: Response):
        response.headers["Cache-Control"] = "no-store"
        with closing(connect()) as conn:
            if not storage.try_acquire_lease(conn, metadata_cohort.KEY, "analyst", 180):
                raise HTTPException(409, "metadata_evaluation_busy")
            _, candidate, revision = pinned_article(conn, payload)
            revision_id = revision["revision_id"]
            existing = receipt(conn, revision_id, payload.article_id, candidate)
            if existing["status"] != "unspent":
                return {"result": existing}
            try:
                _evaluate_article_metadata(conn, revision, EvaluationRequest(
                    article_id=payload.article_id,
                    expected_input_sha256=sha256(candidate["input"].encode()).hexdigest(),
                ))
            except openai_budget.BudgetExceeded as exc:
                raise HTTPException(429, "metadata_budget_exhausted") from exc
            except ValueError as exc:
                raise HTTPException(422, "metadata_evaluation_failed") from exc
            return {"result": receipt(conn, revision_id, payload.article_id, candidate)}

    return api
