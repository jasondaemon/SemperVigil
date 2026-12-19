"""Private backend for the independently authenticated Research MCP."""

from contextlib import closing
import hmac
import os
import re

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response

from .research_editorial import (
    Digest, Distillation, DraftReview, Rejection, pending_review_drafts, read_paper, read_review_draft, ready_papers,
    reject_paper, save_distillation, save_review, stage_report,
)


def router(connect) -> APIRouter:
    def check_token(request: Request, response: Response, token: str) -> None:
        if not re.fullmatch(r"[A-Za-z0-9._~+/-]{32,256}={0,2}", token):
            raise HTTPException(404, "research_mcp_unavailable")
        values = request.headers.getlist("authorization")
        if len(values) != 1 or not hmac.compare_digest(values[0].encode(), ("Bearer " + token).encode()):
            raise HTTPException(401, "unauthorized")
        response.headers["Cache-Control"] = "no-store"

    def authorize(request: Request, response: Response) -> None:
        check_token(request, response, os.getenv("SV_RESEARCH_MCP_TOKEN", ""))

    def authorize_reviewer(request: Request, response: Response) -> None:
        token = os.getenv("SV_RESEARCH_REVIEWER_TOKEN", "")
        if token == os.getenv("SV_RESEARCH_MCP_TOKEN", ""):
            raise HTTPException(404, "research_reviewer_unavailable")
        check_token(request, response, token)

    api = APIRouter(prefix="/v1/research-editorial")

    @api.get("/ready", dependencies=[Depends(authorize)])
    def ready(after: str = Query("", max_length=96), limit: int = Query(20, ge=1, le=50),
              ready_only: bool = True):
        with closing(connect()) as conn:
            try:
                return ready_papers(conn, after=after, limit=limit, ready_only=ready_only)
            except ValueError as exc:
                raise HTTPException(422, str(exc)) from None

    @api.get("/papers/{digest}", dependencies=[Depends(authorize)])
    @api.get("/review/papers/{digest}", dependencies=[Depends(authorize_reviewer)])
    def paper(digest: Digest, offset: int = Query(0, ge=0, le=100000), limit: int = Query(8, ge=1, le=12),
              char_offset: int = Query(0, ge=0, le=4000000)):
        with closing(connect()) as conn:
            try:
                return read_paper(conn, digest, offset=offset, limit=limit, char_offset=char_offset)
            except ValueError as exc:
                raise HTTPException(409, str(exc)) from None

    @api.post("/drafts", dependencies=[Depends(authorize)])
    def save(submission: Distillation):
        with closing(connect()) as conn:
            try:
                illustration_enabled = os.getenv("SV_RESEARCH_EDITORIAL_ENABLED") == "1"
                receipt = save_distillation(conn, submission, commit=not illustration_enabled)
                if illustration_enabled:
                    receipt.update(stage_report(conn, receipt["draft_sha256"]))
                return receipt
            except ValueError as exc:
                raise HTTPException(409, str(exc)) from None

    @api.post("/rejections", dependencies=[Depends(authorize)])
    def reject(submission: Rejection):
        with closing(connect()) as conn:
            try:
                return reject_paper(conn, submission)
            except ValueError as exc:
                raise HTTPException(409, str(exc)) from None

    @api.get("/review/pending", dependencies=[Depends(authorize_reviewer)])
    def pending(limit: int = Query(1, ge=1, le=10)):
        with closing(connect()) as conn:
            return pending_review_drafts(conn, limit)

    @api.get("/review/drafts/{digest}", dependencies=[Depends(authorize_reviewer)])
    def review_draft(digest: Digest):
        with closing(connect()) as conn:
            try:
                return read_review_draft(conn, digest)
            except ValueError as exc:
                raise HTTPException(409, str(exc)) from None

    @api.post("/review/decisions", dependencies=[Depends(authorize_reviewer)])
    def review_decision(submission: DraftReview):
        with closing(connect()) as conn:
            try:
                return save_review(conn, submission)
            except ValueError as exc:
                raise HTTPException(409, str(exc)) from None

    return api
