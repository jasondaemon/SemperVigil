"""Separate private writer and reviewer endpoints for Events."""

from contextlib import closing
import hmac
import json
import os
import re
from typing import Annotated, Literal
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, StringConstraints

from . import event_attention as attention
from . import event_followup, investigation
from . import event_followup_editorial as editorial
from .event_dev_preview import EventDraft


Lane = Literal["article", "breach"]
MAX_SEQUENCE = 2**63 - 1
Slug = Annotated[str, StringConstraints(pattern=r"^[a-z0-9]+(?:-[a-z0-9]+)*$", max_length=100)]
Digest = Annotated[str, StringConstraints(pattern=r"^[0-9a-f]{64}$")]
Reason = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=2000)]


class Lease(BaseModel):
    model_config = ConfigDict(extra="forbid")
    lease_id: UUID


class QueuedArticleRead(Lease):
    sequence: int = Field(gt=0, le=MAX_SEQUENCE, strict=True)
    source_version: Digest
    start: int = Field(default=0, ge=0, lt=investigation.DOCUMENT_CHARS, strict=True)


class Decision(BaseModel):
    model_config = ConfigDict(extra="forbid")
    sequence: int = Field(gt=0, le=MAX_SEQUENCE, strict=True)
    decision: Literal["candidate", "hold", "reject"]
    rationale: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=2000)]


class Dispositions(Lease):
    cursor: int = Field(ge=0, le=MAX_SEQUENCE, strict=True)
    request_key: UUID
    decisions: list[Decision] = Field(min_length=1, max_length=25)


class DraftSubmission(Lease):
    slug: Slug
    predecessor: Digest | None = None
    change_kind: Literal["initial", "material", "correction", "cosmetic"]
    change_reason: Reason
    draft: EventDraft


class InvestigatedLead(Lease):
    lane: Lane
    sequence: int = Field(gt=0, le=MAX_SEQUENCE, strict=True)
    slug: Slug
    title: str = Field(min_length=1, max_length=512)
    organizations: list[str] = Field(min_length=1, max_length=8)
    incidents: list[str] = Field(min_length=1, max_length=12)


class ReviewSubmission(BaseModel):
    model_config = ConfigDict(extra="forbid")
    decision: Literal["pass", "hold"]
    rationale: Reason


class EditorialWriterApproval(BaseModel):
    model_config = ConfigDict(extra="forbid")
    draft_sha: Digest
    publish_at: AwareDatetime | None = None


class EditorialTopic(BaseModel):
    model_config = ConfigDict(extra="forbid")
    slug: Slug
    topic: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=512)]


def router(connect):
    lane_environment = "prod" if os.getenv("SV_ENV") == "prod" else "dev"

    def check_token(request: Request, response: Response, name: str):
        token = os.getenv(name, "")
        other_tokens = (
            "SV_ADMIN_TOKEN", "SV_BREACH_MCP_TOKEN", "SV_RESEARCH_MCP_TOKEN",
            "SV_RESEARCH_REVIEWER_TOKEN", "SV_ANALYST_SERVICE_AGENT_TOKEN",
            "SV_EVENT_ATTENTION_WRITER_TOKEN", "SV_EVENT_FOLLOWUP_REVIEWER_TOKEN",
        )
        if (not attention.enabled()
                or not re.fullmatch(r"[A-Za-z0-9._~+/-]{32,256}={0,2}", token)
                or token in {os.getenv(other) for other in other_tokens if other != name}):
            raise HTTPException(404, "event_attention_unavailable")
        values = request.headers.getlist("authorization")
        if len(values) != 1 or not hmac.compare_digest(values[0].encode(), ("Bearer " + token).encode()):
            raise HTTPException(401, "unauthorized")
        response.headers["Cache-Control"] = "no-store"

    def authorize(request: Request, response: Response):
        check_token(request, response, "SV_EVENT_ATTENTION_WRITER_TOKEN")

    def authorize_reviewer(request: Request, response: Response):
        if not event_followup.enabled():
            raise HTTPException(404, "event_review_unavailable")
        check_token(request, response, "SV_EVENT_FOLLOWUP_REVIEWER_TOKEN")

    api = APIRouter(prefix="/v1/event-attention", dependencies=[Depends(authorize)])

    def write(operation, *args, **kwargs):
        with closing(connect()) as conn:
            try:
                with conn.transaction():
                    conn.execute("SET LOCAL lock_timeout = '2s'")
                    conn.execute("SET LOCAL statement_timeout = '5s'")
                    return operation(conn, *args, **kwargs)
            except ValueError as exc:
                raise HTTPException(409, str(exc)) from None

    @api.get("/work/{lane}")
    def list_work(lane: Lane, limit: int = Query(25, ge=1, le=25)):
        with closing(connect()) as conn:
            result = attention.pending(conn, lane, limit=limit)
            hints = (event_followup.hints(conn, result["cursor"], result["items"][-1][0])
                     if lane == "article" and result["items"] and event_followup.enabled() else {})
            requested = (attention.pending_breach_requests(conn, result["items"][0][0], result["items"][-1][0])
                         if lane == "breach" and result["items"] and attention.breach_advance_enabled(conn) else {})
        result["items"] = [
            {"sequence": sequence, "article_revision_id": article, "breach_observation_id": breach,
             "article_id": article_id, "source_version": source_version, "breach_notice_id": notice_id,
             "evidence_removed": article is None and breach is None, **hints.get(sequence, {}),
             **({"owner_requested_event": True, "owner_reason": requested[sequence]} if sequence in requested else {})}
            for sequence, article, breach, article_id, source_version, notice_id in result["items"]
        ]
        return result

    @api.post("/lease")
    def claim():
        return write(attention.claim_writer)

    @api.post("/lease/release")
    def release(body: Lease):
        write(attention.release_writer, body.lease_id)
        return {"released": True}

    @api.get("/editorial/topics")
    def editorial_topics():
        if not editorial.owner_publication_enabled():
            raise HTTPException(404, "Editorial unavailable")
        with closing(connect()) as conn:
            conn.execute("SET TRANSACTION READ ONLY")
            conn.execute("SET LOCAL statement_timeout = '5s'")
            return {"items": editorial.pending_topics(conn)}

    @api.post("/editorial/topics")
    def assign_editorial_topic(body: EditorialTopic):
        if not editorial.writer_can_record_approval():
            raise HTTPException(404, "Editorial assignment unavailable")
        write(editorial.assign_writer_topic, **body.model_dump())
        return {"slug": body.slug, "status": "assigned"}

    @api.get("/editorial/{slug}/{revision_sha}/status")
    def editorial_status(slug: Slug, revision_sha: Digest):
        if not editorial.writer_can_record_approval():
            raise HTTPException(404, "Editorial status unavailable")
        item = write(editorial.writer_revision_status, slug, revision_sha)
        if item["published"]:
            item["public_path"] = f"/editorial/{slug}/"
        return item

    @api.get("/editorial/{slug}/{revision_sha}")
    def editorial_revision(slug: Slug, revision_sha: Digest, offset: int = Query(0, ge=0)):
        if not editorial.writer_can_record_approval():
            raise HTTPException(404, "Editorial writer approval unavailable")
        item = write(editorial.writer_reviewed_revision, slug, revision_sha)
        report = json.dumps(item.pop("report"), ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        end = offset + 4000
        return {**item, "report_json_chunk": report[offset:end], "next_offset": end if end < len(report) else None}

    @api.post("/editorial/{slug}/{revision_sha}/approve")
    def approve_editorial_revision(slug: Slug, revision_sha: Digest, body: EditorialWriterApproval):
        if not editorial.writer_can_record_approval():
            raise HTTPException(404, "Editorial writer approval unavailable")
        publish_at = write(editorial.record_writer_approval, slug=slug, revision_sha=revision_sha,
                           draft_sha=body.draft_sha, publish_at=body.publish_at)
        return {"revision_sha": revision_sha, "status": "scheduled" if publish_at else "approved_awaiting_artwork",
                "publish_at": publish_at,
                "recorded_by": editorial.writer_subject()}

    @api.post("/work/article/evidence")
    def queued_article_evidence(body: QueuedArticleRead):
        if not event_followup.enabled():
            raise HTTPException(404, "event_evidence_unavailable")
        with closing(connect()) as conn:
            conn.execute("SET TRANSACTION READ ONLY")
            conn.execute("SET LOCAL lock_timeout = '2s'")
            conn.execute("SET LOCAL statement_timeout = '5s'")
            result = event_followup.read_queued_article(conn, **body.model_dump())
        if result is None:
            raise HTTPException(404, "event_evidence_unavailable")
        return result

    @api.post("/work/{lane}/dispositions")
    def acknowledge(lane: Lane, body: Dispositions):
        sequence = write(attention.acknowledge, lane, cursor=body.cursor,
                         request_key=body.request_key, lease_id=body.lease_id,
                         assessed_by=f"jorge-events-{lane_environment}",
                         decisions=[(i.sequence, i.decision, i.rationale) for i in body.decisions])
        return {"acknowledged": sequence}

    @api.post("/drafts")
    def draft(body: DraftSubmission):
        def save(conn):
            attention._require_writer(conn, body.lease_id)
            return editorial.stage_draft(conn, slug=body.slug, predecessor=body.predecessor,
                                         author=f"jorge-events-{lane_environment}", change_kind=body.change_kind,
                                         change_reason=body.change_reason, draft=body.draft)

        return {"revision_sha": write(save)}

    @api.post("/investigated-leads")
    def investigated_lead(body: InvestigatedLead):
        return {"slug": write(event_followup.register_lead, **body.model_dump())}

    @api.get("/events/{slug}")
    def current_event(slug: Slug):
        if not event_followup.enabled():
            raise HTTPException(404, "event_followup_unavailable")
        with closing(connect()) as conn:
            row = conn.execute("""SELECT w.title,s.revision_sha,s.first_published_at,s.last_material_update_at
                                  FROM event_followup_watch w LEFT JOIN event_followup_served_reports s USING (slug)
                                  WHERE w.slug=%s AND w.active""", (slug,)).fetchone()
        if row is None:
            raise HTTPException(404, "event_watch_unavailable")
        return dict(zip(("title", "revision_sha", "first_published_at", "last_material_update_at"), row))

    reviewer = APIRouter(prefix="/v1/event-review", dependencies=[Depends(authorize_reviewer)])

    @reviewer.get("/pending")
    def pending_reviews():
        with closing(connect()) as conn:
            return {"items": editorial.pending_review(conn)}

    @reviewer.get("/{slug}/{revision_sha}")
    def revision(slug: Slug, revision_sha: Digest, offset: int = Query(0, ge=0),
                 limit: int = Query(4000, ge=1, le=4000)):
        with closing(connect()) as conn:
            try:
                result = editorial.read_revision(conn, slug, revision_sha)
            except ValueError as exc:
                raise HTTPException(404, str(exc)) from None
        report = json.dumps(result.pop("report"), ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        end = offset + limit
        return {**result, "report_json_chunk": report[offset:end], "total_chars": len(report),
                "next_offset": end if end < len(report) else None}

    @reviewer.post("/{slug}/{revision_sha}")
    def decide(slug: Slug, revision_sha: Digest, body: ReviewSubmission):
        decision = write(editorial.record_review, slug=slug, revision_sha=revision_sha,
                         reviewer=f"independent-events-reviewer-{lane_environment}", decision=body.decision,
                         rationale=body.rationale)
        return {"revision_sha": revision_sha, "decision": decision}

    combined = APIRouter()
    combined.include_router(api)
    combined.include_router(reviewer)
    return combined
