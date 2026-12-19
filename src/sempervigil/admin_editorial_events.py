"""Authenticated Admin access to the shared editorial revisions."""

from contextlib import closing, contextmanager
from difflib import unified_diff
import json
import os

from fastapi import APIRouter, Depends, HTTPException, Response
from pydantic import BaseModel, ConfigDict, Field

from . import event_followup_editorial as editorial
from .event_attention_api import Digest, Slug
from .event_dev_preview import EventDraft, draft_digest
from .storage import mark_build_dirty


PRIVATE = {"Cache-Control": "no-store", "X-Robots-Tag": "noindex, nofollow"}


class ReplacementPreview(BaseModel):
    model_config = ConfigDict(extra="forbid")
    report: EventDraft
    feedback: str = Field(max_length=2000)


class EditorialEdit(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    report: EventDraft
    change_reason: str = Field(min_length=1, max_length=1000)


class OwnerApproval(BaseModel):
    model_config = ConfigDict(extra="forbid")
    token: str = Field(pattern=r"^[A-Za-z0-9_-]{43}$")


class TopicAssignment(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    slug: Slug
    topic: str = Field(min_length=1, max_length=512)


def enabled():
    flag = {"dev": "SV_ADMIN_EDITORIAL_DEV_ENABLED", "prod": "SV_ADMIN_EDITORIAL_PROD_ENABLED"}.get(os.getenv("SV_ENV"))
    return bool(flag and os.getenv(flag) == "1" and editorial.enabled())


def _revision(conn, slug, revision_sha):
    try:
        return editorial.read_revision(conn, slug, revision_sha)
    except ValueError:
        raise HTTPException(404, "Editorial revision unavailable", headers=PRIVATE) from None


def _lines(report):
    return json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True).splitlines()


def _diff(before, after, fromfile, tofile):
    return "\n".join(unified_diff(_lines(before), _lines(after), fromfile=fromfile,
                                   tofile=tofile, lineterm=""))


def router(authorize, connect):
    api = APIRouter(prefix="/api/v1/admin-workspace/editorial/events", dependencies=[Depends(authorize)])

    @contextmanager
    def private_read(response):
        if not enabled():
            raise HTTPException(404, "Editorial unavailable", headers=PRIVATE)
        response.headers.update(PRIVATE)
        with closing(connect()) as conn:
            conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            conn.execute("SET LOCAL statement_timeout = '5s'")
            yield conn

    @api.get("")
    def queue(response: Response, session=Depends(authorize)):
        with private_read(response) as conn:
            rows = conn.execute("""
                WITH current AS (
                    SELECT DISTINCT ON (r.slug, s.revision_sha IS NOT DISTINCT FROM r.revision_sha)
                           r.slug,r.revision_sha,r.draft_sha,r.report->>'title' AS title,v.decision,
                           s.revision_sha IS NOT DISTINCT FROM r.revision_sha AS serving,
                           r.created_at,s.first_published_at,r.report->>'public_byline' AS byline
                    FROM event_followup_report_revisions r
                    JOIN event_followup_watch w ON w.slug=r.slug AND w.active
                    LEFT JOIN event_followup_report_reviews v ON v.revision_sha=r.revision_sha
                    LEFT JOIN event_followup_served_reports s ON s.slug=r.slug
                    WHERE (r.predecessor_sha IS NOT DISTINCT FROM s.revision_sha OR s.revision_sha=r.revision_sha)
                      AND (NOT %s OR r.report->>'publication_section'='editorial')
                    ORDER BY r.slug, serving, r.created_at DESC,r.revision_sha DESC
                )
                SELECT c.slug,c.revision_sha,c.draft_sha,c.title,c.decision,c.serving,c.first_published_at,c.byline
                FROM current c ORDER BY c.created_at DESC,c.revision_sha DESC
            """, (editorial.owner_publication_enabled() or os.getenv("SV_ENV") == "prod",)).fetchall()
            schedules = (dict(conn.execute("SELECT revision_sha,publish_at FROM event_editorial_owner_approvals "
                                           "WHERE publish_at IS NOT NULL").fetchall())
                         if editorial.owner_publication_enabled() else {})
            topics = editorial.pending_topics(conn)
        fields = ("slug", "revision_sha", "draft_sha", "title", "review_decision", "serving", "published_at", "byline")
        return {"items": [{**dict(zip(fields, row)), "publish_at": schedules.get(row[1])} for row in rows], "topics": topics,
                "can_assign": editorial.owner_can_approve(getattr(session, "issuer", ""), getattr(session, "subject", ""))}

    @api.get("/{slug}/{revision_sha}")
    def revision(slug: Slug, revision_sha: Digest, response: Response, compare: Digest | None = None,
                 session=Depends(authorize)):
        with private_read(response) as conn:
            item = _revision(conn, slug, revision_sha)
            if os.getenv("SV_ENV") == "prod" and item["report"].get("publication_section") != "editorial":
                raise HTTPException(404, "Editorial revision unavailable", headers=PRIVATE)
            current_sha = _current_revision(conn, slug) if item["report"].get("publication_section") == "editorial" else None
            review = conn.execute("""
                SELECT reviewer,decision,rationale,reviewed_at FROM event_followup_report_reviews
                WHERE revision_sha=%s
            """, (revision_sha,)).fetchone()
            active = conn.execute("""
                SELECT revision_sha,manifest_id,first_published_at,last_material_update_at
                FROM event_followup_served_reports WHERE slug=%s
            """, (slug,)).fetchone()
            if compare is not None:
                other = _revision(conn, slug, compare)
                item["diff"] = _diff(other["report"], item["report"], compare, revision_sha)
            approval = conn.execute(
                "SELECT publish_at FROM event_editorial_owner_approvals WHERE revision_sha=%s AND draft_sha=%s",
                (revision_sha, item["draft_sha"]),
            ).fetchone() if editorial.owner_publication_enabled() else None
            owner_approved = approval is not None
        item["review"] = dict(zip(("reviewer", "decision", "rationale", "reviewed_at"), review)) if review else None
        item["serving"] = dict(zip(("revision_sha", "manifest_id", "first_published_at",
                                    "last_material_update_at"), active)) if active else None
        item["publication_approval_available"] = bool(item["report"].get("publication_section") == "editorial"
            and not owner_approved and review and review[1] == "pass"
            and (not active or active[0] != revision_sha)
            and editorial.owner_can_approve(getattr(session, "issuer", ""), getattr(session, "subject", "")))
        item["owner_approved"] = owner_approved
        item["publish_at"] = approval[0] if approval else None
        item["can_edit"] = bool(editorial.owner_publication_enabled() and current_sha == revision_sha)
        item["current_revision"] = current_sha
        return item

    @contextmanager
    def owner_write(response, session):
        if not enabled() or not editorial.owner_can_approve(getattr(session, "issuer", ""),
                                                              getattr(session, "subject", "")):
            raise HTTPException(403, "Owner approval unavailable", headers=PRIVATE)
        response.headers.update(PRIVATE)
        with closing(connect()) as conn, conn.transaction():
            conn.execute("SET LOCAL statement_timeout = '5s'")
            try:
                yield conn
            except ValueError as exc:
                raise HTTPException(409, str(exc), headers=PRIVATE) from None

    @api.post("/{slug}/{revision_sha}/approval-view")
    def approval_view(slug: Slug, revision_sha: Digest, response: Response, session=Depends(authorize)):
        with owner_write(response, session) as conn:
            return editorial.record_owner_view(conn, slug=slug, revision_sha=revision_sha,
                                               issuer=session.issuer, subject=session.subject)

    @api.post("/topics", status_code=201)
    def assign_topic(body: TopicAssignment, response: Response, session=Depends(authorize)):
        with owner_write(response, session) as conn:
            editorial.assign_topic(conn, **body.model_dump(), issuer=session.issuer, subject=session.subject)
        return {"slug": body.slug, "status": "assigned"}

    @api.post("/{slug}/{revision_sha}/approve")
    def approve(slug: Slug, revision_sha: Digest, body: OwnerApproval, response: Response,
                session=Depends(authorize)):
        with owner_write(response, session) as conn:
            editorial.approve_owner_view(conn, slug=slug, revision_sha=revision_sha, token=body.token,
                                         issuer=session.issuer, subject=session.subject)
            mark_build_dirty(conn, reason="owner_reviewed_event", commit=False)
        return {"revision_sha": revision_sha, "status": "approved_awaiting_publication"}

    @api.post("/{slug}/{revision_sha}/replacement-preview")
    def replacement_preview(slug: Slug, revision_sha: Digest, body: ReplacementPreview, response: Response):
        with private_read(response) as conn:
            current = _revision(conn, slug, revision_sha)
            if os.getenv("SV_ENV") == "prod" and current["report"].get("publication_section") != "editorial":
                raise HTTPException(404, "Editorial revision unavailable", headers=PRIVATE)
            if _current_revision(conn, slug) != revision_sha:
                raise HTTPException(409, "Editorial revision changed", headers=PRIVATE)
        report = body.report.model_dump(mode="json", exclude_none=True)
        return {"revision_sha": revision_sha, "feedback": body.feedback.strip(),
                "diff": _diff(current["report"], report, revision_sha, "replacement"),
                "saved": False, "publication_approval_available": False}

    @api.post("/{slug}/{revision_sha}/edit", status_code=201)
    def edit(slug: Slug, revision_sha: Digest, body: EditorialEdit, response: Response,
             session=Depends(authorize)):
        if not enabled() or not editorial.owner_publication_enabled() or not getattr(session, "subject", None):
            raise HTTPException(403, "Editorial editing unavailable", headers=PRIVATE)
        if body.report.publication_section != "editorial":
            raise HTTPException(422, "This revision must remain an Editorial", headers=PRIVATE)
        response.headers.update(PRIVATE)
        with closing(connect()) as conn, conn.transaction():
            conn.execute("SET LOCAL lock_timeout = '2s'")
            conn.execute("SET LOCAL statement_timeout = '5s'")
            try:
                editorial._lock_event(conn, slug)
                current = _revision(conn, slug, revision_sha)
                if current["report"].get("publication_section") != "editorial":
                    raise HTTPException(404, "Editorial revision unavailable", headers=PRIVATE)
                if _current_revision(conn, slug) != revision_sha:
                    raise ValueError("Editorial changed. Reopen the current draft before saving.")
                if current["draft_sha"] == draft_digest(body.report):
                    raise ValueError("There are no changes to save.")
                predecessor = editorial._serving(conn, slug)
                new_revision = editorial.stage_draft(
                    conn, slug=slug, predecessor=predecessor, author=f"admin:{session.subject}",
                    change_kind="material" if predecessor else "initial",
                    change_reason=f"Edited from {revision_sha}: {body.change_reason}", draft=body.report,
                )
            except ValueError as exc:
                raise HTTPException(409, str(exc), headers=PRIVATE) from None
        return {"revision_sha": new_revision, "status": "awaiting_review"}

    return api


def _current_revision(conn, slug):
    row = conn.execute("""
        SELECT r.revision_sha FROM event_followup_report_revisions r
        JOIN event_followup_watch w ON w.slug=r.slug AND w.active
        LEFT JOIN event_followup_served_reports s ON s.slug=r.slug
        WHERE r.slug=%s AND (r.predecessor_sha IS NOT DISTINCT FROM s.revision_sha
                             OR r.revision_sha=s.revision_sha)
        ORDER BY (r.revision_sha=s.revision_sha) ASC NULLS LAST,
                 r.created_at DESC,r.revision_sha DESC LIMIT 1
    """, (slug,)).fetchone()
    return row[0] if row else None
