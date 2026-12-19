"""Private Event revisions with exact, independent editorial decisions."""

from datetime import datetime, timezone
from hashlib import sha256
import json
import os
import secrets

from .event_attention import _require_transaction
from .event_dev_preview import EventDraft, draft_digest
from .event_followup import enabled


SCHEMA = """
CREATE TABLE event_followup_report_revisions (
    revision_sha text PRIMARY KEY,
    slug text NOT NULL REFERENCES event_followup_watch(slug),
    predecessor_sha text,
    draft_sha text NOT NULL,
    author text NOT NULL,
    change_kind text NOT NULL CHECK (change_kind IN ('initial','material','correction','cosmetic')),
    change_reason text NOT NULL CHECK (length(change_reason) BETWEEN 1 AND 2000),
    report jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (slug, revision_sha),
    FOREIGN KEY (slug, predecessor_sha) REFERENCES event_followup_report_revisions(slug, revision_sha),
    CHECK ((change_kind = 'initial') = (predecessor_sha IS NULL))
);
CREATE INDEX event_followup_report_revision_slug_idx ON event_followup_report_revisions (slug, created_at);
CREATE TABLE event_followup_report_reviews (
    revision_sha text PRIMARY KEY REFERENCES event_followup_report_revisions(revision_sha),
    reviewer text NOT NULL,
    decision text NOT NULL CHECK (decision IN ('pass','hold')),
    rationale text NOT NULL CHECK (length(rationale) BETWEEN 1 AND 2000),
    reviewed_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE event_followup_served_reports (
    slug text PRIMARY KEY REFERENCES event_followup_watch(slug),
    revision_sha text NOT NULL,
    first_published_at timestamptz NOT NULL,
    last_material_update_at timestamptz,
    activated_at timestamptz NOT NULL,
    manifest_id text NOT NULL,
    FOREIGN KEY (slug, revision_sha) REFERENCES event_followup_report_revisions(slug, revision_sha)
);
"""

OWNER_APPROVAL_SCHEMA = """
CREATE TABLE event_editorial_topics (
    slug text PRIMARY KEY REFERENCES event_followup_watch(slug),
    topic text NOT NULL,
    issuer text NOT NULL,
    subject text NOT NULL,
    assigned_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE event_editorial_owner_views (
    token_sha text PRIMARY KEY,
    revision_sha text NOT NULL REFERENCES event_followup_report_revisions(revision_sha),
    draft_sha text NOT NULL,
    issuer text NOT NULL,
    subject text NOT NULL,
    expires_at timestamptz NOT NULL
);
CREATE TABLE event_editorial_owner_approvals (
    revision_sha text PRIMARY KEY REFERENCES event_followup_report_revisions(revision_sha),
    draft_sha text NOT NULL,
    issuer text NOT NULL,
    subject text NOT NULL,
    approved_at timestamptz NOT NULL DEFAULT now(),
    publish_at timestamptz
);
"""

_OWNER_CANDIDATES = """WITH latest AS (
    SELECT DISTINCT ON (r.slug) r.slug,r.revision_sha,r.draft_sha,r.author
    FROM event_followup_report_revisions r
    JOIN event_followup_watch w ON w.slug=r.slug AND w.active
    LEFT JOIN event_followup_served_reports s ON s.slug=r.slug
    WHERE r.predecessor_sha IS NOT DISTINCT FROM s.revision_sha
    ORDER BY r.slug,r.created_at DESC,r.revision_sha DESC
)"""


def owner_publication_enabled():
    return enabled() and (writer_publication_configured() or (
        os.getenv("SV_ENV") == "dev" and os.getenv("SV_EVENT_OWNER_PUBLICATION_DEV_ENABLED") == "1"))


def owner_can_approve(issuer, subject):
    return (os.getenv("SV_ENV") == "dev" and owner_publication_enabled() and bool(issuer and subject)
            and issuer == os.getenv("SV_EVENT_OWNER_OIDC_ISSUER")
            and subject == os.getenv("SV_EVENT_OWNER_OIDC_SUBJECT"))


def writer_can_record_approval():
    return enabled() and writer_publication_configured()


def writer_publication_configured():
    if os.getenv("SV_ENV") == "prod":
        return os.getenv("SV_EVENT_EDITORIAL_WRITER_APPROVAL_PROD_ENABLED") == "1"
    return (os.getenv("SV_ENV") == "dev"
            and os.getenv("SV_EVENT_OWNER_PUBLICATION_DEV_ENABLED") == "1"
            and os.getenv("SV_EVENT_EDITORIAL_WRITER_APPROVAL_DEV_ENABLED") == "1")


def writer_subject():
    return "jorge-events-prod" if os.getenv("SV_ENV") == "prod" else "jorge-events-dev"


def assign_topic(conn, *, slug, topic, issuer, subject):
    if not owner_can_approve(issuer, subject):
        raise ValueError("Editorial assignment unavailable")
    _assign_topic(conn, slug, topic, issuer, subject)


def assign_writer_topic(conn, *, slug, topic):
    if not writer_can_record_approval():
        raise ValueError("Editorial assignment unavailable")
    _assign_topic(conn, slug, topic, "sempervigil-editorial-writer", writer_subject())


def _assign_topic(conn, slug, topic, issuer, subject):
    from .event_followup import register

    if not register(conn, slug=slug, title=topic.strip(), organizations=["Editorial"],
                    incidents=["Topic assignment"], replace_existing=False):
        raise ValueError("That publication slug already exists")
    conn.execute("INSERT INTO event_editorial_topics(slug,topic,issuer,subject) VALUES (%s,%s,%s,%s)",
                 (slug, topic.strip(), issuer, subject))


def pending_topics(conn):
    if not owner_publication_enabled():
        return []
    rows = conn.execute("""SELECT t.slug,t.topic FROM event_editorial_topics t
        WHERE NOT EXISTS (SELECT 1 FROM event_followup_report_revisions r WHERE r.slug=t.slug)
        ORDER BY t.assigned_at,t.slug LIMIT 20""").fetchall()
    return [{"slug": slug, "topic": topic} for slug, topic in rows]


def _require_current_owner_candidate(conn, slug, revision_sha):
    draft, digest = approved_for_preview(conn, slug, revision_sha)
    latest = conn.execute(_OWNER_CANDIDATES + " SELECT revision_sha FROM latest WHERE slug=%s", (slug,)).fetchone()
    if draft.publication_section != "editorial" or not latest or latest[0] != revision_sha:
        raise ValueError("Editorial revision is stale")
    return draft, digest


def record_owner_view(conn, *, slug, revision_sha, issuer, subject):
    if not owner_can_approve(issuer, subject):
        raise ValueError("Owner approval is unavailable")
    draft, digest = _require_current_owner_candidate(conn, slug, revision_sha)
    token = secrets.token_urlsafe(32)
    conn.execute("DELETE FROM event_editorial_owner_views WHERE expires_at<=now() OR (revision_sha=%s AND issuer=%s AND subject=%s)",
                 (revision_sha, issuer, subject))
    conn.execute("""INSERT INTO event_editorial_owner_views
                    (token_sha,revision_sha,draft_sha,issuer,subject,expires_at)
                    VALUES (%s,%s,%s,%s,%s,now()+interval '15 minutes')""",
                 (sha256(token.encode()).hexdigest(), revision_sha, digest, issuer, subject))
    return {"revision_sha": revision_sha, "draft_sha": digest, "token": token,
            "report": draft.model_dump(mode="json", exclude_none=True)}


def approve_owner_view(conn, *, slug, revision_sha, token, issuer, subject):
    if not owner_can_approve(issuer, subject):
        raise ValueError("Owner approval is unavailable")
    _, digest = _require_current_owner_candidate(conn, slug, revision_sha)
    row = conn.execute("""DELETE FROM event_editorial_owner_views WHERE token_sha=%s AND revision_sha=%s
                          AND draft_sha=%s AND issuer=%s AND subject=%s AND expires_at>now() RETURNING token_sha""",
                       (sha256(token.encode()).hexdigest(), revision_sha, digest, issuer, subject)).fetchone()
    if not row:
        raise ValueError("Approval view is stale or already used")
    _record_approval(conn, revision_sha, digest, issuer, subject)


def writer_reviewed_revision(conn, slug, revision_sha):
    if not writer_can_record_approval():
        raise ValueError("Editorial writer approval is unavailable")
    _require_current_owner_candidate(conn, slug, revision_sha)
    return read_revision(conn, slug, revision_sha)


def record_writer_approval(conn, *, slug, revision_sha, draft_sha, publish_at=None):
    record = writer_reviewed_revision(conn, slug, revision_sha)
    if record["draft_sha"] != draft_sha:
        raise ValueError("Approval does not match the reviewed draft")
    if publish_at is not None:
        if publish_at.utcoffset() is None or publish_at <= datetime.now(timezone.utc):
            raise ValueError("Choose a future publication time with a timezone")
        publish_at = publish_at.astimezone(timezone.utc)
    _record_approval(conn, revision_sha, draft_sha, "sempervigil-editorial-writer", writer_subject(), publish_at)
    return publish_at


def writer_revision_status(conn, slug, revision_sha):
    record = read_revision(conn, slug, revision_sha)
    if record["report"].get("publication_section") != "editorial":
        raise ValueError("Editorial revision unavailable")
    review = conn.execute("""SELECT decision,rationale FROM event_followup_report_reviews
                              WHERE revision_sha=%s""", (revision_sha,)).fetchone()
    approved = conn.execute("""SELECT publish_at FROM event_editorial_owner_approvals
                               WHERE revision_sha=%s AND draft_sha=%s""",
                            (revision_sha, record["draft_sha"])).fetchone()
    result = {"revision_sha": revision_sha, "review_decision": review[0] if review else None,
              "review_rationale": review[1] if review else None, "approved": bool(approved),
              "publish_at": approved[0] if approved else None,
              "published": _serving(conn, slug) == revision_sha}
    return result


def _record_approval(conn, revision_sha, digest, issuer, subject, publish_at=None):
    result = conn.execute("""INSERT INTO event_editorial_owner_approvals (revision_sha,draft_sha,issuer,subject,publish_at)
                             VALUES (%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING RETURNING revision_sha""",
                          (revision_sha, digest, issuer, subject, publish_at)).fetchone()
    if not result:
        raise ValueError("Revision was already approved")


def _lock_event(conn, slug):
    _require_transaction(conn)
    if not enabled():
        raise ValueError("DEV Event editorial is disabled")
    row = conn.execute("SELECT slug FROM event_followup_watch WHERE slug=%s AND active FOR UPDATE",
                       (slug,)).fetchone()
    if row is None:
        raise ValueError("Event watch unavailable")


def _serving(conn, slug):
    row = conn.execute("SELECT revision_sha FROM event_followup_served_reports WHERE slug=%s", (slug,)).fetchone()
    return row[0] if row else None


def pending_review(conn):
    if not enabled():
        raise ValueError("DEV Event editorial is disabled")
    rows = conn.execute("""SELECT r.slug,r.revision_sha,r.draft_sha,r.change_kind,r.change_reason
                           FROM event_followup_report_revisions r
                           JOIN event_followup_watch w ON w.slug=r.slug AND w.active
                           LEFT JOIN event_followup_served_reports s ON s.slug=r.slug
                           LEFT JOIN event_followup_report_reviews v ON v.revision_sha=r.revision_sha
                           WHERE v.revision_sha IS NULL AND r.predecessor_sha IS NOT DISTINCT FROM s.revision_sha
                           ORDER BY r.created_at,r.revision_sha LIMIT 10""").fetchall()
    return [{"slug": slug, "revision_sha": revision_sha, "draft_sha": draft_sha, "change_kind": kind,
             "change_reason": reason} for slug, revision_sha, draft_sha, kind, reason in rows]


def automatic_publication_enabled():
    return enabled() and os.getenv("SV_EVENT_AUTOMATIC_PUBLICATION_ENABLED") == "1"


def approved_candidates(conn, *, publication_due=False, as_of=None):
    """Only a single independently approved successor may advance each Event."""
    candidates = []
    if owner_publication_enabled():
        candidates.extend(conn.execute(_OWNER_CANDIDATES + """
            SELECT l.slug,l.revision_sha FROM latest l
            JOIN event_followup_report_reviews v USING (revision_sha)
            JOIN event_editorial_owner_approvals a USING (revision_sha)
            WHERE v.decision='pass' AND v.reviewer<>l.author AND a.draft_sha=l.draft_sha
              AND (NOT %s OR a.publish_at IS NULL OR a.publish_at<=coalesce(%s::timestamptz, now()))
            ORDER BY l.slug
        """, (publication_due, as_of)).fetchall())
    if not automatic_publication_enabled():
        return candidates
    candidates.extend(conn.execute("""WITH approved AS (
        SELECT r.slug,r.revision_sha,count(*) OVER(PARTITION BY r.slug) AS siblings
        FROM event_followup_report_revisions r
        JOIN event_followup_watch w ON w.slug=r.slug AND w.active
        JOIN event_followup_report_reviews v ON v.revision_sha=r.revision_sha
        LEFT JOIN event_followup_served_reports s ON s.slug=r.slug
        WHERE v.decision='pass' AND v.reviewer<>r.author
          AND r.predecessor_sha IS NOT DISTINCT FROM s.revision_sha
          AND r.report->>'publication_section' IS DISTINCT FROM 'editorial'
    ) SELECT slug,revision_sha FROM approved WHERE siblings=1 ORDER BY slug""").fetchall())
    return candidates


def read_revision(conn, slug, revision_sha):
    if not enabled():
        raise ValueError("DEV Event editorial is disabled")
    row = conn.execute("""SELECT predecessor_sha,draft_sha,change_kind,change_reason,report
                           FROM event_followup_report_revisions WHERE slug=%s AND revision_sha=%s""",
                       (slug, revision_sha)).fetchone()
    if row is None or row[1] != draft_digest(EventDraft.model_validate(row[4])):
        raise ValueError("Event revision unavailable")
    return {"slug": slug, "revision_sha": revision_sha, "predecessor_sha": row[0], "draft_sha": row[1],
            "change_kind": row[2], "change_reason": row[3], "report": row[4]}


def stage_draft(conn, *, slug, predecessor, author, change_kind, change_reason, draft: EventDraft):
    _lock_event(conn, slug)
    if draft.publication_section == "editorial" and not owner_publication_enabled():
        raise ValueError("DEV owner-reviewed Editorial is unavailable")
    if owner_publication_enabled():
        assigned = conn.execute("SELECT 1 FROM event_editorial_topics WHERE slug=%s", (slug,)).fetchone()
        if bool(assigned) != (draft.publication_section == "editorial"):
            raise ValueError("Editorial drafts must belong to an assigned topic")
    report_sha = draft_digest(draft)
    pin = sha256(json.dumps([slug, predecessor, author, change_kind, change_reason, report_sha],
                           ensure_ascii=False, separators=(",", ":")).encode()).hexdigest()
    exists = conn.execute("SELECT 1 FROM event_followup_report_revisions WHERE revision_sha=%s", (pin,)).fetchone()
    if exists:
        return pin
    if _serving(conn, slug) != predecessor:
        raise ValueError("Event predecessor has changed")
    if predecessor is not None:
        prior = conn.execute("SELECT draft_sha,report->>'publication_section' FROM event_followup_report_revisions WHERE revision_sha=%s",
                             (predecessor,)).fetchone()
        if prior[1] != draft.publication_section:
            raise ValueError("The public section cannot change after publication")
        if prior[0] == report_sha:
            raise ValueError("Event draft has no content change")
    conn.execute("""INSERT INTO event_followup_report_revisions
                      (revision_sha,slug,predecessor_sha,draft_sha,author,change_kind,change_reason,report)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s::jsonb)""",
                 (pin, slug, predecessor, report_sha, author, change_kind, change_reason,
                  draft.model_dump_json(exclude_none=True)))
    return pin


def record_review(conn, *, slug, revision_sha, reviewer, decision, rationale, reviewed_at=None):
    _lock_event(conn, slug)
    row = conn.execute("""SELECT predecessor_sha,author,draft_sha,report
                           FROM event_followup_report_revisions WHERE slug=%s AND revision_sha=%s""",
                       (slug, revision_sha)).fetchone()
    if row is None or reviewer == row[1]:
        raise ValueError("An independent reviewer is required")
    if row[0] != _serving(conn, slug):
        raise ValueError("Event predecessor has changed")
    if row[2] != draft_digest(EventDraft.model_validate(row[3])):
        raise ValueError("Event draft bytes do not match the review digest")
    existing = conn.execute("""SELECT reviewer,decision,rationale,reviewed_at FROM event_followup_report_reviews
                                WHERE revision_sha=%s""", (revision_sha,)).fetchone()
    if existing is not None:
        if existing[:3] != (reviewer, decision, rationale) or (reviewed_at is not None and existing[3] != reviewed_at):
            raise ValueError("This revision already has an editorial decision")
        return existing[1]
    conn.execute("""INSERT INTO event_followup_report_reviews (revision_sha,reviewer,decision,rationale,reviewed_at)
                    VALUES (%s,%s,%s,%s,coalesce(%s,now()))""", (revision_sha, reviewer, decision, rationale, reviewed_at))
    return decision


def approved_for_preview(conn, slug, revision_sha):
    _lock_event(conn, slug)
    row = conn.execute("""SELECT r.predecessor_sha,r.draft_sha,r.report
                           FROM event_followup_report_revisions r
                           JOIN event_followup_report_reviews v USING (revision_sha)
                           WHERE r.slug=%s AND r.revision_sha=%s AND v.decision='pass' AND v.reviewer<>r.author""",
                       (slug, revision_sha)).fetchone()
    if row is None or row[0] != _serving(conn, slug):
        raise ValueError("No current independent approval for that Event revision")
    draft = EventDraft.model_validate(row[2])
    if draft_digest(draft) != row[1]:
        raise ValueError("Event draft bytes do not match the review digest")
    return draft, row[1]


def record_verified_activation(conn, *, slug, revision_sha, manifest_id, activated_at):
    """Reconcile an already verified DEV manifest. This function does not publish."""
    _lock_event(conn, slug)
    if not isinstance(activated_at, datetime) or activated_at.utcoffset() is None or not manifest_id.strip():
        raise ValueError("An exact manifest identifier and aware activation timestamp are required")
    prior = conn.execute("""SELECT revision_sha,first_published_at,last_material_update_at,manifest_id,activated_at
                            FROM event_followup_served_reports WHERE slug=%s""", (slug,)).fetchone()
    if prior and prior[0] == revision_sha:
        if prior[3] != manifest_id or prior[4] != activated_at:
            raise ValueError("Revision was already recorded with a different manifest")
        return
    draft, digest = approved_for_preview(conn, slug, revision_sha)
    if draft.publication_section == "editorial" and not conn.execute("""
        SELECT 1 FROM event_editorial_owner_approvals WHERE revision_sha=%s AND draft_sha=%s
          AND (publish_at IS NULL OR publish_at<=%s)
    """, (revision_sha, digest, activated_at)).fetchone():
        raise ValueError("No due owner approval for that Editorial revision")
    kind = conn.execute("SELECT change_kind FROM event_followup_report_revisions WHERE revision_sha=%s",
                        (revision_sha,)).fetchone()[0]
    first = prior[1] if prior else activated_at
    material_at = activated_at if kind in {"material", "correction"} else prior[2] if prior else None
    if prior and activated_at < prior[4]:
        raise ValueError("Activation timestamp predates the current Event")
    conn.execute("""INSERT INTO event_followup_served_reports
                      (slug,revision_sha,first_published_at,last_material_update_at,manifest_id,activated_at)
                    VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT (slug) DO UPDATE
                    SET revision_sha=excluded.revision_sha,last_material_update_at=excluded.last_material_update_at,
                        manifest_id=excluded.manifest_id,activated_at=excluded.activated_at""",
                 (slug, revision_sha, first, material_at, manifest_id, activated_at))
