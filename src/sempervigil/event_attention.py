"""Private Events intake. Mutations run inside a caller-owned transaction."""

from hashlib import sha256
import json
import os
from uuid import uuid4

import psycopg
from psycopg.pq import TransactionStatus

from .db import get_db_url


def enabled():
    environment = os.getenv("SV_ENV")
    if environment == "prod":
        return os.getenv("SV_EVENT_ATTENTION_PROD_ENABLED") == "1"
    return environment == "dev" and os.getenv("SV_EVENT_ATTENTION_DEV_ENABLED") == "1"


def connect():
    """Own the outer transaction. Schema rollout is an operator step."""
    return psycopg.connect(get_db_url(), application_name="sempervigil-event-attention")


SCHEMA = """
CREATE TABLE event_attention_lanes (
    lane text PRIMARY KEY CHECK (lane IN ('article', 'breach')),
    high_water bigint NOT NULL DEFAULT 0,
    acknowledged bigint NOT NULL DEFAULT 0,
    CHECK (acknowledged BETWEEN 0 AND high_water)
);
INSERT INTO event_attention_lanes (lane) VALUES ('article'), ('breach');

CREATE TABLE event_attention_writer (
    singleton boolean PRIMARY KEY CHECK (singleton),
    lease_id uuid,
    expires_at timestamptz NOT NULL DEFAULT '-infinity'
);
INSERT INTO event_attention_writer (singleton) VALUES (true);

CREATE TABLE event_attention_items (
    lane text NOT NULL REFERENCES event_attention_lanes(lane),
    sequence bigint NOT NULL CHECK (sequence > 0),
    article_revision_id text UNIQUE REFERENCES article_evidence_revisions(revision_id) ON DELETE SET NULL,
    breach_observation_id bigint UNIQUE REFERENCES breach_observations(id),
    PRIMARY KEY (lane, sequence),
    CHECK ((lane = 'article' AND breach_observation_id IS NULL)
        OR (lane = 'breach' AND breach_observation_id IS NOT NULL AND article_revision_id IS NULL))
);

CREATE TABLE event_attention_receipts (
    lane text NOT NULL REFERENCES event_attention_lanes(lane),
    request_key uuid NOT NULL,
    request_sha text NOT NULL,
    last_sequence bigint NOT NULL,
    PRIMARY KEY (lane, request_key)
);

CREATE TABLE event_attention_dispositions (
    lane text NOT NULL,
    sequence bigint NOT NULL,
    decision text NOT NULL CHECK (decision IN ('candidate', 'hold', 'reject')),
    rationale text NOT NULL CHECK (length(rationale) BETWEEN 1 AND 2000),
    assessed_by text NOT NULL CHECK (length(assessed_by) BETWEEN 1 AND 200),
    assessed_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (lane, sequence),
    FOREIGN KEY (lane, sequence) REFERENCES event_attention_items(lane, sequence)
);
"""


BREACH_ADVANCE_SCHEMA = """
ALTER TABLE event_attention_items
    ADD COLUMN owner_subject text CHECK (length(owner_subject) BETWEEN 1 AND 200),
    ADD COLUMN owner_reason text CHECK (length(owner_reason) BETWEEN 1 AND 2000),
    ADD COLUMN owner_requested_at timestamptz,
    ADD COLUMN override_origin_sequence bigint,
    ADD CONSTRAINT event_attention_owner_request_complete CHECK (
        (owner_subject IS NULL AND owner_reason IS NULL AND owner_requested_at IS NULL
         AND override_origin_sequence IS NULL)
        OR (lane='breach' AND owner_subject IS NOT NULL AND owner_reason IS NOT NULL
            AND owner_requested_at IS NOT NULL
            AND (override_origin_sequence IS NULL OR override_origin_sequence < sequence))
    ),
    ADD CONSTRAINT event_attention_override_origin_fk FOREIGN KEY (lane, override_origin_sequence)
        REFERENCES event_attention_items(lane, sequence),
    DROP CONSTRAINT event_attention_items_breach_observation_id_key;
CREATE UNIQUE INDEX event_attention_breach_observation_original
    ON event_attention_items (breach_observation_id) WHERE override_origin_sequence IS NULL;
CREATE UNIQUE INDEX event_attention_breach_observation_override
    ON event_attention_items (breach_observation_id) WHERE override_origin_sequence IS NOT NULL;
"""


def breach_advance_enabled(conn):
    return conn.execute("""
        SELECT 1 FROM schema_migrations WHERE version='pg_event_attention_breach_advance_001'
    """).fetchone() is not None


def _breach_items(conn, notice_id):
    return conn.execute("""
        SELECT i.sequence, i.breach_observation_id, d.decision, d.rationale, d.assessed_at,
               i.owner_reason, i.owner_requested_at, l.slug
        FROM breach_observations b
        JOIN event_attention_items i ON i.breach_observation_id=b.id AND i.lane='breach'
        LEFT JOIN event_attention_dispositions d USING (lane, sequence)
        LEFT JOIN event_followup_leads l USING (lane, sequence)
        WHERE b.notice_id=%s ORDER BY i.sequence DESC LIMIT 25
    """, (notice_id,)).fetchall()


def _current_observation(conn, notice_id):
    row = conn.execute("""
        SELECT id FROM breach_observations WHERE notice_id=%s ORDER BY id DESC LIMIT 1
    """, (notice_id,)).fetchone()
    return row[0] if row else None


def _can_advance(items, observation_id):
    return observation_id is not None and not any(
        observation == observation_id and (decision == "candidate" or owner_reason)
        for _, observation, decision, _, _, owner_reason, _, _ in items
    )


def _has_breach_lead(conn, notice_id):
    return conn.execute("""
        SELECT 1 FROM breach_observations b
        JOIN event_attention_items i ON i.breach_observation_id=b.id
        JOIN event_followup_leads l ON l.lane=i.lane AND l.sequence=i.sequence
        WHERE b.notice_id=%s LIMIT 1
    """, (notice_id,)).fetchone() is not None


def breach_review_status(conn, notice_id):
    observation = _current_observation(conn, notice_id)
    items = _breach_items(conn, notice_id)
    return {
        "observation_id": observation,
        "can_advance": _can_advance(items, observation) and not _has_breach_lead(conn, notice_id),
        "items": [
            {"sequence": sequence, "current": pin == observation, "decision": decision,
             "rationale": rationale, "assessed_at": assessed_at, "owner_reason": owner_reason,
             "owner_requested_at": requested_at, "event_slug": slug}
            for sequence, pin, decision, rationale, assessed_at, owner_reason, requested_at, slug in items
        ],
    }


def advance_breach(conn, notice_id, observation, actor, reason):
    """Request investigation for the pinned filing, preserving any writer disposition."""
    _require_transaction(conn)
    if not conn.execute("SELECT id FROM breach_notices WHERE id=%s FOR UPDATE", (notice_id,)).fetchone():
        raise LookupError("Breach filing not found")
    if _current_observation(conn, notice_id) != observation:
        raise ValueError("This filing changed. Reload it before requesting an Event report.")
    high_water, _ = _lane(conn, "breach", lock=True)
    items = _breach_items(conn, notice_id)
    for sequence, pin, _, _, _, owner_reason, _, _ in items:
        if pin == observation and owner_reason:
            return {"sequence": sequence, "status": "already_requested"}
    if not _can_advance(items, observation) or _has_breach_lead(conn, notice_id):
        raise ValueError("This filing already advanced to an Event investigation.")
    current = next((item for item in items if item[1] == observation), None)
    if current is None or current[2] is None:
        sequence = current[0] if current else enqueue(conn, "breach", observation)
        conn.execute("""
            UPDATE event_attention_items SET owner_subject=%s, owner_reason=%s, owner_requested_at=now()
            WHERE lane='breach' AND sequence=%s
        """, (actor, reason, sequence))
    else:
        sequence = high_water + 1
        conn.execute("""
            INSERT INTO event_attention_items
                (lane,sequence,breach_observation_id,owner_subject,owner_reason,owner_requested_at,override_origin_sequence)
            VALUES ('breach',%s,%s,%s,%s,now(),%s)
        """, (sequence, observation, actor, reason, current[0]))
        conn.execute("UPDATE event_attention_lanes SET high_water=%s WHERE lane='breach'", (sequence,))
    return {"sequence": sequence, "status": "queued"}


def pending_breach_requests(conn, first, last):
    return dict(conn.execute("""
        SELECT sequence, owner_reason FROM event_attention_items
        WHERE lane='breach' AND sequence BETWEEN %s AND %s AND owner_reason IS NOT NULL
    """, (first, last)).fetchall())


def _require_transaction(conn):
    if conn.autocommit and conn.info.transaction_status == TransactionStatus.IDLE:
        raise RuntimeError("Events attention mutation requires a transaction")


def claim_writer(conn):
    """Claim both lanes for one bounded private DEV investigation run."""
    _require_transaction(conn)
    lease = uuid4()
    row = conn.execute(
        """UPDATE event_attention_writer SET lease_id=%s,
               expires_at=clock_timestamp() + interval '20 minutes'
           WHERE singleton AND expires_at<=clock_timestamp() RETURNING expires_at""",
        (lease,),
    ).fetchone()
    if row is None:
        raise ValueError("Events writer is already active")
    return {"lease_id": lease, "expires_at": row[0]}


def _require_writer(conn, lease_id):
    _require_transaction(conn)
    row = conn.execute(
        """SELECT 1 FROM event_attention_writer WHERE singleton AND lease_id=%s
           AND expires_at>clock_timestamp() FOR UPDATE""", (lease_id,),
    ).fetchone()
    if row is None:
        raise ValueError("Events writer lease is stale")


def release_writer(conn, lease_id):
    _require_writer(conn, lease_id)
    conn.execute("UPDATE event_attention_writer SET lease_id=NULL, expires_at='-infinity' WHERE singleton")


def _lane(conn, lane, *, lock=False):
    clause = " FOR UPDATE" if lock else ""
    row = conn.execute(
        "SELECT high_water, acknowledged FROM event_attention_lanes WHERE lane=%s" + clause,
        (lane,),
    ).fetchone()
    if row is None:
        raise ValueError("unknown attention lane")
    return row


def enqueue(conn, lane, revision):
    """Allocate sequence in commit order, or return the existing sequence."""
    _require_transaction(conn)
    if revision is None:
        raise ValueError("evidence revision is required")
    high_water, _ = _lane(conn, lane, lock=True)
    article = revision if lane == "article" else None
    breach = revision if lane == "breach" else None
    existing = conn.execute(
        """SELECT sequence FROM event_attention_items WHERE lane=%s
           AND (article_revision_id=%s OR breach_observation_id=%s) ORDER BY sequence LIMIT 1""",
        (lane, article, breach),
    ).fetchone()
    if existing is not None:
        return existing[0]
    sequence = high_water + 1
    conn.execute("""INSERT INTO event_attention_items (lane,sequence,article_revision_id,breach_observation_id)
                    VALUES (%s,%s,%s,%s)""",
                 (lane, sequence, article, breach))
    conn.execute("UPDATE event_attention_lanes SET high_water=%s WHERE lane=%s", (sequence, lane))
    return sequence


def pending(conn, lane, *, limit=25):
    if not 1 <= limit <= 25:
        raise ValueError("limit must be between 1 and 25")
    high_water, acknowledged = _lane(conn, lane)
    rows = conn.execute(
        """SELECT i.sequence, i.article_revision_id, i.breach_observation_id,
                  a.article_id, a.source_version, b.notice_id
           FROM event_attention_items i
           LEFT JOIN article_evidence_revisions a ON a.revision_id=i.article_revision_id
           LEFT JOIN breach_observations b ON b.id=i.breach_observation_id
           WHERE i.lane=%s AND i.sequence>%s AND i.sequence<=%s
           ORDER BY i.sequence LIMIT %s""",
        (lane, acknowledged, high_water, limit),
    ).fetchall()
    return {"cursor": acknowledged, "high_water": high_water, "items": rows}


def acknowledge(conn, lane, *, cursor, request_key, assessed_by, decisions, lease_id):
    """Persist a contiguous batch of (sequence, decision, rationale) once."""
    if not 1 <= len(decisions) <= 25:
        raise ValueError("batch must contain between 1 and 25 decisions")
    _require_writer(conn, lease_id)
    high_water, acknowledged = _lane(conn, lane, lock=True)
    request = json.dumps([cursor, assessed_by, decisions], separators=(",", ":"))
    digest = sha256(request.encode()).hexdigest()
    receipt = conn.execute(
        """SELECT request_sha, last_sequence FROM event_attention_receipts
           WHERE lane=%s AND request_key=%s""", (lane, request_key),
    ).fetchone()
    if receipt is not None:
        if receipt[0] != digest:
            raise ValueError("request key already used for different dispositions")
        return receipt[1]
    if cursor != acknowledged:
        raise ValueError("attention cursor has moved")
    end = cursor + len(decisions)
    if end > high_water or [item[0] for item in decisions] != list(range(cursor + 1, end + 1)):
        raise ValueError("decisions must acknowledge the next contiguous items")
    for sequence, decision, rationale in decisions:
        item = conn.execute(
            """SELECT article_revision_id, breach_observation_id FROM event_attention_items
               WHERE lane=%s AND sequence=%s FOR UPDATE""", (lane, sequence),
        ).fetchone()
        if item == (None, None) and decision == "candidate":
            from . import event_followup

            if not (lane == "article" and event_followup.enabled() and conn.execute(
                "SELECT followup_evidence_id FROM event_attention_items WHERE lane=%s AND sequence=%s",
                (lane, sequence),
            ).fetchone()[0]):
                raise ValueError("removed evidence cannot become an Events candidate")
        conn.execute(
            """INSERT INTO event_attention_dispositions (lane,sequence,decision,rationale,assessed_by)
               VALUES (%s,%s,%s,%s,%s)""", (lane, sequence, decision, rationale, assessed_by),
        )
    conn.execute("INSERT INTO event_attention_receipts VALUES (%s,%s,%s,%s)",
                 (lane, request_key, digest, end))
    conn.execute("UPDATE event_attention_lanes SET acknowledged=%s WHERE lane=%s", (end, lane))
    return end
