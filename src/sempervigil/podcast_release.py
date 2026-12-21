"""Release independently reviewed podcast audio through the public site."""
from datetime import date
from hashlib import sha256
import json
import os
from pathlib import Path
from typing import Literal

from pydantic import Field


from .podcast import Digest, Record, read_episode

AUDIO_ROOT = Path("/data/.podcast-incoming")
ORIGIN = "https://cybernews.jasondaemon.net"
ART_SOURCE = "event-illustration"
MAX_AUDIO_REPAIRS = 2
MAX_AUDIO_WORDING_ATTEMPTS = 6
MAX_CORRECTION_WAKES = 3
ART_VERSION = "podcast-editorial-v1"

CORRECTION_RECOVERY_SCHEMA = """
ALTER TABLE podcast_production ADD COLUMN IF NOT EXISTS correction_wake_attempts integer NOT NULL DEFAULT 0;
ALTER TABLE podcast_production ADD COLUMN IF NOT EXISTS correction_stall_reported_at timestamptz;
UPDATE podcast_production SET correction_wake_attempts=1
    WHERE correction_wake_at IS NOT NULL AND correction_wake_attempts=0;
"""

SCHEMA = """
CREATE TABLE IF NOT EXISTS podcast_releases (
    episode_id uuid PRIMARY KEY REFERENCES podcast_episodes(id),
    revision text NOT NULL,
    audio_sha256 text NOT NULL,
    anvil_job_id text NOT NULL,
    review_reference text NOT NULL,
    approved_by text,
    approved_at timestamptz,
    illustration_id bigint UNIQUE,
    published_at timestamptz,
    projected_at timestamptz,
    FOREIGN KEY (episode_id, revision) REFERENCES podcast_script_revisions(episode_id, revision)
);
CREATE TABLE IF NOT EXISTS podcast_production (
    episode_id uuid NOT NULL,
    revision text NOT NULL,
    queued_at timestamptz NOT NULL DEFAULT now(),
    review_decision text CHECK (review_decision IN ('pass','hold')),
    review_notes text,
    reviewed_at timestamptz,
    anvil_job_id text,
    production_error text,
    audio_check text,
    review_attempts integer NOT NULL DEFAULT 0,
    review_retry_at timestamptz,
    review_error text,
    correction_wake_at timestamptz,
    PRIMARY KEY (episode_id, revision),
    FOREIGN KEY (episode_id, revision) REFERENCES podcast_script_revisions(episode_id, revision)
);
ALTER TABLE podcast_production ADD COLUMN IF NOT EXISTS audio_wording_notes text;
ALTER TABLE podcast_production ADD COLUMN IF NOT EXISTS audio_wording_retry boolean NOT NULL DEFAULT false;
ALTER TABLE podcast_production ADD COLUMN IF NOT EXISTS audio_wording_attempts integer NOT NULL DEFAULT 0;
UPDATE podcast_production SET audio_wording_attempts=1 WHERE audio_wording_retry AND audio_wording_attempts=0;
ALTER TABLE podcast_production ADD COLUMN IF NOT EXISTS audio_reuse_job_id text;
ALTER TABLE podcast_production ADD COLUMN IF NOT EXISTS audio_repair_attempts integer NOT NULL DEFAULT 0;
ALTER TABLE podcast_production ADD COLUMN IF NOT EXISTS checkpoint_resume_attempts integer NOT NULL DEFAULT 0;
ALTER TABLE podcast_production ADD COLUMN IF NOT EXISTS review_attempts integer NOT NULL DEFAULT 0;
ALTER TABLE podcast_production ADD COLUMN IF NOT EXISTS review_retry_at timestamptz;
ALTER TABLE podcast_production ADD COLUMN IF NOT EXISTS review_error text;
ALTER TABLE podcast_production ADD COLUMN IF NOT EXISTS correction_wake_at timestamptz;
""" + CORRECTION_RECOVERY_SCHEMA


class Approval(Record):
    revision: Digest
    audio_sha256: Digest


class Review(Record):
    revision: Digest
    decision: Literal["pass", "hold"]
    notes: str = Field(min_length=1, max_length=4000)


class ReviewFailure(Record):
    revision: Digest
    error: str = Field(min_length=1, max_length=600)


class ProductionUpdate(Record):
    revision: Digest
    anvil_job_id: str | None = Field(default=None, pattern=r"^[a-f0-9]{32}$")
    audio_wording_notes: str | None = Field(default=None, min_length=1, max_length=4000)
    pronunciation_repair: bool = False
    reserve_checkpoint_resume: bool = False
    replaces_job_id: str | None = Field(default=None, pattern=r"^[a-f0-9]{32}$")
    error: str | None = Field(default=None, max_length=600)
    audio_check: str | None = Field(default=None, max_length=600)


def queue_production(conn, item):
    start = os.getenv("SV_PODCAST_AUTOMATION_START")
    if start and not item["audio"] and date.fromisoformat(item["edition_date"]) >= date.fromisoformat(start):
        conn.execute("""INSERT INTO podcast_production (episode_id, revision, audio_wording_attempts, audio_reuse_job_id)
                        SELECT %s,%s,COALESCE(previous.audio_wording_attempts,0)
                               + CASE WHEN previous.audio_wording_notes IS NOT NULL THEN 1 ELSE 0 END,
                               COALESCE(CASE WHEN previous.audio_wording_notes IS NOT NULL THEN previous.anvil_job_id END,
                                        previous.audio_reuse_job_id)
                        FROM (SELECT 1) AS base
                        LEFT JOIN LATERAL (
                            SELECT audio_wording_attempts,audio_wording_notes,anvil_job_id,audio_reuse_job_id
                            FROM podcast_production WHERE episode_id=%s AND revision<>%s
                            ORDER BY queued_at DESC LIMIT 1
                        ) AS previous ON true
                        ON CONFLICT DO NOTHING""",
                     (item["id"], item["current_revision"], item["id"], item["current_revision"]))


def production(conn, episode, revision):
    row = conn.execute("""SELECT to_jsonb(p) - 'episode_id' FROM podcast_production p
                          WHERE p.episode_id=%s AND p.revision=%s""", (episode, revision)).fetchone()
    return row[0] if row else None


def approved_review_baseline(conn, episode, revision):
    row = conn.execute("""SELECT prior.revision, saved.script, prior.queued_at, current.queued_at
        FROM podcast_production current
        JOIN podcast_production prior ON prior.episode_id=current.episode_id
             AND prior.queued_at < current.queued_at AND prior.review_decision='pass'
        JOIN podcast_script_revisions saved ON (saved.episode_id,saved.revision)=(prior.episode_id,prior.revision)
        WHERE current.episode_id=%s AND current.revision=%s
        ORDER BY prior.queued_at DESC LIMIT 1""", (episode, revision)).fetchone()
    if not row:
        return None
    notes = conn.execute("""SELECT left(review_notes, 900) FROM podcast_production
        WHERE episode_id=%s AND queued_at > %s AND queued_at < %s AND review_decision='hold'
        ORDER BY queued_at DESC LIMIT 2""", (episode, row[2], row[3])).fetchall()
    return {"revision": row[0], "script": row[1], "recent_holds": [note[0] for note in notes]}


def pending_production(conn, role, limit):
    conditions = {
        "review": """p.review_decision IS NULL AND p.review_attempts < 3
                      AND (p.review_retry_at IS NULL OR p.review_retry_at <= now())""",
        "audio": "p.review_decision='pass' AND p.production_error IS NULL AND a.episode_id IS NULL",
        "writer": "(p.review_decision='hold' OR p.audio_wording_notes IS NOT NULL) AND a.episode_id IS NULL",
    }
    rows = conn.execute("""SELECT e.id, e.current_revision, to_jsonb(p) - 'episode_id'
        FROM podcast_episodes e JOIN podcast_production p
          ON p.episode_id=e.id AND p.revision=e.current_revision
        LEFT JOIN podcast_audio a ON a.episode_id=e.id
        WHERE """ + conditions[role] + " ORDER BY p.queued_at LIMIT %s", (limit,)).fetchall()
    return [{"id": str(episode), "current_revision": revision, "production": state}
            for episode, revision, state in rows]


def current_production(conn, episode, revision):
    row = conn.execute("""SELECT e.current_revision FROM podcast_episodes e WHERE e.id=%s FOR UPDATE""",
                       (episode,)).fetchone()
    if not row or row[0] != revision:
        raise ValueError("The operation requires the current script revision")
    state = production(conn, episode, revision)
    if not state:
        raise ValueError("The revision has not been queued for production")
    return state


def record_review(conn, episode, review):
    state = current_production(conn, episode, review.revision)
    if state["review_decision"]:
        if (state["review_decision"], state["review_notes"]) != (review.decision, review.notes):
            raise ValueError("Review is already recorded for this revision")
        return state
    conn.execute("""UPDATE podcast_production SET review_decision=%s,review_notes=%s,reviewed_at=now(),
                    review_error=NULL,review_retry_at=NULL
                    WHERE episode_id=%s AND revision=%s""",
                 (review.decision, review.notes, episode, review.revision))
    return production(conn, episode, review.revision)


def record_review_failure(conn, episode, failure):
    state = current_production(conn, episode, failure.revision)
    if not state["review_decision"]:
        conn.execute("""UPDATE podcast_production SET review_attempts=review_attempts+1,review_error=%s,
                        review_retry_at=now()+interval '5 minutes'
                        WHERE episode_id=%s AND revision=%s""",
                     (failure.error, episode, failure.revision))
    return production(conn, episode, failure.revision)


def correction_wakes(conn, episode=None, revision=None, *, stalled=False):
    if episode is not None:
        state = current_production(conn, episode, revision)
        if state["review_decision"] != "hold" and not state["audio_wording_notes"]:
            raise ValueError("No correction is pending for this revision")
        if stalled:
            if state["correction_wake_attempts"] < MAX_CORRECTION_WAKES:
                raise ValueError("The correction can still be retried")
            return {"reported": bool(conn.execute("""UPDATE podcast_production
                SET correction_stall_reported_at=now(),
                    production_error='Maya did not save a revised script after three correction wakes.'
                WHERE episode_id=%s AND revision=%s AND correction_stall_reported_at IS NULL
                  AND correction_wake_at <= now()-interval '25 minutes'
                RETURNING episode_id""", (episode, revision)).fetchone())}
        if state["correction_wake_attempts"] >= MAX_CORRECTION_WAKES:
            raise ValueError("Correction wake attempts are exhausted")
        conn.execute("""UPDATE podcast_production SET correction_wake_at=now(),
                        correction_wake_attempts=correction_wake_attempts+1
                        WHERE episode_id=%s AND revision=%s""", (episode, revision))
        return {"acknowledged": True}

    request = """SELECT p.episode_id,p.revision FROM podcast_production p
        JOIN podcast_episodes e ON e.id=p.episode_id AND e.current_revision=p.revision
        LEFT JOIN podcast_audio a ON a.episode_id=e.id
        WHERE (p.review_decision='hold' OR p.audio_wording_notes IS NOT NULL)
          AND a.episode_id IS NULL AND p.reviewed_at >= now()-interval '4 days'
          AND (p.correction_wake_at IS NULL OR p.correction_wake_at <= now()-interval '25 minutes')
          AND p.correction_stall_reported_at IS NULL AND """
    result = {}
    for key, condition in (("items", "p.correction_wake_attempts < %s"), ("stalled", "p.correction_wake_attempts >= %s")):
        rows = conn.execute(request + condition + " ORDER BY p.reviewed_at LIMIT 1", (MAX_CORRECTION_WAKES,)).fetchall()
        result[key] = [{"id": str(episode), "revision": digest} for episode, digest in rows]
    return result


def record_production(conn, episode, update):
    state = current_production(conn, episode, update.revision)
    if state["review_decision"] != "pass":
        raise ValueError("Audio requires an independent pass")
    if update.reserve_checkpoint_resume:
        if (not update.anvil_job_id or state["anvil_job_id"] != update.anvil_job_id
                or state["production_error"] or state["audio_check"] or state["audio_wording_notes"]
                or state["checkpoint_resume_attempts"] >= 2
                or any((update.replaces_job_id, update.pronunciation_repair, update.error,
                        update.audio_check, update.audio_wording_notes))
                or conn.execute("SELECT 1 FROM podcast_audio WHERE episode_id=%s", (episode,)).fetchone()):
            raise ValueError("Checkpoint resume requires the current undelivered job and an available retry")
        conn.execute("""UPDATE podcast_production SET checkpoint_resume_attempts=checkpoint_resume_attempts+1
                        WHERE episode_id=%s AND revision=%s""", (episode, update.revision))
        return production(conn, episode, update.revision)
    if update.pronunciation_repair and not update.replaces_job_id:
        raise ValueError("A pronunciation repair requires the current job")
    if update.audio_wording_notes:
        if (not update.anvil_job_id or state["anvil_job_id"] != update.anvil_job_id
                or state["audio_wording_attempts"] >= MAX_AUDIO_WORDING_ATTEMPTS
                or state["audio_check"] or not update.error):
            raise ValueError("Wording recovery requires the current unverified recording and an available retry")
        conn.execute("""UPDATE podcast_production SET audio_wording_notes=%s, production_error=%s
                        WHERE episode_id=%s AND revision=%s""",
                     (update.audio_wording_notes, update.error, episode, update.revision))
        return production(conn, episode, update.revision)
    if update.replaces_job_id:
        if (not update.anvil_job_id or update.anvil_job_id == update.replaces_job_id
                or state["anvil_job_id"] != update.replaces_job_id
                or state["audio_check"]
                or state["audio_repair_attempts"] >= MAX_AUDIO_REPAIRS + int(update.pronunciation_repair)
                or conn.execute("SELECT 1 FROM podcast_audio WHERE episode_id=%s", (episode,)).fetchone()):
            raise ValueError("Audio repair requires the current undelivered job and an available retry")
        conn.execute("""UPDATE podcast_production SET anvil_job_id=%s, production_error=NULL,
                        audio_repair_attempts=audio_repair_attempts+1
                        WHERE episode_id=%s AND revision=%s""",
                     (update.anvil_job_id, episode, update.revision))
        return production(conn, episode, update.revision)
    if (state["anvil_job_id"] and update.anvil_job_id
            and state["anvil_job_id"] != update.anvil_job_id):
        raise ValueError("A different Anvil job is already recorded")
    conn.execute("""UPDATE podcast_production
        SET anvil_job_id=COALESCE(anvil_job_id,%s), production_error=%s, audio_check=%s
        WHERE episode_id=%s AND revision=%s""",
        (update.anvil_job_id, update.error, update.audio_check, episode, update.revision))
    return production(conn, episode, update.revision)


def enabled():
    return os.getenv("SV_PODCAST_PUBLICATION_ENABLED") == "1"


def automatic_publication():
    return os.getenv("SV_PODCAST_AUTO_PUBLISH") == "1"


def owner(session):
    expected = os.getenv("SV_PODCAST_OWNER_SUBJECT", "").strip()
    return bool(expected and session.subject == expected
                and session.issuer == os.getenv("SV_ADMIN_OIDC_ISSUER", "").rstrip("/"))


def verify_audio(path, audio):
    if not path.is_file() or path.stat().st_size != audio["byte_length"]:
        raise ValueError("The staged MP3 is missing or its size differs from Anvil's receipt")
    with path.open("rb") as stream:
        if stream.read(3) != b"ID3":
            stream.seek(0)
            header = stream.read(2)
            if len(header) != 2 or header[0] != 255 or header[1] & 224 != 224:
                raise ValueError("The staged file does not have an MP3 header")
        stream.seek(0)
        if sha256_stream(stream) != audio["sha256"]:
            raise ValueError("The staged MP3 checksum differs from Anvil's receipt")


def sha256_stream(stream):
    digest = sha256()
    while chunk := stream.read(1024 * 1024):
        digest.update(chunk)
    return digest.hexdigest()


def ready(conn, episode, audio):
    if not enabled() or not audio.anvil_job_id:
        return
    if not (audio.review_reference and audio.publication_rights_confirmed):
        raise ValueError("Production audio needs independent review and public voice and music rights")
    if audio.filename != audio.sha256 + ".mp3":
        raise ValueError("Production audio must use its checksum as the filename")
    state = production(conn, episode, audio.revision)
    if state and (state["review_decision"] != "pass" or state["anvil_job_id"] != audio.anvil_job_id
                  or state["production_error"] or not state["audio_check"]):
        raise ValueError("Audio must match the reviewed production job and its audio check")
    verify_audio(AUDIO_ROOT / str(episode) / audio.filename, audio.model_dump())
    values = (audio.revision, audio.sha256, audio.anvil_job_id, audio.review_reference)
    conn.execute("""INSERT INTO podcast_releases
        (episode_id, revision, audio_sha256, anvil_job_id, review_reference)
        VALUES (%s,%s,%s,%s,%s) ON CONFLICT (episode_id) DO NOTHING""", (episode, *values))
    row = conn.execute("""SELECT revision, audio_sha256, anvil_job_id, review_reference
                          FROM podcast_releases WHERE episode_id=%s""", (episode,)).fetchone()
    if tuple(row) != values:
        raise ValueError("A different production receipt already exists")
    if automatic_publication() and state:
        approve(conn, episode, Approval(revision=audio.revision, audio_sha256=audio.sha256),
                "Ada-reviewed podcast automation")


def state(conn, episode):
    row = conn.execute("""SELECT to_jsonb(p) - 'approved_by' - 'episode_id'
                          FROM podcast_releases p WHERE episode_id=%s""", (episode,)).fetchone()
    return row[0] if row else None


def approve(conn, episode, request, subject):
    row = conn.execute("""UPDATE podcast_releases p
        SET approved_by=COALESCE(approved_by,%s), approved_at=COALESCE(approved_at,now())
        FROM podcast_episodes e
        WHERE p.episode_id=e.id AND e.id=%s AND p.revision=e.current_revision
          AND p.revision=%s AND p.audio_sha256=%s RETURNING e.id""",
        (subject, episode, request.revision, request.audio_sha256)).fetchone()
    if not row:
        raise ValueError("The exact reviewed episode and audio receipt are required")
    return state(conn, episode)


def stage_illustrations(conn, *, audio_replacements=()):
    rows = conn.execute("""SELECT episode_id, revision FROM podcast_releases
        WHERE illustration_id IS NULL
          AND NOT (episode_id::text = ANY(%s))
        ORDER BY approved_at NULLS LAST, episode_id LIMIT 4 FOR UPDATE SKIP LOCKED""",
        (list(audio_replacements),)).fetchall()
    for episode, revision in rows:
        record = read_episode(conn, episode)
        metadata = {"suppressed": True, "event_illustration": {
            "reviewed_digest": revision, "publication_section": "podcast",
            "brief": {"breach_theme": "The CyberNews podcast episode's central idea",
                      "verified_breached_companies": []},
        }}
        conn.execute("""INSERT INTO sources (id, name, enabled, default_frequency_minutes, created_at, updated_at)
            VALUES (%s,'SemperVigil Events artwork',0,1440,now(),now()) ON CONFLICT (id) DO NOTHING""",
            (ART_SOURCE,))
        url = f"{ORIGIN}/podcast/{episode}/"
        stable_id = f"podcast:{episode}:{revision}:{ART_VERSION}"
        conn.execute("""INSERT INTO articles (source_id, stable_id, original_url, normalized_url, title,
             ingested_at, summary_llm, summary_generated_at, meta_json, created_at, updated_at)
             VALUES (%s,%s,%s,%s,%s,now(),%s,now(),%s,now(),now())
             ON CONFLICT (source_id, stable_id) DO NOTHING""",
             (ART_SOURCE, stable_id, url, url, record["title"],
              json.dumps({"summary": record["description"]}), json.dumps(metadata)))
        conn.execute("""UPDATE podcast_releases SET illustration_id=(
            SELECT id FROM articles WHERE source_id=%s AND stable_id=%s) WHERE episode_id=%s""",
            (ART_SOURCE, stable_id, episode))
