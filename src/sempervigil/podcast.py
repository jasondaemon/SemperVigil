"""Versioned daily scripts and their audio handoff."""
from datetime import date, datetime
from hashlib import sha256
import json
from typing import Annotated, Literal
from uuid import uuid4
from zoneinfo import ZoneInfo

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, HttpUrl, StringConstraints, model_validator

SHOW = "CyberNews, Daily Edition"
EASTERN = ZoneInfo("America/New_York")
Digest = Annotated[str, StringConstraints(pattern=r"^[a-f0-9]{64}$")]
SCHEMA = """
CREATE TABLE IF NOT EXISTS podcast_episodes (
    id uuid PRIMARY KEY,
    episode_number bigint GENERATED ALWAYS AS IDENTITY UNIQUE,
    edition_date date NOT NULL,
    edition_slot smallint NOT NULL CHECK (edition_slot > 0),
    cutoff_at timestamptz NOT NULL,
    guid text NOT NULL UNIQUE,
    current_revision text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (edition_date, edition_slot)
);
CREATE TABLE IF NOT EXISTS podcast_script_revisions (
    episode_id uuid NOT NULL REFERENCES podcast_episodes(id),
    revision text NOT NULL,
    script jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (episode_id, revision)
);
CREATE TABLE IF NOT EXISTS podcast_audio (
    episode_id uuid PRIMARY KEY,
    revision text NOT NULL,
    filename text NOT NULL UNIQUE,
    byte_length bigint NOT NULL CHECK (byte_length > 0),
    duration_seconds integer NOT NULL CHECK (duration_seconds > 0),
    sha256 text NOT NULL,
    completed_at timestamptz NOT NULL DEFAULT now(),
    FOREIGN KEY (episode_id, revision) REFERENCES podcast_script_revisions(episode_id, revision)
);
"""


class Record(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)


class Citation(Record):
    title: str = Field(min_length=1, max_length=250)
    publisher: str = Field(min_length=1, max_length=150)
    url: HttpUrl


class Segment(Record):
    kind: Literal["intro_music", "opening", "story", "closing", "outro_music"]
    performance: str | None = Field(default=None, max_length=500)
    heading: str | None = Field(default=None, max_length=180)
    voice: Literal["jason", "jorge", "guest", "natalia", "kate", "alex", "ada", "atlas"] | None = None
    text: str | None = Field(default=None, min_length=1, max_length=3500)
    cues: str | None = Field(default=None, max_length=500)
    sources: list[Citation] = Field(default_factory=list, max_length=6)

    @model_validator(mode="after")
    def validate_use(self):
        music = self.kind in {"intro_music", "outro_music"}
        if music and (self.text or self.voice or self.sources or self.performance):
            raise ValueError("Music cues cannot contain narration or citations")
        if not music and (not self.text or not self.voice):
            raise ValueError("Each narration segment needs a voice and text")
        return self


class Script(Record):
    edition_date: date
    edition_slot: int = Field(default=1, ge=1, le=24)
    cutoff_at: AwareDatetime
    title: str = Field(min_length=1, max_length=200)
    description: str = Field(min_length=1, max_length=1200)
    topics: list[Annotated[str, StringConstraints(min_length=1, max_length=100)]] = Field(default_factory=list, max_length=12)
    segments: list[Segment] = Field(min_length=5, max_length=34)
    pronunciations: list[Annotated[str, StringConstraints(min_length=1, max_length=200)]] = Field(default_factory=list, max_length=20)

    @model_validator(mode="after")
    def validate_edition(self):
        if self.cutoff_at.astimezone(EASTERN).date() != self.edition_date:
            raise ValueError("The cutoff must fall on the New York edition date")
        kinds = [segment.kind for segment in self.segments]
        if (kinds[:2] != ["intro_music", "opening"] or kinds[-2:] != ["closing", "outro_music"]
                or any(kind != "story" for kind in kinds[2:-2])):
            raise ValueError("Expected intro music, opening, stories, closing, outro music")
        stories = self.segments[2:-2]
        if len({segment.voice for segment in self.segments if segment.text}) == 1:
            if any(not story.sources for story in stories):
                raise ValueError("Each single-presenter story needs a source")
        elif not any(story.sources for story in stories):
            raise ValueError("Conversational episodes need source notes")
        return self


class Submission(Record):
    script: Script
    expected_revision: Digest | None = None


class Audio(Record):
    revision: Digest
    filename: Annotated[str, StringConstraints(pattern=r"^[a-zA-Z0-9][a-zA-Z0-9_-]{0,150}\.mp3$")]
    byte_length: int = Field(gt=0, le=500_000_000)
    duration_seconds: int = Field(gt=0, le=86400)
    sha256: Digest
    anvil_job_id: Annotated[str, StringConstraints(pattern=r"^[a-f0-9]{32}$")] | None = None
    review_reference: str | None = Field(default=None, min_length=1, max_length=300)
    publication_rights_confirmed: bool = False


def save_script(conn, submission: Submission):
    script = submission.script
    content = script.model_dump(mode="json", exclude={"cutoff_at"})
    if not script.topics:
        content.pop("topics")
    encoded = json.dumps(content, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    revision = sha256(encoded.encode()).hexdigest()
    conn.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
                 (f"podcast:{script.edition_date}:{script.edition_slot}",))
    row = conn.execute("""
        SELECT id, current_revision, cutoff_at
        FROM podcast_episodes
        WHERE edition_date=%s AND edition_slot=%s
        FOR UPDATE
    """, (script.edition_date, script.edition_slot)).fetchone()
    if row:
        episode, current, cutoff = row
        if cutoff != script.cutoff_at:
            raise ValueError("The edition already has a different cutoff")
        if current == revision:
            return read_episode(conn, episode)
        has_audio = conn.execute(
            "SELECT 1 FROM podcast_audio WHERE episode_id=%s", (episode,)
        ).fetchone()
        if has_audio or current != submission.expected_revision:
            raise ValueError("The edition requires its current script revision and no completed audio")
        conn.execute("UPDATE podcast_episodes SET current_revision=%s WHERE id=%s", (revision, episode))
    else:
        if submission.expected_revision is not None:
            raise ValueError("There is no existing script revision")
        episode = uuid4()
        conn.execute("""
            INSERT INTO podcast_episodes (id, edition_date, edition_slot, cutoff_at, guid, current_revision)
            VALUES (%s,%s,%s,%s,%s,%s)
        """, (episode, script.edition_date, script.edition_slot, script.cutoff_at,
              f"urn:uuid:{episode}", revision))
    conn.execute("""
        INSERT INTO podcast_script_revisions (episode_id, revision, script) VALUES (%s,%s,%s::jsonb)
        ON CONFLICT DO NOTHING
    """, (episode, revision, encoded))
    return read_episode(conn, episode)


EPISODES = """
    SELECT to_jsonb(e) || jsonb_build_object(
        'show', %s::text, 'title', r.script->>'title', 'description', r.script->>'description',
        'status', CASE WHEN a.filename IS NULL THEN 'script_ready' ELSE 'audio_ready' END,
        'audio', CASE WHEN a.filename IS NULL THEN NULL ELSE to_jsonb(a) - 'episode_id' END,
        'script_saved_at', r.created_at
    ), r.script
    FROM podcast_episodes e
    JOIN podcast_script_revisions r ON r.episode_id=e.id AND r.revision=e.current_revision
    LEFT JOIN podcast_audio a ON a.episode_id=e.id
"""


def list_episodes(conn, limit, offset, *, pending=False):
    rows = conn.execute(EPISODES + """
        WHERE (NOT %s OR a.filename IS NULL)
        ORDER BY edition_date DESC, edition_slot DESC LIMIT %s OFFSET %s
    """, (SHOW, pending, limit + 1, offset)).fetchall()
    return {"items": [row[0] for row in rows[:limit]], "has_more": len(rows) > limit}


def read_episode(conn, episode):
    row = conn.execute(EPISODES + " WHERE e.id=%s", (SHOW, episode)).fetchone()
    return {**row[0], "script": row[1]} if row else None


def complete_audio(conn, episode, audio: Audio):
    pin = conn.execute("SELECT current_revision FROM podcast_episodes WHERE id=%s FOR UPDATE",
                       (episode,)).fetchone()
    if not pin or pin[0] != audio.revision:
        raise ValueError("Audio must match the current script revision")
    record = audio.model_dump(include={"revision", "filename", "byte_length", "duration_seconds", "sha256"})
    existing = read_episode(conn, episode)["audio"]
    if existing:
        if any(existing[key] != value for key, value in record.items()):
            raise ValueError("Audio completion differs from the existing receipt")
    else:
        conn.execute("""
            INSERT INTO podcast_audio (episode_id,revision,filename,byte_length,duration_seconds,sha256)
            VALUES (%s,%s,%s,%s,%s,%s)
        """, (episode, audio.revision, audio.filename, audio.byte_length, audio.duration_seconds, audio.sha256))
    return read_episode(conn, episode)
