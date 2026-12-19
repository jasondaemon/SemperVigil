"""Route new eligible evidence to existing Event investigations, without merging it."""

import argparse
from contextlib import closing
import os
import re
import unicodedata

from . import event_attention, investigation

ARTICLE_EVIDENCE_MAX_BYTES = 12000


def read_queued_article(conn, *, lease_id, sequence, source_version, start):
    """Read one pending Events pin, with lease and provenance checked in one snapshot."""
    row = conn.execute("""
        SELECT a.id, a.source_id, a.title, a.original_url, a.meta_json, a.content_text
        FROM event_attention_items i
        JOIN event_attention_lanes l ON l.lane = i.lane
        JOIN event_attention_writer w ON w.singleton AND w.lease_id = %s
            AND w.expires_at > clock_timestamp()
        JOIN event_followup_evidence e ON e.id = i.followup_evidence_id
        JOIN articles a ON a.id = e.article_id
        WHERE i.lane = 'article' AND i.sequence = %s AND e.source_version = %s
            AND i.sequence > l.acknowledged AND i.sequence <= l.high_water
            AND a.has_full_content = 1 AND NULLIF(a.summary_llm, '') IS NOT NULL
            AND length(a.source_id) <= 128 AND length(a.title) <= 512
            AND length(a.original_url) <= 2048
            AND (a.meta_json IS NULL OR length(a.meta_json) <= 8192)
            AND length(a.content_text) <= %s AND octet_length(a.content_text) <= %s
        """, (lease_id, sequence, source_version, investigation.DOCUMENT_CHARS,
              ARTICLE_EVIDENCE_MAX_BYTES)).fetchone()
    if row is None:
        return None
    article_id, source_id, title, url, metadata, content = row
    if (source_id == "web_enrich" or not investigation._visible_metadata(metadata)
            or not investigation._text(source_id, 128) or not investigation._text(title, 512)
            or not investigation._safe_url(url) or not content or not content.strip()):
        return None
    snapshot = {"id": article_id, "source_id": source_id, "title": title, "url": url,
                "content_text": content, "version_schema": "article_text_v1"}
    if investigation._version(snapshot) != source_version or start >= len(content):
        return None
    end = min(start + investigation.PASSAGE_CHARS, len(content))
    return {"article_id": article_id, "sequence": sequence, "source_id": source_id, "title": title,
            "url": url, "source_version": source_version, "version_schema": "article_text_v1",
            "text_basis": "stored_content_text", "offset_unit": "unicode_code_point",
            "start": start, "end": end, "text": content[start:end],
            "next_start": end if end < len(content) else None}


SCHEMA = """
CREATE TABLE event_followup_watch (
    slug text PRIMARY KEY,
    title text NOT NULL,
    organization_terms text[] NOT NULL,
    incident_terms text[] NOT NULL,
    active boolean NOT NULL DEFAULT true,
    CHECK (cardinality(organization_terms) BETWEEN 1 AND 8),
    CHECK (cardinality(incident_terms) BETWEEN 1 AND 12)
);
CREATE TABLE event_followup_evidence (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    article_id bigint NOT NULL REFERENCES articles(id) ON DELETE CASCADE,
    source_version text NOT NULL,
    UNIQUE (article_id, source_version)
);
ALTER TABLE event_attention_items ADD COLUMN followup_evidence_id bigint UNIQUE
    REFERENCES event_followup_evidence(id) ON DELETE SET NULL;
CREATE TABLE event_followup_matches (
    lane text NOT NULL CHECK (lane = 'article'),
    sequence bigint NOT NULL,
    slug text NOT NULL REFERENCES event_followup_watch(slug),
    organization_term text NOT NULL,
    incident_term text NOT NULL,
    PRIMARY KEY (lane, sequence, slug),
    FOREIGN KEY (lane, sequence) REFERENCES event_attention_items(lane, sequence)
);
"""

LEAD_SCHEMA = """
CREATE TABLE event_followup_leads (
    lane text NOT NULL,
    sequence bigint NOT NULL,
    slug text NOT NULL REFERENCES event_followup_watch(slug),
    PRIMARY KEY (lane, sequence),
    FOREIGN KEY (lane, sequence) REFERENCES event_attention_dispositions(lane, sequence)
);
"""


def enabled():
    flag = "SV_EVENT_FOLLOWUP_PROD_ENABLED" if os.getenv("SV_ENV") == "prod" else "SV_EVENT_FOLLOWUP_DEV_ENABLED"
    return event_attention.enabled() and os.getenv(flag) == "1"


def admit_breach_observation(conn, observation_id, notice_id):
    """Queue source changes only, in the transaction that persists the observation."""
    current = conn.execute("""SELECT facts, provenance FROM breach_observations
                              WHERE id=%s AND notice_id=%s""", (observation_id, notice_id)).fetchone()
    previous = conn.execute("""SELECT facts FROM breach_observations
                               WHERE notice_id=%s AND id<%s ORDER BY id DESC LIMIT 1""",
                            (notice_id, observation_id)).fetchone()
    if previous is None or current[0] != previous[0]:
        return event_attention.enqueue(conn, "breach", observation_id)

    provenance = current[1]
    if provenance.get("errors") or not provenance.get("documents"):
        return None
    last_complete = conn.execute("""SELECT provenance FROM breach_observations
                                    WHERE notice_id=%s AND id<%s AND provenance->'errors'='[]'::jsonb
                                    ORDER BY id DESC LIMIT 1""", (notice_id, observation_id)).fetchone()
    digests = {item["sha256"] for item in provenance["documents"]}
    prior_digests = {item["sha256"] for item in last_complete[0].get("documents", [])} if last_complete else set()
    if digests - prior_digests:
        return event_attention.enqueue(conn, "breach", observation_id)
    return None


def register(conn, *, slug, title, organizations, incidents, replace_existing=True):
    if not enabled():
        raise ValueError("DEV Event follow-up is disabled")
    if not re.fullmatch(r"[a-z0-9]+(?:-[a-z0-9]+)*", slug) or len(slug) > 100:
        raise ValueError("invalid Event slug")
    if not 1 <= len(title.strip()) <= 512:
        raise ValueError("invalid Event title")
    for terms, limit in ((organizations, 8), (incidents, 12)):
        if not 1 <= len(terms) <= limit or any(not _words(t).strip() or len(t) > 120 for t in terms):
            raise ValueError("invalid watch terms")
    conflict = ("DO UPDATE SET title=excluded.title, organization_terms=excluded.organization_terms, "
                "incident_terms=excluded.incident_terms, active=true" if replace_existing else "DO NOTHING")
    return conn.execute("""INSERT INTO event_followup_watch(slug,title,organization_terms,incident_terms)
                           VALUES (%s,%s,%s,%s) ON CONFLICT (slug) """ + conflict + " RETURNING slug",
                        (slug, title, organizations, incidents)).fetchone()


def register_lead(conn, *, lane, sequence, lease_id, slug, title, organizations, incidents):
    event_attention._require_writer(conn, lease_id)
    row = conn.execute("""SELECT d.decision,l.slug,coalesce(i.article_revision_id,i.breach_observation_id::text,
                                                        i.followup_evidence_id::text)
                           FROM event_attention_dispositions d JOIN event_attention_items i USING(lane,sequence)
                           LEFT JOIN event_followup_leads l USING(lane,sequence)
                           WHERE d.lane=%s AND d.sequence=%s FOR UPDATE OF d""", (lane, sequence)).fetchone()
    if not row or row[0] != "candidate" or row[2] is None:
        raise ValueError("An investigated candidate disposition is required")
    if row[1] == slug:
        return slug
    if row[1] or not register(conn, slug=slug, title=title, organizations=organizations, incidents=incidents,
                              replace_existing=False):
        raise ValueError("Lead or Event slug is already registered; use its existing Event")
    conn.execute("INSERT INTO event_followup_leads (lane,sequence,slug) VALUES (%s,%s,%s)", (lane, sequence, slug))
    return slug


def _words(text):
    return " " + " ".join(re.findall(r"[^\W_]+", unicodedata.normalize("NFKC", text).casefold())) + " "


def _match(words, terms):
    return next((term for term in terms if _words(term).strip() and _words(term) in words), None)


def match_watches(title, content, watches):
    words = _words(f"{title}\n{content}")
    matches = []
    for slug, organizations, incidents in watches:
        organization = _match(words, organizations)
        incident = _match(words, incidents)
        if organization and incident:
            matches.append((slug, organization, incident))
    return matches


def hints(conn, cursor, high_water):
    rows = conn.execute("""SELECT i.sequence, e.article_id, e.source_version, m.slug, w.title,
                                  m.organization_term, m.incident_term
                           FROM event_attention_items i
                           JOIN event_followup_evidence e ON e.id=i.followup_evidence_id
                           LEFT JOIN event_followup_matches m USING (lane, sequence)
                           LEFT JOIN event_followup_watch w ON w.slug=m.slug AND w.active
                           WHERE i.lane='article' AND i.sequence>%s AND i.sequence<=%s
                           ORDER BY i.sequence,m.slug""",
                        (cursor, high_water)).fetchall()
    result = {}
    for seq, article, version, slug, title, organization, incident in rows:
        item = result.setdefault(seq, {"article_id": article, "source_version": version,
                                       "evidence_removed": False, "possible_events": []})
        if title is not None:
            item["possible_events"].append({"slug": slug, "title": title, "organization_match": organization,
                                            "incident_match": incident})
    return result


def admit_article(conn, article_id):
    """Run inside a successful full-text or summary write. Match hints only."""
    if not enabled():
        return None
    event_attention._require_transaction(conn)
    row = conn.execute("""SELECT id, source_id, title, original_url, meta_json, content_text
                          FROM articles WHERE id=%s AND has_full_content=1
                          AND NULLIF(summary_llm,'') IS NOT NULL
                          AND length(content_text)<=%s""", (article_id, investigation.DOCUMENT_CHARS)).fetchone()
    if row is None:
        return None
    aid, source_id, title, url, meta, content = row
    if (not investigation._visible_metadata(meta) or not investigation._safe_url(url)
            or not investigation._text(source_id, 128) or not investigation._text(title, 512)
            or not content.strip()):
        return None
    watches = conn.execute("""SELECT slug, organization_terms, incident_terms
                              FROM event_followup_watch WHERE active ORDER BY slug""").fetchall()
    matches = match_watches(title, content, watches)
    if not matches and os.getenv("SV_EVENT_NEWS_DISCOVERY_ENABLED") != "1":
        return None
    source_version = investigation._version({"id": aid, "source_id": source_id, "title": title,
                                            "url": url, "content_text": content,
                                            "version_schema": "article_text_v1"})
    high_water, _ = event_attention._lane(conn, "article", lock=True)
    inserted = conn.execute("""INSERT INTO event_followup_evidence(article_id,source_version)
                                VALUES (%s,%s) ON CONFLICT DO NOTHING RETURNING id""",
                            (aid, source_version)).fetchone()
    if inserted is None:
        return None
    sequence = high_water + 1
    conn.execute("""INSERT INTO event_attention_items(lane,sequence,followup_evidence_id)
                    VALUES ('article',%s,%s)""", (sequence, inserted[0]))
    for slug, organization, incident in matches:
        conn.execute("""INSERT INTO event_followup_matches VALUES ('article',%s,%s,%s,%s)""",
                     (sequence, slug, organization, incident))
    conn.execute("UPDATE event_attention_lanes SET high_water=%s WHERE lane='article'", (sequence,))
    return sequence


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Register a reviewed DEV Event follow-up watch.")
    parser.add_argument("slug")
    parser.add_argument("title")
    parser.add_argument("--organization", action="append", required=True)
    parser.add_argument("--incident", action="append", required=True)
    args = parser.parse_args()
    with closing(event_attention.connect()) as connection, connection.transaction():
        register(connection, slug=args.slug, title=args.title,
                 organizations=args.organization, incidents=args.incident)
