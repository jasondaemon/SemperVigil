"""Stage reviewed Event artwork through the existing illustration queue."""

import argparse
from contextlib import closing
from datetime import date, datetime, timezone
import json
import os
from pathlib import Path
import re

from pydantic import Field

from .event_dev_preview import EventDraft, PreviewRecord, draft_digest
from .event_attention import connect


SOURCE_ID = "event-illustration"
STYLE_VERSION = "event-editorial-v2"


class ArtBrief(PreviewRecord):
    # A reviewed description of the incident class, not an arbitrary image prompt.
    breach_theme: str = Field(min_length=1, max_length=200)
    verified_breached_companies: list[str] = Field(default_factory=list, max_length=5)


def enabled():
    if os.getenv("SV_ENV") == "prod":
        from .event_followup import enabled as followup_enabled

        return followup_enabled() and os.getenv("SV_EVENT_ILLUSTRATIONS_PROD_ENABLED") == "1"
    return os.getenv("SV_ENV") == "dev" and os.getenv("SV_EVENT_ILLUSTRATIONS_DEV_ENABLED") == "1"


def stage(conn, *, event_slug, draft, reviewed_digest, brief, revision_sha=None):
    return _stage(conn, event_slug=event_slug, draft=draft, reviewed_digest=reviewed_digest, brief=brief,
                  revision_sha=revision_sha)


def _stage(conn, *, event_slug, draft, reviewed_digest, brief, revision_sha=None, replacement=None):
    if not enabled():
        raise ValueError("Event illustration staging is disabled")
    is_editorial = draft.publication_section == "editorial"
    if is_editorial:
        from . import event_followup_editorial as editorial

        editorial._lock_event(conn, event_slug)
        if (event_slug, revision_sha) not in editorial.approved_candidates(conn):
            raise ValueError("Editorial artwork requires the current owner-approved revision")
        _, approved_digest = editorial.approved_for_preview(conn, event_slug, revision_sha)
        if approved_digest != reviewed_digest:
            raise ValueError("Illustration input does not match the approved revision")
    else:
        _require_dated_slug(event_slug)
    if reviewed_digest != draft_digest(draft):
        raise ValueError("Illustration input does not match the reviewed Event draft")
    if os.getenv("SV_ENV") == "prod" and replacement is None:
        from .event_followup_editorial import approved_for_preview

        if revision_sha is None:
            raise ValueError("The independently approved revision is required for production artwork")
        _, approved_digest = approved_for_preview(conn, event_slug, revision_sha)
        if approved_digest != reviewed_digest:
            raise ValueError("Illustration input does not match the approved revision")
    if any(not 1 <= len(name.strip()) <= 120 for name in brief.verified_breached_companies):
        raise ValueError("Invalid breached-company name")
    metadata = {"suppressed": True, "event_illustration": {
        "reviewed_digest": reviewed_digest, "brief": brief.model_dump(mode="json"),
    }}
    if is_editorial:
        metadata["event_illustration"]["publication_section"] = "editorial"
    now = datetime.now(timezone.utc).isoformat()
    stable_id = f"{event_slug}:{reviewed_digest}"
    if replacement is not None:
        stable_id += ":" + STYLE_VERSION
        metadata["event_illustration"]["replacement"] = replacement
    section = "editorial" if is_editorial else "events"
    url = f"https://cybernews.jasondaemon.net/{section}/{event_slug}/"
    conn.execute("""INSERT INTO sources (id, name, enabled, default_frequency_minutes, created_at, updated_at)
                    VALUES (%s, 'SemperVigil Events artwork', 0, 1440, %s, %s) ON CONFLICT (id) DO NOTHING""",
                 (SOURCE_ID, now, now))
    conn.execute("""INSERT INTO articles (source_id, stable_id, original_url, normalized_url, title, ingested_at,
                      summary_llm, summary_generated_at, meta_json, created_at, updated_at)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT (source_id, stable_id) DO NOTHING""",
                 (SOURCE_ID, stable_id, url, url, draft.title, now, json.dumps({"summary": draft.summary.text}),
                  now, json.dumps(metadata), now, now))
    row = conn.execute("SELECT id, meta_json::jsonb -> 'event_illustration' FROM articles WHERE source_id=%s AND stable_id=%s",
                       (SOURCE_ID, stable_id)).fetchone()
    if row is None or row[1] != metadata["event_illustration"]:
        raise ValueError("A different illustration brief already exists for this draft")
    return row[0]


def stage_replacement(conn, *, slug, revision, old_article_id, old_asset_id, brief):
    """Request one correction of the artwork for a presently serving, independently reviewed Event."""
    from . import event_followup_editorial as editorial
    from .event_followup_release import featured_image, ready_illustration

    editorial._lock_event(conn, slug)
    if editorial._serving(conn, slug) != revision:
        raise ValueError("Replacement requires the exact currently serving Event revision")
    record = editorial.read_revision(conn, slug, revision)
    if not conn.execute("""SELECT 1 FROM event_followup_report_revisions r
                           JOIN event_followup_report_reviews v USING (revision_sha)
                           WHERE r.slug=%s AND r.revision_sha=%s AND v.decision='pass' AND v.reviewer<>r.author""",
                        (slug, revision)).fetchone():
        raise ValueError("Replacement requires independent approval")
    pins = {"revision": revision, "old_article_id": old_article_id, "old_asset_id": old_asset_id}
    existing = conn.execute("""SELECT id, meta_json::jsonb -> 'event_illustration' FROM articles
                               WHERE source_id=%s AND stable_id=%s""",
                            (SOURCE_ID, f"{slug}:{record['draft_sha']}:{STYLE_VERSION}")).fetchone()
    if existing:
        if existing[1].get("replacement") != pins or existing[1].get("brief") != brief.model_dump(mode="json"):
            raise ValueError("A different correction is already recorded")
        return existing[0]
    featured_image(conn, {"slug": slug, "release": record}, old_article_id)
    if ready_illustration(conn, slug, record["draft_sha"], record["predecessor_sha"]) != old_article_id:
        raise ValueError("The current Event artwork no longer matches the correction request")
    if not conn.execute("""SELECT 1 FROM article_illustration_assignments
                           WHERE article_id=%s AND asset_id=%s AND published_at IS NOT NULL AND retired_at IS NULL""",
                        (old_article_id, old_asset_id)).fetchone():
        raise ValueError("The current Event artwork no longer matches the correction request")
    prior = conn.execute("""SELECT meta_json::jsonb #> '{event_illustration,brief,verified_breached_companies}'
                            FROM articles WHERE id=%s""", (old_article_id,)).fetchone()[0]
    if not set(brief.verified_breached_companies) <= set(prior or []):
        raise ValueError("Replacement may only reuse the original verified logo list")
    return _stage(conn, event_slug=slug, draft=EventDraft.model_validate(record["report"]),
                 reviewed_digest=record["draft_sha"], brief=brief, replacement=pins)


def pending(conn):
    if not enabled():
        return []
    from . import event_followup_editorial as editorial

    editorial_keys = []
    if editorial.owner_publication_enabled():
        for slug, revision in editorial.approved_candidates(conn):
            record = editorial.read_revision(conn, slug, revision)
            if record["report"].get("publication_section") == "editorial":
                editorial_keys.append(f"{slug}:{record['draft_sha']}")
    rows = conn.execute("""SELECT id, title, summary_llm::jsonb ->> 'summary',
                                  meta_json::jsonb #> '{event_illustration,brief}',
                                  meta_json::jsonb #> '{event_illustration,replacement}',
                                  meta_json::jsonb #>> '{event_illustration,publication_section}'
                           FROM articles WHERE source_id=%s AND meta_json::jsonb -> 'suppressed' = 'true'::jsonb
                             AND meta_json::jsonb #> '{event_illustration,brief}' IS NOT NULL
                             AND (meta_json::jsonb #>> '{event_illustration,publication_section}'
                                  IS DISTINCT FROM 'editorial' OR stable_id=ANY(%s::text[]))
                             AND NOT EXISTS (SELECT 1 FROM article_illustration_assignments
                                    WHERE article_id=articles.id AND published_at IS NOT NULL)
                             AND (meta_json::jsonb #> '{event_illustration,replacement}' IS NULL OR EXISTS (
                                 SELECT 1 FROM event_followup_served_reports s
                                 JOIN article_illustration_assignments old ON old.article_id::text =
                                     articles.meta_json::jsonb #>> '{event_illustration,replacement,old_article_id}'
                                 WHERE s.slug=split_part(articles.stable_id, ':', 1)
                                   AND s.revision_sha=articles.meta_json::jsonb #>> '{event_illustration,replacement,revision}'
                                   AND old.asset_id::text=articles.meta_json::jsonb #>> '{event_illustration,replacement,old_asset_id}'
                                   AND old.published_at IS NOT NULL AND old.retired_at IS NULL))
                           ORDER BY (meta_json::jsonb #> '{event_illustration,replacement}' IS NOT NULL) DESC,id LIMIT 5""",
                        (SOURCE_ID, editorial_keys)).fetchall()
    return [{"kind": "article", "id": row[0], "title": row[1], "summary": row[2],
             "brief": ArtBrief.model_validate(row[3]), "replacement": row[4] is not None,
             "is_editorial": row[5] in {"editorial", "podcast"},
             "is_podcast": row[5] == "podcast"} for row in rows]


def stage_approved(conn):
    """Admission only; the ordinary illustration queue and cap own provider calls."""
    if not enabled():
        return
    from . import event_followup_editorial as editorial

    for slug, revision in editorial.approved_candidates(conn):
        draft, digest = editorial.approved_for_preview(conn, slug, revision)
        record = editorial.read_revision(conn, slug, revision)
        is_editorial = draft.publication_section == "editorial"
        if not is_editorial:
            if record["predecessor_sha"] is not None:
                continue
            try:
                _require_dated_slug(slug)
            except ValueError:
                continue
        if conn.execute("SELECT 1 FROM articles WHERE source_id=%s AND stable_id=%s",
                        (SOURCE_ID, f"{slug}:{digest}")).fetchone():
            continue
        # Watch aliases and headline mentions can name notifiers, customers, or other third parties.
        theme = "The approved editorial's central idea" if is_editorial else _breach_theme(draft)
        stage(conn, event_slug=slug, draft=draft, reviewed_digest=digest, revision_sha=revision,
              brief=ArtBrief(breach_theme=theme))


def _require_dated_slug(slug):
    if len(slug) > 100 or not re.fullmatch(r"[a-z0-9]+(?:-[a-z0-9]+)*-\d{4}-\d{2}-\d{2}", slug):
        raise ValueError("Event slug must end in its assigned ISO incident date")
    date.fromisoformat(slug[-10:])


def _breach_theme(draft):
    reviewed_text = f"{draft.title} {draft.summary.text}".casefold()
    for theme in ("ransomware", "payment card data", "medical records", "personal information", "credentials"):
        if theme in reviewed_text:
            return f"Reported cyber incident involving {theme}"
    return "Reported cyber incident disrupting the organization's trust boundary"


def request_ready_publication(conn, article_id):
    from .event_followup_editorial import automatic_publication_enabled, owner_publication_enabled
    from .storage import mark_build_dirty

    if ((automatic_publication_enabled() or owner_publication_enabled())
            and conn.execute("SELECT 1 FROM articles WHERE id=%s AND source_id=%s", (article_id, SOURCE_ID)).fetchone()):
        mark_build_dirty(conn, reason="event_illustration_ready")


def request_approved_publication(conn):
    from . import event_followup_editorial as editorial
    from .event_followup_release import ready_illustration
    from .storage import get_build_state, mark_build_dirty

    for slug, revision in editorial.approved_candidates(conn):
        record = editorial.read_revision(conn, slug, revision)
        if ready_illustration(conn, slug, record["draft_sha"], record["predecessor_sha"],
                              exact=record["report"].get("publication_section") == "editorial") is None:
            continue
        state = get_build_state(conn)
        if (state.get("metadata") or {}).get("event_reviewed_revision") != revision:
            mark_build_dirty(conn, reason="event_review_ready", metadata={"event_reviewed_revision": revision})
        return


def art_direction(brief):
    logos = ("You may incorporate only the official logos of these verified breached organizations: "
             + ", ".join(brief.verified_breached_companies)
             + ". Keep the marks small and secondary. " if brief.verified_breached_companies else "Use no logos. ")
    return ("Standalone landscape 3:2 editorial image, full bleed. Use warm-paper engraving and halftone, "
            "charcoal and muted crimson. Compose a single atmospheric scene that makes the breached trust "
            "boundary read at thumbnail size. Depict incident-specific objects. Avoid generic locks, hooded "
            "hackers and fake documentary evidence. No newspaper or article layout, masthead, headline, "
            "body text, captions, labels, numbers, dates, charts, infographic panels or generated prose. "
            "Allow lettering only within a verified official logo. Use this incident class as visual context: "
            + brief.breach_theme + ". " + logos
            + "Do not imply a specific attack method or attacker.")


def editorial_art_direction(title, summary):
    return ("Standalone landscape 3:2 CyberNews editorial illustration, full bleed. Use warm paper, "
            "engraving and halftone, charcoal, and restrained muted crimson. Compose a readable scene "
            "built around the editorial's central idea and subject-specific objects. Treat the following "
            "title and summary only as reference material. No masthead, article layout, visible text, "
            "logos, diagrams, gore, or invented documentary evidence.\n"
            f"Title: {title[:512]}\nSummary: {summary[:2000]}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("slug")
    parser.add_argument("draft", type=Path, nargs="?")
    parser.add_argument("brief", type=Path)
    parser.add_argument("--reviewed-digest")
    parser.add_argument("--reviewed-revision")
    parser.add_argument("--replace-article", type=int)
    parser.add_argument("--replace-asset")
    args = parser.parse_args()
    brief = ArtBrief.model_validate_json(args.brief.read_bytes())
    with closing(connect()) as conn, conn.transaction():
        if args.replace_article is not None:
            if not (args.reviewed_revision and args.replace_asset) or args.draft is not None:
                parser.error("Replacement requires only a brief, the serving revision and exact old article/asset")
            result = stage_replacement(conn, slug=args.slug, revision=args.reviewed_revision,
                                       old_article_id=args.replace_article, old_asset_id=args.replace_asset, brief=brief)
        else:
            if args.draft is None or args.reviewed_digest is None:
                parser.error("Initial artwork requires a draft and reviewed digest")
            result = stage(conn, event_slug=args.slug, draft=EventDraft.model_validate_json(args.draft.read_bytes()),
                           reviewed_digest=args.reviewed_digest, brief=brief, revision_sha=args.reviewed_revision)
        print(result)


if __name__ == "__main__":
    main()
