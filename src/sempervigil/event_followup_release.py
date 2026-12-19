"""Prepare and reconcile a single reviewed Event for the ordinary site publisher."""

from contextlib import closing
from hashlib import sha256
from html.parser import HTMLParser
import json
import os
from pathlib import Path
import re
from urllib.parse import urlsplit

from . import event_followup_editorial as editorial
from .event_attention import connect
from .utils import atomic_write_json


def _canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()


def prepare(conn, slug, revision_sha):
    """Create a release packet with only reader-facing material and revision metadata."""
    draft, draft_sha = editorial.approved_for_preview(conn, slug, revision_sha)
    if draft.publication_section == "editorial" and (slug, revision_sha) not in editorial.approved_candidates(conn, publication_due=True):
        raise ValueError("No current owner approval for that Editorial revision")
    record = editorial.read_revision(conn, slug, revision_sha)
    packet = {
        "slug": slug,
        "report": draft.model_dump(mode="json", exclude_none=True),
        "release": {
            "revision_sha": revision_sha,
            "draft_sha": draft_sha,
            "predecessor_sha": record["predecessor_sha"],
            "change_kind": record["change_kind"],
        },
    }
    project_order(conn, packet)
    return packet


def project_order(conn, packet):
    """Carry verified dates and identify a candidate that would lead upon activation."""
    row = conn.execute("""SELECT revision_sha, first_published_at, last_material_update_at
                           FROM event_followup_served_reports WHERE slug=%s""", (packet["slug"],)).fetchone()
    release = packet["release"]
    release["first_published_at"] = row[1].isoformat() if row else None
    release["last_material_update_at"] = row[2].isoformat() if row and row[2] else None
    release["lead_on_activation"] = (not row or row[0] != release["revision_sha"]) and release["change_kind"] in {
        "initial", "material", "correction",
    }


def featured_image(conn, packet, article_id):
    from .event_illustration import SOURCE_ID, STYLE_VERSION

    row = conn.execute("""SELECT i.file_path, i.alt_text, a.stable_id,
                                  a.meta_json::jsonb #> '{event_illustration,replacement}' FROM articles a
                           JOIN article_illustration_assignments x ON x.article_id=a.id
                           JOIN illustration_assets i ON i.id=x.asset_id
                           WHERE a.id=%s AND a.source_id=%s AND x.published_at IS NOT NULL
                             AND x.retired_at IS NULL""", (article_id, SOURCE_ID)).fetchone()
    release = packet["release"]
    expected_url = f"illustrations/{article_id}/hero.webp"
    if row is None or row[0] != expected_url or not row[1].strip() or not row[2].startswith(packet["slug"] + ":"):
        raise ValueError("The Event has no matching ready featured illustration")
    exact = f"{packet['slug']}:{release['draft_sha']}"
    if row[2] == exact + ":" + STYLE_VERSION:
        if not row[3] or row[3]["revision"] != release["revision_sha"]:
            raise ValueError("Replacement artwork does not match the reviewed revision")
    elif row[2] != exact and (release["predecessor_sha"] is None
                              or packet.get("report", {}).get("publication_section") == "editorial"):
        raise ValueError("The Event has no matching ready featured illustration")
    return {"url": row[0], "alt": row[1]}


def ready_illustration(conn, slug, draft_sha, predecessor, *, exact=False):
    from .event_illustration import SOURCE_ID

    row = conn.execute("""SELECT a.id FROM articles a JOIN article_illustration_assignments x ON x.article_id=a.id
                           WHERE a.source_id=%s AND x.published_at IS NOT NULL AND x.retired_at IS NULL
                           AND (a.stable_id=%s OR (%s::text IS NOT NULL AND split_part(a.stable_id,':',1)=%s))
                           ORDER BY (a.stable_id=%s) DESC,a.id ASC LIMIT 1""",
                       (SOURCE_ID, f"{slug}:{draft_sha}", None if exact else predecessor, slug,
                        f"{slug}:{draft_sha}")).fetchone()
    return row[0] if row else None


def refresh_served_illustration(conn, packet):
    from .event_illustration import SOURCE_ID, STYLE_VERSION

    release = packet["release"]
    row = conn.execute("""SELECT a.id FROM articles a
                           JOIN article_illustration_assignments x ON x.article_id=a.id
                           JOIN event_followup_served_reports s ON s.slug=%s AND s.revision_sha=%s
                           WHERE a.source_id=%s AND a.stable_id=%s AND x.published_at IS NOT NULL
                             AND x.retired_at IS NULL""",
                       (packet["slug"], release["revision_sha"], SOURCE_ID,
                        f"{packet['slug']}:{release['draft_sha']}:{STYLE_VERSION}")).fetchone()
    if row is None:
        return False
    image = featured_image(conn, packet, row[0])
    if packet.get("image") == image:
        return False
    packet["image"] = image
    return True


def replacement_target(conn, packet, new_article_id, *, pending_only=False):
    """Read the retirement target from the pinned ready assignment, not the public packet."""
    from .event_illustration import SOURCE_ID

    row = conn.execute("""SELECT meta_json::jsonb #> '{event_illustration,replacement}'
                           FROM articles WHERE id=%s AND source_id=%s""", (new_article_id, SOURCE_ID)).fetchone()
    if not row or not row[0] or row[0]["revision"] != packet["release"]["revision_sha"]:
        return None
    target = row[0]
    if pending_only and not conn.execute("""SELECT 1 FROM article_illustration_assignments
                    WHERE article_id=%s AND asset_id=%s AND published_at IS NOT NULL AND retired_at IS NULL""",
                    (target["old_article_id"], target["old_asset_id"])).fetchone():
        return None
    return target


def retire_replaced_illustration(conn, replacement):
    conn.execute("""UPDATE article_illustration_assignments SET retired_at=now()
                     WHERE article_id=%s AND asset_id=%s AND published_at IS NOT NULL AND retired_at IS NULL""",
                 (replacement["old_article_id"], replacement["old_asset_id"]))


def _hugo_page(packet):
    slug = packet["slug"]
    section = packet["report"].get("publication_section") or "events"
    return {"title": packet["report"]["title"], "report_key": slug,
            "url": f"/{section}/{slug}/", "outputs": ["HTML"]}


def prepare_ready_reports(conn, source):
    """Render approved, illustrated successors under the ordinary Hugo build lock."""
    for slug, revision in editorial.approved_candidates(conn, publication_due=True):
        packet = prepare(conn, slug, revision)
        release = packet["release"]
        article_id = ready_illustration(conn, slug, release["draft_sha"], release["predecessor_sha"],
                                        exact=packet["report"].get("publication_section") == "editorial")
        if article_id is None:
            continue
        packet["image"] = featured_image(conn, packet, article_id)
        atomic_write_json(source / "assets" / "editorial-events" / f"{slug}.json", packet)
        atomic_write_json(source / "content" / "event-reports" / f"{slug}.md", _hugo_page(packet))


def verify_rendered(packet, rendered_html):
    """The publisher must verify both markers in the candidate’s actual Event detail bytes."""
    expected = {
        "event-editorial-revision": packet["release"]["revision_sha"],
        "event-editorial-draft": packet["release"]["draft_sha"],
    }
    if any(not re.fullmatch(r"[0-9a-f]{64}", digest) for digest in expected.values()):
        raise ValueError("Invalid Event release digest")
    if packet.get("report", {}).get("publication_section") == "editorial":
        expected["author"] = packet["report"]["public_byline"]

    class ReleaseMarkers(HTMLParser):
        def handle_starttag(self, tag, attrs):
            if tag == "img" and packet.get("image"):
                attributes = dict(attrs)
                url = urlsplit(attributes.get("src") or "")
                if (not url.netloc and not url.scheme and url.path.endswith("/" + packet["image"]["url"])
                        and attributes.get("alt") == packet["image"]["alt"]):
                    images.append(url.path)
            if tag != "meta":
                return
            names = [value for attr, value in attrs if attr == "name"]
            contents = [value for attr, value in attrs if attr == "content"]
            for name in names:
                if name in expected:
                    observed[name].append(contents[0] if len(names) == len(contents) == 1 else None)

    observed = {name: [] for name in expected}
    images = []
    parser = ReleaseMarkers()
    parser.feed(rendered_html.decode("utf-8"))
    parser.close()
    if observed != {name: [digest] for name, digest in expected.items()}:
        raise ValueError("Rendered Event revision does not match the reviewed packet")
    if packet.get("image") and len(images) != 1:
        raise ValueError("Rendered Event does not contain its featured illustration")
    return sha256(rendered_html).hexdigest()


def reconcile(conn, packet, *, rendered_html, manifest_id, activated_at, expected_html_sha):
    """Reconcile from a verified active manifest, never from a staged release."""
    if verify_rendered(packet, rendered_html) != expected_html_sha:
        raise ValueError("Serving Event bytes do not match its active manifest")
    slug, revision = packet["slug"], packet["release"]["revision_sha"]
    record = editorial.read_revision(conn, slug, revision)
    if (packet["release"]["draft_sha"] != record["draft_sha"]
            or packet["report"] != record["report"]
            or packet["release"]["predecessor_sha"] != record["predecessor_sha"]
            or packet["release"]["change_kind"] != record["change_kind"]):
        raise ValueError("Serving Event packet does not match the editorial record")
    editorial.record_verified_activation(conn, slug=slug, revision_sha=revision,
                                         manifest_id=manifest_id, activated_at=activated_at)


def _write_new(path, data):
    with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb") as out:
        out.write(_canonical(data) + b"\n")


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("slug")
    parser.add_argument("revision_sha")
    parser.add_argument("output", type=Path, help="New private staging file, outside the active release")
    parser.add_argument("--content-output", type=Path, help="Optional private Hugo page staging file")
    parser.add_argument("--illustration-article-id", type=int)
    args = parser.parse_args()
    with closing(connect()) as conn, conn.transaction():
        packet = prepare(conn, args.slug, args.revision_sha)
        if args.illustration_article_id is not None:
            packet["image"] = featured_image(conn, packet, args.illustration_article_id)
        _write_new(args.output, packet)
        if args.content_output:
            _write_new(args.content_output, _hugo_page(packet))
