"""Bridge reviewed Event packets to the ordinary builder's locked release switch."""

from contextlib import closing
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import sys

from . import event_followup_editorial as editorial
from .event_attention import connect
from .event_followup_release import (
    featured_image, prepare, prepare_ready_reports, project_order, reconcile, refresh_served_illustration,
    replacement_target, retire_replaced_illustration, verify_rendered,
)
from .release_switch import atomic_switch
from .utils import atomic_write_json


def _read(path, limit):
    if path.is_symlink() or not path.is_file():
        raise ValueError("Invalid Event release input")
    with path.open("rb") as stream:
        content = stream.read(limit + 1)
    if len(content) > limit:
        raise ValueError("Event release input exceeds the configured limit")
    return content


def _link(release):
    return f"releases/{release.name}"


def _release_path(current, target):
    if not re.fullmatch(r"releases/[0-9]{14}", target):
        raise ValueError("Invalid Event release target")
    release = current.parent / target
    if release.is_symlink() or not release.is_dir():
        raise ValueError("Event release target unavailable")
    return release


def _event_html(release, slug, section="events"):
    if not re.fullmatch(r"[a-z0-9]+(?:-[a-z0-9]+)*", slug) or len(slug) > 100:
        raise ValueError("Invalid Event release slug")
    if section not in {"events", "editorial"}:
        raise ValueError("Invalid editorial release section")
    path = release / section / slug / "index.html"
    if path.parent.is_symlink() or path.parent.parent.is_symlink():
        raise ValueError("Invalid Event release page")
    return _read(path, 16 * 1024 * 1024)


def _packets(source, *, include_bytes=False):
    assets = source / "assets" / "editorial-events"
    if assets.is_symlink() or not assets.is_dir():
        raise ValueError("Event release assets unavailable")
    for path in sorted(assets.glob("*.json")):
        body = _read(path, 8 * 1024 * 1024)
        packet = json.loads(body)
        if "release" not in packet:  # Existing static editorial report.
            continue
        if path.stem != packet["slug"]:
            raise ValueError("Event release asset does not match its slug")
        yield (path, packet, body) if include_bytes else (path, packet)


def refresh_order(conn, source):
    """After recovery, use the current verified dates as ordinary render inputs."""
    for path, packet in _packets(source):
        previous = dict(packet["release"])
        project_order(conn, packet)
        if refresh_served_illustration(conn, packet) or previous != packet["release"]:
            atomic_write_json(path, packet)


def dirty_snapshot(conn):
    row = conn.execute("SELECT value FROM settings WHERE key='build_site.state'").fetchone()
    return row[0] if row else None


def acknowledge_build(conn, snapshot, *, finished_at, build_job_id):
    """Clear only the build request read before feed or Event snapshots were prepared."""
    try:
        state = json.loads(snapshot) if snapshot is not None else {}
    except (TypeError, ValueError):
        state = {}
    if not isinstance(state, dict):
        state = {}
    state.update(dirty=False, requested_at=None, last_built_at=finished_at,
                 last_build_job_id=build_job_id, reasons=[], metadata={})
    payload = json.dumps(state, sort_keys=True)
    if snapshot is None:
        conn.execute("""INSERT INTO settings (key,value,updated_at) VALUES ('build_site.state',%s,%s)
                        ON CONFLICT (key) DO NOTHING""", (payload, finished_at))
    else:
        conn.execute("""UPDATE settings SET value=%s,updated_at=%s
                        WHERE key='build_site.state' AND value=%s""", (payload, finished_at, snapshot))
    conn.commit()


def recover(conn, current, journal):
    """Settle an interrupted switch using the active link and exact rendered bytes."""
    if not journal.exists() and not journal.is_symlink():
        return
    receipt = json.loads(_read(journal, 1024 * 1024))
    target = os.readlink(current)
    if target != receipt["release"]:
        if target != receipt["previous"]:
            raise ValueError("Active release changed during Event recovery")
        journal.unlink()
        return
    release = _release_path(current, target)
    activated_at = datetime.fromtimestamp(current.lstat().st_mtime, timezone.utc)
    with conn.transaction():
        for entry in receipt["changes"]:
            slug, revision = entry["slug"], entry["revision_sha"]
            record = editorial.read_revision(conn, slug, revision)
            packet = {"slug": slug, "report": record["report"], "release": record, "image": entry.get("image")}
            manifest_id = f"{release.name}:{entry['html_sha256']}"
            section = record["report"].get("publication_section") or "events"
            reconcile(conn, packet, rendered_html=_event_html(release, slug, section), manifest_id=manifest_id,
                      activated_at=activated_at, expected_html_sha=entry["html_sha256"])
        for entry in receipt.get("artwork", []):
            slug, revision = entry["slug"], entry["revision_sha"]
            editorial._lock_event(conn, slug)
            if editorial._serving(conn, slug) != revision:
                raise ValueError("The Event artwork correction no longer matches the serving revision")
            packet = {"slug": slug, "release": editorial.read_revision(conn, slug, revision), "image": entry["image"]}
            if verify_rendered(packet, _event_html(release, slug)) != entry["html_sha256"]:
                raise ValueError("Serving artwork does not match the Event activation receipt")
            if entry["image"] != featured_image(conn, packet, entry["article_id"]):
                raise ValueError("Serving artwork is no longer ready")
            target = replacement_target(conn, packet, entry["article_id"])
            if target is None:
                raise ValueError("The Event artwork retirement target is missing")
            retire_replaced_illustration(conn, target)
    journal.unlink()


def activate(conn, source, release, current, journal):
    """Validate reviewed Hugo input and hold Event locks through the atomic switch."""
    if release != _release_path(current, _link(release)) or os.readlink(current) == _link(release):
        raise ValueError("Invalid candidate Event release")
    if journal.exists() or journal.is_symlink():
        raise ValueError("An Event release must be recovered before activation")
    changes = []
    artwork = []
    seen = set()
    accepted = {} if os.getenv("SV_BETA_PRIVATE_PROOF") == "1" else None
    with conn.transaction():
        for _, packet, packet_bytes in _packets(source, include_bytes=True):
            slug, revision = packet["slug"], packet["release"]["revision_sha"]
            seen.add(slug)
            editorial._lock_event(conn, slug)
            change = editorial._serving(conn, slug) != revision
            section = packet["report"].get("publication_section") or "events"
            if (change and (editorial.automatic_publication_enabled() or section == "editorial")
                    and (slug, revision) not in editorial.approved_candidates(conn)):
                raise ValueError("The staged Event has no unique approved successor")
            if not change:
                record = editorial.read_revision(conn, slug, revision)
                expected_report, expected_release = record["report"], record
            else:
                approved = prepare(conn, slug, revision)
                expected_report, expected_release = approved["report"], approved["release"]
            if (packet["report"] != expected_report
                    or any(packet["release"][key] != expected_release[key]
                           for key in ("revision_sha", "draft_sha", "predecessor_sha", "change_kind"))):
                raise ValueError("Hugo Event packet does not match its saved revision")
            ordering = dict(packet["release"])
            project_order(conn, packet)
            if ordering != packet["release"]:
                raise ValueError("The candidate's Event ordering changed during the build")
            if os.getenv("SV_ENV") == "prod" or (section == "editorial" and change):
                image = packet.get("image") or {}
                match = re.fullmatch(r"illustrations/([1-9][0-9]{0,17})/hero\.webp", image.get("url", ""))
                if not match or image != featured_image(conn, packet, int(match[1])):
                    raise ValueError("The production Event requires its ready featured illustration")
            digest = verify_rendered(packet, _event_html(release, slug, section))
            if accepted is not None:
                accepted[slug] = (packet_bytes, packet, digest)
            if change:
                changes.append({"slug": slug, "revision_sha": revision, "html_sha256": digest, "image": packet.get("image")})
            elif (os.getenv("SV_ENV") == "prod"
                  and replacement_target(conn, packet, int(match[1]), pending_only=True)):
                artwork.append({"slug": slug, "revision_sha": revision, "html_sha256": digest,
                                "image": image, "article_id": int(match[1])})
        served = {row[0] for row in conn.execute("SELECT slug FROM event_followup_served_reports").fetchall()}
        if not served <= seen:
            raise ValueError("The candidate omits a serving Event report")
        if accepted is not None:
            from .beta_catalog_proof import capture

            try:
                capture(source, release, journal.parent, accepted)
            except (OSError, ValueError, KeyError, TypeError) as error:
                print(f"Private beta catalog proof capture failed ({type(error).__name__}): {error}",
                      file=sys.stderr)
        atomic_write_json(journal, {"release": _link(release), "previous": os.readlink(current),
                                    "changes": changes, "artwork": artwork})
        if os.getenv("SV_EVENT_ACTIVATION_CHECK", "0") == "1":
            from .event_activation import activate_release

            activate_release(release, current)
        else:
            atomic_switch(release, current)
    recover(conn, current, journal)


def main():
    from argparse import ArgumentParser

    parser = ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("activate", "recover"))
    parser.add_argument("source", type=Path)
    parser.add_argument("release", type=Path)
    parser.add_argument("current", type=Path)
    parser.add_argument("journal", type=Path)
    args = parser.parse_args()
    if not editorial.enabled():
        parser.error("DEV Event editorial is disabled")
    if not args.journal.parent.is_dir() or args.journal.parent.is_relative_to(args.current.parent):
        parser.error("The Event journal must use existing private build storage")
    try:
        with closing(connect()) as conn:
            if args.action == "recover":
                recover(conn, args.current, args.journal)
                from . import breach_reports

                if breach_reports.enabled():
                    breach_reports.prepare_site(conn, args.source)
                prepare_ready_reports(conn, args.source)
                refresh_order(conn, args.source)
            else:
                activate(conn, args.source, args.release, args.current, args.journal)
    except Exception as exc:
        print(f"Event release {args.action} failed ({type(exc).__name__}).", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
