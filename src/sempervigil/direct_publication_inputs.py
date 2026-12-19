"""Capture the current public inventory without rendering or reading a Hugo release."""

from argparse import ArgumentParser
from contextlib import closing
from hashlib import sha256
import json
from pathlib import Path
import re
import sys

from . import breach_reports, event_followup_editorial as editorial
from .beta_catalog_proof import PRISM, PRISM_HERO, PRISM_PACKET, _read, _write
from .event_attention import connect
from .event_followup_activation import _packets
from .event_followup_release import featured_image, prepare, project_order, ready_illustration


def _artwork(public, url):
    match = re.fullmatch(r"illustrations/([1-9][0-9]{0,17})/hero\.webp", url)
    if not match:
        raise ValueError("Unexpected report artwork URL")
    directory = public / "illustrations" / match[1]
    receipt_path = directory / "ready.json"
    before = _read(receipt_path)
    receipt = json.loads(before)
    body = _read(directory / "hero.webp")
    digest = sha256(body).hexdigest()
    if (receipt.get("status"), receipt.get("sha256"), receipt.get("bytes")) != ("ready", digest, len(body)):
        raise ValueError("Report artwork does not match the ready receipt")
    if _read(receipt_path) != before:
        raise ValueError("Report artwork changed during capture")
    return int(match[1]), digest


def stage_approved_successors(conn, public, activated_at):
    """Prepare reviewed successors under the existing report locks for a private render."""
    candidates = sorted(editorial.approved_candidates(conn, publication_due=True, as_of=activated_at))
    if len({slug for slug, _ in candidates}) != len(candidates):
        raise ValueError("Multiple approved successors for one report")
    packets = {}
    for slug, revision in candidates:
        packet = prepare(conn, slug, revision)
        release = packet["release"]
        is_editorial = packet["report"].get("publication_section") == "editorial"
        article_id = ready_illustration(conn, slug, release["draft_sha"],
                                        release["predecessor_sha"], exact=is_editorial)
        if article_id is None:
            continue
        image = featured_image(conn, packet, article_id)
        _, digest = _artwork(public, image["url"])
        release["first_published_at"] = release["first_published_at"] or activated_at.isoformat()
        if release["change_kind"] in {"material", "correction"}:
            release["last_material_update_at"] = activated_at.isoformat()
        release["lead_on_activation"] = False
        packet["image"] = image
        packets[slug] = (packet, digest)
    return packets

def capture(conn, source, public, destination, *, successors=None, served_packets=None):
    """Export the serving inventory and, when supplied, its reviewed successors."""
    successors = successors or {}
    served_packets = served_packets or {}
    if not breach_reports.enabled():
        raise ValueError("Breach Reports are disabled")
    inventory = dict(conn.execute(
        "SELECT slug, revision_sha FROM event_followup_served_reports ORDER BY slug"
    ).fetchall())
    packets = {packet["slug"]: (packet, body)
               for _, packet, body in _packets(source, include_bytes=True)
               if inventory.get(packet["slug"]) == packet["release"]["revision_sha"]}
    for slug, revision in inventory.items():
        if (packet := served_packets.get(slug)) and packet["release"]["revision_sha"] == revision:
            packets[slug] = packet, json.dumps(packet, sort_keys=True, ensure_ascii=False).encode()
    if packets.keys() | successors.keys() != inventory.keys() | successors.keys():
        raise ValueError("The source is missing an exact serving report packet")
    packet_dir = destination / "packets"
    packet_dir.mkdir()
    artwork = {}
    for slug, revision in inventory.items():
        if slug in successors:
            continue
        packet, body = packets[slug]
        release = packet["release"]
        saved = editorial.read_revision(conn, slug, revision)
        if (saved["report"] != packet["report"]
                or any(release[key] != saved[key] for key in ("draft_sha", "predecessor_sha", "change_kind"))):
            raise ValueError("The serving report packet does not match the database")
        ordering = dict(release)
        project_order(conn, packet)
        if release != ordering or not release["first_published_at"]:
            raise ValueError("The serving report dates changed during capture")
        image = packet["image"]
        article_id, digest = _artwork(public, image["url"])
        if image != featured_image(conn, packet, article_id):
            raise ValueError("The serving artwork is no longer assigned")
        artwork["/" + image["url"]] = digest
        _write(packet_dir / f"{slug}.json", body)

    for slug, (packet, digest) in successors.items():
        inventory[slug] = packet["release"]["revision_sha"]
        artwork["/" + packet["image"]["url"]] = digest
        _write(packet_dir / f"{slug}.json", json.dumps(packet, sort_keys=True, ensure_ascii=False).encode())

    legacy = _read(source / "assets" / "editorial-events" / "prism.json")
    prism_url = f"events-art/{PRISM}.webp"
    if (sha256(legacy).hexdigest() != PRISM_PACKET
            or sha256(_read(source / "static" / prism_url)).hexdigest() != PRISM_HERO
            or PRISM in inventory):
        raise ValueError("The historical Prism publication differs from the approved copy")
    _write(packet_dir / "prism.json", legacy)
    artwork["/" + prism_url] = PRISM_HERO
    prism = json.loads(legacy)
    row = {"url": f"/events/{PRISM}/", "source": "SemperVigil Events", "published_at_iso": "",
           "image": prism["image"], "title": prism["report"]["title"],
           "summary": prism["report"]["summary"]["text"]}
    from .content_topics import saved_topics

    topic_map = {}
    for slug, (packet, _) in (packets | successors).items():
        if slug not in inventory:
            continue
        report = packet["report"]
        topics = saved_topics(conn, "report", slug, report["title"], report["summary"]["text"])
        if topics is not None:
            topic_map[slug] = topics
    _write(destination / "report-topics.json", json.dumps(topic_map, sort_keys=True).encode())
    breach_reports.prepare_site(conn, destination)
    for name, value in (("served-inventory", inventory), ("artwork.json", artwork),
                        ("legacy-map", {PRISM: "prism"}), ("legacy-sections.json", {"events": [row]})):
        _write(destination / name, json.dumps(value, sort_keys=True).encode())
    return len(inventory)


def main():
    parser = ArgumentParser(description=__doc__)
    for option in ("source", "public", "destination"):
        parser.add_argument("--" + option, required=True, type=Path)
    args = parser.parse_args()
    destination = args.destination.resolve()
    if any(destination.is_relative_to(path.resolve()) for path in (args.source, args.public)):
        parser.error("Use a new private directory outside the source and public roots")
    destination.mkdir(mode=0o700)
    with closing(connect()) as conn, conn.transaction():
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        reports = capture(conn, args.source, args.public, destination)
    print(json.dumps({"serving_reports": reports}))


if __name__ == "__main__":
    sys.exit(main())
