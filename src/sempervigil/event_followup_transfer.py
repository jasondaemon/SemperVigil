"""Transfer one exact independently approved initial Event through an operator-held file."""

import argparse
from contextlib import closing
from datetime import datetime
from hashlib import sha256
import json
import os
from pathlib import Path

from . import event_followup, event_followup_editorial as editorial
from .event_attention import connect
from .event_dev_preview import EventDraft, draft_digest
from .event_followup_release import _write_new


def _evidence(conn, *, source, key, digest):
    return conn.execute("""SELECT 1 FROM breach_observations o JOIN breach_notices n ON n.id=o.notice_id
                           WHERE n.source_id=%s AND n.authority_record_key=%s AND o.version_sha256=%s
                           LIMIT 1""", (source, key, digest)).fetchone()


def _watch(conn, slug):
    row = conn.execute("""SELECT title, organization_terms, incident_terms, active FROM event_followup_watch
                           WHERE slug=%s""", (slug,)).fetchone()
    return dict(zip(("title", "organizations", "incidents", "active"), row)) if row else None


def export_review(conn, slug, revision, evidence):
    draft, digest = editorial.approved_for_preview(conn, slug, revision)
    record = editorial.read_revision(conn, slug, revision)
    if record["change_kind"] != "initial" or not _evidence(conn, **evidence):
        raise ValueError("An initial revision and exact retained evidence are required")
    row = conn.execute("""SELECT r.author,v.reviewer,v.rationale,v.reviewed_at
                           FROM event_followup_report_revisions r JOIN event_followup_report_reviews v USING (revision_sha)
                           WHERE r.slug=%s AND r.revision_sha=%s AND v.decision='pass'""", (slug, revision)).fetchone()
    return {"schema": 1, "slug": slug, "watch": _watch(conn, slug), "evidence": evidence, "revision_sha": revision,
            "draft_sha": digest, "draft": draft.model_dump(mode="json", exclude_none=True),
            "author": row[0], "change_reason": record["change_reason"], "reviewer": row[1],
            "rationale": row[2], "reviewed_at": row[3].isoformat()}


def import_review(conn, packet, expected_revision, expected_draft):
    if (packet["schema"] != 1 or packet["revision_sha"] != expected_revision or packet["draft_sha"] != expected_draft
            or not _evidence(conn, **packet["evidence"])):
        raise ValueError("Reviewed transfer does not match the expected draft and retained evidence")
    reviewed_at = datetime.fromisoformat(packet["reviewed_at"])
    draft = EventDraft.model_validate(packet["draft"])
    if reviewed_at.utcoffset() is None or draft_digest(draft) != expected_draft:
        raise ValueError("Invalid reviewed draft or timestamp")
    slug = packet["slug"]
    watch = _watch(conn, slug)
    if watch is None:
        watch = packet["watch"]
        if not watch["active"]:
            raise ValueError("The reviewed Event watch is inactive")
        event_followup.register(conn, slug=slug, title=watch["title"], organizations=watch["organizations"],
                                incidents=watch["incidents"])
    elif watch != packet["watch"]:
        raise ValueError("The target Event watch differs from the reviewed transfer")
    conflicting = conn.execute("""SELECT 1 FROM event_followup_report_revisions
                                  WHERE slug=%s AND predecessor_sha IS NULL AND revision_sha<>%s LIMIT 1""",
                               (slug, expected_revision)).fetchone()
    if conflicting:
        raise ValueError("The target already has a different initial Event revision")
    revision = editorial.stage_draft(conn, slug=slug, predecessor=None, author=packet["author"], change_kind="initial",
                                     change_reason=packet["change_reason"], draft=draft)
    if revision != expected_revision:
        raise ValueError("Imported Event lineage does not match the reviewed transfer")
    review = conn.execute("""SELECT reviewer, decision, rationale, reviewed_at FROM event_followup_report_reviews
                             WHERE revision_sha=%s""", (revision,)).fetchone()
    if review is not None:
        if review != (packet["reviewer"], "pass", packet["rationale"], reviewed_at):
            raise ValueError("The target's editorial review differs from the reviewed transfer")
        return revision
    editorial.record_review(conn, slug=slug, revision_sha=revision, reviewer=packet["reviewer"], decision="pass",
                            rationale=packet["rationale"], reviewed_at=reviewed_at)
    return revision


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    export = sub.add_parser("export")
    export.add_argument("slug")
    export.add_argument("revision")
    export.add_argument("source")
    export.add_argument("key")
    export.add_argument("evidence_sha")
    export.add_argument("path", type=Path)
    load = sub.add_parser("import")
    load.add_argument("path", type=Path)
    load.add_argument("packet_sha")
    load.add_argument("revision")
    load.add_argument("draft_sha")
    args = parser.parse_args()
    expected_env = "dev" if args.action == "export" else "prod"
    if os.getenv("SV_ENV") != expected_env or not editorial.enabled():
        parser.error("Reviewed Event transfer requires the explicit environment gates")
    with closing(connect()) as conn, conn.transaction():
        if args.action == "export":
            packet = export_review(conn, args.slug, args.revision,
                                   {"source": args.source, "key": args.key, "digest": args.evidence_sha})
            _write_new(args.path, packet)
            print(sha256(args.path.read_bytes()).hexdigest())
        else:
            with args.path.open("rb") as stream:
                data = stream.read(8 * 1024 * 1024 + 1)
            if len(data) > 8 * 1024 * 1024 or sha256(data).hexdigest() != args.packet_sha:
                parser.error("Reviewed Event transfer file digest mismatch")
            print(import_review(conn, json.loads(data), args.revision, args.draft_sha))


if __name__ == "__main__":
    main()
