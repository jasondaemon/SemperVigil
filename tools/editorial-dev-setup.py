"""Run only the reviewed owner-publication migration or record a DEV topic assignment."""

import argparse
from contextlib import closing

from sempervigil import event_followup, event_followup_editorial as editorial
from sempervigil.event_attention import connect
from sempervigil.utils import utc_now_iso


VERSION = "pg_event_editorial_owner_approval_001"
PREREQUISITES = ("pg_event_attention_001", "pg_event_followup_001", "pg_event_followup_editorial_001")
RELATIONS = ("event_editorial_topics", "event_editorial_owner_views", "event_editorial_owner_approvals")


def migrate(conn):
    conn.execute("LOCK TABLE schema_migrations IN SHARE ROW EXCLUSIVE MODE")
    versions = {row[0] for row in conn.execute("SELECT version FROM schema_migrations WHERE version=ANY(%s)",
                                              (list(PREREQUISITES) + [VERSION],)).fetchall()}
    if not set(PREREQUISITES) <= versions:
        raise ValueError("The installed Events revision and review schemas are required")
    if VERSION not in versions:
        conn.execute(editorial.OWNER_APPROVAL_SCHEMA)
        conn.execute("INSERT INTO schema_migrations(version,applied_at) VALUES (%s,%s)", (VERSION, utc_now_iso()))
    rows = conn.execute("SELECT to_regclass(relation) FROM unnest(%s::text[]) relation", (list(RELATIONS),)).fetchall()
    if len(rows) != len(RELATIONS) or any(row[0] is None for row in rows):
        raise ValueError("Editorial migration ledger and installed schema disagree")
    return VERSION not in versions


def assign(conn, *, slug, topic, operator):
    """Record an explicitly assigned private topic under the real database role."""
    if not topic.strip() or len(topic.strip()) > 512:
        raise ValueError("Editorial topic is empty or too long")
    issuer = "sempervigil-dev-operator"
    if not event_followup.register(conn, slug=slug, title=topic.strip(), organizations=["Editorial"],
                                   incidents=["Topic assignment"], replace_existing=False):
        existing = conn.execute("SELECT topic,issuer,subject FROM event_editorial_topics WHERE slug=%s", (slug,)).fetchone()
        if existing == (topic.strip(), issuer, operator):
            return False
        raise ValueError("That publication slug already exists")
    conn.execute("INSERT INTO event_editorial_topics(slug,topic,issuer,subject) VALUES (%s,%s,%s,%s)",
                 (slug, topic.strip(), issuer, operator))
    return True


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--expected-db", required=True)
    parser.add_argument("--expected-role", required=True)
    commands = parser.add_subparsers(dest="action", required=True)
    commands.add_parser("migrate")
    topic = commands.add_parser("assign")
    topic.add_argument("--slug", required=True)
    topic.add_argument("--topic", required=True)
    args = parser.parse_args()
    if not editorial.owner_publication_enabled():
        parser.error("Explicit owner-reviewed Editorial in DEV is required")
    with closing(connect()) as conn, conn.transaction():
        identity = conn.execute("SELECT current_database(),current_user").fetchone()
        if identity != (args.expected_db, args.expected_role):
            raise ValueError("Unexpected database or database role")
        if args.action == "migrate":
            changed = migrate(conn)
        else:
            if not conn.execute("SELECT 1 FROM schema_migrations WHERE version=%s", (VERSION,)).fetchone():
                raise ValueError("Editorial setup migration is required")
            changed = assign(conn, slug=args.slug, topic=args.topic, operator=identity[1])
    print(f"Editorial DEV {args.action}: {'applied' if changed else 'already present'}")


if __name__ == "__main__":
    main()
