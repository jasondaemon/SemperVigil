"""Apply only the reviewed Events tables on the operator's existing database session."""

from contextlib import closing

from . import breach_summary, event_attention, event_followup, event_followup_editorial
from .utils import utc_now_iso


def apply(conn):
    if not event_followup.enabled():
        raise ValueError("The Events migration requires both environment-specific feature gates")
    migrations = (
        ("pg_event_attention_001", event_attention.SCHEMA),
        ("pg_event_followup_001", event_followup.SCHEMA),
        ("pg_event_followup_editorial_001", event_followup_editorial.SCHEMA),
        ("pg_event_followup_leads_001", event_followup.LEAD_SCHEMA),
        ("pg_breach_report_summary_001", breach_summary.SCHEMA),
        ("pg_event_attention_breach_advance_001", event_attention.BREACH_ADVANCE_SCHEMA),
    )
    if event_followup_editorial.owner_publication_enabled():
        migrations += (("pg_event_editorial_owner_approval_001", event_followup_editorial.OWNER_APPROVAL_SCHEMA),)
    with conn.transaction():
        conn.execute("LOCK TABLE schema_migrations IN SHARE ROW EXCLUSIVE MODE")
        for version, schema in migrations:
            if conn.execute("SELECT 1 FROM schema_migrations WHERE version=%s", (version,)).fetchone() is None:
                conn.execute(schema)
                conn.execute("INSERT INTO schema_migrations(version,applied_at) VALUES (%s,%s)",
                             (version, utc_now_iso()))


if __name__ == "__main__":
    with closing(event_attention.connect()) as connection:
        apply(connection)
