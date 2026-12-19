"""Schedule authority checks from the normal orchestrator tick."""

import logging

from .storage import enqueue_job
from .utils import log_event

# Shared with the previous collector so a cutover cannot enqueue a second check
# for a source while the original launcher is still running.
SCHEDULE_LOCK = 81440231
SOURCE_IDS = ("ca", "de", "wa", "vt")
QUEUE = "breach"


def enqueue_due(conn, logger):
    try:
        conn.execute("SELECT pg_advisory_xact_lock(%s)", (SCHEDULE_LOCK,))
        rows = conn.execute(
            """
            SELECT s.id FROM breach_sources s
            WHERE s.enabled AND s.id = ANY(%s) AND s.next_due_at <= now()
              AND NOT EXISTS (
                SELECT 1 FROM jobs j WHERE j.job_type = 'breach_check'
                  AND j.status IN ('queued', 'running')
                  AND j.payload_json::jsonb->>'source_id' = s.id
              )
            ORDER BY s.next_due_at, s.id
            """,
            (list(SOURCE_IDS),),
        ).fetchall()
        jobs = [
            (source, enqueue_job(conn, "breach_check", {"source_id": source},
                                 queue_name=QUEUE, max_attempts=3, commit=False))
            for source, in rows
        ]
        conn.commit()
    except Exception as exc:
        conn.rollback()
        log_event(logger, logging.ERROR, "breach_schedule_failed", error_type=type(exc).__name__)
        return 0
    for source, job_id in jobs:
        log_event(logger, logging.INFO, "breach_check_enqueued", source_id=source, job_id=job_id, queue_name=QUEUE)
    return len(jobs)
