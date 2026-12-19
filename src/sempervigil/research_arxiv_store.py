"""Private storage for immutable arXiv evidence on the existing PostgreSQL database."""

from datetime import date, timedelta
import hashlib
import json

SCHEMA = """
CREATE TABLE IF NOT EXISTS research_arxiv_snapshots (
    digest TEXT PRIMARY KEY CHECK (digest ~ '^[a-f0-9]{64}$'),
    paper_version TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('metadata_only', 'html_ready', 'html_unavailable')),
    snapshot_json TEXT NOT NULL,
    stored_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS idx_research_arxiv_version
    ON research_arxiv_snapshots (paper_version, stored_at DESC, digest);
"""


def store_snapshot(conn, record: dict, *, commit: bool = True) -> str:
    data = json.dumps(record, sort_keys=True, ensure_ascii=False)
    digest = hashlib.sha256(data.encode()).hexdigest()
    conn.execute("""INSERT INTO research_arxiv_snapshots(digest, paper_version, status, snapshot_json)
        VALUES (%s, %s, %s, %s) ON CONFLICT (digest) DO NOTHING""",
                 (digest, record["paper"]["version"], record["status"], data))
    if commit:
        conn.commit()
    return digest


def list_snapshots(conn) -> list[tuple[str, dict]]:
    return conn.execute("""
        SELECT evidence.digest, (evidence.snapshot_json::jsonb - 'passages')
               || CASE WHEN assessed.decision IS NULL THEN '{}'::jsonb
                       ELSE jsonb_build_object('decision', assessed.decision) END
        FROM (
            SELECT DISTINCT ON (paper_version) digest, snapshot_json, paper_version
            FROM research_arxiv_snapshots
            ORDER BY paper_version,
                     CASE status WHEN 'html_ready' THEN 2 WHEN 'html_unavailable' THEN 1 ELSE 0 END DESC,
                     stored_at DESC, digest
        ) AS evidence
        LEFT JOIN LATERAL (
            SELECT snapshot_json::jsonb -> 'decision' AS decision
            FROM research_arxiv_snapshots
            WHERE paper_version = evidence.paper_version AND snapshot_json::jsonb ? 'decision'
            ORDER BY (status = 'metadata_only') DESC, stored_at DESC, digest
            LIMIT 1
        ) AS assessed ON TRUE
    """).fetchall()


def get_snapshot(conn, digest: str) -> dict:
    row = conn.execute("SELECT snapshot_json FROM research_arxiv_snapshots WHERE digest = %s", (digest,)).fetchone()
    if not row or hashlib.sha256(row[0].encode()).hexdigest() != digest:
        raise ValueError("Research snapshot unavailable or modified")
    return json.loads(row[0])


def latest_decision(conn, version: str) -> dict | None:
    row = conn.execute("""
        SELECT snapshot_json::jsonb -> 'decision'
        FROM research_arxiv_snapshots
        WHERE paper_version = %s AND snapshot_json::jsonb ? 'decision'
        ORDER BY (status = 'metadata_only') DESC, stored_at DESC, digest
        LIMIT 1
    """, (version,)).fetchone()
    return row[0] if row else None


def daily_activity(conn, today: date, days: int) -> list[dict]:
    """Count recorded UTC activity, keeping collector work distinct from imports."""
    start = today - timedelta(days=days - 1)
    end = today + timedelta(days=1)
    rows = conn.execute("""
        WITH calendar AS (
            SELECT %s::date + n AS day FROM generate_series(0, %s) AS n
        ), first_seen AS (
            SELECT paper_version, (min(stored_at) AT TIME ZONE 'UTC')::date AS day
            FROM research_arxiv_snapshots
            GROUP BY paper_version
        ), collected AS (
            SELECT day, count(*) AS total FROM first_seen
            WHERE day >= %s AND day < %s GROUP BY day
        ), work AS (
            SELECT (finished_at::timestamptz AT TIME ZONE 'UTC')::date AS day,
                   job_type, status, result_json::jsonb AS result
            FROM jobs
            WHERE job_type IN ('research_arxiv_discover', 'research_arxiv_acquire')
              AND status IN ('failed', 'succeeded') AND finished_at >= %s AND finished_at < %s
        ), activity AS (
            SELECT day,
                   coalesce(sum(CASE WHEN job_type = 'research_arxiv_discover' AND status = 'succeeded'
                       THEN coalesce((result->>'checked')::int, (result->>'records')::int, 0)
                       ELSE 0 END), 0) AS checked,
                   count(*) FILTER (WHERE job_type = 'research_arxiv_acquire' AND status = 'succeeded'
                       AND result->>'status' = 'html_ready') AS success,
                   count(*) FILTER (WHERE job_type = 'research_arxiv_acquire'
                       AND (status = 'failed' OR result->>'status' = 'html_unavailable')) AS failure,
                   count(*) FILTER (WHERE job_type = 'research_arxiv_discover' AND status = 'failed')
                       AS discovery_failures
            FROM work GROUP BY day
        )
        SELECT calendar.day, coalesce(checked, 0), coalesce(collected.total, 0),
               coalesce(success, 0), coalesce(failure, 0), coalesce(discovery_failures, 0)
        FROM calendar LEFT JOIN activity USING (day) LEFT JOIN collected USING (day)
        ORDER BY calendar.day DESC
    """, (start, days - 1, start, end, f"{start.isoformat()}T00:00:00",
          f"{end.isoformat()}T00:00:00")).fetchall()
    return [
        {"day": day.isoformat(), "checked": checked, "collected": collected,
         "success": success, "failure": failure, "discovery_failures": discovery_failures}
        for day, checked, collected, success, failure, discovery_failures in rows
    ]


def written_up_versions(conn) -> set[str]:
    rows = conn.execute("""
        SELECT DISTINCT snapshot.paper_version
        FROM articles AS article
        JOIN research_arxiv_snapshots AS snapshot ON snapshot.digest =
            (CASE WHEN pg_input_is_valid(article.meta_json, 'jsonb')
                  THEN article.meta_json::jsonb END)
            #>> '{primary_research,source_snapshot_sha256}'
    """).fetchall()
    return {row[0] for row in rows}


def latest_versions(rows: list[tuple[str, dict]]) -> set[str]:
    by_paper: dict[str, int] = {}
    for _, record in rows:
        identifier, version = record["paper"]["version"].rsplit("v", 1)
        by_paper[identifier] = max(int(version), by_paper.get(identifier, 0))
    return {f"{identifier}v{version}" for identifier, version in by_paper.items()}
