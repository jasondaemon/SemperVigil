"""Read models for the replacement private administration frontend."""

import json
from collections.abc import Callable
from contextlib import closing
from datetime import datetime, timedelta, timezone
from typing import Literal

from fastapi import APIRouter, Depends, Query, Response

from .illustration_usage import read_illustration_usage
from .storage import get_setting


def _wrapped_failure(job_type: str, result_json: str | None) -> str | None:
    if not result_json:
        return None
    try:
        result = json.loads(result_json)
    except ValueError:
        return None
    if not isinstance(result, dict):
        return None
    if job_type == "cve_enrich_kev":
        sync = result.get("kev_sync")
        if isinstance(sync, dict) and sync.get("status") == "error":
            return "kev_catalog_refresh_failed"
    elif job_type in {"ingest_source", "test_source"} and result.get("status") == "error":
        return "source_ingest_failed"
    return None


def _article_id(payload: str | None) -> int | None:
    try:
        data = json.loads(payload or "{}")
    except (TypeError, ValueError):
        return None
    article = data.get("article_id") if isinstance(data, dict) else None
    return article if type(article) is int and article > 0 else None


def router(authorize: Callable, connect: Callable) -> APIRouter:
    api = APIRouter(prefix="/api/v1/admin-workspace", dependencies=[Depends(authorize)])

    @api.get("/images")
    def images(response: Response) -> dict:
        from .article_illustration import DEFAULT_TARGET_COVERAGE, JOB, SETTINGS_KEY
        from .openai_budget import IMAGE_MODEL, IMAGE_SIZE, IMAGE_STAGE

        response.headers["Cache-Control"] = "no-store"
        with closing(connect()) as conn:
            settings = get_setting(conn, SETTINGS_KEY, {}) or {}
            jobs = conn.execute("""SELECT j.id,j.status,j.payload_json,j.requested_at,j.finished_at,
                CASE WHEN j.error ~ '^illustration_[a-z0-9_]+$' THEN j.error END,
                b.charged_usd,b.status,b.usage_metrics
                FROM (SELECT * FROM jobs WHERE job_type=%s ORDER BY requested_at DESC LIMIT 50) j
                LEFT JOIN LATERAL (SELECT charged_usd,status,usage_metrics FROM openai_budget_calls
                    WHERE stage=%s AND usage_metrics->>'job_id'=j.id ORDER BY created_at DESC LIMIT 1) b ON true
                ORDER BY j.requested_at DESC""", (JOB, IMAGE_STAGE)).fetchall()
            assets = []
            if conn.execute("SELECT to_regclass('illustration_assets')").fetchone()[0]:
                assets = conn.execute("""SELECT a.id,a.source_article_id,a.source_job_id,a.subject,a.classification,
                    a.reuse_restrictions,a.alt_text,a.prompt,a.style_version,a.model,a.quality,a.generated_at,
                    a.file_path,a.mime_type,a.width,a.height,a.bytes,a.sha256,a.themes,a.depicted_objects,
                    a.depicted_entities,a.geography,ARRAY(SELECT article_id FROM article_illustration_assignments
                        WHERE asset_id=a.id AND published_at IS NOT NULL AND retired_at IS NULL ORDER BY article_id),
                    COALESCE((SELECT jsonb_agg(jsonb_build_object('article_id', x.article_id,
                        'published_at', x.published_at, 'brief_day', ar.brief_day) ORDER BY x.article_id)
                        FROM article_illustration_assignments x JOIN articles ar ON ar.id=x.article_id
                        WHERE x.asset_id=a.id AND x.published_at IS NOT NULL AND x.retired_at IS NULL), '[]'::jsonb)
                    FROM illustration_assets a ORDER BY a.generated_at DESC LIMIT 50""").fetchall()
        fields = ("id", "article_id", "job_id", "subject", "classification", "reuse_restrictions", "alt_text",
                  "prompt", "style_version", "model", "quality", "generated_at", "file_path", "mime_type",
                  "width", "height", "bytes", "sha256", "themes", "depicted_objects", "depicted_entities",
                  "geography", "assignments", "published_assignments")
        return {"config": {"provider": "OpenAI", "model": IMAGE_MODEL, "quality": "low", "size": IMAGE_SIZE.replace("x", "×"),
                           "paused": settings.get("paused") is True, "monthly_budget_usd": settings.get("monthly_budget_usd"),
                           "target_coverage": DEFAULT_TARGET_COVERAGE},
                "jobs": [{"id": key, "status": status, "article_id": _article_id(payload),
                          "requested_at": requested, "finished_at": finished, "error": error,
                          "charged_usd": str(cost) if budget_status == "charged" else None, "usage": usage}
                         for key, status, payload, requested, finished, error, cost, budget_status, usage in jobs],
                "assets": [dict(zip(fields, row)) for row in assets]}

    @api.get("/usage")
    def usage(response: Response, hours: Literal["1", "24", "168", "720"] = "24",
              group_stages: bool = False) -> dict:
        response.headers["Cache-Control"] = "no-store"
        until = datetime.now(timezone.utc)
        since = until - timedelta(hours=int(hours))
        bucket = {"1": "minute", "24": "hour", "168": "day", "720": "day"}[hours]
        # These prefixes carry per-article or per-job admission keys. Keep
        # extraction and incident review separate for cost comparisons.
        stage_expression = """CASE
            WHEN stage LIKE 'article!_metadata!_publish:%%:incident!_review' ESCAPE '!'
                THEN 'article_metadata_publish:incident_review'
            WHEN stage LIKE 'article!_metadata!_eval:%%:incident!_review' ESCAPE '!'
                THEN 'article_metadata_eval:incident_review'
            WHEN stage LIKE 'article!_metadata!_publish:%%' ESCAPE '!' THEN 'article_metadata_publish'
            WHEN stage LIKE 'article!_metadata!_eval:%%' ESCAPE '!' THEN 'article_metadata_eval'
            WHEN stage LIKE 'issue25-private-summary:%%' THEN 'issue25-private-summary'
            ELSE stage END""" if group_stages else "stage"
        with closing(connect()) as conn:
            trend = conn.execute(f"""
                SELECT {stage_expression} AS stage_group,
                       date_trunc(%s, created_at, 'UTC') AS bucket_start,
                       COUNT(*), SUM(charged_usd),
                       COALESCE(SUM(reserved_usd) FILTER (WHERE status = 'reserved'), 0)
                FROM openai_budget_calls WHERE created_at >= %s AND created_at < %s
                GROUP BY 1, 2 ORDER BY 1, 2
            """, (bucket, since, until)).fetchall()
            calls = conn.execute("""
                SELECT id, stage, model, status, created_at, charged_usd,
                       CASE WHEN status = 'reserved' THEN reserved_usd ELSE 0 END, usage_metrics
                FROM openai_budget_calls WHERE created_at >= %s AND created_at < %s
                ORDER BY created_at DESC, id DESC LIMIT 100
            """, (since, until)).fetchall()
            traces = conn.execute("""
                SELECT r.id, r.job_id, j.job_type, r.ts, r.ok, r.latency_ms,
                       COALESCE(p.name, r.provider_id), COALESCE(m.model_name, r.model_id),
                       j.status, j.payload_json,
                       EXISTS(SELECT 1 FROM inference_job_inputs i WHERE i.job_id = j.id)
                FROM llm_runs r
                LEFT JOIN jobs j ON j.id = r.job_id
                LEFT JOIN llm_providers p ON p.id = r.provider_id
                LEFT JOIN llm_models m ON m.id = r.model_id
                WHERE r.ts >= %s AND r.ts < %s
                ORDER BY r.ts DESC, r.id DESC LIMIT 100
            """, (since.isoformat(), until.isoformat())).fetchall()
        accumulated = {}
        for stage, _, count, charged, outstanding in trend:
            total_count, total_charged, total_outstanding = accumulated.get(stage, (0, 0, 0))
            accumulated[stage] = (
                total_count + count, total_charged + charged, total_outstanding + outstanding,
            )
        stages = [(stage, *values) for stage, values in accumulated.items()]
        return {
            "since": since,
            "until": until,
            "spend_trend": {
                "bucket": bucket,
                "points": [{"stage": stage, "at": at, "charged_usd": str(charged)}
                           for stage, at, _, charged, _ in trend],
            },
            "illustrations": read_illustration_usage(since),
            "totals": {
                "calls": sum(row[1] for row in stages),
                "charged_usd": str(sum(row[2] for row in stages)),
                "outstanding_usd": str(sum(row[3] for row in stages)),
            },
            "stages": [
                {"stage": stage, "calls": count, "charged_usd": str(charged),
                 "outstanding_usd": str(outstanding)}
                for stage, count, charged, outstanding in stages
            ],
            "calls": [
                {"id": str(key), "stage": stage, "provider": "OpenAI", "model": model,
                 "status": status, "at": at, "charged_usd": str(charged),
                 "outstanding_usd": str(outstanding), "measurement_source": "canonical_budget_ledger",
                 "usage": metrics or None}
                for key, stage, model, status, at, charged, outstanding, metrics in calls
            ],
            "traces": [
                {"id": key, "job_id": job, "job_type": kind, "at": at,
                 "status": "succeeded" if ok else "failed", "duration_ms": latency,
                 "provider": provider, "model": model, "job_status": job_status,
                 "article_id": _article_id(payload), "has_provenance": bool(has_provenance)}
                for key, job, kind, at, ok, latency, provider, model, job_status, payload,
                has_provenance in traces
            ],
        }

    @api.get("/jobs")
    def recent_jobs(response: Response, query: str = Query(default="", max_length=120),
                    job_type: str = Query(default="", max_length=120)) -> dict:
        response.headers["Cache-Control"] = "no-store"
        pattern = "%" + query.lower().replace("!", "!!").replace("%", "!%").replace("_", "!_") + "%"
        with closing(connect()) as conn:
            rows = conn.execute("""
                WITH recent AS (
                    SELECT id, job_type, status, requested_at, queue_name, attempt_count,
                           CASE
                               WHEN status <> 'failed' THEN NULL
                               WHEN substr(error, 1, 8) = 'timeout:' THEN 'timeout'
                               WHEN substr(error, 1, 13) = 'fetch_failed:' THEN 'fetch_failed'
                               WHEN substr(error, 1, 14) = 'content_guard:' THEN 'content_guard'
                               WHEN error = 'max_retries_exceeded' THEN 'max_retries_exceeded'
                               WHEN error = 'kev_catalog_refresh_failed' THEN 'kev_catalog_refresh_failed'
                               WHEN error = 'source_ingest_failed' THEN 'source_ingest_failed'
                               ELSE 'other'
                           END AS failure_category,
                           CASE WHEN status = 'succeeded'
                               AND job_type IN ('cve_enrich_kev', 'ingest_source', 'test_source')
                               THEN result_json END AS wrapped_result
                    FROM jobs
                    WHERE (%s = '' OR lower(job_type) LIKE %s ESCAPE '!'
                           OR lower(id) LIKE %s ESCAPE '!')
                      AND (%s = '' OR job_type = %s)
                    ORDER BY requested_at DESC, id DESC
                    LIMIT 20
                )
                SELECT id, job_type, status, requested_at, queue_name, attempt_count,
                       failure_category, wrapped_result,
                       EXISTS (SELECT 1 FROM inference_job_inputs WHERE job_id = recent.id)
                FROM recent
                ORDER BY requested_at DESC, id DESC
            """, (query, pattern, pattern, job_type, job_type)).fetchall()
            types = conn.execute("SELECT DISTINCT job_type FROM jobs ORDER BY job_type").fetchall()
        jobs = []
        for job_id, job_type, status, requested, queue, attempts, category, wrapped, has_provenance in rows:
            wrapped_failure = _wrapped_failure(job_type, wrapped)
            jobs.append({
                "id": job_id, "job_type": job_type, "status": "failed" if wrapped_failure else status,
                "requested_at": requested, "queue": queue, "attempts": attempts or 0,
                "failure_category": wrapped_failure or category, "has_provenance": bool(has_provenance),
            })
        return {"jobs": jobs, "job_types": [row[0] for row in types]}

    @api.get("/event-agent-work")
    def event_agent_work(response: Response,
                         period: Literal["all", "week", "today", "hour"] = "today") -> dict:
        response.headers["Cache-Control"] = "no-store"
        now = datetime.now(timezone.utc)
        today = now.replace(hour=0, minute=0, second=0, microsecond=0)
        since = {"all": None, "week": today - timedelta(days=today.weekday()),
                 "today": today, "hour": now - timedelta(hours=1)}[period]
        with closing(connect()) as conn:
            if not conn.execute("SELECT to_regclass('event_followup_report_reviews')").fetchone()[0]:
                return {"queue": [], "history": []}
            lanes = dict(conn.execute("""
                SELECT lane, high_water-acknowledged
                FROM event_attention_lanes WHERE lane IN ('breach','article')
            """).fetchall())
            pending, held = conn.execute("""
                SELECT count(*) FILTER (WHERE v.revision_sha IS NULL
                    AND r.author='jorge-events-prod'),
                       count(*) FILTER (WHERE v.decision='hold'
                    AND v.reviewer='independent-events-reviewer-prod'
                    AND (r.report->>'publication_section') IS DISTINCT FROM 'editorial'
                    AND NOT EXISTS (
                        SELECT 1 FROM event_followup_report_revisions x
                        LEFT JOIN event_followup_report_reviews rv ON rv.revision_sha=x.revision_sha
                        WHERE x.slug=r.slug AND x.revision_sha<>r.revision_sha
                          AND x.predecessor_sha IS NOT DISTINCT FROM s.revision_sha
                          AND (rv.decision IS DISTINCT FROM 'hold' OR x.created_at>=r.created_at)
                    ))
                FROM event_followup_report_revisions r
                JOIN event_followup_watch w ON w.slug=r.slug AND w.active
                LEFT JOIN event_followup_report_reviews v ON v.revision_sha=r.revision_sha
                LEFT JOIN event_followup_served_reports s ON s.slug=r.slug
                WHERE r.author='jorge-events-prod'
                  AND r.predecessor_sha IS NOT DISTINCT FROM s.revision_sha
            """).fetchone()
            history = conn.execute("""
                SELECT * FROM (
                    SELECT lane||':'||sequence AS id, 'Jorge' AS agent,
                           CASE WHEN lane='breach' THEN 'Breach triage' ELSE 'Article triage' END AS work,
                           decision, assessed_at AS at
                    FROM event_attention_dispositions WHERE assessed_by='jorge-events-prod'
                    UNION ALL
                    SELECT 'draft:'||revision_sha, 'Jorge',
                           CASE WHEN change_reason LIKE 'Responds to hold %%'
                                THEN 'Draft correction' ELSE 'Event or Editorial draft' END,
                           'Submitted', created_at
                    FROM event_followup_report_revisions WHERE author='jorge-events-prod'
                    UNION ALL
                    SELECT 'review:'||revision_sha, 'Reviewer Agent', 'Independent review',
                           decision, reviewed_at
                    FROM event_followup_report_reviews WHERE reviewer='independent-events-reviewer-prod'
                ) work
                WHERE (%s::timestamptz IS NULL OR at >= %s)
                ORDER BY at DESC, id DESC LIMIT 30
            """, (since, since)).fetchall()
        return {
            "queue": [
                {"agent": "Jorge", "work": "Breach triage", "pending": lanes.get("breach", 0)},
                {"agent": "Jorge", "work": "Article triage", "pending": lanes.get("article", 0)},
                {"agent": "Jorge", "work": "Held Event corrections", "pending": held},
                {"agent": "Reviewer Agent", "work": "Independent review", "pending": pending},
            ],
            "history": [{"id": key, "agent": agent, "work": work, "decision": decision,
                         "at": at.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")}
                        for key, agent, work, decision, at in history],
        }

    @api.get("/publishing")
    def publishing(response: Response) -> dict:
        response.headers["Cache-Control"] = "no-store"
        with closing(connect()) as conn:
            builds = conn.execute("""
                SELECT id, status, requested_at, finished_at
                FROM jobs
                WHERE job_type = 'build_site'
                ORDER BY requested_at DESC, id DESC
                LIMIT 20
            """).fetchall()
        return {"builds": [
            {"id": job_id, "status": status, "requested_at": requested, "finished_at": finished}
            for job_id, status, requested, finished in builds
        ]}

    @api.get("/overview")
    def overview(response: Response, period: Literal["all", "week", "today", "hour"] = "all") -> dict:
        response.headers["Cache-Control"] = "no-store"
        now = datetime.now(timezone.utc)
        today = now.replace(hour=0, minute=0, second=0, microsecond=0)
        since = {"all": "", "week": (today - timedelta(days=today.weekday())).isoformat(),
                 "today": today.isoformat(), "hour": (now - timedelta(hours=1)).isoformat()}[period]
        with closing(connect()) as conn:
            # Job request times are stored as UTC ISO strings. Group by request time so the
            # history and status totals describe the same cohort of jobs.
            granularity = {"all": 7, "week": 10, "today": 13, "hour": 16}[period]
            history_rows = conn.execute("""
                SELECT substr(requested_at, 1, %s) AS bucket, status, COUNT(*)
                FROM jobs
                WHERE (%s = '' OR requested_at >= %s)
                GROUP BY bucket, status
                ORDER BY bucket, status
            """, (granularity, since, since)).fetchall()
            build = conn.execute("""
                SELECT status, requested_at, finished_at
                FROM jobs
                WHERE job_type = 'build_site'
                  AND (%s = '' OR requested_at >= %s)
                ORDER BY requested_at DESC, id DESC
                LIMIT 1
            """, (since, since)).fetchone()
            queue_rows = conn.execute("""
                SELECT queue_name, job_type,
                       COUNT(*) FILTER (WHERE status IN ('queued', 'pending')),
                       COUNT(*) FILTER (WHERE status = 'running'),
                       MAX(finished_at) FILTER (WHERE status = 'succeeded')
                FROM jobs WHERE queue_name IS NOT NULL
                  AND (%s = '' OR requested_at >= %s)
                GROUP BY queue_name, job_type ORDER BY queue_name, job_type
            """, (since, since)).fetchall()
            active = conn.execute("""
                SELECT id, queue_name, job_type, locked_by, started_at
                FROM jobs WHERE status = 'running' AND (%s = '' OR requested_at >= %s)
                ORDER BY started_at DESC LIMIT 100
            """, (since, since)).fetchall()
        jobs: dict[str, int] = {}
        history: dict[str, dict[str, int]] = {}
        for bucket, status, count in history_rows:
            jobs[status] = jobs.get(status, 0) + count
            history.setdefault(bucket, {})[status] = count
        queues = {}
        for name, job_type, backlog, running, last in queue_rows:
            queue = queues.setdefault(name, {
                "name": name, "backlog": 0, "running": 0, "last_success": None, "backlog_by_type": [],
            })
            queue["backlog"] += backlog
            queue["running"] += running
            if last is not None and (queue["last_success"] is None or last > queue["last_success"]):
                queue["last_success"] = last
            if backlog:
                queue["backlog_by_type"].append({"job_type": job_type, "count": backlog})
        for queue in queues.values():
            queue["backlog_by_type"].sort(key=lambda row: (-row["count"], row["job_type"]))
        return {
            "jobs": [{"status": status, "count": count} for status, count in sorted(jobs.items())],
            "queue_history": [{"bucket": bucket, "counts": counts} for bucket, counts in history.items()],
            "publishing": {"latest_job_status": build[0] if build else None,
                           "latest_job_at": (build[2] or build[1]) if build else None},
            "queues": list(queues.values()),
            "active": [{"id": key, "queue": queue, "job_type": kind, "worker": worker, "started_at": started}
                       for key, queue, kind, worker, started in active],
        }

    return api
