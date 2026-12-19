import json
import sqlite3
from datetime import datetime, timezone

import pytest
from fastapi import FastAPI, HTTPException, Request
from fastapi.testclient import TestClient

from sempervigil.admin_workspace_api import router
from sempervigil.admin_workspace_ui import mount_workspace

pytestmark = pytest.mark.offline


class TestConnection:
    __test__ = False

    def __init__(self, path):
        self.conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
        self.conn.create_function("date_trunc", 3, self._date_trunc)

    @staticmethod
    def _date_trunc(bucket, timestamp, zone):
        assert zone == "UTC"
        return datetime.fromisoformat(timestamp).isoformat(timespec={"minute": "minutes", "hour": "hours", "day": "auto"}[bucket]) if bucket != "day" else timestamp[:10]

    def execute(self, sql, params=()):
        return self.conn.execute(sql.replace("%s", "?"), tuple(
            value.isoformat() if isinstance(value, datetime) else value for value in params
        ))

    def close(self):
        self.conn.close()


def test_stage_usage_separates_ledger_charges_from_job_traces(tmp_path, monkeypatch):
    path = tmp_path / "usage.sqlite"
    now = datetime.now(timezone.utc).isoformat()
    with sqlite3.connect(path) as conn:
        conn.executescript("""
            CREATE TABLE openai_budget_calls (id TEXT, stage TEXT, model TEXT, status TEXT,
                created_at TEXT, charged_usd REAL, reserved_usd REAL, usage_metrics TEXT);
            CREATE TABLE jobs (id TEXT, job_type TEXT, status TEXT, payload_json TEXT);
            CREATE TABLE llm_runs (id TEXT, job_id TEXT, ts TEXT, ok INT, latency_ms INT,
                provider_id TEXT, model_id TEXT);
            CREATE TABLE llm_providers (id TEXT, name TEXT);
            CREATE TABLE llm_models (id TEXT, model_name TEXT);
            CREATE TABLE inference_job_inputs (job_id TEXT);
            INSERT INTO jobs VALUES ('job', 'summary', 'succeeded', '{"article_id":42,"private":"omit-me"}');
            INSERT INTO inference_job_inputs VALUES ('job');
        """)
        conn.executemany("INSERT INTO openai_budget_calls VALUES (?, 'summary', 'model', ?, ?, ?, ?, NULL)", [
            ("charged", "charged", now, 0.125, 0.25),
            ("reserved", "reserved", now, 0, 0.25),
            ("old", "charged", "2000-01-01", 20, 20),
            ("future", "charged", "2099-01-01", 20, 20),
        ])
        conn.execute("INSERT INTO llm_runs VALUES ('trace', 'job', ?, 1, 115, NULL, NULL)", (now,))

    def authorize(request: Request):
        if request.cookies.get("test-session") != "authorized":
            raise HTTPException(401)

    app = FastAPI()
    app.include_router(router(authorize, lambda: TestConnection(path)))
    client = TestClient(app)
    endpoint = "/api/v1/admin-workspace/usage"
    assert client.get(endpoint).status_code == 401
    client.cookies.set("test-session", "authorized")
    assert client.get(endpoint, params={"hours": "2"}).status_code == 422
    response = client.get(endpoint, params={"hours": "1"})
    assert response.status_code == 200
    assert response.headers["Cache-Control"] == "no-store"
    assert response.json()["totals"] == {"calls": 2, "charged_usd": "0.125", "outstanding_usd": "0.25"}
    assert response.json()["spend_trend"] == {
        "bucket": "minute",
        "points": [{"stage": "summary", "at": datetime.fromisoformat(now).isoformat(timespec="minutes"),
                    "charged_usd": "0.125"}],
    }
    assert len(response.json()["calls"]) == 2
    assert response.json()["traces"][0]["article_id"] == 42
    assert response.json()["traces"][0]["has_provenance"] is True
    assert "charged_usd" not in response.json()["traces"][0]
    assert "omit-me" not in response.text
    assert response.json()["illustrations"] == {"available": False, "jobs": []}
    snapshot = tmp_path / "illustrations.json"
    stamp = int(datetime.now(timezone.utc).timestamp())
    row = {"job_id": "dev-illustration:42:engraved-v1:1", "article_id": 42,
           "status": "ready", "updated_at": stamp, "error": "omit-me",
           "generation": {"duration_ms": 12, "input_image_tokens": False, "cost_usd": None},
           "orchestration": {"input_tokens": 8, "cached_tokens": 0},
           "output": {"bytes": 225236, "width": 1000, "height": 667, "private_path": "omit-me"}}
    snapshot.write_text(json.dumps({"jobs": [row, row, {**row, "article_id": 21}]}))
    monkeypatch.setenv("SV_DEV_ILLUSTRATION_USAGE_SNAPSHOT", str(snapshot))
    measured = client.get(endpoint, params={"hours": "1"})
    assert measured.json()["totals"] == response.json()["totals"]
    artwork = measured.json()["illustrations"]
    assert artwork["available"] is True and len(artwork["jobs"]) == 1
    job = artwork["jobs"][0]
    assert "cost_usd" not in job["generation"]
    assert job["subscription_allowance"] is None
    assert job["attempt"] == 1
    assert job["generation"]["input_image_tokens"] is None
    assert job["generation"]["duration_ms"] == 12
    assert job["orchestration"]["input_tokens"] == 8
    assert job["orchestration"]["cached_tokens"] == 0
    assert job["output"]["bytes"] == 225236
    assert "omit-me" not in measured.text
    row.update(job_id="dev-illustration:42:engraved-v1:2",
               subscription_allowance={"consumed": 0.4, "unit": "%"})
    row["generation"]["image_count"] = 1
    snapshot.write_text(json.dumps({"jobs": [row]}))
    retry = client.get(endpoint, params={"hours": "1"}).json()["illustrations"]["jobs"][0]
    assert retry["attempt"] == 2
    assert retry["generation"]["image_count"] == 1
    assert retry["subscription_allowance"] == {"consumed": 0.4, "unit": "%"}

    with sqlite3.connect(path) as conn:
        conn.executemany("INSERT INTO openai_budget_calls VALUES (?, ?, 'model', ?, ?, ?, ?, NULL)", [
            ("extract1", "article_metadata_publish:41:1:request1", "charged", now, 0.125, 0.25),
            ("extract2", "article_metadata_publish:42:1:request2", "reserved", now, 0, 0.25),
            ("verify", "article_metadata_publish:41:1:request1:incident_review", "charged", now, 0.25, 0.25),
            ("eval", "article_metadata_eval:revision:41", "charged", now, 0.125, 0.25),
            ("eval-verify", "article_metadata_eval:revision:41:incident_review", "charged", now, 0.25, 0.25),
            ("private", "issue25-private-summary:job", "charged", now, 0.125, 0.25),
            ("other", "articleXmetadataXpublish:other", "charged", now, 0.125, 0.25),
        ])
    raw = client.get(endpoint, params={"hours": "1"}).json()
    grouped = client.get(endpoint, params={"hours": "1", "group_stages": "true"}).json()
    assert grouped["totals"] == raw["totals"] == {
        "calls": 9, "charged_usd": "1.125", "outstanding_usd": "0.5",
    }
    assert grouped["calls"] == raw["calls"]
    assert {point["stage"]: point["charged_usd"] for point in grouped["spend_trend"]["points"]} == {
        stage["stage"]: stage["charged_usd"] for stage in grouped["stages"]
    }
    stages = {row["stage"]: row for row in grouped["stages"]}
    assert set(stages) == {
        "article_metadata_publish", "article_metadata_publish:incident_review",
        "article_metadata_eval", "article_metadata_eval:incident_review",
        "issue25-private-summary", "articleXmetadataXpublish:other", "summary",
    }
    assert stages["article_metadata_publish"] == {
        "stage": "article_metadata_publish", "calls": 2, "charged_usd": "0.125", "outstanding_usd": "0.25",
    }
    assert stages["article_metadata_publish:incident_review"]["charged_usd"] == "0.25"
    assert "article_metadata_publish:41:1:request1" in {row["stage"] for row in raw["stages"]}


def test_production_illustration_snapshot_excludes_dev_and_keeps_unreported_usage_unknown(tmp_path, monkeypatch):
    from sempervigil.illustration_usage import read_illustration_usage

    since = datetime(2026, 11, 30, tzinfo=timezone.utc)
    row = {"article_id": 42, "status": "ready", "updated_at": int(since.timestamp())}
    snapshot = tmp_path / "illustrations.json"
    snapshot.write_text(json.dumps({"jobs": [
        {**row, "job_id": "dev-illustration:42:engraved-v1:1"},
        {**row, "job_id": "prod-illustration:42:engraved-v1:2"},
    ]}))
    monkeypatch.setenv("SV_DEV_ILLUSTRATION_USAGE_SNAPSHOT", str(snapshot))
    monkeypatch.setenv("SV_PROD_ILLUSTRATION_USAGE_SNAPSHOT", str(snapshot))
    result = read_illustration_usage(since)
    assert result["available"]
    assert [job["job_id"] for job in result["jobs"]] == ["prod-illustration:42:engraved-v1:2"]
    job = result["jobs"][0]
    assert job["attempt"] == 2
    assert job["subscription_allowance"] is None
    assert all(value is None for value in job["generation"].values())
    assert all(value is None for value in job["orchestration"].values())
    assert all(value is None for value in job["output"].values())
    monkeypatch.setenv("SV_PROD_ILLUSTRATION_USAGE_SNAPSHOT", str(tmp_path / "missing.json"))
    assert read_illustration_usage(since) == {"available": False, "jobs": []}
    monkeypatch.delenv("SV_PROD_ILLUSTRATION_USAGE_SNAPSHOT")
    assert [job["job_id"] for job in read_illustration_usage(since)["jobs"]] == ["dev-illustration:42:engraved-v1:1"]


def test_overview_uses_job_counts_and_latest_build_without_exposing_payload(tmp_path, monkeypatch):
    from sempervigil import admin_workspace_api

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(2026, 11, 27, 1, 10, tzinfo=tz)

    monkeypatch.setattr(admin_workspace_api, "datetime", Clock)
    path = tmp_path / "jobs.sqlite"
    with sqlite3.connect(path) as conn:
        conn.execute("CREATE TABLE jobs (id TEXT, job_type TEXT, status TEXT, requested_at TEXT)")
        conn.executemany(
            "INSERT INTO jobs VALUES (?, ?, ?, ?)",
            [
                ("one", "build_site", "succeeded", "2026-11-25"),
                ("two", "build_site", "failed", "2026-11-26"),
                ("three", "summarize_article_llm", "queued", "2026-11-27T00:10:00+00:00"),
                ("four", "cve_enrich_threat_actors", "queued", "2026-11-27T00:09:59+00:00"),
            ],
        )
        conn.execute("ALTER TABLE jobs ADD COLUMN finished_at TEXT")
        conn.execute("ALTER TABLE jobs ADD COLUMN queue_name TEXT")
        conn.execute("ALTER TABLE jobs ADD COLUMN locked_by TEXT")
        conn.execute("ALTER TABLE jobs ADD COLUMN started_at TEXT")
        conn.execute("UPDATE jobs SET queue_name='llm_local' WHERE status='queued'")

    def authorize(request: Request):
        if request.headers.get("Authorization") != "test-only":
            raise HTTPException(401)

    app = FastAPI()
    app.include_router(router(authorize, lambda: TestConnection(path)))
    client = TestClient(app)
    endpoint = "/api/v1/admin-workspace/overview"
    assert client.get(endpoint).status_code == 401

    response = client.get(endpoint, headers={"Authorization": "test-only"})
    assert response.status_code == 200
    assert response.headers["Cache-Control"] == "no-store"
    assert response.json() == {
        "jobs": [
            {"status": "failed", "count": 1},
            {"status": "queued", "count": 2},
            {"status": "succeeded", "count": 1},
        ],
        "queue_history": [{"bucket": "2026-11", "counts": {"failed": 1, "queued": 2, "succeeded": 1}}],
        "publishing": {"latest_job_status": "failed", "latest_job_at": "2026-11-26"},
        "queues": [{"name": "llm_local", "backlog": 2, "running": 0, "last_success": None,
                    "backlog_by_type": [{"job_type": "cve_enrich_threat_actors", "count": 1},
                                        {"job_type": "summarize_article_llm", "count": 1}]}],
        "active": [],
    }
    hour = client.get(endpoint, params={"period": "hour"}, headers={"Authorization": "test-only"}).json()
    assert hour["jobs"] == [{"status": "queued", "count": 1}]
    assert hour["queue_history"] == [{"bucket": "2026-11-27T00:10", "counts": {"queued": 1}}]
    assert hour["queues"][0]["backlog"] == 1
    assert hour["publishing"]["latest_job_status"] is None
    today = client.get(endpoint, params={"period": "today"}, headers={"Authorization": "test-only"}).json()
    assert today["jobs"] == [{"status": "queued", "count": 2}]
    assert today["queue_history"] == [{"bucket": "2026-11-27T00", "counts": {"queued": 2}}]
    assert today["queues"][0]["backlog"] == 2
    week = client.get(endpoint, params={"period": "week"}, headers={"Authorization": "test-only"}).json()
    assert week["jobs"] == response.json()["jobs"]
    assert week["queue_history"] == [
        {"bucket": "2026-11-25", "counts": {"succeeded": 1}},
        {"bucket": "2026-11-26", "counts": {"failed": 1}},
        {"bucket": "2026-11-27", "counts": {"queued": 2}},
    ]
    publishing_endpoint = "/api/v1/admin-workspace/publishing"
    assert client.get(publishing_endpoint).status_code == 401
    builds = client.get(publishing_endpoint, headers={"Authorization": "test-only"}).json()["builds"]
    assert [build["id"] for build in builds] == ["two", "one"]


def test_recent_jobs_require_browser_authorization_and_return_safe_bounded_rows(tmp_path):
    path = tmp_path / "jobs.sqlite"
    with sqlite3.connect(path) as conn:
        conn.execute("""
            CREATE TABLE jobs (id TEXT, job_type TEXT, status TEXT, requested_at TEXT,
                               queue_name TEXT, attempt_count INTEGER, error TEXT,
                               payload_json TEXT, result_json TEXT)
        """)
        conn.execute("CREATE TABLE inference_job_inputs (job_id TEXT, route_key TEXT)")
        conn.executemany("INSERT INTO inference_job_inputs VALUES ('job-24', ?)", [("one",), ("two",)])
        conn.executemany(
            "INSERT INTO jobs VALUES (?, 'summarize_article_llm', ?, '2026-11-27', 'llm_local', 2, ?, ?, ?)",
            [
                (f"job-{index:02}", status, error, "private-payload", "private-result")
                for index, (status, error) in enumerate(
                    [("queued", None)] * 22 + [
                        ("running", "timeout: private-error"),
                        ("failed", "private-error"),
                        ("failed", "timeout: private-error"),
                    ]
                )
            ],
        )

    def authorize(request: Request):
        if request.cookies.get("test-session") != "authorized":
            raise HTTPException(401)

    def connect():
        return TestConnection(path)

    app = FastAPI()
    app.include_router(router(authorize, connect))
    client = TestClient(app)
    endpoint = "/api/v1/admin-workspace/jobs"
    assert client.get(endpoint).status_code == 401
    assert client.get(endpoint, headers={"Authorization": "Bearer machine-token"}).status_code == 401
    client.cookies.set("test-session", "authorized")
    assert client.post(endpoint).status_code == 405
    response = client.get(endpoint)
    assert response.status_code == 200
    assert response.headers["Cache-Control"] == "no-store"
    jobs = response.json()["jobs"]
    assert [job["id"] for job in jobs] == [f"job-{index:02}" for index in range(24, 4, -1)]
    assert jobs[0] == {
        "id": "job-24", "job_type": "summarize_article_llm", "status": "failed",
        "requested_at": "2026-11-27", "queue": "llm_local", "attempts": 2,
        "failure_category": "timeout", "has_provenance": True,
    }
    assert jobs[1]["failure_category"] == "other"
    assert jobs[1]["has_provenance"] is False
    assert jobs[2]["failure_category"] is None
    assert "private-" not in response.text
    assert [row['id'] for row in client.get(endpoint, params={'query': 'JOB-24'}).json()['jobs']] == ['job-24']
    assert client.get(endpoint, params={'query': '%'}).json()['jobs'] == []


def test_recent_jobs_surfaces_explicit_wrapper_failures_without_raw_results(tmp_path):
    path = tmp_path / "jobs.sqlite"
    cases = [
        ("cve_enrich_kev", "succeeded", {"status": "skipped", "kev_sync": {"status": "error", "error": "private-proxy"}}, "kev_catalog_refresh_failed"),
        ("cve_enrich_kev", "succeeded", {"status": "ok", "kev_sync": {"status": "fresh"}}, None),
        ("ingest_source", "succeeded", {"status": "error", "error": "private-proxy"}, "source_ingest_failed"),
        ("ingest_source", "succeeded", {"status": "paused", "error": "private-reason"}, None),
        ("ingest_source", "succeeded", {"status": "ok", "error_count": 1}, None),
        ("test_source", "succeeded", {"status": "error"}, "source_ingest_failed"),
        ("test_source", "running", {"status": "error"}, None),
        ("summarize_article_llm", "succeeded", {"status": "error"}, None),
    ]
    with sqlite3.connect(path) as conn:
        conn.execute("""CREATE TABLE jobs (id TEXT, job_type TEXT, status TEXT, requested_at TEXT,
                       queue_name TEXT, attempt_count INTEGER, error TEXT, result_json TEXT)""")
        conn.execute("CREATE TABLE inference_job_inputs (job_id TEXT)")
        conn.executemany(
            "INSERT INTO jobs VALUES (?, ?, ?, '2026-11-27', 'fetch', 1, NULL, ?)",
            [(str(index), job_type, status, json.dumps(result))
             for index, (job_type, status, result, _) in enumerate(cases)],
        )
        conn.execute("INSERT INTO jobs VALUES ('malformed', 'cve_enrich_kev', 'succeeded', '', '', 1, NULL, '{')")

    app = FastAPI()
    app.include_router(router(lambda: None, lambda: TestConnection(path)))
    response = TestClient(app).get("/api/v1/admin-workspace/jobs")
    assert response.status_code == 200
    jobs = {job["id"]: job for job in response.json()["jobs"]}
    for index, (_, status, _, category) in enumerate(cases):
        assert jobs[str(index)]["status"] == ("failed" if category else status)
        assert jobs[str(index)]["failure_category"] == category
    assert jobs["malformed"]["status"] == "succeeded"
    assert "private-" not in response.text


def test_workspace_static_assets_and_deep_links(tmp_path):
    (tmp_path / "index.html").write_text("<main>Administration</main>", encoding="utf-8")
    assets = tmp_path / "assets"
    assets.mkdir()
    (assets / "app.js").write_text("export {};", encoding="utf-8")
    app = FastAPI()
    mount_workspace(app, tmp_path)
    client = TestClient(app)
    assert client.get("/admin/workspace", follow_redirects=False).headers["location"] == "/admin/workspace/"
    response = client.get("/admin/workspace/content/articles")
    assert response.status_code == 200
    assert response.headers["Cache-Control"] == "no-store"
    assert "Administration" in response.text
    assert client.get("/admin/workspace/assets/app.js").text == "export {};"
    assert client.get("/admin/workspace/assets/missing.js").status_code == 404
    assert client.get("/admin/workspace/missing.js").status_code == 404
