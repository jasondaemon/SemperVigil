"""Full-app QA using a fresh local database and a deterministic transport.

Set SV_TEST_DB_URL to a disposable localhost PostgreSQL 13+ maintenance
database URI with CREATEDB privileges, then run:

    python -m pytest --run-db-tests tests/test_admin_revision_qa.py

Set SV_QA_BROWSER=1 to include the browser lifecycle on a sandbox-capable host.
Browser installation and deployed-target requirements are in admin_revision_qa.py.
"""

from contextlib import closing
from hashlib import sha256
import logging
import os
import socket
from threading import Thread
import time
from urllib.parse import parse_qs, urlsplit
from uuid import uuid4

import psycopg
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict
import pytest
import uvicorn
from fastapi.testclient import TestClient

from sempervigil import admin, db, storage, worker
from sempervigil.config import bootstrap_runtime_config, load_runtime_config, set_runtime_config
from sempervigil.llm import router as transport
from sempervigil.models import Article
from sempervigil.services import ai_service
from sempervigil.utils import utc_now_iso

TOKEN = "local-qa-token"
PROVIDER = "qa-openai"
ARTICLE_URL = "https://fixture.invalid/notices/reporting"
ARTICLE_TITLE = "Synthetic revision QA notice"
SOURCE = "Synthetic fixture source"
JOB_TYPE = "summarize_article_llm"
PATH = "/api/v1/inference-config/routes/summarize_article"


@pytest.fixture
def fixture_app(monkeypatch, tmp_path):
    url = os.environ["SV_TEST_DB_URL"]
    parsed = urlsplit(url)
    if parsed.scheme not in {"postgres", "postgresql"} or "dbname" in parse_qs(parsed.query):
        pytest.fail("Use a PostgreSQL URI with the maintenance database in the path")
    options = conninfo_to_dict(url)
    host = options.get("host") or os.environ.get("PGHOST") or "/"
    hostaddr = options.get("hostaddr") or os.environ.get("PGHOSTADDR")
    ci_postgres = (
        url == "postgresql://svtest:synthetic-ci-only@postgres:5432/sempervigil_test"
        and os.environ.get("GITHUB_ACTIONS") == "true"
    )
    if ((host not in {"localhost", "127.0.0.1", "::1"} and not host.startswith("/") and not ci_postgres)
            or "," in host or hostaddr not in {None, "127.0.0.1", "::1"}):
        pytest.fail("Use a disposable local PostgreSQL server for the revision QA")
    dbname = f"revision_qa_{uuid4().hex}"
    with psycopg.connect(url, autocommit=True) as maintenance:
        maintenance.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(dbname)))
        try:
            # Keep URI semantics for connect_db while preserving socket and auth options.
            monkeypatch.setenv("SV_DB_URL", parsed._replace(path=f"/{dbname}").geturl())
            monkeypatch.setitem(db._MIGRATIONS_APPLIED, "postgres", False)
            monkeypatch.setenv("SV_ADMIN_TOKEN", TOKEN)
            monkeypatch.setenv("SV_INFERENCE_REVISIONS_ENABLED", "1")
            monkeypatch.setenv("SV_OPENAI_MONTHLY_BUDGET_USD", "1")
            monkeypatch.setenv("SV_ARTICLE_INFERENCE_BACKEND", "local")
            monkeypatch.setenv("SV_ENABLE_ARTICLE_MARKDOWN", "0")
            monkeypatch.setenv("SV_EVENT_REVIEW_MODEL_ENABLED", "0")
            monkeypatch.setenv("SV_HUGO_SOURCE_DIR", str(tmp_path / "site-src"))
            monkeypatch.setenv("SV_HUGO_OUTPUT_DIR", str(tmp_path / "site"))
            monkeypatch.setattr(transport, "load_provider_secret", lambda conn, provider: "fixture-only")
            inputs = []

            def complete(provider_type, url, secret, model, messages, params, provider, *, context):
                assert url == "https://api.openai.com/v1" and model == "gpt-6-luna"
                assert secret == "fixture-only" and context["private_evidence"]
                inputs.append(messages[1]["content"])
                return '{"summary":"The fictional service corrected a reporting error."}'

            monkeypatch.setattr(transport, "_call_provider", complete)
            with closing(db.connect_db()) as conn:
                cfg = bootstrap_runtime_config(conn)
                cfg["paths"] = {key: str(tmp_path / key) for key in cfg["paths"]}
                set_runtime_config(conn, cfg)
                ai_service.create_provider(conn, {
                    "id": PROVIDER, "name": "Fixture transport", "type": "openai_compatible",
                    "base_url": "https://api.openai.com/v1",
                })
                model = ai_service.create_model(conn, {"provider_id": PROVIDER, "model_name": "gpt-6-luna"})
                prompt = ai_service.create_prompt(conn, {"name": "Fixture prompt", "system_template": "Summarize.",
                                                          "user_template": "{{input}}"})
                profile = ai_service.create_profile(conn, {
                    "name": "Fixture profile", "primary_provider_id": PROVIDER,
                    "primary_model_id": model["id"], "prompt_id": prompt["id"],
                })
                ai_service.set_pipeline_routing(conn, "summarize_article", profile["id"])
                storage.upsert_source(conn, {"id": "qa", "name": SOURCE, "enabled": False})
                storage.insert_articles(conn, [Article(
                    id=None, stable_id="qa-notice", original_url=ARTICLE_URL, normalized_url=ARTICLE_URL,
                    title=ARTICLE_TITLE, source_id="qa", published_at=None, published_at_source=None,
                    ingested_at=utc_now_iso(), summary=None, tags=[],
                )])
                article_id = conn.execute("SELECT id FROM articles WHERE stable_id=%s", ("qa-notice",)).fetchone()[0]
            expected_input = (
                f"Title: {ARTICLE_TITLE}\nSource: {SOURCE}\nPublished: unknown\n"
                f"URL: {ARTICLE_URL}\n\nContent:\n{ARTICLE_TITLE}\n"
            )

            def process(job_id):
                with closing(db.connect_db()) as conn:
                    assert storage.get_job(conn, job_id).queue_name == "llm_local"
                    cfg = load_runtime_config(conn)
                    conn.commit()
                    job = storage.claim_next_job(conn, "qa-worker", allowed_types=[JOB_TYPE],
                                                 allowed_queues=["llm_local"], lease_seconds=30)
                    assert job and job.id == job_id and job.status == "running"
                    worker._process_claimed_job(conn, cfg, job, logging.getLogger(__name__))

            yield article_id, expected_input, process, inputs
        finally:
            maintenance.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(dbname)))


def test_revision_api_and_worker(fixture_app):
    article, expected_input, process, inputs = fixture_app
    baseline = '{"summary":"Stored baseline for this synthetic article."}'
    generated_at = utc_now_iso()
    with closing(db.connect_db()) as conn:
        storage.update_article_summary(
            conn, article, summary_llm=baseline, summary_model="fixture-baseline",
            summary_generated_at=generated_at, summary_error=None,
        )
    spec = {
        "prompt": {"system_template": "Summarize only this synthetic fixture.", "user_template": "{{input}}"},
        "schema": {"type": "object", "required": ["summary"]},
        "profile": {"name": "API QA", "params": {"max_completion_tokens": 100}},
        "route": {"attempts": [{"provider": {"id": PROVIDER, "type": "openai_compatible"},
                                "model": {"model_name": "gpt-6-luna"}}]},
    }
    with TestClient(admin.app) as client:
        assert client.get("/ui/ai/revisions", follow_redirects=False).status_code == 303
        assert client.get(PATH + "/revisions").status_code == 401
        assert client.post(PATH + "/revisions", json={"snapshot": spec}).status_code == 401
        assert client.post("/ui/login", json={"token": TOKEN}).status_code == 200
        page = client.get("/ui/ai/revisions")
        assert page.status_code == 200
        assert '<script defer src="/ui/static/admin/inference-revisions.js">' in page.text
        assert client.get("/ui/static/admin/inference-revisions.js").status_code == 200
        draft = client.post(PATH + "/revisions", json={"snapshot": spec})
        assert draft.status_code == 201, draft.text
        revision_id = draft.json()["revision_id"]
        transition = {"revision_id": revision_id, "expected_revision_id": None,
                      "expected_generation": 0, "reason": "API fixture checked"}
        assert client.post(PATH + "/activate", json=transition).status_code == 409
        pinned_input = client.get(f"/api/v1/inference-config/articles/{article}/input").json()
        digest = sha256(expected_input.encode()).hexdigest()
        assert pinned_input["input_sha256"] == digest
        eval_url = f"{PATH}/revisions/{revision_id}/evaluate"
        stale = client.post(eval_url, json={"article_id": article, "expected_input_sha256": "0" * 64})
        assert stale.status_code == 409
        assert not inputs
        evaluation = client.post(eval_url, json={"article_id": article, "expected_input_sha256": digest})
        assert evaluation.status_code == 200, evaluation.text
        assert evaluation.json()["schema_valid"]
        assert evaluation.json()["input_sha256"] == digest
        assert evaluation.json()["baseline"] == {
            "output": baseline, "model": "fixture-baseline", "generated_at": generated_at,
        }
        stored = client.get(f"{PATH}/revisions/{revision_id}/evaluation")
        assert stored.status_code == 200
        assert stored.headers["cache-control"] == "no-store"
        assert stored.json()["baseline"] == evaluation.json()["baseline"]
        assert stored.json()["raw"] == evaluation.json()["raw"]
        assert stored.json()["input_sha256"] == digest
        assert "text" not in stored.json()
        with closing(db.connect_db()) as conn:
            assert storage.get_article_by_id(conn, article)["summary_llm"] == baseline
        assert client.post(PATH + "/activate", json=transition).status_code == 200
        assert client.post(PATH + "/activate", json=transition).status_code == 409

        endpoint = f"/admin/api/articles/{article}/summarize"
        queued = client.post(endpoint).json()
        assert queued["status"] == "queued", queued
        job_id = queued["job_id"]
        assert client.post(endpoint).json() == {"status": "already_queued", "job_id": job_id}
        process(job_id)
        jobs = client.get("/jobs", params={"job_type": JOB_TYPE}).json()["items"]
        job = next(item for item in jobs if item["id"] == job_id)
        assert job["status"] == "succeeded", job
        assert job["result"]["revision_id"] == revision_id
        digest = sha256(expected_input.encode()).hexdigest()
        assert job["result"]["input_sha256"] == digest

        rollback = {"revision_id": None, "expected_revision_id": revision_id,
                    "expected_generation": 1, "reason": "API fixture rollback"}
        assert client.post(PATH + "/rollback", json=rollback).status_code == 200
        history = client.get(PATH + "/revisions").json()
        assert history["current"] == {"revision_id": None, "generation": 2}
        assert history["revisions"] == [draft.json()]
        audit = client.get(PATH + "/audit").json()["audit"]
        assert [(row["action"], row["reason"]) for row in audit] == [
            ("rollback", rollback["reason"]), ("activate", transition["reason"]),
        ]

    with closing(db.connect_db()) as conn:
        pinned = conn.execute(
            "SELECT route_key, revision_id, input_sha256 FROM inference_job_inputs WHERE job_id=%s",
            (job_id,),
        ).fetchone()
        assert pinned == ("summarize_article", revision_id, digest)
    assert inputs == [expected_input, expected_input]


def test_revision_browser(request):
    if os.environ.get("SV_QA_BROWSER") != "1":
        pytest.skip("Set SV_QA_BROWSER=1 to run the sandboxed Chromium lifecycle")
    from admin_revision_qa import exercise

    article, expected_input, process, inputs = request.getfixturevalue("fixture_app")
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
        server = uvicorn.Server(uvicorn.Config(admin.app, log_level="warning"))
        thread = Thread(target=server.run, kwargs={"sockets": [listener]}, daemon=True)
        thread.start()
        try:
            deadline = time.monotonic() + 10
            while thread.is_alive() and not server.started and time.monotonic() < deadline:
                time.sleep(0.05)
            assert server.started, "Local admin app did not start"
            exercise(f"http://127.0.0.1:{port}", TOKEN, PROVIDER, article,
                     sha256(expected_input.encode()).hexdigest(), process)
        finally:
            server.should_exit = True
            thread.join(timeout=10)
            assert not thread.is_alive(), "Local admin app did not stop"
    assert inputs[-1] == expected_input
