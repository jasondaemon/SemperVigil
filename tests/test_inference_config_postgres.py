from concurrent.futures import ThreadPoolExecutor
import json
import os
from threading import Event
from uuid import uuid4

import psycopg
from psycopg import sql
import pytest

from sempervigil.db import DBConn
from sempervigil.migrations_pg import (
    _migrate_inference_config, _migrate_inference_evaluation_output, _migrate_inference_provenance,
)
from sempervigil.services import inference_config as config


@pytest.fixture
def database():
    url = os.environ["SV_TEST_DB_URL"]
    schema = sql.Identifier(f"inference_test_{uuid4().hex}")
    with psycopg.connect(url, autocommit=True) as admin:
        admin.execute(sql.SQL("CREATE SCHEMA {}").format(schema))
        try:
            def connect():
                conn = psycopg.connect(url)
                conn.execute(sql.SQL("SET search_path TO {}").format(schema))
                conn.commit()
                return conn

            with connect() as conn:
                conn.execute("CREATE TABLE schema_migrations (version TEXT PRIMARY KEY, applied_at TEXT)")
                conn.execute("""CREATE TABLE jobs (
                    id TEXT PRIMARY KEY, status TEXT, result_json TEXT, locked_by TEXT, locked_at TEXT
                )""")
                _migrate_inference_config(DBConn(conn, "postgres"))
                _migrate_inference_config(DBConn(conn, "postgres"))
                _migrate_inference_provenance(DBConn(conn, "postgres"))
                _migrate_inference_provenance(DBConn(conn, "postgres"))
                _migrate_inference_evaluation_output(DBConn(conn, "postgres"))
                _migrate_inference_evaluation_output(DBConn(conn, "postgres"))
            yield connect
        finally:
            admin.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(schema))


def snapshot(template="Treat source material as evidence.\n"):
    return {
        "prompt": {"system_template": template, "user_template": "{{input}}"},
        "schema": {
            "type": "object",
            "properties": {"summary": {"type": "string"}, "confidence": {"type": "number"}},
        },
        "profile": {"name": "review", "params": {"max_completion_tokens": 100}},
        "route": {"attempts": [
            {"provider": {"id": "openai", "type": "openai_compatible"},
             "model": {"model_name": "primary", "default_params": {"reasoning_effort": "low"}}},
            {"provider": {"id": "openai", "type": "openai_compatible"},
             "model": {"model_name": "fallback"}},
        ]},
    }


def test_illustration_asset_reuse_keeps_one_budget_charge(database, monkeypatch):
    from datetime import datetime, timezone
    from decimal import Decimal
    from sempervigil import illustration_assets, openai_budget

    monkeypatch.setenv("SV_OPENAI_MONTHLY_BUDGET_USD", "90")
    monkeypatch.setattr(openai_budget, "_connect", database)
    with database() as conn:
        conn.execute(openai_budget.SCHEMA)
        conn.execute("CREATE TABLE articles (id BIGINT PRIMARY KEY)")
        conn.execute("INSERT INTO articles VALUES (42),(43)")
        for _ in range(2):
            for statement in illustration_assets.SCHEMA:
                conn.execute(statement)
    payload = {"model": openai_budget.IMAGE_MODEL, "size": "1200x800", "quality": "low", "n": 1}
    asset_id = openai_budget.reserve(payload, openai_budget.IMAGE_STAGE, image_cap=Decimal("1"))
    openai_budget.finish(asset_id, {"usage": {"input_tokens": 100, "output_tokens": 400}}, job_id="job-42")
    with database() as conn:
        illustration_assets.record(
            conn, asset_id=asset_id, article_id=42, job_id="job-42", subject="Conceptual artwork",
            prompt="Exact prompt", style_version="test-v1", model=payload["model"], quality="low",
            generated_at=datetime.now(timezone.utc), metadata={"alt": "Editorial illustration",
                "url": "illustrations/42/hero.webp", "width": 1200, "height": 800, "bytes": 150000,
                "sha256": "a" * 64},
        )
        illustration_assets.mark_published(conn, 42, asset_id)
        illustration_assets.assign(conn, 43, asset_id)
        illustration_assets.assign(conn, 43, asset_id)
        illustration_assets.mark_published(conn, 43, asset_id)
        assert conn.execute("SELECT source_article_id, prompt, depicted_objects FROM illustration_assets").fetchall() == [(42, "Exact prompt", None)]
        assert conn.execute("SELECT article_id FROM article_illustration_assignments ORDER BY article_id").fetchall() == [(42,), (43,)]
        assert conn.execute("SELECT COUNT(*), SUM(charged_usd) FROM openai_budget_calls").fetchone() == (1, Decimal("0.012500"))


def test_hosted_budget_concurrent_reservations_and_ambiguous_hold(database, monkeypatch):
    from decimal import Decimal
    from sempervigil import openai_budget

    payload = {"model": "gpt-6-luna", "max_completion_tokens": 1000}
    reservation = openai_budget._reserved_cost(payload)
    monkeypatch.setenv("SV_OPENAI_MONTHLY_BUDGET_USD", str(reservation))
    monkeypatch.setattr(openai_budget, "_connect", database)
    with database() as conn:
        conn.execute(openai_budget.SCHEMA)

    def reserve():
        try:
            return openai_budget.reserve(payload, "summarize_article")
        except openai_budget.BudgetExceeded:
            return None

    with ThreadPoolExecutor(max_workers=2) as threads:
        admissions = list(threads.map(lambda _: reserve(), range(2)))
    call_id, = [call for call in admissions if call is not None]
    openai_budget.finish(call_id, None)
    assert reserve() is None
    with database() as conn:
        state = conn.execute("SELECT status,reserved_usd,charged_usd FROM openai_budget_calls").fetchone()
        assert state == ("reserved", reservation, Decimal("0"))
    openai_budget.finish(call_id, {"usage": {"prompt_tokens": 10, "completion_tokens": 10}})
    with database() as conn:
        held, charged = conn.execute("SELECT reserved_usd,charged_usd FROM openai_budget_periods").fetchone()
        assert held == 0
        assert 0 < charged < reservation


@pytest.mark.parametrize("route", [
    "article_enrich_products", "cve_enrich_products",
    "article_enrich_threat_actors", "cve_enrich_threat_actors",
])
def test_extraction_worker_pins_the_revision_and_rejects_changed_input(database, monkeypatch, route):
    from types import SimpleNamespace

    from sempervigil.llm import router as transport
    from sempervigil.worker import _GUARDED_ATTEMPT_KEY, _pin_worker_revision, _run_revision_aware_inference

    calls = []
    monkeypatch.setenv("SV_INFERENCE_REVISIONS_ENABLED", "1")

    def evaluate(conn, revision, text, *, admission_stage, job_id):
        assert admission_stage is None
        assert job_id == "extract-job"
        with database() as observer:
            row = observer.execute("SELECT result_json FROM jobs WHERE id='extract-job'").fetchone()
            assert json.loads(row[0])[_GUARDED_ATTEMPT_KEY] == revision["revision_id"]
        calls.append(revision["revision_id"])
        return {"revision_id": revision["revision_id"], "raw": '{"items":[]}',
                "parsed": {"items": []}, "schema_valid": True}

    monkeypatch.setattr(transport, "run_inference_revision", evaluate)
    with database() as raw:
        conn = DBConn(raw, "postgres")
        revision = config.create_draft(conn, route, snapshot(), actor="test")
        config.activate(conn, route, revision["revision_id"], expected_current=config.get_current(conn, route),
                        actor="test", reason="Worker test")
        job = SimpleNamespace(id="extract-job", job_type=route, locked_by="worker", locked_at="claim")
        conn.execute("INSERT INTO jobs VALUES (%s, 'running', NULL, %s, %s)",
                     (job.id, job.locked_by, job.locked_at))
        pin = _pin_worker_revision(conn, job, route, "Frozen source.")
        result = _run_revision_aware_inference(conn, job, route, "Frozen source.", None, {}, pin)
        assert result["revision_id"] == revision["revision_id"]
        with pytest.raises(config.RevisionConflict, match="input_changed"):
            _pin_worker_revision(conn, job, route, "Edited source.")
        with pytest.raises(ValueError, match="attempt_already_started"):
            _run_revision_aware_inference(conn, job, route, "Frozen source.", None, {}, pin)
    assert calls == [revision["revision_id"]]


def test_extraction_activation_requires_positive_and_negative_receipts(database, monkeypatch):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from sempervigil.inference_config_api import router
    from sempervigil.llm import router as transport

    monkeypatch.setenv("SV_ADMIN_TOKEN", "test-admin-token")
    monkeypatch.setenv("SV_INFERENCE_REVISIONS_ENABLED", "1")
    items = [{"vendor": "Example", "product": "Console"}]
    monkeypatch.setattr(transport, "run_inference_revision", lambda conn, rev, text: {
        "raw": "{}",
        "parsed": {"items": items if text == "Positive fixture." else []},
        "schema_valid": True,
    })
    app = FastAPI()
    app.include_router(router(lambda _: None, lambda: DBConn(database(), "postgres")))
    client = TestClient(app)
    path = "/api/v1/inference-config/routes/article_enrich_products"
    revision_id = client.post(path + "/revisions", json={"snapshot": snapshot()}).json()["revision_id"]
    evaluate = f"{path}/revisions/{revision_id}/evaluate"
    activate = {"revision_id": revision_id, "expected_revision_id": None,
                "expected_generation": 0, "reason": "Qualified two fixtures"}
    assert client.post(evaluate, json={"text": "Positive fixture.", "expected_items": items}).json()["qualification_passed"]
    assert client.post(path + "/activate", json=activate).status_code == 409
    assert client.post(evaluate, json={"text": "Negative fixture.", "expected_items": []}).json()["qualification_passed"]
    assert client.post(path + "/activate", json=activate).status_code == 200


def test_revision_api_authentication_and_committed_draft(database, monkeypatch):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from sempervigil.admin import _require_admin_token
    from sempervigil.inference_config_api import router

    monkeypatch.setenv("SV_ADMIN_TOKEN", "test-admin-token")
    app = FastAPI()
    app.include_router(router(_require_admin_token, lambda: DBConn(database(), "postgres")))
    client = TestClient(app)
    path = "/api/v1/inference-config/routes/summarize_article/revisions"
    assert client.get(path).status_code == 401
    headers = {"X-Admin-Token": "test-admin-token"}
    response = client.post(path, headers=headers, json={"snapshot": snapshot()})
    assert response.status_code == 201, response.text
    result = client.get(path, headers=headers).json()
    assert result["current"] == {"revision_id": None, "generation": 0}
    assert result["revisions"] == [response.json()]
    monkeypatch.delenv("SV_ADMIN_TOKEN")
    assert client.get(path).status_code == 503


def test_workspace_revision_audit_uses_browser_subject(database, monkeypatch):
    from fastapi import FastAPI, HTTPException, Request
    from fastapi.testclient import TestClient
    from sempervigil.inference_config_api import router

    monkeypatch.delenv("SV_ADMIN_TOKEN", raising=False)

    def authorize(request: Request):
        if request.cookies.get("test-browser") != "session":
            raise HTTPException(401)

    app = FastAPI()
    prefix = "/api/v1/admin-workspace/inference-config"
    app.include_router(router(
        authorize, lambda: DBConn(database(), "postgres"),
        prefix=prefix, browser_actor=lambda request: "verified-subject",
    ))
    client = TestClient(app)
    url = prefix + "/routes/summarize_article/revisions"
    payload = {"snapshot": snapshot()}
    assert client.post(url, json=payload, headers={"X-Admin-Token": "irrelevant"}).status_code == 401
    client.cookies.set("test-browser", "session")
    response = client.post(url, json=payload)
    assert response.status_code == 201
    assert response.json()["created_by"] == "verified-subject"


def test_revision_evaluation_executes_the_stored_snapshot(database, monkeypatch):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from sempervigil.admin import _require_admin_token
    from sempervigil.inference_config_api import router
    from sempervigil.llm import router as transport

    monkeypatch.setenv("SV_ADMIN_TOKEN", "test-admin-token")
    monkeypatch.setenv("SV_OPENAI_MONTHLY_BUDGET_USD", "90")
    monkeypatch.setenv("SV_INFERENCE_REVISIONS_ENABLED", "1")
    monkeypatch.setattr(transport, "get_provider", lambda conn, pid: {
        "is_enabled": True, "type": "openai_compatible",
    })
    monkeypatch.setattr(transport, "load_provider_secret", lambda conn, pid: "test-only")
    calls = []

    def complete(provider_type, url, secret, model, messages, params, provider, *, context):
        calls.append((url, model, messages, params, context))
        return '{"summary":"Evidence checked."}'

    monkeypatch.setattr(transport, "_call_provider", complete)
    app = FastAPI()
    app.include_router(router(_require_admin_token, lambda: DBConn(database(), "postgres")))
    client = TestClient(app, headers={"X-Admin-Token": "test-admin-token"})
    path = "/api/v1/inference-config/routes/summarize_article/revisions"
    spec = snapshot("Use the pinned prompt.")
    spec["route"]["attempts"] = spec["route"]["attempts"][:1]
    spec["route"]["attempts"][0]["model"]["model_name"] = "gpt-6-luna"
    revision = client.post(path, json={"snapshot": spec}).json()
    transitions = "/api/v1/inference-config/routes/summarize_article"
    activation = {"revision_id": revision["revision_id"], "expected_revision_id": None,
                  "expected_generation": 0, "reason": "Verified source fidelity."}
    assert client.post(transitions + "/activate", json=activation).status_code == 409
    result = client.post(path + f"/{revision['revision_id']}/evaluate", json={"text": "Public fixture."})
    assert result.status_code == 200, result.text
    assert result.json()["revision_id"] == revision["revision_id"]
    assert result.json()["schema_valid"] is True
    assert len(calls) == 1
    assert calls[0][2][0]["content"] == "Use the pinned prompt."
    assert calls[0][3]["max_tokens"] == 100
    assert client.get(path).json()["current"] == {"revision_id": None, "generation": 0}
    assert client.post(transitions + "/activate", json=activation).status_code == 200
    assert client.post(transitions + "/activate", json=activation).status_code == 409
    from hashlib import sha256
    from types import SimpleNamespace

    from sempervigil.worker import _pin_worker_revision, _run_revision_aware_inference

    worker_input = "Pinned article input."
    expected_digest = sha256(worker_input.encode()).hexdigest()
    with database() as conn:
        first = config.pin_job_revision(DBConn(conn, "postgres"), "job-1", "summarize_article", "a" * 64)
        assert first["revision_id"] == revision["revision_id"]
        profile = {}
        job = SimpleNamespace(id="worker-job", job_type="summarize_article_llm",
                              locked_by="worker", locked_at="claim")
        conn.execute("INSERT INTO jobs VALUES (%s, 'running', NULL, %s, %s)",
                     (job.id, job.locked_by, job.locked_at))
        db = DBConn(conn, "postgres")
        pin = _pin_worker_revision(db, job, "summarize_article", worker_input)
        worker_result = _run_revision_aware_inference(
            db, job, "summarize_article", worker_input, None, profile, pin
        )
        assert worker_result["revision_id"] == revision["revision_id"]
        assert worker_result["input_sha256"] == expected_digest
        assert profile["model_name"] == "gpt-6-luna"
    rollback = {"revision_id": None, "expected_revision_id": revision["revision_id"],
                "expected_generation": 1, "reason": "Verify rollback."}
    assert client.post(transitions + "/rollback", json=rollback).status_code == 200
    with database() as raw:
        conn = DBConn(raw, "postgres")
        assert config.pin_job_revision(conn, "job-1", "summarize_article", "a" * 64) == first
        assert config.pin_job_revision(conn, "worker-job", "summarize_article", expected_digest) == revision
        assert config.pin_job_revision(conn, "job-2", "summarize_article", "a" * 64) is None
        with pytest.raises(config.RevisionConflict, match="input_changed"):
            config.pin_job_revision(conn, "job-1", "summarize_article", "b" * 64)

    from sempervigil import storage
    from sempervigil.models import Job

    monkeypatch.setattr(storage, "get_job", lambda conn, job_id: Job(
        id=job_id, job_type="summarize_article_llm", status="succeeded", priority=0,
        payload={"private": "must not serialize"}, result=None, requested_at="2026-11-26T00:00:00Z",
        started_at=None, finished_at=None, locked_by=None, locked_at=None, error=None,
        queue_name="openai", attempt_count=1, max_attempts=2,
    ) if job_id == "worker-job" else None)
    job_url = "/api/v1/inference-config/jobs/worker-job"
    job_result = client.get(job_url).json()
    assert job_result["status"] == "succeeded"
    assert job_result["revisions"] == [{"route": "summarize_article",
        "revision_id": revision["revision_id"], "input_sha256": expected_digest}]
    assert "payload" not in job_result
    assert client.get("/api/v1/inference-config/jobs/missing").status_code == 404
    assert TestClient(app).get(job_url).status_code == 401
    with database() as conn:
        conn.execute("CREATE TABLE articles (id BIGINT, title TEXT, source_id TEXT, content_text TEXT)")
        conn.execute("""
            INSERT INTO articles VALUES (1, 'Public report', 'publisher', 'Article text'),
                (2, 'Public report without text', 'publisher', NULL),
                (3, 'Different article', 'publisher', 'Another body')
        """)
    article_url = "/api/v1/inference-config/articles"
    assert TestClient(app).get(article_url).status_code == 401
    assert client.get(article_url, params={"query": "PUBLIC REPORT"}).json() == {
        "articles": [{"id": 1, "title": "Public report", "source_id": "publisher"}],
    }

    from sempervigil.services import ai_service

    monkeypatch.setattr(ai_service, "get_active_profile_for_stage", lambda conn, route: (
        {"name": "Summary", "prompt_id": "prompt-v1", "primary_model_id": "current-model"}, "active"
    ))
    monkeypatch.setattr(ai_service, "get_prompt", lambda conn, key: {
        "id": key, "name": "Summary prompt", "version": "1",
        "system_template": "Summarize source evidence.", "user_template": "{{input}}",
    })
    monkeypatch.setattr(ai_service, "list_providers", lambda conn: [{
        "id": "openai", "is_enabled": True, "type": "openai_compatible",
        "key_last4": "1234",
    }])
    monkeypatch.setattr(ai_service, "list_models", lambda conn: [])
    monkeypatch.setattr(ai_service, "get_model", lambda conn, model_id: {"model_name": "current-model"})
    current_url = transitions + "/current-settings"
    assert TestClient(app).get(current_url).status_code == 401
    current = client.get(current_url).json()
    assert current["origin"] == "existing"
    assert current["model_name"] == "current-model"
    assert current["prompt"]["system_template"] == "Summarize source evidence."
    starter = client.get(transitions + "/starter")
    assert starter.status_code == 200
    assert "key_last4" not in starter.text
    assert starter.json()["route"]["attempts"][0]["model"]["model_name"] == "gpt-6-luna"
    summary_prompt = starter.json()["prompt"]
    assert "Distinguish product-level security and privacy claims" in summary_prompt["system_template"]
    assert "id" not in summary_prompt and "version" not in summary_prompt
    assert client.post(path, json={"snapshot": starter.json()}).status_code == 201
    context = client.get("/api/v1/inference-config/routes/article_context_pack/starter").json()
    assert context["profile"]["params"]["max_completion_tokens"] == 2048
    assert "Omit unsupported entries" in context["prompt"]["system_template"]
    assert "Extract only entities material" in context["prompt"]["system_template"]
    assert "Preserve material conditions and exceptions" in context["prompt"]["system_template"]
    assert "id" not in context["prompt"] and "version" not in context["prompt"]
    monkeypatch.setattr(ai_service, "get_active_profile_for_stage", lambda conn, route: (None, "no_routing"))
    assert client.get(current_url).json()["reason"] == "no_routing"
    assert client.get(transitions + "/starter").json()["detail"]["reason"] == "no_routing"


def test_revision_lifecycle_and_database_immutability(database):
    route = "review"
    with database() as conn:
        original_state = config.get_current(conn, route)
        assert original_state == {"revision_id": None, "generation": 0}
        original = snapshot()
        first = config.create_draft(conn, route, original, actor="editor")
        second = config.create_draft(conn, route, snapshot("Be concise."), actor="editor")
        assert config.get_current(conn, route) == original_state
        assert config.list_audit(conn, route) == []
        assert config.list_revisions(conn, route) == [second, first]
        first_id, second_id = first["revision_id"], second["revision_id"]
        reloaded = config.get_revision(conn, first_id)
        assert reloaded == first
        assert reloaded["snapshot"] == original
        assert list(reloaded["snapshot"]["schema"]["properties"]) == ["summary", "confidence"]
        config.activate(conn, route, first_id, expected_current=original_state,
                        actor="operator", reason="first rollout")
        first_state = config.get_current(conn, route)
        with pytest.raises(ValueError, match="never been active"):
            config.rollback(conn, route, second_id, expected_current=first_state,
                            actor="operator", reason="unqualified")
        config.activate(conn, route, second_id, expected_current=first_state,
                        actor="operator", reason="new prompt")
        config.rollback(conn, route, first_id, expected_current=config.get_current(conn, route),
                        actor="operator", reason="restore prompt")
        with pytest.raises(config.RevisionConflict):
            config.activate(conn, route, second_id, expected_current=first_state,
                            actor="operator", reason="stale after rollback")
        config.rollback(conn, route, None, expected_current=config.get_current(conn, route),
                        actor="operator", reason="restore legacy")
        assert config.get_current(conn, route) == {"revision_id": None, "generation": 4}
        audit = config.list_audit(conn, route)
        assert [(a["from_revision_id"], a["to_revision_id"], a["action"]) for a in audit] == [
            (first_id, None, "rollback"), (second_id, first_id, "rollback"),
            (first_id, second_id, "activate"), (None, first_id, "activate"),
        ]
        assert (audit[0]["actor"], audit[0]["reason"]) == ("operator", "restore legacy")
        for command in (
            "UPDATE inference_config_revisions SET snapshot='{}'",
            "DELETE FROM inference_config_audit",
            "TRUNCATE inference_config_audit",
        ):
            with pytest.raises(psycopg.errors.ObjectNotInPrerequisiteState):
                with conn.transaction():
                    conn.execute(command)


def test_validation_and_cross_route_rejection(database):
    with database() as conn:
        value = snapshot()
        value["profile"]["params"]["nested"] = [{"OPENAI_API_KEY": "do not store"}]
        with pytest.raises(ValueError, match="credential-bearing"):
            config.create_draft(conn, "review", value, actor="editor")
        value = snapshot()
        value["route"]["attempts"][0]["provider"]["base_url"] = "https://user:key@example.test"
        with pytest.raises(ValueError, match="without credentials"):
            config.create_draft(conn, "review", value, actor="editor")
        value = snapshot()
        value["schema"] = {"type": "invalid"}
        with pytest.raises(ValueError, match="invalid JSON Schema"):
            config.create_draft(conn, "review", value, actor="editor")
        assert config.list_revisions(conn, "review") == []
        other = config.create_draft(conn, "another_route", snapshot(), actor="editor")
        with pytest.raises(config.RevisionNotFound):
            config.activate(conn, "review", other["revision_id"],
                            expected_current=config.get_current(conn, "review"),
                            actor="operator", reason="wrong route")


def test_concurrent_activation_and_transaction_rollback(database):
    route = "review"
    with database() as conn:
        expected = config.get_current(conn, route)
        first = config.create_draft(conn, route, snapshot(), actor="editor")
        second = config.create_draft(conn, route, snapshot("Revised"), actor="editor")

    before_update = Event()

    def competing_activation():
        with database() as conn:
            class ObserveUpdate:
                def execute(self, statement, params):
                    if "WITH changed AS" in statement:
                        before_update.set()
                    return conn.execute(statement, params)

            with pytest.raises(config.RevisionConflict):
                config.activate(ObserveUpdate(), route, second["revision_id"],
                                expected_current=expected, actor="second", reason="rollout")

    with ThreadPoolExecutor(max_workers=1) as pool, database() as conn:
        first_event = config.activate(conn, route, first["revision_id"],
                                      expected_current=expected, actor="first", reason="rollout")
        future = pool.submit(competing_activation)
        assert before_update.wait(timeout=5)
        conn.commit()
        future.result(timeout=5)
        assert config.list_audit(conn, route) == [first_event]
        prior = config.get_current(conn, route)
        config.activate(conn, route, second["revision_id"], expected_current=prior,
                        actor="operator", reason="discard transaction")
        conn.rollback()
        assert config.get_current(conn, route) == prior
        assert config.list_audit(conn, route) == [first_event]


def test_release_qualification_is_insert_only_and_keeps_draft_inactive(database, monkeypatch):
    import runpy
    from pathlib import Path

    from sempervigil import openai_budget

    tool = runpy.run_path(str(Path(__file__).resolve().parents[1] / "tools/qualify-issue25-production-summary.py"))
    register = tool["register"]
    call_id = str(uuid4())
    draft_snapshot = snapshot()
    snapshot_hash = tool["sha"](json.dumps(
        draft_snapshot, sort_keys=True, ensure_ascii=False, separators=(",", ":"),
    ).encode())
    input_hash = tool["sha"](b"rendered")
    for name, value in {
        "INPUT_SHA": input_hash, "SNAPSHOT_SHA": snapshot_hash,
        "_article_evaluation_input": lambda *_: ({"content_text": "source"}, "rendered"),
    }.items():
        monkeypatch.setitem(register.__globals__, name, value)

    with database() as conn:
        dbname, role = conn.execute("SELECT current_database(), current_user").fetchone()
        monkeypatch.setitem(register.__globals__, "DATABASE", dbname)
        conn.execute(openai_budget.SCHEMA)
        draft = config.create_draft(conn, "summarize_article", draft_snapshot, actor="release-test")
        monkeypatch.setitem(register.__globals__, "REVISION", draft["revision_id"])
        job_result = {"ok": True, "revision_id": draft["revision_id"],
                      "input_sha256": input_hash, "summary": "Synthetic summary"}
        result = json.dumps(job_result, indent=2)
        reviewed_digest = tool["canonical_json_sha"](job_result)
        assert tool["sha"](result.encode()) != reviewed_digest
        monkeypatch.setitem(register.__globals__, "RESULT_SHA", reviewed_digest)
        conn.execute("ALTER TABLE jobs ADD job_type TEXT, ADD queue_name TEXT, ADD payload_json TEXT")
        conn.execute("""
            INSERT INTO jobs(id,status,job_type,queue_name,payload_json,result_json)
            VALUES (%s,'succeeded','summarize_article_llm','issue25-private-summary',%s,%s)
        """, (tool["JOB"], json.dumps({"article_id": tool["TARGET"]}), result))
        conn.execute("""
            INSERT INTO inference_job_inputs(job_id,route_key,revision_id,input_sha256)
            VALUES (%s,'summarize_article',%s,%s)
        """, (tool["JOB"], draft["revision_id"], input_hash))
        conn.execute("""CREATE TABLE articles (
            id BIGINT PRIMARY KEY, summary_llm TEXT, summary_model TEXT, meta_json TEXT,
            has_full_content INTEGER, content_text TEXT, extracted_text_path TEXT
        )""")
        conn.execute("""
            INSERT INTO articles VALUES (%s,%s,'gpt-6-luna','{"suppressed":true}',0,NULL,NULL)
        """, (tool["TARGET"], json.dumps({"summary": "Synthetic summary"})))
        conn.execute("INSERT INTO openai_budget_periods(period,cap_usd) VALUES ('2026-11',90)")
        conn.execute("""
            INSERT INTO openai_budget_calls(id,period,model,stage,reserved_usd,charged_usd,status,response_id)
            VALUES (%s,'2026-11','gpt-6-luna',%s,0.001398,0.000307,'charged','fixture-response')
        """, (call_id, tool["STAGE"]))
        changed = json.dumps({**job_result, "summary": "Different summary"})
        conn.execute("UPDATE jobs SET result_json=%s WHERE id=%s", (changed, tool["JOB"]))
        with pytest.raises(ValueError, match="canonical_job_pin_mismatch"):
            register(conn, role=role)
        conn.execute("UPDATE jobs SET result_json=%s WHERE id=%s", (result, tool["JOB"]))
        register(conn, role=role)
        assert conn.execute("SELECT COUNT(*) FROM inference_config_evaluations").fetchone() == (0,)
        register(conn, role=role, apply=True)
        assert conn.execute("SELECT schema_valid FROM inference_config_evaluations").fetchone() == (True,)
        assert config.get_current(conn, "summarize_article") == {"revision_id": None, "generation": 0}
        with pytest.raises(ValueError, match="qualification_already_exists"):
            register(conn, role=role, apply=True)
