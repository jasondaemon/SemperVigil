"""Verify event catalog bindings and paid admission without a live provider."""
import io
import json
import os
from uuid import uuid4

import psycopg
from psycopg import sql
import pytest

from sempervigil import (
    event_composition_audit_jobs,
    event_composition_jobs,
    event_composition_repair_jobs,
    event_fact_curation_jobs,
    openai_budget,
)
from sempervigil.db import DBConn
from sempervigil.llm import router
from sempervigil.migrations_pg import apply_migrations_pg
from sempervigil.services import ai_service


@pytest.fixture
def catalog(monkeypatch):
    url = os.environ["SV_TEST_DB_URL"]
    schema = sql.Identifier(f"event_profile_test_{uuid4().hex}")
    with psycopg.connect(url, autocommit=True) as admin:
        admin.execute(sql.SQL("CREATE SCHEMA {}").format(schema))
        try:
            def connect():
                return psycopg.connect(url, options=f"-c search_path={schema.as_string(admin)}")

            monkeypatch.setattr(openai_budget, "_connect", connect)
            with connect() as conn:
                apply_migrations_pg(DBConn(conn, "postgres"))
                conn.execute(openai_budget.SCHEMA)
                conn.commit()
                yield conn
        finally:
            admin.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(schema))


@pytest.mark.parametrize("jobs", [
    event_composition_jobs,
    event_composition_audit_jobs,
    event_composition_repair_jobs,
    event_fact_curation_jobs,
], ids=lambda jobs: jobs.JOB_TYPE)
def test_event_job_requires_exact_profile_and_budget(catalog, monkeypatch, jobs):
    conn = catalog
    monkeypatch.setenv("SV_EVENT_LEDGER_COMPOSITION_ENABLED", "1")
    monkeypatch.setenv("SV_OPENAI_MONTHLY_BUDGET_USD", "90")
    monkeypatch.setattr(jobs, "load_provider_secret", lambda *_: "offline-test-secret")
    provider = ai_service.create_provider(conn, {
        "name": "Event inference",
        "type": "openai_compatible",
        "base_url": router.OFFICIAL_OPENAI_BASE,
    })
    model = ai_service.create_model(conn, {
        "provider_id": provider["id"], "model_name": "gpt-5.6-terra",
    })
    prompt = ai_service.create_prompt(conn, {
        "name": "catalog placeholder", "system_template": "ignored",
        "user_template": "{{input}}",
    })
    profile_data = {
        "primary_provider_id": provider["id"],
        "primary_model_id": model["id"],
        "prompt_id": prompt["id"],
        "params": {"max_completion_tokens": 7, "store": True},
    }
    profile = ai_service.create_profile(conn, {"name": "initial", **profile_data})
    replacement = ai_service.create_profile(conn, {"name": "replacement", **profile_data})
    ai_service.set_pipeline_routing(conn, "unrelated_stage", profile["id"])

    with pytest.raises(ValueError, match="no_routing"):
        jobs.configuration(conn)
    ai_service.set_pipeline_routing(conn, jobs.JOB_TYPE, profile["id"])
    selected_model, selected_provider, generation = jobs.configuration(conn)
    assert (selected_model["id"], selected_provider["id"]) == (model["id"], provider["id"])

    request = {"generation": generation, "schema": {"type": "object"}, "input": "Synthetic record"}
    ai_service.set_pipeline_routing(conn, jobs.JOB_TYPE, replacement["id"])
    calls = []

    class Reply(io.BytesIO):
        headers = {}

        def getcode(self):
            return 200

    def fake_open(http_request, *, timeout):
        assert conn.execute(
            "SELECT model, stage, status FROM openai_budget_calls"
        ).fetchall() == [("gpt-5.6-terra", jobs.JOB_TYPE, "reserved")]
        assert http_request.full_url == router.OFFICIAL_OPENAI_BASE + "/chat/completions"
        calls.append(json.loads(http_request.data))
        return Reply(json.dumps({
            "id": "synthetic-completion",
            "choices": [{"finish_reason": "stop", "message": {"content": "{}"}}],
            "usage": {"prompt_tokens": 100, "completion_tokens": 10},
        }).encode())

    monkeypatch.setattr(router, "_open_official_request", fake_open)
    with pytest.raises(ValueError, match="configuration_changed"):
        jobs.complete(conn, "old-job", request)

    request["generation"] = jobs.configuration(conn)[2]
    with monkeypatch.context() as without_cap:
        without_cap.delenv("SV_OPENAI_MONTHLY_BUDGET_USD")
        with pytest.raises(openai_budget.BudgetExceeded, match="budget_required"):
            jobs.complete(conn, "no-budget", request)
    assert not calls

    assert jobs.complete(conn, "current-job", request) == "{}"
    payload, = calls
    assert payload["model"] == "gpt-5.6-terra"
    assert payload["messages"][0]["content"] != "ignored"
    assert payload["store"] is False
    assert payload["max_completion_tokens"] == jobs.PARAMS["max_completion_tokens"]
    assert payload["response_format"]["json_schema"]["strict"] is True
    assert conn.execute("SELECT status FROM openai_budget_calls").fetchall() == [("charged",)]
    assert conn.execute(
        "SELECT provider_id, model_id, ok FROM llm_runs WHERE job_id='current-job'"
    ).fetchone() == (provider["id"], model["id"], 1)

    conn.execute("UPDATE llm_profiles SET fallback_json='[{}]' WHERE id=%s", (replacement["id"],))
    with pytest.raises(ValueError, match="fallback_not_allowed"):
        jobs.complete(conn, "fallback-job", request)
    conn.execute("UPDATE llm_profiles SET fallback_json=NULL WHERE id=%s", (replacement["id"],))
    conn.execute("UPDATE llm_providers SET base_url='https://proxy.example/v1' WHERE id=%s",
                 (provider["id"],))
    with pytest.raises(ValueError, match="official_openai_connection_required"):
        jobs.complete(conn, "proxy-job", request)
    assert len(calls) == 1
