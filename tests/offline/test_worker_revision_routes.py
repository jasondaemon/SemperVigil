from hashlib import sha256
import json
import logging
import socket
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from sempervigil import article_hosted_jobs, openai_budget, worker
from sempervigil.llm import router
from sempervigil.services import article_metadata_production, inference_config


pytestmark = pytest.mark.offline
_REAL_HTTP_REQUEST = router._http_request

ROUTES = [
    ("summarize_article_llm", "summarize_article"),
    ("summarize_article_context_llm", "article_context_pack"),
    ("article_enrich_products", "article_enrich_products"),
    ("article_enrich_threat_actors", "article_enrich_threat_actors"),
    ("cve_enrich_llm", "cve_enrich_products"),
    ("cve_enrich_threat_actors", "cve_enrich_threat_actors"),
]


@pytest.fixture
def worker_fixture(monkeypatch):
    monkeypatch.setattr(article_metadata_production, "enqueue_automatic", Mock())
    conn = Mock()
    conn.execute.return_value.rowcount = 1
    saved = {}
    monkeypatch.setenv("SV_INFERENCE_REVISIONS_ENABLED", "1")
    monkeypatch.setenv("SV_OPENAI_MONTHLY_BUDGET_USD", "90")
    monkeypatch.setenv("SV_ARTICLE_INFERENCE_BACKEND", "hosted")
    monkeypatch.setenv("SV_REGULATORY_FEED_START_DAY", "2026-01-01")
    monkeypatch.setattr(article_hosted_jobs, "analyze", Mock(side_effect=AssertionError("hosted route used")))
    monkeypatch.setattr(worker, "get_article_by_id", Mock(return_value={
        "source_id": "fixture", "title": "Fixture", "content_text": "Synthetic defensive metadata.",
        "brief_day": "2026-02-01",
    }))
    monkeypatch.setattr(worker, "get_cve", Mock(return_value={"description_text": "Synthetic metadata."}))
    monkeypatch.setattr(worker, "get_source_name", Mock(return_value="Fixture"))
    for name in (
        "get_article_threat_actors", "get_cve_threat_actors", "list_article_cve_ids",
        "list_event_ids_for_article",
    ):
        monkeypatch.setattr(worker, name, Mock(return_value=[]))
    monkeypatch.setattr(worker, "count_products_for_article", Mock(return_value=0))
    monkeypatch.setattr(worker, "try_acquire_lease", Mock(return_value=True))
    monkeypatch.setattr(worker, "is_job_canceled", Mock(return_value=False))
    monkeypatch.setattr(worker, "has_pending_article_job", Mock(return_value=True))
    for name in (
        "update_article_summary", "update_article_context_pack", "mark_build_dirty", "insert_llm_run",
        "_maybe_enqueue_event_article_review", "_maybe_enqueue_article_product_enrich",
        "_maybe_enqueue_context_pack", "_enqueue_write_from_article", "release_lease",
        "_record_llm_parse_metric", "mark_cve_products_checked", "mark_cve_threat_actors_checked",
        "mark_article_products_checked", "mark_article_threat_actors_checked", "_article_enrichment_error",
    ):
        monkeypatch.setattr(worker, name, Mock())
    monkeypatch.setattr(worker, "_llm_profile_labels", Mock(return_value={}))
    monkeypatch.setattr(worker, "get_active_profile_for_stage", Mock(return_value=(None, "provider_missing")))
    monkeypatch.setattr(worker, "get_profile", Mock(return_value=None))
    monkeypatch.setattr(worker, "run_pipeline_stage", Mock(side_effect=AssertionError("legacy inference used")))
    monkeypatch.setattr(router, "get_provider", Mock(return_value={
        "is_enabled": True, "type": "openai_compatible",
    }))
    monkeypatch.setattr(router, "load_provider_secret", Mock(return_value="fixture-only"))
    http = Mock()
    monkeypatch.setattr(router, "_http_request", http)

    def pin_revision(_, job_id, stage, digest):
        saved[(job_id, stage)] = digest
        return {
            "revision_id": stage + "-fixture",
            "route_key": stage,
            "snapshot": {
                "prompt": {"system_template": f"Fixture for {stage}", "user_template": "{{input}}"},
                "profile": {"params": {"max_completion_tokens": 80}},
                "route": {"attempts": [{
                    "provider": {"id": "official", "type": "openai_compatible"},
                    "model": {"id": "luna", "model_name": "gpt-6-luna"},
                }]},
                "schema": {"type": "object"},
            },
        }

    monkeypatch.setattr(inference_config, "pin_job_revision", Mock(side_effect=pin_revision))
    return conn, http, saved


def _job(job_type, *, result=None):
    return SimpleNamespace(id="fixture-job", job_type=job_type, result=result, locked_by="worker",
                           locked_at="claim", payload={"article_id": 7, "cve_id": "CVE-2026-0001",
                                                       "profile_id": "removed-legacy-profile"})


@pytest.mark.parametrize("valid", [True, False])
def test_summary_refresh_only_replaces_valid_summary_and_skips_enrichment(worker_fixture, monkeypatch, valid):
    conn, _, _ = worker_fixture
    job = _job("summarize_article_llm")
    job.payload["summary_revision_id"] = "summarize_article-fixture"
    result = {"schema_valid": True, "parsed": {"summary": "Verified summary."},
              "revision_id": job.payload["summary_revision_id"], "input_sha256": "fixture"}
    if valid:
        result["parsed"]["bullets"] = ["Verified bullet."]
    monkeypatch.setattr(worker, "_run_revision_aware_inference", Mock(return_value=result))
    if valid:
        assert worker.run_claimed_job(conn, {}, job, logging.getLogger(__name__))["ok"]
        worker.update_article_summary.assert_called_once()
        worker.mark_build_dirty.assert_called_once()
    else:
        with pytest.raises(ValueError, match="summary_refresh_bullets_invalid"):
            worker.run_claimed_job(conn, {}, job, logging.getLogger(__name__))
        worker.update_article_summary.assert_not_called()
        worker.mark_build_dirty.assert_not_called()
        worker._article_enrichment_error.assert_not_called()
    worker.list_event_ids_for_article.assert_not_called()
    worker._maybe_enqueue_article_product_enrich.assert_not_called()
    worker._maybe_enqueue_context_pack.assert_not_called()


def test_summary_refresh_refuses_changed_revision_before_provider_call(worker_fixture):
    conn, http, _ = worker_fixture
    job = _job("summarize_article_llm")
    job.payload["summary_revision_id"] = "superseded"
    with pytest.raises(ValueError, match="summary_refresh_revision_mismatch"):
        worker.run_claimed_job(conn, {}, job, logging.getLogger(__name__))
    http.assert_not_called()
    worker.update_article_summary.assert_not_called()


@pytest.mark.parametrize(("job_type", "stage"), ROUTES)
def test_claimed_workers_use_revision_binding_without_legacy_provider(worker_fixture, job_type, stage):
    conn, http, saved = worker_fixture
    output = {"items": []}
    if stage == "summarize_article":
        output = {"summary": "Fixture summary"}
    elif stage == "article_context_pack":
        output = {"facts": []}
    http.return_value = {"choices": [{"finish_reason": "stop", "message": {"content": json.dumps(output)}}]}
    job = _job(job_type)

    result = worker.run_claimed_job(conn, {}, job, logging.getLogger(__name__))

    http.assert_called_once()
    method, url, _, payload, _ = http.call_args.args
    assert (method, url) == ("POST", "https://api.openai.com/v1/chat/completions")
    assert payload["model"] == "gpt-6-luna"
    assert payload["store"] is False
    assert payload["messages"][0]["content"] == f"Fixture for {stage}"
    assert saved[(job.id, stage)] == sha256(payload["messages"][1]["content"].encode()).hexdigest()
    assert http.call_args.kwargs["context"]["no_retry"] is True
    router.get_provider.assert_called_once_with(conn, "official")
    worker.get_active_profile_for_stage.assert_not_called()
    worker.get_profile.assert_not_called()
    worker.run_pipeline_stage.assert_not_called()
    if job_type.startswith("summarize"):
        writer = (worker.update_article_summary if stage == "summarize_article"
                  else worker.update_article_context_pack)
        writer.assert_called_once()
        assert result["revision_id"] == stage + "-fixture"
    else:
        assert result["reason"] == "no_items"


@pytest.mark.parametrize("enabled", [True, False])
def test_legacy_profile_used_when_unpinned_or_toggle_is_off(worker_fixture, monkeypatch, enabled):
    conn, http, _ = worker_fixture
    monkeypatch.delenv("SV_ARTICLE_INFERENCE_BACKEND")
    if not enabled:
        monkeypatch.delenv("SV_INFERENCE_REVISIONS_ENABLED")
    pin = inference_config.pin_job_revision
    pin.side_effect = None
    pin.return_value = None
    worker.get_profile.return_value = {"id": "legacy", "model_name": "legacy-model"}
    worker.run_pipeline_stage.side_effect = None
    worker.run_pipeline_stage.return_value = {"parsed": {"summary": "Legacy summary"}}

    result = worker.run_claimed_job(conn, {}, _job("summarize_article_llm"), logging.getLogger(__name__))

    assert result["summary"] == "Legacy summary"
    assert worker.run_pipeline_stage.call_args.kwargs["profile_id"] == "legacy"
    assert pin.call_count == int(enabled)
    http.assert_not_called()


@pytest.mark.parametrize("denied", [True, False])
def test_guarded_failure_is_terminal_and_stale_claim_cannot_replay(worker_fixture, monkeypatch, denied):
    conn, _, _ = worker_fixture
    monkeypatch.setattr(router, "_http_request", _REAL_HTTP_REQUEST)
    reserve = Mock(return_value="fixture-reservation")
    if denied:
        reserve.side_effect = openai_budget.BudgetExceeded("cap reached")
    finish = Mock()
    opener = Mock(side_effect=socket.timeout("ambiguous fixture attempt"))
    monkeypatch.setattr(openai_budget, "reserve", reserve)
    monkeypatch.setattr(openai_budget, "finish", finish)
    monkeypatch.setattr(router, "_open_official_request", opener)
    marker = {worker._GUARDED_ATTEMPT_KEY: "summarize_article-fixture"}
    conn.execute.return_value.fetchone.return_value = (json.dumps(marker),)
    monkeypatch.setattr(worker, "fail_job", Mock(return_value=True))
    monkeypatch.setattr(worker, "enqueue_job", Mock())
    config = SimpleNamespace(llm={"max_timeout_retries": 3})
    logger = logging.getLogger(__name__)

    assert worker._process_claimed_job(conn, config, _job("summarize_article_llm"), logger) == 1
    worker.fail_job.assert_called_once()
    worker.enqueue_job.assert_not_called()
    worker.run_pipeline_stage.assert_not_called()
    reserve.assert_called_once()
    assert opener.call_count == int(not denied)
    finish.assert_not_called()

    monkeypatch.delenv("SV_INFERENCE_REVISIONS_ENABLED")
    with pytest.raises(ValueError, match="attempt_already_started"):
        worker.run_claimed_job(conn, config, _job("summarize_article_llm", result=marker), logger)
    reserve.assert_called_once()
    worker.run_pipeline_stage.assert_not_called()


def test_isolated_summary_persists_without_downstream_side_effects(worker_fixture):
    conn, http, _ = worker_fixture
    original = {**worker.get_article_by_id.return_value, "content_text": "Original source only."}
    worker.get_article_by_id.return_value.update(suppressed=True, content_text=None)
    http.return_value = {"choices": [{"finish_reason": "stop", "message": {
        "content": '{"summary":"Fixture summary"}',
    }}]}
    job = _job("summarize_article_llm")
    result = worker._handle_summarize_article_llm(
        conn, None, job, logging.getLogger(__name__), validation_input_article=original,
    )
    assert result["revision_id"] == "summarize_article-fixture"
    assert "Original source only." in http.call_args.args[3]["messages"][1]["content"]
    assert http.call_args.kwargs["context"]["stage"] == f"issue25-private-summary:{job.id}"
    worker.update_article_summary.assert_called_once()
    worker.insert_llm_run.assert_called_once()
    for hook in (
        worker.mark_build_dirty, worker._maybe_enqueue_event_article_review,
        worker._maybe_enqueue_article_product_enrich, worker._maybe_enqueue_context_pack,
        worker._enqueue_write_from_article,
    ):
        hook.assert_not_called()
