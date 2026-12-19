import json
import logging
from types import SimpleNamespace
from unittest.mock import ANY, Mock

import pytest

from sempervigil import openai_budget, worker
from sempervigil.llm import router

pytestmark = pytest.mark.offline

DERIVE = "derive_events_from_articles"
VALIDATE = "validate_event_web_source"


def test_legacy_article_derivation_neither_enqueues_nor_executes(monkeypatch):
    monkeypatch.delenv("SV_EVENT_OPENAI_MIGRATION_ENABLED", raising=False)
    enqueue = Mock()
    execute = Mock()
    monkeypatch.setattr(worker, "enqueue_job", enqueue)
    monkeypatch.setattr(worker, "_handle_derive_events_from_articles", execute)
    monkeypatch.setattr(worker, "_log_job_claimed", Mock())
    monkeypatch.setattr(worker, "is_job_canceled", lambda *_: False)
    worker._maybe_enqueue_article_event_derivation(None, 42)
    result = worker.run_claimed_job(None, None, claimed(DERIVE), logging.getLogger(__name__))
    assert result == {"status": "skipped", "reason": "legacy_article_event_derivation_retired"}
    enqueue.assert_not_called()
    execute.assert_not_called()


def test_article_derivation_enqueue_requires_guarded_configured_route(monkeypatch):
    monkeypatch.setenv("SV_EVENT_OPENAI_MIGRATION_ENABLED", "1")
    enqueue = Mock()
    monkeypatch.setattr(worker, "enqueue_job", enqueue)
    monkeypatch.setattr(worker, "list_event_ids_for_article", lambda *_: [])
    profile = Mock(return_value=(None, "no_routing"))
    monkeypatch.setattr(worker, "get_active_profile_for_stage", profile)
    worker._maybe_enqueue_article_event_derivation(None, 42)
    enqueue.assert_not_called()
    profile.return_value = ({"id": "official"}, "active")
    worker._maybe_enqueue_article_event_derivation(None, 42)
    enqueue.assert_called_once_with(None, DERIVE, {"article_id": 42}, dedupe=True)


@pytest.fixture
def route(monkeypatch):
    monkeypatch.setenv("SV_EVENT_OPENAI_MIGRATION_ENABLED", "1")
    monkeypatch.setenv("SV_OPENAI_MONTHLY_BUDGET_USD", "90")
    profile = {
        "id": "profile", "primary_provider_id": "official", "primary_model_id": "model",
        "prompt_id": "prompt", "params": {"max_tokens": 300},
        "fallback": [{"provider_id": "local", "model_id": "fallback"}],
    }
    provider = {"type": "openai_compatible", "base_url": router.OFFICIAL_OPENAI_BASE}
    secret = Mock(return_value="test-key")
    monkeypatch.delenv("SV_EVENT_ENRICH_VALIDATION_PROFILE_ID", raising=False)
    monkeypatch.setattr(worker, "get_active_profile_for_stage", lambda *_: (profile, "active"))
    monkeypatch.setattr(router, "get_profile", lambda *_: profile)
    monkeypatch.setattr(router, "get_provider", lambda *_: provider)
    monkeypatch.setattr(router, "load_provider_secret", secret)
    monkeypatch.setattr(router, "get_model", lambda *_: {
        "model_name": "gpt-4o-mini", "provider_id": "official",
    })
    monkeypatch.setattr(router, "get_prompt", lambda *_: {
        "system_template": "Saved system prompt", "user_template": "{{input}}",
    })
    monkeypatch.setattr(router, "load_runtime_config", lambda *_: SimpleNamespace(
        llm={"openai_background_enabled": True},
    ))
    reserve = Mock(return_value="reservation")
    finish = Mock()
    monkeypatch.setattr(openai_budget, "reserve", reserve)
    monkeypatch.setattr(openai_budget, "finish", finish)
    response = Mock()
    response.__enter__ = Mock(return_value=response)
    response.__exit__ = Mock()
    response.headers = {}
    wire = Mock(return_value=response)
    monkeypatch.setattr(router, "_open_official_request", wire)
    local_wire = Mock(side_effect=AssertionError("unexpected endpoint"))
    monkeypatch.setattr(router.urllib.request, "urlopen", local_wire)

    source = {
        "id": "source", "event_id": "event", "status": "new", "metadata": {},
        "url": "https://example.test/report",
    }

    def update_status(_conn, _source_id, status, *, metadata_patch=None):
        source["status"] = status
        source["metadata"].update(metadata_patch or {})

    monkeypatch.setattr(worker, "get_event_web_source", lambda *_: source)
    monkeypatch.setattr(worker, "get_event", lambda *_: {"id": "event", "title": "Example incident"})
    monkeypatch.setattr(worker, "get_recent_event_source_version", lambda *_, **__: {
        "source_version": "capture", "content_text": "Synthetic report " + "a" * 12000 + " end marker",
    })
    monkeypatch.setattr(worker, "get_event_relevance_receipt", lambda *_: None)
    receipt = Mock()
    monkeypatch.setattr(worker, "store_event_relevance_receipt", receipt)
    monkeypatch.setattr(worker, "update_event_web_source_status", update_status)

    monkeypatch.setattr(worker, "list_event_ids_for_article", lambda *_: [])
    monkeypatch.setattr(worker, "get_article_by_id", lambda *_: {
        "title": "Synthetic bulletin", "content_text": "Synthetic report",
    })
    monkeypatch.setattr(worker, "list_article_cve_ids", lambda *_: [])
    monkeypatch.setattr(worker, "_event_admission_policy", lambda *_: {"min_signal_reasons": 1})
    monkeypatch.setattr(worker, "_existing_event_candidates_for_article", lambda *_, **__: [])
    monkeypatch.setattr(worker, "mark_article_events_checked", Mock())
    monkeypatch.setattr(worker, "upsert_event_by_key", Mock(side_effect=AssertionError("unexpected draft")))
    monkeypatch.setattr(worker, "promote_event_web_source_to_article",
                        Mock(side_effect=AssertionError("unexpected promotion")))
    monkeypatch.setattr(worker, "_log_job_claimed", Mock())
    monkeypatch.setattr(worker, "is_job_canceled", lambda *_: False)
    conn = Mock()
    conn.execute.return_value.rowcount = 1

    def execute(sql, args):
        if "UPDATE event_web_sources" in sql and conn.execute.return_value.rowcount == 1:
            update_status(conn, args[1], "validating", metadata_patch=json.loads(args[0]))
        return conn.execute.return_value

    conn.execute.side_effect = execute
    return SimpleNamespace(conn=conn, wire=wire, local_wire=local_wire, reserve=reserve, finish=finish,
                           response=response, source=source, receipt=receipt, provider=provider, secret=secret)


def claimed(job_type, *, result=None):
    return SimpleNamespace(
        id="job", locked_by="worker", locked_at="claim-time", result=result,
        job_type=job_type, payload={"article_id": 17} if job_type == DERIVE else {"source_id": "source"},
    )


@pytest.mark.parametrize(("job_type", "stage", "answer", "expected"), [
    (DERIVE, DERIVE, {"is_event": False}, "skipped"),
    (VALIDATE, "event_web_validate", {"related": False, "confidence": 0.99}, "discarded"),
])
def test_normal_handlers_use_saved_prompt_and_reserve_official_chat(route, job_type, stage, answer, expected):
    response = {"choices": [{"finish_reason": "stop", "message": {"content": json.dumps(answer)}}]}
    route.response.read.return_value = json.dumps(response).encode()

    result = worker.run_claimed_job(route.conn, None, claimed(job_type), logging.getLogger(__name__))

    assert result["status"] == expected
    route.wire.assert_called_once()
    request = route.wire.call_args.args[0]
    assert request.full_url == router.OFFICIAL_OPENAI_BASE + "/chat/completions"
    payload = json.loads(request.data)
    assert payload["messages"][0]["content"] == "Saved system prompt"
    assert "Synthetic report" in payload["messages"][1]["content"]
    assert "end marker" not in payload["messages"][1]["content"]
    assert payload["store"] is False
    route.reserve.assert_called_once_with(payload, stage)
    route.finish.assert_called_once_with("reservation", response, job_id=None, duration_ms=ANY)
    assert route.conn.execute.call_args.args[1][1:] == ("job", "worker", "claim-time")
    if job_type == VALIDATE:
        route.receipt.assert_called_once()
        assert route.source["metadata"][worker._EVENT_SOURCE_INFERENCE_HOLD] is False


@pytest.mark.parametrize("job_type", [DERIVE, VALIDATE])
@pytest.mark.parametrize(("failure", "error", "wire_calls"), [
    ("proxy", "official_openai_connection_required", 0),
    ("budget", "budget_denied", 0),
    ("timeout", "timeout", 1),
])
def test_denial_and_timeout_hold_without_fallback_or_replay(
    route, monkeypatch, job_type, failure, error, wire_calls,
):
    if failure == "proxy":
        route.provider["base_url"] = "https://proxy.example.test/v1"
    elif failure == "budget":
        route.reserve.side_effect = openai_budget.BudgetExceeded("budget_denied")
    else:
        route.wire.side_effect = TimeoutError("uncertain response")
    monkeypatch.setattr(worker, "_validate_event_source_fallback",
                        Mock(side_effect=AssertionError("unexpected heuristic fallback")))
    monkeypatch.setattr(worker, "_derive_event_kind",
                        Mock(side_effect=AssertionError("unexpected heuristic fallback")))
    logger = logging.getLogger(__name__)

    with pytest.raises(ValueError, match=error):
        worker.run_claimed_job(route.conn, None, claimed(job_type), logger)

    marker = json.loads(route.conn.execute.call_args.args[1][0])
    route.conn.execute.return_value.fetchone.return_value = (json.dumps(marker),)
    assert worker._worker_job_has_guarded_attempt(route.conn, claimed(job_type))
    with pytest.raises(ValueError, match="attempt_already_started"):
        worker.run_claimed_job(route.conn, None, claimed(job_type, result=marker), logger)
    if job_type == VALIDATE:
        assert route.source["status"] == "validating"
        monkeypatch.delenv("SV_EVENT_OPENAI_MIGRATION_ENABLED")
        assert worker.run_claimed_job(route.conn, None, claimed(job_type), logger)["status"] == "held"
    else:
        worker.mark_article_events_checked.assert_called_once_with(route.conn, 17, commit=False)
    assert route.wire.call_count == wire_calls
    assert route.reserve.call_count == int(failure != "proxy")
    if failure == "proxy":
        route.secret.assert_not_called()
    route.finish.assert_not_called()
    route.receipt.assert_not_called()


@pytest.mark.parametrize("job_type", [DERIVE, VALIDATE])
def test_unconfigured_legacy_handlers_keep_deterministic_path(route, monkeypatch, job_type):
    monkeypatch.delenv("SV_EVENT_OPENAI_MIGRATION_ENABLED")
    monkeypatch.setattr(worker, "get_active_profile_for_stage", lambda *_: (None, "no_routing"))

    result = worker.run_claimed_job(route.conn, None, claimed(job_type), logging.getLogger(__name__))

    if job_type == DERIVE:
        assert result == {"status": "skipped", "reason": "legacy_article_event_derivation_retired"}
    else:
        assert result["validator"] == "fallback"
    route.conn.execute.assert_not_called()
    route.reserve.assert_not_called()
    route.wire.assert_not_called()


def test_derive_correlation_uses_guarded_validator(route, monkeypatch):
    monkeypatch.setattr(worker, "_existing_event_candidates_for_article", lambda *_, **__: [
        {"id": "canonical-event", "publish_state": "published", "title": "Example incident"},
    ])
    monkeypatch.setattr(worker, "_link_existing_event_update", Mock())
    response = {"choices": [{"finish_reason": "stop", "message": {"content": '{"is_event": false}'}}]}
    route.response.read.return_value = json.dumps(response).encode()
    first = route.response
    route.wire.side_effect = [first, TimeoutError("ambiguous correlation")]

    with pytest.raises(ValueError, match="timeout"):
        worker.run_claimed_job(route.conn, None, claimed(DERIVE), logging.getLogger(__name__))

    assert [call.args[1] for call in route.reserve.call_args_list] == [DERIVE, "event_web_validate"]
    assert route.wire.call_count == 2
    route.finish.assert_called_once_with("reservation", response, job_id=None, duration_ms=ANY)
    worker._link_existing_event_update.assert_not_called()


@pytest.mark.parametrize(("job_type", "answer", "expected"), [
    (DERIVE, {"is_event": False}, "skipped"),
    (VALIDATE, {"related": False, "confidence": 0.99}, "discarded"),
])
def test_flag_off_retires_article_derivation_but_preserves_source_validation(route, monkeypatch, job_type, answer, expected):
    monkeypatch.delenv("SV_EVENT_OPENAI_MIGRATION_ENABLED")
    monkeypatch.delenv("SV_OPENAI_MONTHLY_BUDGET_USD")
    route.provider["base_url"] = "http://litellm.example.test/v1"
    monkeypatch.setattr(router, "get_model", lambda *_: {
        "model_name": "qwen", "provider_id": "official",
    })
    route.local_wire.side_effect = None
    route.local_wire.return_value = route.response
    route.response.read.return_value = json.dumps({
        "choices": [{"message": {"content": json.dumps(answer)}}],
    }).encode()

    result = worker.run_claimed_job(route.conn, None, claimed(job_type), logging.getLogger(__name__))

    assert result["status"] == expected
    if job_type == DERIVE:
        assert result["reason"] == "legacy_article_event_derivation_retired"
        route.local_wire.assert_not_called()
    else:
        route.local_wire.assert_called_once()
        request = route.local_wire.call_args.args[0]
        assert request.full_url == "http://litellm.example.test/v1/chat/completions"
        assert json.loads(request.data)["model"] == "qwen"
    route.wire.assert_not_called()
    route.reserve.assert_not_called()
    route.conn.execute.assert_not_called()
    assert worker._EVENT_SOURCE_INFERENCE_HOLD not in route.source["metadata"]


@pytest.mark.parametrize("job_type", [DERIVE, VALIDATE])
def test_guarded_handlers_reject_missing_profile(route, monkeypatch, job_type):
    monkeypatch.setattr(worker, "get_active_profile_for_stage", lambda *_: (None, "no_routing"))

    with pytest.raises(ValueError, match="official_openai_event_profile_required"):
        worker.run_claimed_job(route.conn, None, claimed(job_type), logging.getLogger(__name__))

    route.reserve.assert_not_called()
    route.wire.assert_not_called()


@pytest.mark.parametrize("job_type", [DERIVE, VALIDATE])
@pytest.mark.parametrize("cap", ["", "91"])
def test_guarded_handlers_require_exact_canonical_cap(route, monkeypatch, job_type, cap):
    monkeypatch.setenv("SV_OPENAI_MONTHLY_BUDGET_USD", cap)

    with pytest.raises(ValueError, match="event_inference_requires_canonical_openai_budget"):
        worker.run_claimed_job(route.conn, None, claimed(job_type), logging.getLogger(__name__))

    route.secret.assert_not_called()
    route.reserve.assert_not_called()
    route.wire.assert_not_called()


@pytest.mark.parametrize("job_type", [DERIVE, VALIDATE])
def test_guarded_handlers_reject_malformed_result_without_fallback(route, monkeypatch, job_type):
    monkeypatch.setattr(worker, "_validate_event_source_fallback",
                        Mock(side_effect=AssertionError("unexpected heuristic fallback")))
    monkeypatch.setattr(worker, "_derive_event_kind",
                        Mock(side_effect=AssertionError("unexpected heuristic fallback")))
    route.response.read.return_value = b'{"choices":[{"finish_reason":"stop","message":{"content":"{}"}}]}'

    with pytest.raises(ValueError, match="guarded_event_.*_invalid"):
        worker.run_claimed_job(route.conn, None, claimed(job_type), logging.getLogger(__name__))

    route.wire.assert_called_once()
    route.receipt.assert_not_called()


def test_guarded_validation_cannot_overwrite_a_concurrent_hold(route):
    route.conn.execute.return_value.rowcount = 0

    with pytest.raises(ValueError, match="validation_reconciliation_required"):
        worker.run_claimed_job(route.conn, None, claimed(VALIDATE), logging.getLogger(__name__))

    route.conn.execute.assert_called_once()
    route.conn.commit.assert_not_called()
    route.wire.assert_not_called()


@pytest.mark.parametrize("job_type", [DERIVE, VALIDATE])
def test_guarded_handlers_reject_truncated_completion(route, job_type):
    route.response.read.return_value = b'{"choices":[{"finish_reason":"length","message":{"content":"{}"}}]}'

    with pytest.raises(ValueError, match="openai_incomplete_or_refused"):
        worker.run_claimed_job(route.conn, None, claimed(job_type), logging.getLogger(__name__))

    route.wire.assert_called_once()
    route.receipt.assert_not_called()


def test_guarded_validation_does_not_fall_through_missing_explicit_override(route, monkeypatch):
    monkeypatch.setenv("SV_EVENT_ENRICH_VALIDATION_PROFILE_ID", "missing-profile")
    monkeypatch.setattr(worker, "get_profile", lambda *_: None)

    with pytest.raises(ValueError, match="official_openai_event_profile_required"):
        worker.run_claimed_job(route.conn, None, claimed(VALIDATE), logging.getLogger(__name__))

    route.reserve.assert_not_called()
    route.wire.assert_not_called()
