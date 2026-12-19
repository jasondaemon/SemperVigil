import io
import json
from unittest.mock import ANY, Mock
from urllib.error import HTTPError

import pytest

from sempervigil import article_applicability_jobs, article_review_jobs, openai_budget
from sempervigil import private_review_transport as transport
from sempervigil.llm import router

pytestmark = pytest.mark.offline


def test_budget_usage_keeps_only_provider_reported_token_counts():
    assert openai_budget._reported_usage({"usage": {
        "input_tokens": 12, "output_tokens": 7,
        "input_tokens_details": {"cached_tokens": 0, "audio_tokens": 15},
        "output_tokens_details": {"reasoning_tokens": 3},
    }}) == {"input_tokens": 12, "output_tokens": 7, "cached_tokens": 0, "reasoning_tokens": 3}
    assert openai_budget._reported_usage({"usage": {"prompt_tokens": -1, "completion_tokens": False}}) == {}


PROVIDER = {"id": "official", "base_url": transport.BASE_URL, "type": "openai_compatible",
            "is_enabled": True, "timeout_s": 30}
MODEL = {"id": "review-model", "model_name": "gpt-4o-mini", "provider_id": "official",
         "is_enabled": True}
PROFILE = {"is_enabled": True}
RESPONSE = {"choices": [{"finish_reason": "stop", "message": {"content": "{}"}}]}


@pytest.fixture
def wire(monkeypatch):
    monkeypatch.setenv("SV_OPENAI_MONTHLY_BUDGET_USD", "90")
    monkeypatch.setenv("SV_LLM_LOG_HTTP", "1")
    monkeypatch.setattr(transport, "load_provider_secret", lambda *_: "fake-key")
    reserve = Mock(return_value="reservation")
    finish = Mock()
    monkeypatch.setattr(openai_budget, "reserve", reserve)
    monkeypatch.setattr(openai_budget, "finish", finish)
    response = Mock()
    response.__enter__ = Mock(return_value=response)
    response.__exit__ = Mock()
    response.read.return_value = json.dumps(RESPONSE).encode()
    response.headers = {}
    http = Mock(return_value=response)
    monkeypatch.setattr(router, "_open_official_request", http)
    logs = Mock()
    monkeypatch.setattr(router, "log_event", logs)
    return reserve, finish, http, logs


@pytest.mark.parametrize(("module", "flag", "request_fields", "name"), [
    (article_review_jobs, "SV_ARTICLE_REVIEW_ENABLED",
     {"generation_version": "current", "phase": "context", "system": "system"}, "article_context"),
    (article_applicability_jobs, "SV_ARTICLE_APPLICABILITY_REVIEW_ENABLED",
     {"generation": "current", "prompt": "system"}, "article_applicability"),
])
def test_articles_use_official_budgeted_chat(wire, monkeypatch, module, flag, request_fields, name):
    reserve, finish, http, logs = wire
    monkeypatch.setenv(flag, "1")
    monkeypatch.setattr(module, "configuration", lambda _: (PROFILE, MODEL, PROVIDER, "current"))
    audit = Mock()
    monkeypatch.setattr(module, "insert_llm_run", audit)
    schema = {"type": "object", "properties": {}, "additionalProperties": False}
    assert module.complete(None, "job", {**request_fields, "input": "evidence", "schema": schema}) == "{}"
    http.assert_called_once()
    request = http.call_args.args[0]
    assert request.full_url == transport.BASE_URL + "/chat/completions"
    payload = json.loads(request.data)
    assert payload["response_format"]["json_schema"] == {"name": name, "strict": True, "schema": schema}
    assert payload["store"] is False and payload["max_completion_tokens"] == 2048
    reserve.assert_called_once_with(payload, module.JOB_TYPE)
    finish.assert_called_once_with("reservation", RESPONSE, job_id="job", duration_ms=ANY)
    audit.assert_called_once()
    logs.assert_not_called()


@pytest.mark.parametrize("change", [
    {"base_url": transport.BASE_URL + ".invalid"},
    {"base_url": "http://api.openai.com/v1"},
    {"type": "ollama_native"},
    {"is_enabled": False},
])
def test_configuration_rejects_non_official_provider(change):
    with pytest.raises(ValueError, match="private_review_official_openai_required"):
        transport.require_configuration(PROFILE, MODEL, {**PROVIDER, **change})


def complete():
    return transport.complete(None, job_id="job", stage="event_review_private", model=MODEL,
                              provider=PROVIDER, system="system", text="evidence",
                              response_format={}, max_tokens=512)


def test_no_request_if_budget_missing_or_exhausted(wire, monkeypatch):
    reserve, _, http, _ = wire
    monkeypatch.delenv("SV_OPENAI_MONTHLY_BUDGET_USD")
    with pytest.raises(ValueError, match="budget_required"):
        complete()
    reserve.assert_not_called()
    monkeypatch.setenv("SV_OPENAI_MONTHLY_BUDGET_USD", "90")
    reserve.side_effect = openai_budget.BudgetExceeded
    with pytest.raises(openai_budget.BudgetExceeded):
        complete()
    http.assert_not_called()


def test_http_rejection_is_redacted_and_never_retried(wire):
    _, finish, http, logs = wire
    http.side_effect = HTTPError(transport.BASE_URL, 429, "rejected", {}, io.BytesIO(b"private body"))
    with pytest.raises(ValueError, match=r"^http_error 429$"):
        complete()
    http.assert_called_once()
    finish.assert_called_once_with("reservation", None, definitive_failure=True)
    logs.assert_not_called()


@pytest.mark.parametrize("choices", [
    [{"finish_reason": "length", "message": {"content": "{}"}}],
    [{"finish_reason": "stop", "message": {"content": "{}", "refusal": "refused"}}],
])
def test_incomplete_and_refused_results_are_rejected(wire, choices):
    _, finish, http, _ = wire
    response = {"choices": choices}
    http.return_value.read.return_value = json.dumps(response).encode()
    with pytest.raises(ValueError, match="incomplete_or_refused"):
        complete()
    http.assert_called_once()
    finish.assert_called_once_with("reservation", response, job_id=ANY, duration_ms=ANY)
