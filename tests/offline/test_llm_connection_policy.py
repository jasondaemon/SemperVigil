import json
import logging
from unittest.mock import Mock

import pytest

from sempervigil import openai_budget
from sempervigil.llm import router

pytestmark = pytest.mark.offline
OFFICIAL = router.OFFICIAL_OPENAI_BASE + "/chat/completions"


@pytest.fixture
def catalog(monkeypatch):
    profile = {
        "id": "summary",
        "primary_provider_id": "first",
        "primary_model_id": "first-model",
        "prompt_id": "prompt",
        "schema_id": "schema",
        "params": {"temperature": 0.2},
    }
    providers = {
        key: {"id": key, "type": "openai_compatible", "base_url": f"https://{key}.invalid/v1"}
        for key in ("first", "second")
    }
    models = {
        f"{key}-model": {
            "provider_id": key, "model_name": f"{key}/example", "default_params": {"max_tokens": 20},
        }
        for key in providers
    }
    monkeypatch.setattr(router, "get_active_profile_for_stage", lambda *_: (profile, ""))
    monkeypatch.setattr(router, "get_profile", lambda *_: profile)
    monkeypatch.setattr(router, "get_provider", lambda _, key: providers[key])
    monkeypatch.setattr(router, "get_model", lambda _, key: models[key])
    monkeypatch.setattr(router, "get_prompt", lambda *_: {
        "system_template": "Summarize the source.", "user_template": "{{input}}",
    })
    monkeypatch.setattr(router, "get_schema", lambda *_: {"json_schema": {"type": "object"}})
    monkeypatch.setattr(router, "load_runtime_config", Mock(side_effect=RuntimeError))
    secret = Mock(side_effect=lambda _, key: f"mock-vault-{key}")
    monkeypatch.setattr(router, "load_provider_secret", secret)
    adapter_http = Mock(return_value={"choices": [{"message": {"content": "{}"}}]})
    monkeypatch.setattr(router, "_http_request", adapter_http)
    return profile, secret, adapter_http


def test_pipeline_switches_connection_and_model_by_configuration(catalog):
    profile, secret, adapter_http = catalog
    connection = Mock()
    for key in ("first", "second"):
        profile.update(primary_provider_id=key, primary_model_id=f"{key}-model")
        result = router.run_pipeline_stage(
            connection, "summarize_article", "source", logging.getLogger(__name__),
        )
        assert result["schema_valid"]
        method, url, headers, payload, _ = adapter_http.call_args.args
        assert (method, url) == ("POST", f"https://{key}.invalid/v1/chat/completions")
        assert headers["Authorization"] == f"Bearer mock-vault-{key}"
        assert payload == {
            "model": f"{key}/example", "temperature": 0.2, "max_tokens": 20,
            "messages": [{"role": "system", "content": "Summarize the source."},
                         {"role": "user", "content": "source"}],
        }
    assert adapter_http.call_count == 2
    assert [call.args[1] for call in secret.call_args_list] == ["first", "second"]


def test_private_connection_denied_before_vault_or_fallback(catalog):
    profile, secret, adapter_http = catalog
    profile["fallback"] = [{"provider_id": "second", "model_id": "second-model"}]
    with pytest.raises(ValueError, match="official_openai_connection_required"):
        router.run_profile(
            Mock(), "summary", "private", logging.getLogger(__name__),
            context={"private_evidence": True},
        )
    secret.assert_not_called()
    adapter_http.assert_not_called()


def test_failed_connection_does_not_fall_back_without_configuration(catalog):
    _, secret, adapter_http = catalog
    adapter_http.side_effect = ValueError("adapter_unavailable")
    with pytest.raises(ValueError, match="adapter_unavailable"):
        router.run_profile(Mock(), "summary", "wire fixture", logging.getLogger(__name__))
    assert secret.call_count == adapter_http.call_count == 1


def test_official_request_without_reservation_fails_before_http(monkeypatch):
    monkeypatch.setattr(openai_budget, "reserve", Mock(return_value=None))
    wire = Mock()
    monkeypatch.setattr(router, "_open_official_request", wire)
    with pytest.raises(openai_budget.BudgetExceeded, match="openai_monthly_budget_required"):
        router._http_request("POST", OFFICIAL, {}, {"model": "gpt-4o-mini"}, {})
    wire.assert_not_called()


def test_report_child_admission_is_bound_to_exact_request(monkeypatch):
    reserve = Mock(return_value="reservation")
    finish = Mock()
    monkeypatch.setattr(openai_budget, "reserve", reserve)
    monkeypatch.setattr(openai_budget, "finish", finish)
    stage = "report"
    payload = {"model": "gpt-5.6-terra", "store": False}
    admission = router.reserve_openai_request(OFFICIAL, payload, stage)
    response = Mock(headers={})
    response.read.return_value = b'{"usage":{"prompt_tokens":1,"completion_tokens":1}}'
    wire = Mock()
    wire.return_value.__enter__ = Mock(return_value=response)
    wire.return_value.__exit__ = Mock()
    monkeypatch.setattr(router, "_open_official_request", wire)
    context = {"stage": stage, "private_evidence": True}
    provider = {"type": "openai_compatible"}

    with pytest.raises(ValueError, match="openai_budget_admission_mismatch"):
        router._http_request(
            "POST", OFFICIAL, {}, {**payload, "model": "gpt-4o-mini"}, provider,
            context=context, admission=admission,
        )
    wire.assert_not_called()
    assert router._http_request(
        "POST", OFFICIAL, {}, payload, provider, context=context, admission=admission,
    ) == json.loads(response.read.return_value)
    wire.assert_called_once()
    reserve.assert_called_once_with(payload, stage)
    finish.assert_not_called()
