from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from sempervigil import private_review_transport, worker
from sempervigil.llm import router

pytestmark = pytest.mark.offline


def test_claim_support_rejects_unofficial_provider_without_using_scoped_profile(monkeypatch):
    monkeypatch.setenv("SV_EVENT_REVIEW_MODEL_ENABLED", "1")
    monkeypatch.setenv("SV_EVENT_REVIEW_SCOPE_ENABLED", "1")
    monkeypatch.setenv("SV_EVENT_CLAIM_SUPPORT_ENABLED", "1")
    monkeypatch.setenv("SV_EVENT_CLAIM_SUPPORT_PROFILE_ID", "claim-support")
    monkeypatch.setenv("SV_EVENT_REVIEW_SCOPE_PROFILE_ID", "official-scoped-review")
    monkeypatch.setenv("SV_OPENAI_MONTHLY_BUDGET_USD", "90")

    profiles = {
        "claim-support": {"is_enabled": True, "primary_model_id": "support-model",
                          "primary_provider_id": "compatible"},
        "official-scoped-review": {"is_enabled": True, "primary_model_id": "scoped-model",
                                   "primary_provider_id": "official"},
    }
    providers = {
        "compatible": {"id": "compatible", "is_enabled": True, "type": "openai_compatible",
                       "base_url": "https://compatible.invalid/v1"},
        "official": {"id": "official", "is_enabled": True, "type": "openai_compatible",
                     "base_url": private_review_transport.BASE_URL},
    }
    get_profile = Mock(side_effect=lambda _, profile_id: profiles[profile_id])
    monkeypatch.setattr(worker, "get_profile", get_profile)
    monkeypatch.setattr(worker, "get_provider", lambda _, provider_id: providers[provider_id])
    models = {"support-model": "compatible", "scoped-model": "official"}
    monkeypatch.setattr(worker, "get_model", lambda _, model_id: {
        "is_enabled": True, "model_name": "gpt-4o-mini", "provider_id": models[model_id],
    })
    lookup = Mock(side_effect=AssertionError("Unexpected credential lookup"))
    request = Mock(side_effect=AssertionError("Unexpected provider request"))
    monkeypatch.setattr(private_review_transport, "load_provider_secret", lookup)
    monkeypatch.setattr(router.urllib.request, "urlopen", request)

    job = SimpleNamespace(id="private-review", payload={"scope": {}, "audit_source": "source-1"})
    with pytest.raises(ValueError, match="^private_review_official_openai_required$"):
        worker._private_review_completion(None, job, None)

    get_profile.assert_called_once_with(None, "claim-support")
    lookup.assert_not_called()
    request.assert_not_called()
