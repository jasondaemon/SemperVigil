import json
from unittest.mock import Mock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from sempervigil.inference_config_api import router as config_router
from sempervigil.llm import router as transport
from sempervigil.services import inference_config
from sempervigil.services.extraction_qualification import EXTRACTION_ROUTES


pytestmark = pytest.mark.offline


@pytest.fixture
def candidate(monkeypatch):
    conn = Mock()
    revision = {
        "revision_id": "candidate",
        "snapshot": {
            "prompt": {"system_template": "Extract metadata as JSON.", "user_template": "{{input}}"},
            "schema": {"type": "object", "required": ["items"]},
            "profile": {"params": {"max_completion_tokens": 200}},
            "route": {"attempts": [{
                "provider": {"id": "official", "type": "openai_compatible", "timeout_s": 1200},
                "model": {"model_name": "gpt-6-luna"},
            }]},
        },
    }
    monkeypatch.setenv("SV_ADMIN_TOKEN", "test")
    monkeypatch.setenv("SV_OPENAI_MONTHLY_BUDGET_USD", "90")
    monkeypatch.setenv("SV_INFERENCE_REVISIONS_ENABLED", "1")
    monkeypatch.setattr(transport, "get_provider", lambda *_: {
        "is_enabled": True, "type": "openai_compatible",
    })
    monkeypatch.setattr(transport, "load_provider_secret", lambda *_: "fake")
    monkeypatch.setattr(inference_config, "get_revision", lambda *_: revision)
    http = Mock()
    monkeypatch.setattr(transport, "_http_request", http)
    app = FastAPI()
    app.include_router(config_router(lambda _: None, lambda: conn))
    return TestClient(app), revision, http, conn


@pytest.mark.parametrize("route", sorted(EXTRACTION_ROUTES))
def test_qualification_reuses_worker_contract_and_requires_both_fixture_classes(candidate, route):
    client, revision, http, conn = candidate
    revision["route_key"] = route
    items = [{"name": "Example Group"}] if route.endswith("_actors") else [
        {"vendor": "Example", "product": "Example Console"},
    ]
    http.return_value = {"choices": [{
        "finish_reason": "stop", "message": {"content": json.dumps({"items": items})},
    }]}
    base = f"/api/v1/inference-config/routes/{route}"
    evaluate = f"{base}/revisions/candidate/evaluate"
    assert client.post(evaluate, json={"text": "Public fixture"}).status_code == 422
    http.assert_not_called()

    result = client.post(evaluate, json={"text": "Public fixture", "expected_items": items})
    assert result.status_code == 200, result.text
    assert result.json()["qualification_passed"] is True
    method, url, _, payload, provider = http.call_args.args
    assert (method, url) == ("POST", "https://api.openai.com/v1/chat/completions")
    assert payload["max_completion_tokens"] == 200
    assert payload["store"] is False
    assert provider["timeout_s"] == 120
    assert http.call_args.kwargs["context"]["no_retry"] is True

    result = client.post(evaluate, json={"text": "Public fixture", "expected_items": []})
    assert result.json()["schema_valid"] is True
    assert result.json()["qualification_passed"] is False
    http.return_value["choices"][0]["finish_reason"] = "length"
    assert client.post(evaluate, json={"text": "Public fixture", "expected_items": items}).status_code == 422
    conn.execute.return_value.fetchone.return_value = (1,)
    assert client.post(f"{base}/activate", json={
        "revision_id": "candidate", "expected_revision_id": None,
        "expected_generation": 0, "reason": "test",
    }).status_code == 409


def test_extraction_rejects_remote_schema_before_http(candidate):
    client, revision, http, _ = candidate
    revision["route_key"] = "cve_enrich_products"
    revision["snapshot"]["schema"]["$ref"] = "https://example.invalid/schema"
    response = client.post(
        "/api/v1/inference-config/routes/cve_enrich_products/revisions/candidate/evaluate",
        json={"text": "Public fixture", "expected_items": []},
    )
    assert response.status_code == 422
    http.assert_not_called()
