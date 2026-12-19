import json
from decimal import Decimal
from hashlib import sha256

import pytest
from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient

from sempervigil import analyst_metadata_api, article_metadata, inference_config_api, openai_budget, storage
from sempervigil.llm import router
from sempervigil.services import inference_config, metadata_cohort

pytestmark = pytest.mark.offline

ARTICLE = {
    "id": 1,
    "title": "Privacy regulator investigates AI platform",
    "content_text": "A privacy regulator opened an inquiry into Acme's LearnAI platform "
                    "after a customer alleged unauthorized access to personal records.",
}
GENERATION = "a" * 64


def test_verifier_uses_pinned_settled_candidate_and_shared_budget(monkeypatch):
    revision = {"revision_id": "draft1", "route_key": "article_metadata", "snapshot": {
        "prompt": {"name": "candidate", "system_template": "Extract metadata.", "user_template": "{{input}}"},
        "schema": article_metadata.schema(), "profile": {"params": {"max_completion_tokens": 1800}},
    }}
    request = article_metadata.request(ARTICLE, GENERATION)
    passage = json.loads(request["input"])["passages"][0]
    raw = {key: [] for key in article_metadata.schema()["required"]}
    raw["incidents"] = [
        {"type": kind, "status": "alleged", "passage_ids": [passage["id"]]}
        for kind in ("breach", "compromise")
    ]
    calls = []

    class Connection:
        spent = False

        def execute(self, query, params):
            if "SELECT result_json" in query:
                assert params[-1] == "article_metadata_eval:draft1:1"
                self.row = ({"raw": json.dumps(raw)},)
            else:
                assert params == ("article_metadata_eval:draft1:1:incident_review",
                                  "article_metadata_eval:draft1:%")
                self.row = (2, int(self.spent))
            return self

        def fetchone(self):
            return self.row

    def provider(_conn, verifier, text, *, admission_stage):
        payload = json.loads(text)
        assert payload["passages"][0] == passage
        rows = [
            {"claim_id": packet["claim_id"],
             "verdict": "supported" if packet["claim"]["type"] == "breach" else "insufficient",
             "evidence": [{"passage_id": passage["id"], "quote": passage["text"]}]}
            for packet in payload["claims"]
        ]
        assert verifier["snapshot"]["profile"] == revision["snapshot"]["profile"]
        calls.append(admission_stage)
        return {"raw": json.dumps({"reviews": rows}), "parsed": {"reviews": rows}, "schema_valid": True}

    monkeypatch.setattr(openai_budget, "configured_cap", lambda: Decimal("90"))
    monkeypatch.setattr(storage, "try_acquire_lease", lambda *args: True)
    monkeypatch.setattr(inference_config_api, "_article_evaluation_input", lambda *args: (ARTICLE, ""))
    monkeypatch.setattr(router, "run_inference_revision", provider)
    monkeypatch.setattr(inference_config, "record_evaluation", lambda *_args, **_kwargs: _args[3])
    conn = Connection()
    payload = inference_config_api.EvaluationRequest(
        article_id=ARTICLE["id"], expected_input_sha256=sha256(request["input"].encode()).hexdigest(),
        verify_incidents=True,
    )
    result = inference_config_api._evaluate_article_metadata(conn, revision, payload)
    assert result["gated"]["incidents"] == raw["incidents"][:1]
    assert result["raw"] == raw
    conn.spent = True
    with pytest.raises(HTTPException, match="metadata_evaluation_limit_or_duplicate"):
        inference_config_api._evaluate_article_metadata(conn, revision, payload)
    assert calls == ["article_metadata_eval:draft1:1:incident_review"]


def test_metadata_returns_separate_names_and_machine_readable_tags():
    request = article_metadata.request(ARTICLE, GENERATION)
    evidence = [json.loads(request["input"])["passages"][0]["id"]]
    payload = {
        "kinds": [],
        "jurisdictions": [],
        "organizations": [{"name": "Acme", "role": "product_vendor", "passage_ids": evidence}],
        "products": [{"name": "LearnAI", "vendor_name": "Acme", "role": "referenced", "passage_ids": evidence}],
        "labels": [{"type": tag, "passage_ids": evidence} for tag in ("regulatory", "ai-security")],
        "incidents": [{"type": "breach", "status": "alleged", "passage_ids": evidence}],
        "cves": [],
    }
    raw = json.dumps(payload)
    validated = article_metadata.validate(raw, ARTICLE, GENERATION)
    assert validated["result"] == payload
    assert validated["tags"] == ["ai-security", "breach", "regulatory"]
    assert not validated["public_eligible"]

    with pytest.raises(ValueError, match="invalid_json"):
        article_metadata.validate("Here is the result: " + raw, ARTICLE, GENERATION)
    with pytest.raises(ValueError, match="invalid_json"):
        article_metadata.validate(json.dumps({**payload, "narrative": "Explanation."}), ARTICLE, GENERATION)
    payload["labels"][0]["passage_ids"] = ["p999"]
    with pytest.raises(ValueError, match="invalid_evidence"):
        article_metadata.validate(json.dumps(payload), ARTICLE, GENERATION)


def test_native_evaluation_pins_input_and_blocks_duplicate_calls(monkeypatch):
    revision = {"revision_id": "draft1", "snapshot": {
        "prompt": {"name": "stored-candidate", "system_template": "Return source-supported labels.",
                   "user_template": "{{input}}"},
        "schema": article_metadata.schema(),
        "profile": {"params": {"max_completion_tokens": 1800}},
    }}
    candidate = article_metadata.request(ARTICLE, GENERATION)
    digest = sha256(candidate["input"].encode()).hexdigest()
    kwargs = {"article_id": ARTICLE["id"], "expected_input_sha256": digest}
    calls = []

    class Connection:
        admitted = (0, 0)

        def execute(self, _query, _args):
            return self

        def fetchone(self):
            return self.admitted

    def evaluate(_conn, _revision, text, *, admission_stage):
        assert text == candidate["input"]
        assert _revision["snapshot"]["prompt"]["system_template"] == "Return source-supported labels."
        calls.append(admission_stage)
        return {"raw": json.dumps({key: [] for key in article_metadata.schema()["required"]}),
                "schema_valid": True}

    monkeypatch.setattr(openai_budget, "configured_cap", lambda: Decimal("90"))
    monkeypatch.setattr(storage, "try_acquire_lease", lambda *args: True)
    monkeypatch.setattr(inference_config_api, "_article_evaluation_input", lambda *args: (ARTICLE, ""))
    monkeypatch.setattr(router, "run_inference_revision", evaluate)
    monkeypatch.setattr(inference_config, "record_evaluation", lambda *_args, **_kwargs: _args[3])
    conn = Connection()
    result = inference_config_api._evaluate_article_metadata(
        conn, revision, inference_config_api.EvaluationRequest(**kwargs),
    )
    assert result["schema_valid"] and result["tags"] == []
    conn.admitted = (1, 1)
    with pytest.raises(HTTPException, match="metadata_evaluation_limit_or_duplicate"):
        inference_config_api._evaluate_article_metadata(
            conn, revision, inference_config_api.EvaluationRequest(**kwargs),
        )
    assert calls == ["article_metadata_eval:draft1:1"]


def test_analyst_metadata_source_requires_its_token_and_allowlisted_id(monkeypatch):
    class Connection:
        def close(self):
            pass

    monkeypatch.setenv("SV_ANALYST_SERVICE_AGENT_TOKEN", "x" * 32)
    monkeypatch.setenv("SV_ANALYST_METADATA_REVISION", "a" * 32)
    monkeypatch.setenv("SV_ANALYST_METADATA_ARTICLE_IDS", "1")
    monkeypatch.setattr(storage, "get_setting", lambda *args: None)
    monkeypatch.setattr(inference_config, "get_revision", lambda _, revision_id: {
        "revision_id": revision_id, "route_key": "article_metadata", "snapshot": {
            "prompt": {"name": "stored-candidate", "system_template": "Classify the retained evidence.",
                       "user_template": "{{input}}"},
            "schema": article_metadata.schema(), "profile": {"params": {"max_completion_tokens": 1800}},
        },
    })
    monkeypatch.setattr(analyst_metadata_api, "_article_evaluation_input", lambda *_: (ARTICLE, ""))
    app = FastAPI()
    app.include_router(analyst_metadata_api.router(Connection))
    with TestClient(app) as client:
        endpoint = "/v1/analyst/metadata_source"
        assert client.post(endpoint, json={"article_id": 1}).status_code == 401
        headers = {"Authorization": "Bearer " + "x" * 32}
        assert client.post(endpoint, json={"article_id": 2}, headers=headers).status_code == 403
        response = client.post(endpoint, json={"article_id": 1}, headers=headers)
        assert response.status_code == 200
        assert response.headers["Cache-Control"] == "no-store"
        result = response.json()["result"]
        assert result["title"] == ARTICLE["title"]
        assert result["revision_id"] == "a" * 32
        assert result["source_version"] and result["request_id"] and result["passages"]
        generation = sha256(result["revision_id"].encode()).hexdigest()
        assert result["request_id"] != article_metadata.request(ARTICLE, generation)["request_version"]


def test_metadata_cohort_disable_is_audited_and_rejects_stale_generation(monkeypatch):
    old = {"generation": 2, "revision_id": "a" * 32, "articles": {"1": "b" * 64}}
    monkeypatch.setattr(storage, "get_setting", lambda *args: old)
    monkeypatch.setattr(storage, "try_acquire_lease", lambda *args: True)
    writes = []

    class Connection:
        def execute(self, _query, params):
            writes.append(params)

        def commit(self):
            writes.append("commit")

    conn = Connection()
    change = {"revision_id": None, "article_ids": [], "actor": "operator", "reason": "End cohort"}
    with pytest.raises(inference_config.RevisionConflict):
        metadata_cohort.replace(conn, expected_generation=1, **change)
    assert writes == []
    updated = metadata_cohort.replace(conn, expected_generation=2, **change)
    assert updated == {"generation": 3, "revision_id": None, "articles": {}}
    assert writes[0][0] == metadata_cohort.KEY
    assert json.loads(writes[1][1]) == {
        "actor": "operator", "reason": "End cohort", "from": old, "to": updated,
    }
    assert writes[2] == "commit"
