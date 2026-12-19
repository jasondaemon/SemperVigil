import json
from decimal import Decimal
from types import SimpleNamespace

import pytest

from sempervigil import article_metadata
from sempervigil.services import article_metadata_production as publication
from sempervigil.services.article_metadata_publication_read import published_tags

pytestmark = pytest.mark.offline


@pytest.mark.parametrize(("status", "public_tags"), [("confirmed", ["breach"]), ("alleged", [])])
def test_publication_gates_incidents_and_reuses_current_result(monkeypatch, status, public_tags):
    article = {"id": 17, "title": "Records accessed", "summary_llm": "Summary",
               "content_text": "An unauthorized party accessed the customer records."}
    revision = {"revision_id": "pinned", "route_key": publication.ROUTE, "snapshot": {
        "prompt": {"name": "candidate", "system_template": "Extract claims.", "user_template": "{{input}}"},
        "profile": {"params": {"max_completion_tokens": 1800}}, "schema": article_metadata.schema(),
    }}
    current = {"revision_id": "pinned", "generation": 1}
    _, _, candidate = publication._request(article, revision)
    settings = {}
    stages = []

    class Connection:
        def execute(self, _query, args):
            if args == (publication.ROUTE,):
                return SimpleNamespace(fetchone=lambda: (current["revision_id"], current["generation"]))
            return SimpleNamespace(fetchone=lambda: (1,) if args[0] in stages else None)

    def provider(_conn, _revision, text, *, admission_stage):
        stages.append(admission_stage)
        data = json.loads(text)
        passage = data["passages"][0]
        if admission_stage.endswith(":incident_review"):
            rows = [{"claim_id": packet["claim_id"],
                     "verdict": "supported" if packet["claim"]["type"] == "breach" else "insufficient",
                     "evidence": [{"passage_id": passage["id"], "quote": passage["text"]}]}
                    for packet in data["claims"]]
            return {"schema_valid": True, "parsed": {"reviews": rows}}
        raw = {key: [] for key in article_metadata.schema()["required"]}
        raw["incidents"] = [{"type": kind, "status": status, "passage_ids": [passage["id"]]}
                            for kind in ("breach", "compromise")]
        return {"raw": json.dumps(raw)}

    monkeypatch.setattr(publication.inference_config, "get_current", lambda *_: current.copy())
    monkeypatch.setattr(publication.inference_config, "get_revision", lambda *_: revision)
    monkeypatch.setattr(publication.storage, "get_article_by_id", lambda *_: dict(article))
    monkeypatch.setattr(publication.storage, "get_setting", lambda _, key, default: settings.get(key, default))
    monkeypatch.setattr(publication.storage, "set_setting", lambda _, key, value: settings.update({key: value}))
    monkeypatch.setattr(publication.storage, "try_acquire_lease", lambda *_: True)
    monkeypatch.setattr(publication.storage, "release_lease", lambda *_: True)
    monkeypatch.setattr(publication.openai_budget, "configured_cap", lambda: Decimal("90"))
    monkeypatch.setattr(publication, "run_inference_revision", provider)
    job = SimpleNamespace(id="job_17", payload={
        "article_id": 17, "current": current.copy(), "request_id": candidate["request_version"],
    })
    conn = Connection()
    assert publication.run(conn, job) == {"status": "published", "tags": public_tags}
    assert published_tags(conn, 17) == set(public_tags)
    assert settings[publication.publication_key(17)]["metadata"]["incidents"][0]["status"] == status
    assert publication.run(conn, job)["status"] == "already_published"
    assert len(stages) == 2
    article["content_text"] += " The publisher corrected its account."
    assert published_tags(conn, 17) is None
    assert publication.run(conn, job)["status"] == "stale_source"
    current["generation"] += 1
    assert publication.run(conn, job)["status"] == "stale_revision"
    assert len(stages) == 2
