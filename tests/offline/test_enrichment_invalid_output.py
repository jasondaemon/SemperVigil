import logging
from types import SimpleNamespace

import pytest

from sempervigil import worker

pytestmark = pytest.mark.offline


@pytest.mark.parametrize(("handler", "marker"), [
    (worker._handle_article_enrich_products, "mark_article_products_checked"),
    (worker._handle_article_enrich_threat_actors, "mark_article_threat_actors_checked"),
])
def test_malformed_article_enrichment_does_not_mark_a_check(monkeypatch, handler, marker):
    monkeypatch.setattr(worker, "get_article_by_id", lambda *_: {"content_text": "Fixture", "source_id": "test"})
    monkeypatch.setattr(worker, "get_article_threat_actors", lambda *_: [])
    monkeypatch.setattr(worker, "count_products_for_article", lambda *_: 0)
    monkeypatch.setattr(worker, "list_article_cve_ids", lambda *_: [])
    monkeypatch.setattr(worker, "get_active_profile_for_stage", lambda *_: ({"id": "test"}, None))
    monkeypatch.setattr(worker, "get_source_name", lambda *_: "Test")
    monkeypatch.setattr(worker, "_llm_profile_labels", lambda *_: {})
    marked = []
    monkeypatch.setattr(worker, marker, lambda _, article_id: marked.append(article_id))
    job = SimpleNamespace(payload={"article_id": 7})
    logger = logging.getLogger(__name__)

    monkeypatch.setattr(worker, "_run_revision_aware_inference", lambda *_: {"raw": "not JSON"})
    with pytest.raises(ValueError, match="llm_enrichment_invalid_json"):
        handler(object(), {}, job, logger)
    assert not marked

    monkeypatch.setattr(worker, "_run_revision_aware_inference", lambda *_: {"raw": "[]"})
    assert handler(object(), {}, job, logger)["reason"] == "no_items"
    assert marked == [7]
