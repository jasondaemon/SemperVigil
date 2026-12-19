"""Contract fixtures based on reviewed case judgments, without retained prose."""

from copy import deepcopy

import pytest

from sempervigil.investigation import _version
from sempervigil.services.metadata_geography_review import GeographyJudgment, apply_geography_review
from sempervigil.services.metadata_supplier_review import review_binding

pytestmark = pytest.mark.offline


def fixture(article_id, *locations):
    source = {
        "article_id": article_id, "revision_id": "fixture", "source_version": "source-pin", "request_id": "request-pin",
        "passages": [{"id": key, "text": "Evidence placeholder"} for _, key in locations],
    }
    candidate = {
        "jurisdictions": [{"code": country, "role": "affected", "passage_ids": [key]} for country, key in locations],
        "incidents": [{"type": "breach", "status": "confirmed", "passage_ids": ["p001"]}],
    }
    return source, candidate


def decision(row, verdict, citation, subject, relation):
    return GeographyJudgment(_version(row), verdict, (citation,), subject, relation)


def test_keeps_both_explicit_affected_countries():
    source, candidate = fixture(40529, ("NZ", "p004"), ("DE", "p006"))
    nz, de = candidate["jurisdictions"]
    judgments = {0: (decision(nz, "keep", "p004", "Noel Leeming", "affected customer located in NZ"),),
                 1: (decision(de, "keep", "p006", "dm", "affected customer located in DE"),)}
    output, held = apply_geography_review(source, candidate, review_binding(source, candidate), judgments)
    assert output == candidate and not held
    output["incidents"][0]["passage_ids"].append("p002")
    assert candidate["incidents"][0]["passage_ids"] == ["p001"]


@pytest.mark.parametrize(("article", "country", "citation", "subject", "relation"), [
    (40420, "US", "p005", "device notices", "notice does not locate affected subjects"),
    (39463, "FR", "p002", "prospecting", "marketing territory does not locate affected subjects"),
])
def test_removes_reviewed_subject_mismatch(article, country, citation, subject, relation):
    source, candidate = fixture(article, (country, citation))
    rejection = decision(candidate["jurisdictions"][0], "reject", citation, subject, relation)
    output, held = apply_geography_review(source, candidate, review_binding(source, candidate), {0: (rejection,)})
    assert output["jurisdictions"] == [] and not held
    assert output["incidents"] == candidate["incidents"]


@pytest.mark.parametrize("scenario", ["missing", "conflicting", "unsupported citation", "blank evidence"])
def test_unresolved_preserves_row_and_holds(scenario):
    source, candidate = fixture(40420, ("US", "p005"))
    row = candidate["jurisdictions"][0]
    keep = decision(row, "keep", "p005", "customers", "affected customers in US")
    reject = decision(row, "reject", "p005", "devices", "notice alone")
    judgments = {
        "missing": {}, "conflicting": {0: (keep, reject)},
        "unsupported citation": {0: (decision(row, "reject", "p999", "devices", "notice alone"),)},
        "blank evidence": {0: (reject,)},
    }[scenario]
    if scenario == "blank evidence":
        source["passages"][0]["text"] = ""
    assert apply_geography_review(source, candidate, review_binding(source, candidate), judgments) == (candidate, [0])


def test_rejects_mismatched_receipt_and_row():
    source, candidate = fixture(40529, ("NZ", "p004"), ("DE", "p006"))
    binding = review_binding(source, candidate)
    stale = deepcopy(source)
    stale["passages"][0]["text"] = "Different evidence"
    with pytest.raises(ValueError, match="input mismatch"):
        apply_geography_review(stale, candidate, binding, {})
    wrong_row = decision(candidate["jurisdictions"][1], "reject", "p006", "dm", "fixture")
    with pytest.raises(ValueError, match="row mismatch"):
        apply_geography_review(source, candidate, binding, {0: (wrong_row,)})
    with pytest.raises(ValueError, match="unknown geography row"):
        apply_geography_review(source, candidate, binding, {2: (wrong_row,)})
