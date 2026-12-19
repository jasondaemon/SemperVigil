from copy import deepcopy

import pytest

from sempervigil.article_metadata import schema
from sempervigil.services.metadata_incident_review import apply_incident_reviews, incident_review_inputs

pytestmark = pytest.mark.offline


def case(text, *claims):
    source = {
        "article_id": 1, "revision_id": "draft", "source_version": "pinned",
        "request_id": "request", "passages": [{"id": "p001", "text": text}],
    }
    candidate = {field: [] for field in schema()["required"]}
    candidate["incidents"] = [
        {"type": kind, "status": status, "passage_ids": ["p001"]} for kind, status in claims
    ]
    return source, candidate


@pytest.mark.parametrize(("text", "claims", "verdicts", "expected"), [
    ("An intruder read customer records.", [("breach", "confirmed"), ("compromise", "confirmed")],
     ["supported", "insufficient"], ["breach"]),
    ("Researchers demonstrated access with permission.",
     [("breach", "confirmed"), ("compromise", "confirmed")], ["contradicted", "contradicted"], []),
    ("An intruder took over an employee account and accessed customer data.",
     [("breach", "confirmed"), ("compromise", "confirmed")], ["supported", "supported"],
     ["breach", "compromise"]),
    ("A third party claimed it stole records. The company is investigating.",
     [("breach", "alleged")], ["supported"], ["breach"]),
])
def test_applies_source_review_without_changing_other_fields(text, claims, verdicts, expected):
    source, candidate = case(text, *claims)
    candidate["labels"] = [{"type": "regulatory", "passage_ids": ["p001"]}]
    before = deepcopy(candidate)
    packets = incident_review_inputs(source, candidate)
    reviews = {
        packet["claim_id"]: {"verdict": verdict, "evidence": [{"passage_id": "p001", "quote": text}]}
        for packet, verdict in zip(packets, verdicts, strict=True)
    }
    result = apply_incident_reviews(source, candidate, reviews)
    assert [row["type"] for row in result["gated"]["incidents"]] == expected
    assert result["gated"]["labels"] == before["labels"]
    assert result["gated"]["jurisdictions"] == []
    assert result["raw"] == candidate == before
    if expected == ["breach"]:
        assert result["gated"]["incidents"][0]["status"] == claims[0][1]


def test_abstains_on_missing_or_fabricated_evidence():
    source, candidate = case("The company is investigating.", ("breach", "confirmed"))
    claim_id = incident_review_inputs(source, candidate)[0]["claim_id"]
    for reviews in ({}, {claim_id: {"verdict": "supported", "evidence": [
        {"passage_id": "p001", "quote": "The company confirmed data loss."},
    ]}}):
        result = apply_incident_reviews(source, candidate, reviews)
        assert result["gated"]["incidents"] == []
        assert result["dispositions"] == {claim_id: "insufficient"}


@pytest.mark.parametrize("changed", ["version", "source text", "claim"])
def test_refuses_to_apply_stale_decisions(changed):
    source, candidate = case("Data was stolen.", ("breach", "confirmed"))
    claim_id = incident_review_inputs(source, candidate)[0]["claim_id"]
    if changed == "version":
        source["source_version"] = "different"
    elif changed == "source text":
        source["passages"][0]["text"] = "Data may have been stolen."
    else:
        candidate["incidents"][0]["status"] = "alleged"
    with pytest.raises(ValueError, match="input mismatch"):
        apply_incident_reviews(source, candidate, {claim_id: {"verdict": "supported"}})
