from datetime import date

import pytest

from sempervigil.breach_reports import _public_report, narrative_evidence, render_narrative
from sempervigil import breach_summary


pytestmark = pytest.mark.offline


def _report():
    return _public_report((
        "de", "private ID", "Example Company", "https://data.delaware.gov/sample",
        date(2026, 12, 4),
        [
            {"field": "incident_start_date", "value": "2026-10-05"},
            {"field": "discovery_date", "value": "2026-10-20"},
            {"field": "affected_count", "value": 7, "scope": "DE residents"},
            {"field": "affected_count", "value": 31, "scope": "reported total"},
            {"field": "private_note", "value": "do not expose"},
        ],
        "partial_text",
    ))


def test_narrative_separates_discovery_and_local_count_from_total():
    report = _report()
    evidence = narrative_evidence(report)
    assert len(evidence["facts"]) == 4
    assert "private" not in str(evidence)
    assert render_narrative(report, {"fact_ids": [2, 4, 3]}) == (
        "Delaware Department of Justice lists a breach notice for Example Company dated 2026-12-04. "
        "The filing lists 2026-10-20 for discovery date. "
        "The filing lists 31 affected people in total. The filing lists 7 affected DE residents."
    )


@pytest.mark.parametrize("selection", [
    {"fact_ids": [5]}, {"fact_ids": [1, 1]}, {"fact_ids": [True]}, {"fact_ids": []},
    {"fact_ids": [1], "claim": "Invented attribution"},
])
def test_narrative_rejects_claims_outside_the_public_facts(selection):
    with pytest.raises(ValueError):
        render_narrative(_report(), selection)


def test_material_evidence_hash_does_not_include_raw_observation_metadata(monkeypatch):
    class Filing:
        version = "a" * 64
        count = 9

        def execute(self, _sql, _params):
            return self

        def fetchone(self):
            facts = [{"field": "affected_count", "value": self.count, "scope": "DE residents"}]
            return ("de", "private ID", "Example Company", "https://data.delaware.gov/sample",
                    date(2026, 12, 4), facts, "partial_text", self.version, [{"sha256": "document"}])

    monkeypatch.setattr(breach_summary, "_document_evidence", lambda *_, **__: [
        ("sample_notice", "partial_text", "text-digest",
         "Unauthorised access. Contact private@example.invalid or 555-555-0110."),
    ])
    filing = Filing()
    _report_value, initial_text, initial_digest, original = breach_summary._current_evidence(filing, 1)
    assert "unauthorised access" in initial_text
    assert "partial" in initial_text
    assert "private@example.invalid" not in initial_text
    assert "555-555-0110" not in initial_text
    filing.version = "b" * 64
    assert breach_summary._current_evidence(filing, 1)[2:] == (initial_digest, filing.version)
    assert original != filing.version
    filing.count += 1
    assert breach_summary._current_evidence(filing, 1)[2] != initial_digest


def test_extracted_context_uses_documents_named_in_the_current_observation():
    class Documents:
        def execute(self, sql, params):
            assert "d.content_sha256 = ANY(%s)" in sql
            assert params == (600, 8, 4000, 1, ["old-retained-hash"])
            return self

        def fetchall(self):
            return [("sample_notice", "partial_text", "text-digest", "data breach")]

    current = breach_summary._document_evidence(Documents(), 1, [{"sha256": "old-retained-hash"}])
    assert current[0][-1] == "data breach"
    assert breach_summary._document_evidence(Documents(), 1, []) == []


@pytest.mark.parametrize("changed_evidence, changed_prompt", [(True, False), (False, True)])
def test_superseded_jobs_never_start_an_inference_attempt(monkeypatch, changed_evidence, changed_prompt):
    from types import SimpleNamespace

    monkeypatch.setenv("SV_ENV", "dev")
    monkeypatch.setenv("SV_BREACH_REPORTS_ENABLED", "1")
    monkeypatch.setenv("SV_BREACH_SUMMARY_ENABLED", "1")
    monkeypatch.setattr(breach_summary, "_notice_text_enabled", lambda *_: False)
    monkeypatch.setattr(breach_summary, "_current_evidence", lambda *_, **__: (
        _report(), "{}", "new" if changed_evidence else "original", "observation",
    ))
    monkeypatch.setattr(breach_summary, "get_current", lambda *_: {
        "revision_id": "new" if changed_prompt else "original",
    })
    job = SimpleNamespace(payload={"notice_id": 1, "evidence_sha256": "original", "revision_id": "original"})
    assert breach_summary.run(None, job, lambda *_: pytest.fail("attempted superseded job")) == {
        "status": "superseded",
    }



def test_notice_body_keeps_substantive_text_and_redacts_contact_values():
    text = (
        "Our investigation found that an unauthorized party copied insurance records. "
        "We disabled the affected accounts and restored service from backups. "
        "Questions: privacy@example.invalid or 555-555-0110."
    )
    body = breach_summary._notice_body([("sample_notice", "partial_text", "hash", text)])
    assert "copied insurance records" in body
    assert "restored service from backups" in body
    assert "555-555-0110" not in body and "privacy@example.invalid" not in body
    assert breach_summary._notice_body([("sample_notice", "ocr_needed", "hash", text)]) == ""


def test_short_notice_summary_accepts_prose_and_rejects_private_contacts():
    paragraph = ("The company says an unauthorized party copied insurance records. "
                 "It disabled affected accounts and restored service from backups.")
    assert breach_summary._render_notice({"summary": paragraph}) == paragraph
    with pytest.raises(ValueError):
        breach_summary._render_notice({"summary": "Questions go to privacy@example.invalid."})
    with pytest.raises(ValueError):
        breach_summary._render_notice({"summary": ""})


def test_missing_notice_is_facts_only_for_new_revision():
    assert not breach_summary._eligible((None, '{"facts":[1],"notice_body":""}', None, None))
    assert breach_summary._eligible((None, '{"facts":[],"notice_body":"text"}', None, None))
