import pytest
import sys

from sempervigil.event_dev_preview import BreachReport, EventDraft, draft_digest, main, render_preview, sidebar_digest

pytestmark = pytest.mark.offline


def report(title="An example event"):
    prose = {"text": "A fact and its context", "citations": [1]}
    return EventDraft(title=title, summary=prose, sections=[{"heading": "Impact", "paragraphs": [prose]}],
                      sources=[{"title": "Authority advisory", "url": "https://example.test/advisory"}])


def breach(title, published, url="https://example.test/filing"):
    return BreachReport(title=title, url=url, authority="Example Authority", published=published,
                        summary="Facts reported in the filing.")


def test_private_preview_renders_sections_citations_and_newest_sidebar_first():
    draft = report("<script>Untrusted title</script>")
    reports = [breach("Older", "2026-12-01"), breach("Newer", "2026-12-03")]
    result = render_preview(draft, reports, reviewed_digest=draft_digest(draft),
                            reviewed_sidebar_digest=sidebar_digest(reports))
    assert result.index("SemperVigil Events") < result.index("Recent Breach Reports")
    assert result.index("Newer") < result.index("Older")
    assert 'href="#source-1"' in result and 'href="https://example.test/advisory"' in result
    assert "Example Authority" in result and "noindex,nofollow" in result
    assert "&lt;script&gt;" in result and "<script>" not in result
    assert "Technical Analysis" not in result


def test_technical_findings_and_mappings_have_evidence_and_distinct_labels():
    data = report().model_dump()
    findings = [{"text": "The response team reset credentials.", "citations": [1]}]
    data["technical_analysis"] = {"findings": findings}
    draft = EventDraft.model_validate(data)
    result = render_preview(draft, [], reviewed_digest=draft_digest(draft),
                            reviewed_sidebar_digest=sidebar_digest([]))
    assert "Technical Analysis" in result and "MITRE ATT&amp;CK mappings" not in result
    evidence = {"text": "The disclosure identifies use of a compromised local account.", "citations": [1]}
    technique = {"attack_id": "T1078.003", "name": "Local Accounts", "confidence": "Reasoned inference",
                 "evidence": evidence}
    data["technical_analysis"]["techniques"] = [technique]
    mapped = EventDraft.model_validate(data)
    result = render_preview(mapped, [], reviewed_digest=draft_digest(mapped),
                            reviewed_sidebar_digest=sidebar_digest([]))
    assert 'https://attack.mitre.org/techniques/T1078/003/' in result
    assert "Reasoned inference" in result
    evidence["citations"] = [99]
    with pytest.raises(ValueError, match="outside the source list"):
        EventDraft.model_validate(data)


def test_changed_draft_and_non_http_source_cannot_render():
    with pytest.raises(ValueError, match="no longer matches"):
        render_preview(report("New wording"), [], reviewed_digest=draft_digest(report()),
                       reviewed_sidebar_digest=sidebar_digest([]))
    with pytest.raises(ValueError, match="sidebar"):
        render_preview(report(), [breach("Changed", "2026-12-04")], reviewed_digest=draft_digest(report()),
                       reviewed_sidebar_digest=sidebar_digest([breach("Reviewed", "2026-12-04")]))
    with pytest.raises(ValueError, match="direct HTTPS"):
        breach("Filing", "2026-12-01", url="javascript:alert(1)")


def test_long_report_keeps_all_technical_detail_and_citations():
    data = report().model_dump()
    data["sources"] = [{"title": f"Source {i}", "url": f"https://example.test/{i}"}
                       for i in range(1, 42)]
    prose = {"text": "Documented finding. " * 220 + "Detail at end of paragraph.",
             "citations": list(range(31, 42))}
    data["sections"] *= 11
    data["technical_analysis"] = {"findings": [prose] * 9}
    draft = EventDraft.model_validate(data)
    result = render_preview(draft, [], reviewed_digest=draft_digest(draft),
                            reviewed_sidebar_digest=sidebar_digest([]))
    assert result.count("Detail at end of paragraph.") == 9
    assert 'href="#source-41"' in result and 'id="source-41"' in result


def test_timeline_and_chart_keep_dates_values_and_sources_readable():
    data = report().model_dump()
    data["timeline"] = [
        {"start": "2026-11-14", "label": "Filed with authority", "text": "Notice received.", "citations": [1]},
        {"start": "2026-10-18", "end": "2026-10-19", "label": "Reported incident window",
         "text": "Dates are from the filing.", "citations": [1]},
    ]
    chart = {"title": "Affected residents", "unit": "residents", "caption": "Reported jurisdiction counts.",
             "values": [{"label": "Washington", "value": 1000, "citations": [1]},
                        {"label": "Delaware", "value": 0, "citations": [1]}]}
    data["charts"] = [chart, {**chart, "title": "A second useful comparison"}]
    draft = EventDraft.model_validate(data)
    result = render_preview(draft, [], reviewed_digest=draft_digest(draft),
                            reviewed_sidebar_digest=sidebar_digest([]))
    assert result.index("Reported incident window") < result.index("Filed with authority")
    assert 'datetime="2026-10-18"' in result and 'datetime="2026-10-19"' in result
    assert "1,000 residents" in result and "0 residents" in result
    assert result.count('class="event-chart"') == 2
    assert "width:100.0000%" in result and "width:0.0000%" in result
    chart["values"][1]["citations"] = [2]
    with pytest.raises(ValueError, match="outside the source list"):
        EventDraft.model_validate(data)


def test_preview_cli_does_not_overwrite_and_writes_owner_only(tmp_path, monkeypatch):
    draft = report()
    draft_file = tmp_path / "draft.json"
    draft_file.write_text(draft.model_dump_json())
    sidebar = tmp_path / "breaches.json"
    sidebar.write_text("[]")
    output = tmp_path / "preview.html"
    monkeypatch.setattr(sys, "argv", ["event_dev_preview", str(draft_file), str(sidebar), str(output),
                                    "--reviewed-digest", draft_digest(draft),
                                    "--reviewed-sidebar-digest", sidebar_digest([])])
    main()
    assert output.stat().st_mode & 0o777 == 0o600
    with pytest.raises(FileExistsError):
        main()
