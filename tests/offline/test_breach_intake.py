from io import BytesIO
import json
import socket
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit

from pypdf import PdfWriter
import pytest

from sempervigil import breach_adapters as adapters
from sempervigil import breach_jobs, breach_pdf
from sempervigil.breach_fetch import FetchError, Response, _pinned_connection, validate_url

pytestmark = pytest.mark.offline


def response(url, content, media_type="text/html"):
    data = content.encode() if isinstance(content, str) else content
    return Response(url, media_type, data, adapters.sha256(data))


def test_california_reconciles_all_columns_and_has_stable_detail_ids():
    csv = '''"Organization Name","Date(s) of Breach  (if known)","Reported Date"
"Example ","10/05/2026, 10/12/2026","12/04/2026"
"Example ","10/08/2026","12/04/2026"
'''
    html = '''<table><tr><th>Organization Name</th><th>Date(s) of Breach</th><th>Reported Date</th></tr>
<tr><td><a href="https://oag.ca.gov/ecrime/databreach/reports/sb24-99">Example</a></td>
<td><span>10/05/2026</span>, <span>10/12/2026</span></td><td>12/04/2026</td></tr>
<tr><td><a href="https://oag.ca.gov/ecrime/databreach/reports/sb24-98">Example</a></td>
<td>10/08/2026</td><td>12/04/2026</td></tr></table>'''
    detail = '''<a href="/unrelated.pdf">Ignored</a><div class="field-name-field-sb24-attachment">
    <a href="/system/files/sample.pdf">Sample</a></div>'''

    def fetch(url, kind):
        body = {"csv": csv, "html": html if url == adapters.CA_LIST else detail}[kind]
        return response(url, body)

    notices = adapters.collect("ca", fetch, 2)
    assert [n.key for n in notices] == ["sb24-99", "sb24-98"]
    first = notices[0]
    assert first.organization_role == "notifier"
    assert first.facts[1]["value"] == ["2026-10-05", "2026-10-12"]
    assert first.raw_fields["csv"]["Organization Name"] == "Example "
    adapters.california_detail(first, fetch)
    assert first.document_urls == ["https://oag.ca.gov/system/files/sample.pdf"]
    csv += '"Example","10/08/2026","12/04/2026"\n'
    with pytest.raises(adapters.SourceFormatError, match="ambiguous"):
        adapters.collect("ca", fetch, 2)


@pytest.mark.parametrize(("source", "row", "kind", "scope"), [
    ("de", {"record_id": "row-abcd.efg1_2345", "company_name": "Example",
            "date_of_notice": "2026-11-12T00:00:00.000", "de_residents_affected": "1,000",
            "total_affected": "0"}, "consumer_notice_date", "DE residents"),
    ("wa", {"id": "2", "name": "Example", "datesubmitted": "2026-11-12T00:00:00.000",
            "washingtoniansaffected": "1,000", "entitystate": "NV"},
     "submitted_to_authority", "WA residents"),
])
def test_socrata_maps_source_date_kind_and_population(source, row, kind, scope):
    def fetch(url, media):
        query = parse_qs(urlsplit(url).query)
        assert query["$limit"] == ["1"]
        assert "is not null" in query["$where"][0]
        return response(url, json.dumps([row]), "application/json")

    notice = adapters.collect(source, fetch, 1)[0]
    assert notice.date_kind == kind
    assert notice.reported_date == "2026-11-12"
    assert notice.raw_fields == row
    fact = next(f for f in notice.facts if f.get("scope") == scope)
    assert (fact["value"], fact["raw"]) == (1000, "1,000")
    if source == "de":
        assert next(f for f in notice.facts if f.get("scope") == "reported total")["value"] == 0


def test_vermont_is_summary_only_and_rejects_ambiguous_recent_keys():
    columns = "".join(f"<th>{col}</th>" for col in adapters.VT_HEADERS)

    def row(day, count):
        return f"<tr><td>{day}</td><td>Example</td><td>Bank</td><td>{count}</td><td>Names</td></tr>"

    def fetch(url, kind):
        return response(url, f"<table><tr>{columns}</tr>{rows}</table>")

    rows = row("8-13--2026", "unknown") + row("12-4-2026", "2")
    newest = adapters.collect("vt", fetch, 1)[0]
    assert newest.date_kind == "reported_to_authority"
    assert newest.reported_date == "2026-12-04"
    assert newest.document_urls == []
    rows += row("12-4-2026", "3")
    with pytest.raises(adapters.SourceFormatError, match="Ambiguous Vermont"):
        adapters.collect("vt", fetch, 1)


@pytest.mark.parametrize("url", [
    "http://oag.ca.gov/system/files/sample.pdf",
    "https://oag.ca.gov@127.0.0.1/system/files/sample.pdf",
    "https://oag.ca.gov:8443/system/files/sample.pdf",
    "https://oag.ca.gov/system/files/%2e%2e/record.pdf",
    "https://google.com/system/files/sample.pdf",
])
def test_reject_unsafe_attachment_urls(url):
    with pytest.raises(FetchError):
        validate_url("ca", "pdf", url)


def test_dns_with_private_address_is_rejected_without_connecting(monkeypatch):
    monkeypatch.setattr(socket, "getaddrinfo", lambda *a, **kw: [
        (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("192.168.10.1", 443)),
    ])
    with pytest.raises(FetchError, match="non-public"):
        _pinned_connection(("oag.ca.gov", 443), 5)


def test_no_text_pdf_is_ocr_candidate_without_ocr():
    writer = PdfWriter()
    writer.add_blank_page(width=75, height=75)
    output = BytesIO()
    writer.write(output)
    extraction = breach_jobs._extract_pdf(output.getvalue(), breach_jobs._pdf_version())
    assert extraction["extraction_status"] == "ocr_needed"
    assert extraction["pages"] == [{"page": 1, "text": "", "has_embedded_text": False, "text_truncated": False}]
    failed = breach_jobs._extract_pdf(b"%PDF-1.0 broken", breach_jobs._pdf_version())
    assert failed["extraction_status"] == "extract_failed"


def test_partial_pdf_distinguishes_blank_from_truncated_page(monkeypatch):
    import pypdf

    pages = [SimpleNamespace(extract_text=lambda text=text: text) for text in ("taken", "", "overflow")]
    monkeypatch.setattr(pypdf, "PdfReader", lambda _: SimpleNamespace(pages=pages, is_encrypted=False))
    monkeypatch.setattr(breach_pdf, "MAX_TEXT", 5)
    result = breach_pdf.extract(b"fixture")
    assert result["extraction_status"] == "partial_text"
    assert result["pages"][1] == {"page": 2, "text": "", "has_embedded_text": False, "text_truncated": False}
    assert result["pages"][2] == {"page": 3, "text": "", "has_embedded_text": True, "text_truncated": True}


def test_dev_boundary_requires_both_flags(monkeypatch):
    monkeypatch.setenv("SV_ENV", "prod")
    monkeypatch.setenv("SV_BREACH_INTAKE_DEV", "1")
    assert breach_jobs.enqueue_due(None) == []
    with pytest.raises(ValueError, match="DEV"):
        breach_jobs.run_check(None, None)
    monkeypatch.setenv("SV_ENV", "dev")
    monkeypatch.delenv("SV_BREACH_INTAKE_DEV")
    assert not breach_jobs.dev_enabled()
