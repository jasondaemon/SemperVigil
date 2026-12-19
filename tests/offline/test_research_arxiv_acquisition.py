from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import Mock

import pytest

from sempervigil import research_arxiv_acquisition as acquisition
from sempervigil.research_arxiv import verify_passages


pytestmark = pytest.mark.offline


def paper(version, license_url=None):
    return {
        "paper": {"version": version, "license_url": license_url},
        "status": "metadata_only",
        "decision": {"status": "selected"},
    }


@pytest.mark.parametrize("complete", [True, False])
def test_acquisition_enforces_license_version_quota_and_exact_once(monkeypatch, complete):
    monkeypatch.setenv("SV_ARXIV_DISCOVERY_ENABLED", "1")
    license_url = "https://creativecommons.org/licenses/by/4.0/"
    candidates = [
        ("a", paper("2612.00001v1", "https://creativecommons.org/licenses/by-nc/4.0/")),
        ("b", paper("2612.00002v1", license_url)),
        ("c", paper("2612.00002v2", license_url)),
    ]
    settings = {acquisition.CONFIG: {"downloads_per_day": 1}}
    monkeypatch.setattr(acquisition, "list_snapshots", lambda conn: candidates)
    monkeypatch.setattr(acquisition, "get_setting", lambda conn, key, default: settings.get(key, default))
    monkeypatch.setattr(acquisition, "set_setting", lambda conn, key, value, *, commit: settings.update({key: value}))
    html = b"<article><h2>Abstract</h2><p>Abstract text</p>"
    if complete:
        html += b"<h2>Methods</h2><p>" + b"Method " * 100 + b"</p><h2>Results</h2><p>" + b"Result " * 100 + b"</p>"
    fetch = Mock(return_value=html + b"</article>")
    save = Mock(return_value="snapshot")
    monkeypatch.setattr(acquisition, "download", fetch)
    monkeypatch.setattr(acquisition, "store_snapshot", save)
    now = datetime(2026, 12, 5, tzinfo=timezone.utc)
    conn = Mock()
    lock = Path("/unused")

    result = acquisition.acquire_one(conn, now, lock)
    assert result["version"] == "2612.00002v2"
    assert result["status"] == ("html_ready" if complete else "html_unavailable")
    assert fetch.call_args_list[0].args == ("https://arxiv.org/html/2612.00002v2", "text/html", lock)
    record = save.call_args.args[1]
    if complete:
        verify_passages(record)
    else:
        assert "passages" not in record
    assert acquisition.acquire_one(conn, now, lock)["status"] == "no_eligible_paper"
    assert fetch.call_count == (1 if complete else 2)


def test_unlimited_acquisition_continues_past_previous_cap(monkeypatch):
    monkeypatch.setenv("SV_ARXIV_DISCOVERY_ENABLED", "1")
    monkeypatch.setenv("SV_ARXIV_UNLIMITED_DOWNLOADS", "1")
    now = datetime(2026, 12, 5, tzinfo=timezone.utc)
    day = now.date().isoformat()
    settings = {acquisition.QUOTA + day: 51, acquisition.LICENSE_QUOTA + day: 51}
    monkeypatch.setattr(acquisition, "get_setting", lambda conn, key, default: settings.get(key, default))
    eligible = Mock(return_value=iter([(paper("2612.00002v2", ""), True)]))
    monkeypatch.setattr(acquisition, "_eligible", eligible)
    enqueue = Mock()
    monkeypatch.setattr(acquisition, "enqueue_job", enqueue)
    conn = Mock()
    acquisition.enqueue_acquisition(conn, now)
    eligible.assert_called_once_with(conn, {}, now, True)
    enqueue.assert_called_once_with(conn, acquisition.JOB, None, debounce=True)


@pytest.mark.parametrize("embedded_text", [True, False])
def test_pdf_fallback_requires_embedded_text_and_preserves_page_citations(monkeypatch, embedded_text):
    monkeypatch.setenv("SV_ARXIV_DISCOVERY_ENABLED", "1")
    version = "2612.00003v1"
    record = paper(version, "https://creativecommons.org/licenses/by/4.0/")
    record["status"] = "html_unavailable"
    settings = {acquisition.ATTEMPT + version: {"status": "html_unavailable"}}
    monkeypatch.setattr(acquisition, "list_snapshots", lambda conn: [("a", record)])
    monkeypatch.setattr(acquisition, "get_setting", lambda conn, key, default: settings.get(key, default))
    monkeypatch.setattr(acquisition, "set_setting", lambda conn, key, value, *, commit=True: settings.update({key: value}))
    fetch = Mock(side_effect=[b"<html>no article</html>", b"%PDF-1.6"])
    monkeypatch.setattr(acquisition, "download", fetch)
    extracted = b"First page text. " * 80 + b"\fSecond page.\f" if embedded_text else b"\f\f"
    convert = Mock(return_value=Mock(stdout=extracted))
    monkeypatch.setattr(acquisition.subprocess, "run", convert)
    save = Mock(return_value="snapshot")
    monkeypatch.setattr(acquisition, "store_snapshot", save)
    now = datetime(2026, 12, 5, tzinfo=timezone.utc)
    conn = Mock()
    lock = Path("/unused")

    result = acquisition.acquire_one(conn, now, lock)
    stored = save.call_args.args[1]
    fetch.assert_called_with(f"https://arxiv.org/pdf/{version}", "application/pdf", lock)
    assert convert.call_args.args[0][0] == "pdftotext"
    if embedded_text:
        assert result["status"] == "html_ready"
        assert stored["source_format"] == "pdf"
        assert stored["passages"][1]["source_anchor"] == "page=2"
        verify_passages(stored)
    else:
        assert result["status"] == "html_unavailable"
        assert stored["reason"] == "insufficient_embedded_pdf_text"
        assert "passages" not in stored
    assert settings[acquisition.QUOTA + "2026-12-05"] == 1
    assert acquisition.acquire_one(conn, now, lock)["status"] == "no_eligible_paper"


@pytest.mark.parametrize("permitted", [True, False])
def test_missing_feed_license_is_checked_on_exact_version_page(monkeypatch, permitted):
    monkeypatch.setenv("SV_ARXIV_DISCOVERY_ENABLED", "1")
    version = "2612.05590v1"
    license_url = ("http://arxiv.org/licenses/nonexclusive-distrib/1.0/" if permitted
                   else "https://creativecommons.org/licenses/by-nc/4.0/")
    settings = {}
    monkeypatch.setattr(acquisition, "list_snapshots", lambda conn: [("a", paper(version))])
    monkeypatch.setattr(acquisition, "get_setting", lambda conn, key, default: settings.get(key, default))
    monkeypatch.setattr(acquisition, "set_setting", lambda conn, key, value, *, commit=True: settings.update({key: value}))
    abstract_page = f'<div class="abs-license"><a href="{license_url}">view license</a></div>'.encode()
    fulltext = (b"<article><h2>Methods</h2><p>" + b"Method " * 100
                + b"</p><h2>Results</h2><p>" + b"Result " * 100 + b"</p></article>")
    fetch = Mock(side_effect=[abstract_page, fulltext])
    save = Mock(return_value="snapshot")
    monkeypatch.setattr(acquisition, "download", fetch)
    monkeypatch.setattr(acquisition, "store_snapshot", save)
    now = datetime(2026, 12, 5, tzinfo=timezone.utc)
    conn = Mock()
    lock = Path("/unused")
    abstract_url = f"https://arxiv.org/abs/{version}"

    result = acquisition.acquire_one(conn, now, lock)
    assert result == {"status": "license_checked", "version": version, "eligible": permitted}
    fetch.assert_called_once_with(abstract_url, "text/html", lock)
    assert acquisition.QUOTA + "2026-12-05" not in settings
    save.assert_not_called()

    if permitted:
        assert acquisition.acquire_one(conn, now, lock)["status"] == "html_ready"
        fetch.assert_called_with(f"https://arxiv.org/html/{version}", "text/html", lock)
        record = save.call_args.args[1]
        assert record["paper"]["license_url"] == license_url
        assert record["license_provenance"]["source_url"] == abstract_url
        verify_passages(record)
    assert acquisition.acquire_one(conn, now, lock)["status"] == "no_eligible_paper"
    assert fetch.call_count == (2 if permitted else 1)
