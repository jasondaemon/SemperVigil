import logging
from types import SimpleNamespace

import pytest

from sempervigil import worker
from sempervigil.config import DEFAULT_CVE_SETTINGS, validate_cve_settings

pytestmark = pytest.mark.offline


def test_kev_setting_is_optional_and_boolean():
    old = {key: value for key, value in DEFAULT_CVE_SETTINGS.items() if key != "kev_enabled"}
    assert validate_cve_settings(old) == []
    assert validate_cve_settings({**old, "kev_enabled": False}) == []
    assert validate_cve_settings({**old, "kev_enabled": "false"}) == [
        "cve.settings.kev_enabled must be a boolean",
    ]


def test_disabled_kev_job_skips_before_fetch(monkeypatch):
    monkeypatch.setattr(worker, "get_cve_settings", lambda conn: {"kev_enabled": False})

    def unexpected_fetch(*args, **kwargs):
        pytest.fail("Disabled KEV job attempted a catalog read")

    monkeypatch.setattr(worker, "ensure_kev_cache", unexpected_fetch)
    result = worker._handle_cve_enrich_kev(
        object(), None, SimpleNamespace(payload={"cve_id": "CVE-2026-1000"}), logging.getLogger(__name__)
    )
    assert result == {"status": "skipped", "reason": "kev_disabled"}


def test_kev_refresh_failure_does_not_mark_targets_checked(monkeypatch):
    monkeypatch.setattr(worker, "get_cve_settings", lambda conn: {"kev_enabled": True})
    monkeypatch.setattr(worker, "ensure_kev_cache", lambda *args, **kwargs: {"status": "error"})

    def unexpected_lookup(*args, **kwargs):
        pytest.fail("A failed KEV refresh must not use the stale catalog to mark a CVE checked")

    monkeypatch.setattr(worker, "get_cve_kev_map", unexpected_lookup)
    with pytest.raises(RuntimeError, match="^kev_catalog_refresh_failed$"):
        worker._handle_cve_enrich_kev(
            object(), None, SimpleNamespace(payload={"cve_id": "CVE-2026-1000"}), logging.getLogger(__name__)
        )
