import json
from pathlib import Path

import pytest

from sempervigil.calendar_availability import calendar_days

pytestmark = pytest.mark.offline


def test_calendar_classifies_only_new_or_changed_editions(tmp_path, monkeypatch):
    days = tmp_path / "days"
    days.mkdir()
    first, second, third = keys = ["2026-12-03", "2026-12-02", "2026-12-01"]
    cache = tmp_path / "calendar.json"

    def write(day, *items):
        (days / f"{day}.json").write_text(json.dumps({"items": items}), encoding="utf-8")

    write(first, {"kind": "article", "summary": "A published story."})
    write(second, {"kind": "article", "summary": " "}, {"kind": "cve", "severity": "medium"})
    write(third, {"kind": "cve", "cvss_severity": "critical"})
    assert calendar_days(days, keys, cache) == [first, third]

    write(second, {"kind": "cve", "severity": "HIGH"})
    (days / f"{third}.json").unlink()
    requested = []
    read = Path.read_text

    def track(path, *args, **kwargs):
        if path.parent == days:
            requested.append(path.stem)
        return read(path, *args, **kwargs)

    monkeypatch.setattr(Path, "read_text", track)
    assert calendar_days(days, keys, cache) == [first, second]
    assert requested == [second]
