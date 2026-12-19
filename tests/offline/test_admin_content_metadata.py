from datetime import datetime
from unittest.mock import Mock

import pytest

from sempervigil.admin_content_api import _classification, source_acquisition_activity

pytestmark = pytest.mark.offline


def test_source_acquisitions_use_local_midnight_and_zero_days():
    conn = Mock()
    conn.execute.return_value.fetchall.return_value = [("fixture", 2, 7)]
    data = source_acquisition_activity(conn, ["fixture"], datetime.fromisoformat("2026-03-08T22:00:00Z"))
    assert data == {"fixture": (2, 1.0)}
    _, args = conn.execute.call_args.args
    assert [value.isoformat() for value in args[:-1]] == [
        "2026-03-08T00:00:00-05:00",
        "2026-03-09T00:00:00-04:00",
        "2026-03-01T00:00:00-05:00",
        "2026-03-08T00:00:00-05:00",
    ]
    assert args[-1] == ["fixture"]


def test_classification_projects_fields_without_evidence_or_raw_receipt():
    value = _classification({"metadata": {
        "kinds": [{"type": "incident_report", "passage_ids": ["p001"]}],
        "incidents": [{"type": "breach", "status": "alleged"}],
        "jurisdictions": [{"code": "DE", "role": "affected"}, {}],
        "cves": [{"id": "CVE-2026-1234"}],
        "organizations": [{"name": "Example", "role": "vendor", "passage_ids": ["p004"]}],
        "products": [{"name": "Named tool", "role": "affected", "vendor_name": "Example"},
                     {"name": "Another tool", "role": "referenced", "vendor_name": None}],
        "unexposed_field": "private fixture",
    }})
    assert value == {
        "kinds": ["incident_report"], "incidents": ["breach · alleged"],
        "jurisdictions": ["DE · affected"], "cves": ["CVE-2026-1234"],
        "organizations": ["Example · vendor"],
        "products": ["Named tool · affected · Example", "Another tool · referenced"],
    }
    assert _classification({"metadata": []}) is None
