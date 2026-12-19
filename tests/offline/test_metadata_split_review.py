import pytest

from sempervigil.services.metadata_split_review import CLASSIFICATION, EXTRACTION, merge_private_passes

pytestmark = pytest.mark.offline


def passes():
    return ({key: [] for key in (*CLASSIFICATION, *EXTRACTION)},
            {key: [] for key in (*CLASSIFICATION, *EXTRACTION)})


def test_raw_is_retained_and_cleanup_holds_conflicting_authority_roles():
    first, second = passes()
    first["incidents"] = [{"type": "breach", "status": "alleged", "passage_ids": ["p001"]}]
    a = {"name": "Agency", "role": "regulator", "passage_ids": ["p001", "p002"]}
    b = {"name": "Agency", "role": "public_authority", "passage_ids": ["p002"]}
    second["organizations"] = [a, {**a, "passage_ids": ["p002", "p001"]}, b]
    result = merge_private_passes(first, second, passage_ids={"p001", "p002"})
    assert result["raw"]["organizations"] == second["organizations"]
    assert result["cleaned"]["organizations"] == [a, b]
    assert result["cleaned"]["incidents"] == first["incidents"]
    assert result["duplicate_rows_removed"]["organizations"] == 1
    assert result["holds"] == {"organizations": [0, 1]}


def test_fails_closed_on_field_crossover_and_unknown_citation():
    first, second = passes()
    incident = {"type": "breach", "status": "confirmed", "passage_ids": ["p999"]}
    second["incidents"] = [incident]
    with pytest.raises(ValueError, match="does not own"):
        merge_private_passes(first, second, passage_ids={"p001"})
    second["incidents"] = []
    first["incidents"] = [incident]
    with pytest.raises(ValueError, match="citation mismatch"):
        merge_private_passes(first, second, passage_ids={"p001"})
