"""Merge and clean two private classifier passes without inferring evidence."""

from copy import deepcopy

from jsonschema import validate

from ..article_metadata import schema
from ..investigation import _version

CLASSIFICATION = ("kinds", "incidents", "labels")
EXTRACTION = ("jurisdictions", "organizations", "products", "cves")


def merge_private_passes(classified, extracted, *, passage_ids):
    """Return owned raw rows, conservative cleanup, and unresolved row indices."""
    contract = schema()
    valid_ids = set(passage_ids)
    for payload, foreign in ((classified, EXTRACTION), (extracted, CLASSIFICATION)):
        validate(payload, contract)
        if any(payload[group] for group in foreign):
            raise ValueError("metadata pass emitted fields it does not own")
        for rows in payload.values():
            for row in rows:
                citations = row["passage_ids"]
                if len(set(citations)) != len(citations) or not set(citations) <= valid_ids:
                    raise ValueError("metadata pass citation mismatch")

    raw = deepcopy({**{key: classified[key] for key in CLASSIFICATION},
                    **{key: extracted[key] for key in EXTRACTION}})
    cleaned = deepcopy(raw)
    removed = {}
    for group in EXTRACTION:
        rows = cleaned[group]
        # Preserve first spelling and citation order; only identical evidence is redundant.
        unique = {}
        for row in rows:
            key = _version({**row, "passage_ids": sorted(row["passage_ids"])})
            unique.setdefault(key, row)
        cleaned[group] = list(unique.values())
        removed[group] = len(rows) - len(unique)

    authorities = {}
    for index, row in enumerate(cleaned["organizations"]):
        if row["role"] in {"regulator", "public_authority"}:
            authorities.setdefault(row["name"].casefold(), []).append(index)
    holds = {"organizations": sorted(index for indices in authorities.values() if len({
        cleaned["organizations"][index]["role"] for index in indices
    }) > 1 for index in indices)}
    return {"raw": raw, "cleaned": cleaned, "duplicate_rows_removed": removed, "holds": holds}
