"""Apply trusted, source-bound geography judgments in offline private evaluation."""

from copy import deepcopy
from dataclasses import dataclass

from ..investigation import _version
from .metadata_supplier_review import review_binding


@dataclass(frozen=True)
class GeographyJudgment:
    row_sha256: str
    verdict: str
    citations: tuple[str, ...]
    located_subject: str
    scope_relationship: str


def apply_geography_review(
    native_source: dict, candidate: dict, binding: dict,
    judgments: dict[int, tuple[GeographyJudgment, ...]],
) -> tuple[dict, list[int]]:
    """Remove explicitly rejected rows and return original indices for held rows.

    A hold preserves the row for private review. The caller must verify the
    decision receipt's origin; nonempty evidence fields do not prove entailment.
    """
    if binding != review_binding(native_source, candidate):
        raise ValueError("geography review input mismatch")
    rows = candidate["jurisdictions"]
    if any(type(index) is not int or not 0 <= index < len(rows) for index in judgments):
        raise ValueError("unknown geography row")
    available = {row["id"] for row in native_source["passages"] if row["text"].strip()}

    rejected = set()
    held = []
    for index, row in enumerate(rows):
        evidence = judgments.get(index, ())
        row_digest = _version(row)
        if any(item.row_sha256 != row_digest or item.verdict not in {"keep", "reject", "hold"}
               for item in evidence):
            raise ValueError("geography review row mismatch")
        allowed_citations = set(row["passage_ids"]) & available
        verdicts = {
            item.verdict if (item.citations and set(item.citations) <= allowed_citations
                             and item.located_subject.strip() and item.scope_relationship.strip()) else "hold"
            for item in evidence
        }
        if verdicts == {"reject"}:
            rejected.add(index)
        elif verdicts != {"keep"}:
            held.append(index)

    result = deepcopy(candidate)
    result["jurisdictions"] = [row for index, row in enumerate(result["jurisdictions"]) if index not in rejected]
    return result, held
