"""Offline application of trusted supplier judgments for private evaluation."""

from copy import deepcopy
from dataclasses import dataclass

from ..investigation import _version


@dataclass(frozen=True)
class SupplierJudgment:
    product: str
    supplier: str
    name_citation: str
    supply_citation: str


@dataclass(frozen=True)
class OrganizationJudgment:
    name: str
    verdict: str
    citations: tuple[str, ...]


def review_binding(native_source: dict, candidate: dict) -> dict:
    return {
        "article_id": native_source["article_id"],
        "revision_id": native_source["revision_id"],
        "source_version": native_source["source_version"],
        "request_id": native_source["request_id"],
        "passages_sha256": _version(native_source["passages"]),
        "candidate_sha256": _version(candidate),
    }


def apply_review(native_source: dict, candidate: dict, binding: dict,
                 judgments: dict[int, SupplierJudgment | None], *,
                 organization_judgments: dict[int, OrganizationJudgment]) -> tuple[dict, dict[str, list[int]]]:
    """Apply reviewed evidence. Missing or unusable evidence holds the pair for review.

    The caller must obtain the source and candidate through existing authorization
    and trust the judgment receipt. This code does not infer entailment from prose.
    An explicit None rejects a pair; an absent judgment leaves it unresolved.
    """
    if binding != review_binding(native_source, candidate):
        raise ValueError("supplier review input mismatch")
    products = candidate["products"]
    if any(type(index) is not int or not 0 <= index < len(products) for index in judgments):
        raise ValueError("unknown product row")

    available = {row["id"] for row in native_source["passages"] if row["text"].strip()}
    result = deepcopy(candidate)
    held: dict[str, list[int]] = {"products": [], "organizations": []}
    for index, row in enumerate(result["products"]):
        name, supplier = row["name"], row["vendor_name"]
        if supplier is None:
            continue
        judgment = judgments.get(index)
        if judgment is not None and (judgment.product, judgment.supplier) != (name, supplier):
            raise ValueError("supplier review pair mismatch")
        citations = set(row["passage_ids"]) & available
        if judgment is not None and {judgment.name_citation, judgment.supply_citation} <= citations:
            continue
        row["vendor_name"] = None
        if index not in judgments or judgment is not None:
            held["products"].append(index)

    vendor_indices = {index for index, row in enumerate(candidate["organizations"]) if row["role"] == "product_vendor"}
    if any(type(index) is not int or index not in vendor_indices for index in organization_judgments):
        raise ValueError("unknown vendor organization row")
    rejected = set()
    for index in sorted(vendor_indices):
        row = candidate["organizations"][index]
        verdict = organization_judgments.get(index)
        if verdict is None:
            held["organizations"].append(index)
            continue
        if verdict.name != row["name"] or verdict.verdict not in {"keep", "reject", "hold"}:
            raise ValueError("organization review row mismatch")
        citations = set(verdict.citations)
        if verdict.verdict == "hold" or not citations or not citations <= set(row["passage_ids"]) & available:
            held["organizations"].append(index)
        elif verdict.verdict == "reject":
            rejected.add(index)
    result["organizations"] = [row for index, row in enumerate(result["organizations"]) if index not in rejected]
    return result, held
