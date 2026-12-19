"""Contract fixtures transcribed from independently reviewed gen11 decisions."""

from copy import deepcopy

import pytest

from sempervigil.services.metadata_supplier_review import OrganizationJudgment, SupplierJudgment, apply_review, review_binding

pytestmark = pytest.mark.offline


def source(article_id, version, request_id, *ids):
    # The proof tests citation binding, not entailment. Retained passages stay private.
    return {"article_id": article_id, "revision_id": "0191a00b104f4ca5bf2cf76c51b239b6",
            "source_version": version, "request_id": request_id,
            "passages": [{"id": key, "text": f"Offline placeholder for {key}"} for key in ids]}


def product(name, vendor_name, *ids):
    return {"name": name, "vendor_name": vendor_name, "passage_ids": list(ids)}


def organization(name, role, *ids):
    return {"name": name, "role": role, "passage_ids": list(ids)}


@pytest.fixture
def direct_supplier():
    evidence = source(39417, "02988d325d6e3cbc88751d12fdfe4188d7307420d6d68c63cf9f6f5f0934edd4",
                      "1cdbffad9832f161418cdfd363141ed1abb00b2025e0576b75034d978fa08823", "p001", "p005")
    output = {"products": [product("OpenIDM", "ForgeRock", "p001", "p005")],
              "organizations": [organization("ForgeRock", "product_vendor", "p001", "p005")],
              "kinds": [{"type": "vulnerability_advisory", "passage_ids": ["p001"]}]}
    judgment = SupplierJudgment("OpenIDM", "ForgeRock", "p001", "p005")
    return evidence, output, judgment


def test_preserves_direct_supplier_on_both_surfaces(direct_supplier):
    evidence, output, judgment = direct_supplier
    output["organizations"][0]["passage_ids"] = ["p007"]
    evidence["passages"].append({"id": "p007", "text": "Independent supplier evidence fixture."})
    review = OrganizationJudgment("ForgeRock", "keep", ("p007",))
    assert apply_review(evidence, output, review_binding(evidence, output), {0: judgment},
                        organization_judgments={0: review}) == (output, {"products": [], "organizations": []})


def test_independently_supported_organization_without_product(direct_supplier):
    evidence, output, _ = direct_supplier
    output["products"] = []
    review = OrganizationJudgment("ForgeRock", "keep", ("p005",))
    assert apply_review(evidence, output, review_binding(evidence, output), {},
                        organization_judgments={0: review}) == (output, {"products": [], "organizations": []})


def test_ownership_only_removes_supplier_but_retains_product():
    evidence = source(33691, "a7d90cff127d746a379025af00d859a67884dd47ad7841b8e9c78d92af476e6e",
                      "8a7a84b369af7a8c091f3ede0408d2d9a6f66cae3530bbdd8d0d5e0f182ba2ce", "p001")
    output = {"products": [product("TikTok", "ByteDance", "p001")],
              "organizations": [organization("TikTok", "regulated_entity", "p001")]}
    result, held = apply_review(evidence, output, review_binding(evidence, output), {0: None},
                                organization_judgments={})
    assert result["products"] == [product("TikTok", None, "p001")]
    assert result["organizations"] == output["organizations"]
    assert not any(held.values()) and output["products"][0]["vendor_name"] == "ByteDance"


def test_generic_provider_does_not_establish_product_vendor():
    evidence = source(40529, "0a2567839dfd1c4ceb2ccdc1d60c591314d40897d7a126bd2714b89c3b108d93",
                      "d74f1ec39523157c9b8da54ed1c07e4d5cd23f47a9754213ee3708f1142cdb5e", "p004", "p006", "p007")
    retailer = organization("Noel Leeming", "affected_customer", "p004")
    output = {"products": [], "organizations": [organization("Bazaarvoice", "product_vendor", "p004"), retailer],
              "incidents": [{"type": "breach", "status": "confirmed", "passage_ids": ["p004", "p006"]}]}
    review = OrganizationJudgment("Bazaarvoice", "reject", ("p004",))
    result, held = apply_review(evidence, output, review_binding(evidence, output), {},
                                organization_judgments={0: review})
    assert result["organizations"] == [retailer]
    assert result["incidents"] == output["incidents"]
    assert not any(held.values())


def test_missing_evidence_holds_supplier_pair(direct_supplier):
    evidence, output, judgment = direct_supplier
    evidence["passages"][1]["text"] = ""
    review = OrganizationJudgment("ForgeRock", "reject", ("p005",))
    result, held = apply_review(evidence, output, review_binding(evidence, output), {0: judgment},
                                organization_judgments={0: review})
    assert held == {"products": [0], "organizations": [0]}
    assert result["products"][0]["vendor_name"] is None
    assert result["organizations"] == output["organizations"]
    assert result["kinds"] == output["kinds"]


@pytest.mark.parametrize("changed", ["source_version", "request_id", "passages", "candidate"])
def test_refuses_receipt_for_different_input(direct_supplier, changed):
    evidence, output, judgment = direct_supplier
    binding = review_binding(evidence, output)
    evidence = deepcopy(evidence)
    if changed == "candidate":
        output["kinds"][0]["passage_ids"].append("p002")
    elif changed == "passages":
        evidence["passages"][0]["text"] = "Changed evidence"
    else:
        evidence[changed] = "different"
    with pytest.raises(ValueError, match="input mismatch"):
        apply_review(evidence, output, binding, {0: judgment}, organization_judgments={})


@pytest.mark.parametrize("review", [None, OrganizationJudgment("ForgeRock", "hold", ("p005",))])
def test_unverified_organization_is_preserved_and_held(direct_supplier, review):
    evidence, output, judgment = direct_supplier
    result, held = apply_review(evidence, output, review_binding(evidence, output), {0: judgment},
                                organization_judgments={0: review} if review else {})
    assert result == output
    assert held == {"products": [], "organizations": [0]}


def test_organization_verdict_cannot_address_different_name(direct_supplier):
    evidence, output, _ = direct_supplier
    review = OrganizationJudgment("Ping Identity", "reject", ("p005",))
    with pytest.raises(ValueError, match="organization review row mismatch"):
        apply_review(evidence, output, review_binding(evidence, output), {},
                     organization_judgments={0: review})
    assert output["organizations"][0]["name"] == "ForgeRock"
