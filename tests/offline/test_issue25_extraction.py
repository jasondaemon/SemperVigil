import json
import runpy
from decimal import Decimal
from hashlib import sha256
from pathlib import Path
from unittest.mock import Mock

import pytest
pytestmark = pytest.mark.offline

ROOT = Path(__file__).resolve().parents[2]
tool = runpy.run_path(str(ROOT / "tools/qualify-issue25-extraction.py"))
router = tool["router"]
config = tool["inference_config"]
budget = tool["openai_budget"]
identity = {"canonical_role": "operator-role", "operator": "operator"}


@pytest.fixture
def prepared(monkeypatch, tmp_path):
    cells = tool["load_cells"](ROOT / "tests/fixtures/issue25-retained-inference-v1.json")
    provider = {"id": "provider", "type": "openai_compatible", "base_url": router.OFFICIAL_OPENAI_BASE,
                "is_enabled": True}
    model = {"id": "model", "model_name": "gpt-6-luna", "provider_id": "provider", "is_enabled": True}
    snapshot = {
        "prompt": {"system_template": "Extract JSON. Café.", "user_template": "{{input}}"},
        "schema": {"type": "object", "required": ["items"], "properties": {"items": {"type": "array"}}},
        "profile": {"params": {"max_completion_tokens": 512}},
        "route": {"attempts": [{"provider": provider, "model": model}]},
    }
    bindings = {route: {"revision_id": route, "snapshot_sha256": tool["digest"](snapshot)}
                for route in {cell["route"] for cell in cells}}
    monkeypatch.setattr(config, "get_revision", lambda _, route: {
        "route_key": route, "revision_id": route, "snapshot": snapshot,
    })
    monkeypatch.setattr(config, "get_current", lambda *args: {"revision_id": None, "generation": 0})
    monkeypatch.setattr(router, "get_provider", lambda *args: provider)
    monkeypatch.setattr(router, "get_model", lambda *args: model)
    secret = Mock(side_effect=AssertionError("credential read during plan"))
    monkeypatch.setattr(router, "load_provider_secret", secret)
    monkeypatch.setenv("SV_OPENAI_MONTHLY_BUDGET_USD", "90")
    monkeypatch.setattr(budget, "status", lambda _: {
        "period": "2026-11", "reserved_usd": "1", "charged_usd": "2",
    })
    conn = Mock()
    ledger = {}
    evaluations = []

    def execute(sql, params=()):
        result = Mock()
        result.fetchone.return_value = None
        if "current_database()" in sql:
            result.fetchone.return_value = (tool["CANONICAL_DB"], identity["canonical_role"])
        elif "pg_try_advisory_lock" in sql:
            result.fetchone.return_value = (True,)
        elif "FROM openai_budget_calls" in sql:
            row = ledger.get(params[0])
            result.fetchone.return_value = (row[2],) if row else None
            result.fetchall.return_value = [row] if row else []
        elif "INSERT INTO inference_config_evaluations" in sql:
            assert "ON CONFLICT" not in sql
            evaluations.append(params)
        return result

    conn.execute.side_effect = execute
    inputs = (conn, cells, bindings, tmp_path)
    return inputs, ledger, evaluations, secret


def test_plan_and_run_use_identical_payloads(monkeypatch, prepared):
    inputs, ledger, evaluations, secret = prepared
    _, cells, _, directory = inputs
    plan, _, headroom = tool["prepare"](*inputs, **identity)
    assert headroom == Decimal("87")
    assert len(plan["cells"]) == 8
    assert not list(directory.iterdir())
    secret.assert_not_called()
    secret.side_effect = None
    secret.return_value = "mock"
    expected = {cell["key"]: cell["request"]["expected_items"] for cell in cells}
    pins = {pin["key"]: pin for pin in plan["cells"]}

    def http(method, url, headers, payload, provider, *, context):
        stage = context["stage"]
        pin = pins[stage]
        assert (directory / f"{tool['NAMESPACE']}.admitted.json").is_file()
        assert (directory / f"{stage}.admitted.json").is_file()
        assert stage not in ledger
        assert context["private_evidence"] and context["no_retry"]
        assert url == router.OFFICIAL_OPENAI_BASE + "/chat/completions"
        serialized = budget.serialized_payload(payload)
        assert (len(serialized), sha256(serialized).hexdigest()) == (pin["payload_bytes"], pin["payload_sha256"])
        assert tool["digest"](payload["messages"]) == pin["messages_sha256"]
        cost = budget._reserved_cost(payload)
        ledger[stage] = (stage, "2026-11", "charged", cost, cost, payload["model"])
        return {"choices": [{"message": {"content": json.dumps({"items": expected[stage]})},
                             "finish_reason": "stop"}]}

    monkeypatch.setattr(router, "_http_request", http)
    args = dict(**identity, plan_sha=tool["digest"](plan), ceiling=Decimal(plan["reserve_usd"]))
    tool["execute"](*inputs, **args)
    assert len(evaluations) == len(ledger) == 8
    assert all(row[2] and json.loads(row[3])["qualification_passed"] for row in evaluations)
    assert sum(json.loads(row[3])["expected_items_empty"] for row in evaluations) == 4
    assert len(list(directory.glob("*.result.json"))) == 8
    with pytest.raises(tool["PreflightError"], match="already_admitted"):
        tool["execute"](*inputs, **args)


def test_interruption_before_ledger_seals_the_run(monkeypatch, prepared):
    inputs, ledger, evaluations, _ = prepared
    plan, _, _ = tool["prepare"](*inputs, **identity)
    args = dict(**identity, plan_sha=tool["digest"](plan), ceiling=Decimal(plan["reserve_usd"]))
    transport = Mock(side_effect=TimeoutError("private details"))
    monkeypatch.setattr(router, "run_inference_revision", transport)
    with pytest.raises(tool["PreflightError"], match="reviewed_extraction_plan_or_ceiling_mismatch"):
        tool["execute"](*inputs, **{**args, "plan_sha": "stale"})
    with pytest.raises(tool["PreflightError"], match="reviewed_extraction_plan_or_ceiling_mismatch"):
        tool["execute"](*inputs, **{**args, "ceiling": Decimal("0.000001")})
    transport.assert_not_called()
    with pytest.raises(tool["PreflightError"], match="extraction_attempt_stopped:.*:TimeoutError"):
        tool["execute"](*inputs, **args)
    assert not ledger and not evaluations
    assert not list(inputs[-1].glob("*.result.json"))
    with pytest.raises(tool["PreflightError"], match="already_admitted"):
        tool["execute"](*inputs, **args)
    transport.assert_called_once()


def test_preflight_rejects_wrong_identity_and_modified_manifest(prepared, tmp_path):
    inputs, _, _, secret = prepared
    with pytest.raises(tool["PreflightError"], match="canonical_database_identity_required"):
        tool["prepare"](*inputs, **{**identity, "canonical_role": "another-role"})
    path = tmp_path / "manifest.json"
    path.write_bytes((ROOT / "tests/fixtures/issue25-retained-inference-v1.json").read_bytes() + b"\n")
    with pytest.raises(tool["PreflightError"], match="extraction_manifest_pin_mismatch"):
        tool["load_cells"](path)
    secret.assert_not_called()


def test_payload_pin_rejects_drift_before_credentials(prepared):
    inputs, ledger, _, secret = prepared
    conn, cells, _, _ = inputs
    plan, revisions, _ = tool["prepare"](*inputs, **identity)
    cell = cells[0]
    with pytest.raises(ValueError, match="revision_payload_pin_mismatch"):
        router.run_inference_revision(
            conn, revisions[cell["route"]], cell["request"]["text"] + " changed",
            expected_payload_sha256=plan["cells"][0]["payload_sha256"],
        )
    secret.assert_not_called()
    assert not ledger


@pytest.mark.parametrize("batch,size", [("remaining-six", 6), ("revised-article-products", 2)])
def test_continuation_preserves_original_seal_and_excludes_settled_keys(prepared, batch, size):
    (conn, cells, bindings, directory), ledger, _, _ = prepared
    selected = tool["select_cells"](cells, batch)
    pins = {cell["route"]: bindings[cell["route"]] for cell in selected}
    old_keys = {cell["key"] for cell in cells[:2]}
    for key in old_keys:
        ledger[key] = (key, "2026-11", "charged", Decimal("0.001"), Decimal("0.0001"), "gpt-6-luna")
    plan, _, _ = tool["prepare"](conn, selected, pins, directory, **identity, batch=batch)
    assert len(plan["cells"]) == size
    assert old_keys.isdisjoint(pin["key"] for pin in plan["cells"])
    with pytest.raises(tool["PreflightError"], match="original_extraction_seal_required"):
        tool["require_fresh"](conn, plan, directory)
    original = directory / f"{tool['NAMESPACE']}.admitted.json"
    original.write_text("original evidence")
    seal = tool["require_fresh"](conn, plan, directory)
    assert seal == f"{tool['NAMESPACE']}-{batch}"
    prior_key = plan["cells"][0]["key"]
    ledger[prior_key] = (prior_key, "2026-11", "charged", Decimal("0.001"), Decimal("0.0001"), "gpt-6-luna")
    with pytest.raises(tool["PreflightError"], match="extraction_prior_attempt"):
        tool["require_fresh"](conn, plan, directory)
    assert original.read_text() == "original evidence"
