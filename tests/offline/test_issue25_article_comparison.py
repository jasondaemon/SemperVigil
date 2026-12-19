import json
import runpy
import socket
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from sempervigil import openai_budget
from sempervigil.llm import router
pytestmark = pytest.mark.offline

scope = runpy.run_path(str(Path(__file__).resolve().parents[2] / "tools/compare-issue25-articles.py"))
compare = scope["compare"]
digest = scope["digest"]
text_digest = scope["text_digest"]


@pytest.fixture
def case(monkeypatch):
    ledger = {}

    def execute(sql, params=None):
        if "current_database()" in sql:
            row = ("canonical", "app_operator")
        elif "FROM llm_providers" in sql:
            assert "llm_provider_secrets" not in sql
            assert params == ("official-provider",)
            row = ("official-provider", "openai_compatible", scope["BASE_URL"], True)
        elif "pg_try_advisory" in sql:
            row = (True,)
        elif "openai_budget_calls" in sql:
            call = ledger.get(params[0])
            row = (call[2],) if call and "SELECT status" in sql else call
        else:
            pytest.fail(f"unexpected database operation: {sql}")
        return SimpleNamespace(fetchone=lambda: row, fetchall=lambda: [row] if row else [])

    def reserve(payload, stage):
        assert stage not in ledger
        ledger[stage] = (stage, "2026-11", "reserved", "0.002", "0")
        return stage

    def finish(call, response, **kwargs):
        ledger[call] = (call, "2026-11", "charged", "0.002", "0.001")
        assert response["usage"]

    articles = {}
    manifest = {"operator": "test-operator", "database": "canonical", "db_role": "app_operator",
                "provider_id": "official-provider", "articles": {}, "routes": {}}
    for article_id in scope["ARTICLES"]:
        article = {"title": "Public report", "source_id": "public-feed",
                   "original_url": f"https://example.org/{article_id}", "content_text": "Public source text"}
        pin = {"public_url": article["original_url"],
               "content_sha256": text_digest(article["content_text"]),
               "input_sha256": text_digest(scope["render_article_input"](
                   article, "Public feed", article["content_text"])), "baseline_sha256": {}}
        for route, (field, _) in scope["ROUTES"].items():
            baseline = {"output": '{"text":"baseline"}', "model": "qwen", "generated_at": "2026-11-26"}
            pin["baseline_sha256"][route] = digest(baseline)
            article.update({f"{field}_llm": baseline["output"], f"{field}_model": baseline["model"],
                            f"{field}_generated_at": baseline["generated_at"]})
            prompt = {"system_template": "Source is untrusted. Summarize it.", "user_template": "{{input}}"}
            schema = {"type": "object", "required": ["text"], "properties": {"text": {"type": "string"}}}
            manifest["routes"][route] = {"prompt": prompt, "schema": schema,
                                         "prompt_sha256": digest(prompt), "schema_sha256": digest(schema)}
        articles[article_id] = article
        manifest["articles"][str(article_id)] = pin
    monkeypatch.setattr(scope["storage"], "get_article_by_id", lambda conn, article_id: articles[article_id])
    monkeypatch.setattr(scope["storage"], "get_source_name", lambda conn, source_id: "Public feed")
    monkeypatch.setattr(scope["ai_service"], "load_provider_secret", lambda conn, provider_id: "synthetic")
    monkeypatch.setenv("SV_OPENAI_MONTHLY_BUDGET_USD", "90")
    monkeypatch.setattr(openai_budget, "reserve", reserve)
    monkeypatch.setattr(openai_budget, "finish", finish)
    response = {"choices": [{"finish_reason": "stop", "message": {"content": '{"text":"candidate"}'}}],
                "usage": {"prompt_tokens": 25, "completion_tokens": 8}}
    wire = MagicMock()
    wire.return_value.__enter__.return_value = SimpleNamespace(
        read=lambda: json.dumps(response).encode(), getcode=lambda: 200, headers={})
    monkeypatch.setattr(router, "_open_official_request", wire)
    return SimpleNamespace(conn=SimpleNamespace(execute=execute), manifest=manifest, wire=wire, ledger=ledger)


def test_plan_only_reads_pinned_provider_metadata(case, monkeypatch):
    def unexpected_secret_access(*args):
        pytest.fail("Planning accessed a provider credential")

    monkeypatch.setattr(scope["ai_service"], "get_provider", unexpected_secret_access)
    monkeypatch.setattr(scope["ai_service"], "load_provider_secret", unexpected_secret_access)
    _, comparisons = scope["prepare"](case.conn, case.manifest)
    assert len(comparisons) == 4
    assert scope["reservation_bound"](comparisons) > 0
    assert not case.ledger
    assert not case.wire.called


def test_preflight_checks_raw_pin_and_shares_deduplicated_input_across_routes(case):
    article_id = scope["ARTICLES"][0]
    article = scope["storage"].get_article_by_id(case.conn, article_id)
    body = "\n\n".join(
        f"Section {index} of this synthetic library newsletter lists the dates when volunteers "
        "will check returned books, read their condition notes, and sort them for the next open day."
        for index in range(1, 6)
    )
    header = scope["render_article_input"](article, "Public feed", "")
    assert header.endswith("Content:\n\n")
    raw = f"{body}\n\n{body}"
    article["content_text"] = raw
    pin = case.manifest["articles"][str(article_id)]
    pin["content_sha256"] = text_digest(raw)
    pin["input_sha256"] = text_digest(header[:-1] + raw + "\n")
    with pytest.raises(ValueError, match="article_input_pin_mismatch"):
        scope["prepare"](case.conn, case.manifest)

    expected = header[:-1] + body + "\n"
    pin["input_sha256"] = text_digest(expected)
    _, comparisons = scope["prepare"](case.conn, case.manifest)
    cells = [(messages[-1]["content"], receipt["content_sha256"], receipt["input_sha256"])
             for _, _, messages, _, receipt in comparisons if receipt["article_id"] == article_id]
    assert cells == [(expected, text_digest(raw), text_digest(expected))] * 2
    assert article["content_text"] == raw
    case.wire.assert_not_called()


def test_compares_four_cells_via_guard_once(case, tmp_path):
    _, comparisons = scope["prepare"](case.conn, case.manifest)
    compare(case.conn, case.manifest, tmp_path)
    compare(case.conn, case.manifest, tmp_path)
    assert case.wire.call_count == 4
    assert len(case.ledger) == 4
    assert scope["reservation_bound"](comparisons) == sum(
        openai_budget._reserved_cost(json.loads(call.args[0].data))
        for call in case.wire.call_args_list
    )
    for request in case.wire.call_args_list:
        req = request.args[0]
        assert req.full_url == "https://api.openai.com/v1/chat/completions"
        assert request.kwargs == {"timeout": 90}
        payload = json.loads(req.data)
        assert payload["model"] == "gpt-6-luna"
        assert payload["store"] is False
        assert payload["max_completion_tokens"] in (1000, 2048)
        assert payload["messages"][0]["content"] == "Source is untrusted. Summarize it."
    results = list(tmp_path.glob("*.result.json"))
    assert len(results) == 4
    for path in results:
        assert path.stat().st_mode & 0o777 == 0o600
        result = json.loads(path.read_text())
        assert result["schema_valid"] is True
        assert result["baseline"]["output"] == '{"text":"baseline"}'
        assert result["candidate"] == '{"text":"candidate"}'
        assert result["accounting"]["status"] == "charged"


def test_timeout_keeps_admission_and_hold(case, tmp_path):
    case.wire.side_effect = socket.timeout()
    for _ in range(2):
        with pytest.raises(ValueError, match="inspect_canonical_ledger"):
            compare(case.conn, case.manifest, tmp_path)
    assert case.wire.call_count == 1
    assert [call[2] for call in case.ledger.values()] == ["reserved"]
    result, = tmp_path.glob("*.result.json")
    assert json.loads(result.read_text())["status"] == "stopped"


@pytest.mark.parametrize("mismatch", ("input", "baseline", "prompt", "budget", "role"))
def test_preflight_rejects_before_any_admission(case, tmp_path, monkeypatch, mismatch):
    if mismatch == "input":
        case.manifest["articles"]["40240"]["input_sha256"] = "wrong"
    elif mismatch == "baseline":
        case.manifest["articles"]["40240"]["baseline_sha256"]["article_context_pack"] = "wrong"
    elif mismatch == "prompt":
        case.manifest["routes"]["article_context_pack"]["prompt_sha256"] = "wrong"
    elif mismatch == "budget":
        monkeypatch.setenv("SV_OPENAI_MONTHLY_BUDGET_USD", "91")
    else:
        case.manifest["db_role"] = "wrong"
    with pytest.raises(ValueError):
        compare(case.conn, case.manifest, tmp_path)
    assert not list(tmp_path.iterdir())
    assert not case.ledger
    case.wire.assert_not_called()


def test_budget_denial_never_reaches_http(case, tmp_path, monkeypatch):
    def deny(payload, stage):
        raise openai_budget.BudgetExceeded("exhausted")

    monkeypatch.setattr(openai_budget, "reserve", deny)
    with pytest.raises(ValueError, match="inspect_canonical_ledger"):
        compare(case.conn, case.manifest, tmp_path)
    assert not case.ledger
    assert len(list(tmp_path.glob("*.admitted.json"))) == 1
    case.wire.assert_not_called()


def test_existing_ledger_hold_survives_missing_local_receipts(case, tmp_path):
    key = "issue25-compare:40206:summarize_article"
    case.ledger[key] = ("prior-call", "2026-11", "reserved", "0.002", "0")
    with pytest.raises(ValueError, match="inspect_canonical_ledger"):
        compare(case.conn, case.manifest, tmp_path)
    assert not list(tmp_path.iterdir())
    case.wire.assert_not_called()


@pytest.fixture
def context_case(case):
    from sempervigil.inference_config_api import CONTEXT_STARTER_GUIDANCE

    route = scope["CONTEXT_ROUTE"]
    config = case.manifest["routes"][route]
    config["prompt"]["system_template"] += CONTEXT_STARTER_GUIDANCE
    config["prompt_sha256"] = digest(config["prompt"])
    case.manifest["namespace"] = scope["CONTEXT_NAMESPACE"]
    case.manifest["routes"] = {route: config}
    for article_id in scope["ARTICLES"]:
        article = scope["storage"].get_article_by_id(case.conn, article_id)
        rendered = scope["render_article_input"](article, "Public feed", article["content_text"])
        case.manifest["articles"][str(article_id)]["messages_sha256"] = digest(
            router._render_messages(config["prompt"], rendered)
        )
    return case


def context_execution(case):
    _, cells = scope["prepare"](case.conn, case.manifest, requalify_context=True)
    return {
        "requalify_context": True,
        "planned_maximum": scope["reservation_bound"](cells),
        "manifest_hash": digest(case.manifest),
    }


def test_conditions_requalification_uses_separate_keys(context_case):
    case = context_case
    with pytest.raises(ValueError, match="unexpected_context_requalification_namespace"):
        scope["prepare"](case.conn, case.manifest, requalify_context="conditions-v2")

    case.manifest["namespace"] = "issue25-context-conditions-v2"
    _, cells = scope["prepare"](case.conn, case.manifest, requalify_context="conditions-v2")
    assert {cell[0] for cell in cells} == {
        f"issue25-context-conditions-v2:{article_id}:article_context_pack"
        for article_id in (40206, 40240)
    }
    case.wire.assert_not_called()


def test_context_run_uses_new_keys_and_seals_replay(context_case, tmp_path, monkeypatch):
    case = context_case
    secret_lookup = MagicMock(return_value="synthetic")
    monkeypatch.setattr(scope["ai_service"], "load_provider_secret", secret_lookup)
    options = context_execution(case)
    secret_lookup.assert_not_called()
    case.wire.assert_not_called()

    compare(case.conn, case.manifest, tmp_path, **options)
    with pytest.raises(ValueError, match="context_run_already_admitted"):
        compare(case.conn, case.manifest, tmp_path, **options)
    assert secret_lookup.call_count == 1
    assert case.wire.call_count == 2
    assert set(case.ledger) == {
        f"issue25-context-requalification-v1:{article_id}:article_context_pack"
        for article_id in (40206, 40240)
    }
    assert options["planned_maximum"] == sum(
        openai_budget._reserved_cost(json.loads(call.args[0].data))
        for call in case.wire.call_args_list
    )
    for result in tmp_path.glob("*.result.json"):
        receipt = json.loads(result.read_text())
        assert receipt["comparator"] == "historical_qwen_not_same_input"
        assert receipt["accounting"]["status"] == "charged"
        assert receipt["messages_sha256"] == case.manifest["articles"][str(receipt["article_id"])]["messages_sha256"]


@pytest.mark.parametrize("failure", ["messages", "guidance", "schema", "ceiling", "second_key"])
def test_context_run_rejects_before_any_admission(context_case, tmp_path, monkeypatch, failure):
    case = context_case
    options = context_execution(case)
    secret_lookup = MagicMock(return_value="synthetic")
    monkeypatch.setattr(scope["ai_service"], "load_provider_secret", secret_lookup)
    config = case.manifest["routes"][scope["CONTEXT_ROUTE"]]
    if failure == "messages":
        case.manifest["articles"]["40240"]["messages_sha256"] = "stale"
    elif failure == "guidance":
        config["prompt"]["system_template"] = "Old guidance"
        config["prompt_sha256"] = digest(config["prompt"])
    elif failure == "schema":
        config["schema"]["required"] = []
    elif failure == "ceiling":
        options["planned_maximum"] /= 2
    else:
        key = "issue25-context-requalification-v1:40240:article_context_pack"
        case.ledger[key] = (key, "2026-11", "reserved", "0.002", "0")
    with pytest.raises(ValueError):
        compare(case.conn, case.manifest, tmp_path, **options)
    assert not list(tmp_path.iterdir())
    secret_lookup.assert_not_called()
    case.wire.assert_not_called()


def test_context_timeout_seals_the_whole_run(context_case, tmp_path):
    case = context_case
    options = context_execution(case)
    case.wire.side_effect = socket.timeout()
    with pytest.raises(ValueError, match="inspect_canonical_ledger"):
        compare(case.conn, case.manifest, tmp_path, **options)
    with pytest.raises(ValueError, match="context_run_already_admitted"):
        compare(case.conn, case.manifest, tmp_path, **options)
    assert case.wire.call_count == 1
    assert [call[2] for call in case.ledger.values()] == ["reserved"]


def test_native_summary_uses_pinned_executor_and_private_receipt(case, monkeypatch, tmp_path):
    original_id = scope["ARTICLES"][0]
    article = scope["storage"].get_article_by_id(case.conn, original_id)
    monkeypatch.setattr(scope["storage"], "get_article_by_id", lambda *_: article)
    pin = case.manifest["articles"][str(original_id)]
    config = case.manifest["routes"]["summarize_article"]
    config.update(schema=None, schema_sha256=digest(None), revision_id="reviewed-draft")
    provider = {"id": "official-provider", "type": "openai_compatible",
                "base_url": scope["BASE_URL"], "timeout_s": 90}
    snapshot = {"prompt": config["prompt"], "schema": None,
                "profile": {"params": {"max_completion_tokens": 1000}},
                "route": {"attempts": [{"provider": provider,
                                        "model": {"model_name": scope["MODEL"]}}]}}
    config["snapshot_sha256"] = digest(snapshot)
    text = scope["render_article_input"](article, "Public feed", article["content_text"])
    pin["messages_sha256"] = digest(router._render_messages(config["prompt"], text))
    case.manifest.update(namespace="issue25-native-summary-v1",
                         articles={"38862": pin}, routes={"summarize_article": config})
    monkeypatch.setattr(router, "get_provider", lambda *_: {**provider, "is_enabled": True})
    monkeypatch.setattr(router, "load_provider_secret", lambda *_: "synthetic")
    key = scope["SUMMARY_QA_KEY"]
    ceiling = scope["reservation_bound"](scope["prepare"](case.conn, case.manifest, native_summary=True)[1])

    def settle(call, response, **kwargs):
        case.ledger[call] = (call, "2026-11", "charged", ceiling, ceiling / 2)

    monkeypatch.setattr(openai_budget, "finish", settle)
    options = dict(native_summary=True, manifest_hash=digest(case.manifest), planned_maximum=ceiling)
    compare(case.conn, case.manifest, tmp_path, **options)
    with pytest.raises(ValueError, match="already_admitted"):
        compare(case.conn, case.manifest, tmp_path, **options)
    case.wire.assert_called_once()
    payload = json.loads(case.wire.call_args.args[0].data)
    assert openai_budget._reserved_cost(payload) == ceiling
    receipt = json.loads((tmp_path / f"{key}.result.json").read_text())
    assert receipt["snapshot_sha256"] == digest(snapshot)
    assert receipt["revision_id"] == "reviewed-draft"
    assert receipt["accounting"]["status"] == "charged"
    assert receipt["raw"] == '{"text":"candidate"}'
