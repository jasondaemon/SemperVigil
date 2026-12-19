"""Operator-only Issue 25 comparison. Run with --help for binding requirements."""

import argparse
import hashlib
import json
import os
import stat
import time
from decimal import Decimal
from pathlib import Path
from urllib.parse import urlsplit

from sempervigil import openai_budget, storage
from sempervigil.article_inference_input import render_article_input
from sempervigil.db import get_db_url
from sempervigil.llm import router
from sempervigil.services import ai_service
from sempervigil.services.operator_receipts import seal_run, write_new
from sempervigil.services.extraction_qualification import require_local_schema

ARTICLES = (40206, 40240)
ROUTES = {"summarize_article": ("summary", 1000), "article_context_pack": ("context", 2048)}
BASE_URL = "https://api.openai.com/v1"
MODEL = "gpt-6-luna"
SUMMARY_QA_KEY = "issue25-native-summary-v1:38862:summarize_article"
CONTEXT_ROUTE = "article_context_pack"
CONTEXT_NAMESPACE = "issue25-context-requalification-v1"
CONTEXT_CONDITIONS_NAMESPACE = "issue25-context-conditions-v2"
HISTORICAL_COMPARATOR = "historical_qwen_not_same_input"


def digest(value):
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode()
    ).hexdigest()


def text_digest(value):
    return hashlib.sha256(value.encode()).hexdigest()


def prepare(conn, manifest, *, requalify_context=False, native_summary=False):
    import jsonschema

    routes = {CONTEXT_ROUTE: ROUTES[CONTEXT_ROUTE]} if requalify_context else ROUTES
    namespace = (CONTEXT_CONDITIONS_NAMESPACE if requalify_context == "conditions-v2"
                 else CONTEXT_NAMESPACE if requalify_context else "issue25-compare")
    articles = ARTICLES
    if native_summary:
        articles = (38862,)
        routes = {"summarize_article": ROUTES["summarize_article"]}
        namespace = "issue25-native-summary-v1"
    if (requalify_context or native_summary) and manifest.get("namespace") != namespace:
        raise ValueError("unexpected_context_requalification_namespace")
    if openai_budget.configured_cap() != Decimal("90"):
        raise ValueError("canonical_90_usd_budget_required")
    identity = conn.execute("SELECT current_database(), current_user").fetchone()
    if tuple(identity) != (manifest["database"], manifest["db_role"]):
        raise ValueError("unexpected_database_identity")
    fields = ("id", "type", "base_url", "is_enabled")
    provider_row = conn.execute("""
        SELECT id, type, base_url, is_enabled
        FROM llm_providers
        WHERE id = %s
    """, (manifest["provider_id"],)).fetchone()
    provider = dict(zip(fields, provider_row)) if provider_row else None
    if (not provider or not provider["is_enabled"] or provider["type"] != "openai_compatible"
            or provider["base_url"] != BASE_URL):
        raise ValueError("pinned_production_provider_required")

    comparisons = []
    if set(manifest["articles"]) != {str(article_id) for article_id in articles}:
        raise ValueError("unexpected_article_scope")
    if set(manifest["routes"]) != set(routes):
        raise ValueError("unexpected_route_scope")

    for article_id in articles:
        article = storage.get_article_by_id(conn, article_id)
        pin = manifest["articles"][str(article_id)]
        if (not article or article.get("suppressed")
                or not isinstance(article.get("content_text"), str)):
            raise ValueError("missing_article_content")
        url = article.get("original_url") or article.get("normalized_url")
        if (not url or url != pin["public_url"] or urlsplit(url).scheme not in {"https", "http"}
                or not urlsplit(url).hostname):
            raise ValueError("unexpected_public_source")
        content = article["content_text"]
        source = storage.get_source_name(conn, article["source_id"])
        rendered = render_article_input(article, source or "", content)
        if (not content.strip() or text_digest(content) != pin["content_sha256"]
                or text_digest(rendered) != pin["input_sha256"] or len(rendered) > 50_000):
            raise ValueError("article_input_pin_mismatch")

        for route, (field, limit) in routes.items():
            config = manifest["routes"][route]
            prompt, schema = config["prompt"], config["schema"]
            if (digest(prompt) != config["prompt_sha256"]
                    or digest(schema) != config["schema_sha256"]
                    or "{{input}}" in prompt["system_template"]
                    or "{{input}}" not in prompt["user_template"]):
                raise ValueError("reviewed_prompt_or_schema_pin_mismatch")
            if requalify_context:
                from sempervigil.inference_config_api import CONTEXT_STARTER_GUIDANCE

                if not prompt["system_template"].endswith(CONTEXT_STARTER_GUIDANCE):
                    raise ValueError("corrected_defensive_context_prompt_required")
            # Ref resolution must never make additional network requests.
            if schema is not None:
                require_local_schema(schema)
                jsonschema.validators.validator_for(schema).check_schema(schema)
            elif field != "summary":
                raise ValueError("context_schema_required")
            messages = router._render_messages(prompt, rendered)
            if (requalify_context or native_summary) and digest(messages) != pin["messages_sha256"]:
                raise ValueError("rendered_messages_pin_mismatch")
            if sum(len(message["content"].encode()) for message in messages) > 64_000:
                raise ValueError("comparison_rendered_input_over_limit")
            baseline = {key: article.get(f"{field}_{column}") for key, column in (
                ("output", "llm"), ("model", "model"), ("generated_at", "generated_at"),
            )}
            baseline = json.loads(json.dumps(baseline, default=str))
            if (not baseline["output"] or "qwen" not in str(baseline["model"]).lower()
                    or digest(baseline) != pin["baseline_sha256"][route]):
                raise ValueError("stored_qwen_baseline_pin_mismatch")
            metadata = {
                "article_id": article_id, "route": route, "model": MODEL,
                "content_sha256": pin["content_sha256"], "input_sha256": pin["input_sha256"],
                "prompt_sha256": config["prompt_sha256"], "schema_sha256": config["schema_sha256"],
                "baseline_sha256": pin["baseline_sha256"][route], "baseline": baseline,
                "provider_id": manifest["provider_id"], "public_url": url,
                "operator": manifest["operator"], "operator_uid": os.geteuid(),
                "database": identity[0], "db_role": identity[1],
            }
            if requalify_context:
                metadata.update({
                    "messages_sha256": pin["messages_sha256"],
                    "comparator": HISTORICAL_COMPARATOR,
                })
            if native_summary:
                if schema is not None:
                    raise ValueError("native_summary_schema_must_be_null")
                revision = {
                    "route_key": route, "revision_id": config["revision_id"],
                    "snapshot": {
                        "prompt": prompt, "schema": schema,
                        "profile": {"params": {"max_completion_tokens": limit}},
                        "route": {"attempts": [{"provider": {"id": provider["id"], "type": provider["type"],
                                                           "base_url": BASE_URL, "timeout_s": 90},
                                                "model": {"model_name": MODEL}}]},
                    },
                }
                if not revision["revision_id"] or digest(revision["snapshot"]) != config["snapshot_sha256"]:
                    raise ValueError("native_summary_snapshot_pin_mismatch")
                metadata.update(revision=revision, rendered=rendered)
            comparisons.append((f"{namespace}:{article_id}:{route}", limit, messages, schema, metadata))
    return provider, comparisons


def reservation_bound(comparisons):
    total = Decimal(0)
    for _, limit, messages, schema, _ in comparisons:
        payload = {
            "model": MODEL, "messages": messages, "max_completion_tokens": limit,
            "reasoning_effort": "none", "store": False, "service_tier": "default",
        }
        if schema is not None:
            payload["response_format"] = {"type": "json_object"}
        total += openai_budget._reserved_cost(payload)
    return total


def compare(conn, manifest, directory, *, planned_maximum=None, requalify_context=False,
            manifest_hash=None, native_summary=False):
    # Hold all locks from the ledger check through execution. The budget guard uses
    # its own connection to the same SV_DB_URL and commits before provider I/O.
    provider, comparisons = prepare(conn, manifest, requalify_context=requalify_context, native_summary=native_summary)
    if planned_maximum is not None and reservation_bound(comparisons) > planned_maximum:
        raise ValueError("comparison_reservation_over_reviewed_bound")
    for key, *_ in comparisons:
        locked, = conn.execute(
            "SELECT pg_try_advisory_xact_lock(hashtextextended(%s, 0))", (key,)
        ).fetchone()
        if not locked:
            raise ValueError("comparison_already_running")

    if native_summary:
        key, _, _, _, metadata = comparisons[0]
        if key != SUMMARY_QA_KEY:
            raise ValueError("unexpected_native_summary_key")
        admit_context_run(conn, comparisons, directory, manifest_hash, planned_maximum,
                          seal="issue25-native-summary-v1")
        revision = metadata.pop("revision")
        rendered = metadata.pop("rendered")
        result = router.run_inference_revision(conn, revision, rendered, admission_stage=key)
        rows = conn.execute(
            "SELECT id::text, period, status, reserved_usd, charged_usd FROM openai_budget_calls WHERE stage=%s",
            (key,),
        ).fetchall()
        if len(rows) != 1 or rows[0][2] != "charged" or rows[0][3] > planned_maximum:
            raise ValueError("native_summary_accounting_unconfirmed")
        if not result["schema_valid"] or not result["raw"].strip():
            raise ValueError("native_summary_invalid_output")
        write_new(directory / f"{key}.result.json", {
            **metadata, "admission_key": key, "revision_id": revision["revision_id"],
            "snapshot_sha256": digest(revision["snapshot"]),
            "messages_sha256": digest(comparisons[0][2]),
            "raw": result["raw"], "schema_valid": True,
            "accounting": dict(zip(("id", "period", "status", "reserved_usd", "charged_usd"), rows[0])),
        })
        return

    if requalify_context:
        admit_context_run(conn, comparisons, directory, manifest_hash, planned_maximum)
    secret = ai_service.load_provider_secret(conn, provider["id"])
    if not secret:
        raise ValueError("production_provider_binding_required")

    for key, limit, messages, schema, metadata in comparisons:
        ledger = conn.execute(
            "SELECT status FROM openai_budget_calls WHERE stage=%s LIMIT 1", (key,)
        ).fetchone()
        marker = directory / (key + ".admitted.json")
        result = directory / (key + ".result.json")
        if ledger or marker.exists() or result.exists():
            if ledger != ("charged",) or not result.is_file():
                raise ValueError("comparison_stopped_inspect_canonical_ledger")
            saved = json.loads(result.read_text())
            if (saved.get("status") != "received"
                    or any(saved.get(field) != metadata[field] for field in (
                        "content_sha256", "input_sha256", "prompt_sha256", "schema_sha256",
                        "baseline_sha256", "provider_id",
                    ))):
                raise ValueError("comparison_stopped_inspect_private_receipts")
            continue
        if openai_budget.configured_cap() != Decimal("90"):
            raise ValueError("canonical_90_usd_budget_required")
        write_new(marker, {"admission_key": key, **{k: v for k, v in metadata.items() if k != "baseline"}})
        started = time.monotonic()
        try:
            raw = router._call_provider(
                provider["type"], BASE_URL, secret, MODEL, messages, {"max_tokens": limit},
                {**provider, "timeout_s": 90},
                context={"stage": key, "no_retry": True, "private_evidence": True,
                         "json_response_format_enabled": schema is not None},
            )
            parsed = router._maybe_parse_json(raw)
            valid = bool(raw.strip()) and (schema is None or router._validate_json(schema, parsed)["ok"])
        except Exception:
            # The guard retains uncertain reservations. Never send this key again
            # or log exception text, which may contain provider response content.
            write_new(result, {"admission_key": key, **metadata, "status": "stopped",
                               "elapsed_s": round(time.monotonic() - started, 3)})
            raise ValueError("comparison_stopped_inspect_canonical_ledger") from None
        receipt = conn.execute("""
            SELECT id::text, period, status, reserved_usd, charged_usd
            FROM openai_budget_calls WHERE stage=%s
        """, (key,)).fetchone()
        accounting = dict(zip(
            ("id", "period", "status", "reserved_usd", "charged_usd"), receipt
        )) if receipt else None
        write_new(result, {"admission_key": key, **metadata, "status": "received",
                           "candidate": raw, "schema_valid": valid, "accounting": accounting,
                           "elapsed_s": round(time.monotonic() - started, 3)})
        if not accounting or accounting["status"] != "charged":
            raise ValueError("comparison_stopped_inspect_canonical_ledger")


def admit_context_run(conn, comparisons, directory, manifest_hash, planned_maximum, *, seal=CONTEXT_NAMESPACE):
    seal_run(conn, [key for key, *_ in comparisons], directory, manifest_hash, planned_maximum, seal=seal)


def main():
    parser = argparse.ArgumentParser(
        description=__doc__,
        epilog=(
            "Run only as the admitted application operator in the existing production "
            "provider runtime. SV_DB_URL must target the canonical production database "
            "and use a role allowed to read the pinned sources/provider and to reserve and "
            "settle through the existing guard. Retain the runtime's vault/decryption binding "
            "and official OpenAI egress. Use the same persistent mode-0700 receipts directory "
            "for every invocation. Manifest fields: operator, database, db_role, provider_id, "
            "articles (by ID: public_url, content_sha256, input_sha256, baseline_sha256 by route), "
            "routes (by route: prompt, schema, prompt_sha256, schema_sha256). "
            "Context requalification also requires the fixed namespace and each article's messages_sha256. "
            "Text hashes use UTF-8; JSON hashes use sorted keys and compact separators."
        ),
    )
    parser.add_argument("manifest", type=Path)
    parser.add_argument("receipt_directory", type=Path)
    parser.add_argument("--plan", action="store_true", help="Read-only verification and exact guard estimate")
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--native-summary", action="store_true")
    modes.add_argument("--requalify-context", nargs="?", const="v1",
                        choices=("v1", "conditions-v2"),
                        help="Select an explicit sealed two-request context comparison")
    parser.add_argument("--manifest-sha256", help="Exact reviewed manifest file SHA-256 for execution")
    parser.add_argument("--max-reservation", type=Decimal, help="Reviewed total USD reservation ceiling")
    args = parser.parse_args()
    directory = args.receipt_directory
    try:
        info = directory.lstat()
        if (not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid()
                or stat.S_IMODE(info.st_mode) != 0o700):
            raise ValueError("private_receipt_directory_required")
        manifest_bytes = args.manifest.read_bytes()
        manifest_hash = hashlib.sha256(manifest_bytes).hexdigest()
        if not args.plan and (
            args.manifest_sha256 != manifest_hash or args.max_reservation is None
            or not args.max_reservation.is_finite() or args.max_reservation <= 0
        ):
            raise ValueError("reviewed_manifest_and_reservation_required")
        manifest = json.loads(manifest_bytes)
        if not isinstance(manifest["operator"], str) or not manifest["operator"].strip():
            raise ValueError("operator_identity_required")

        import psycopg

        # Direct connection avoids connect_db's application migration side effects.
        with psycopg.connect(get_db_url(), application_name="sempervigil-issue25-comparison") as conn:
            conn.execute("SET TRANSACTION ISOLATION LEVEL READ COMMITTED READ ONLY")
            if args.plan:
                _, comparisons = prepare(conn, manifest, requalify_context=args.requalify_context, native_summary=args.native_summary)
                plan = {
                    "manifest_sha256": manifest_hash, "model": MODEL,
                    "max_requests": len(comparisons), "reserve_usd": str(reservation_bound(comparisons)),
                }
                if args.requalify_context or args.native_summary:
                    plan["request_keys"] = [key for key, *_ in comparisons]
                    plan["comparator"] = HISTORICAL_COMPARATOR
                print(json.dumps(plan))
            else:
                compare(conn, manifest, directory, planned_maximum=args.max_reservation,
                        requalify_context=args.requalify_context, manifest_hash=manifest_hash,
                        native_summary=args.native_summary)
    except Exception as exc:
        # Omit exception details that could expose bindings or stored content.
        parser.exit(1, f"Comparison stopped ({type(exc).__name__}). Inspect private receipts and ledger.\n")


if __name__ == "__main__":
    main()
