"""Plan or execute a pinned Issue 25 synthetic extraction batch."""

import argparse
import json
import os
import stat
from decimal import Decimal
from hashlib import sha256
from pathlib import Path

import psycopg

from sempervigil import openai_budget
from sempervigil.db import get_db_url
from sempervigil.llm import router
from sempervigil.services import inference_config
from sempervigil.services.extraction_qualification import normalize_items
from sempervigil.services.operator_receipts import seal_run, write_new

NAMESPACE = "issue25-extraction-v1"
ARTICLE_PRODUCTS = "article_enrich_products"
CONTINUATION = "remaining-six"
REVISED_PRODUCTS = "revised-article-products"
MANIFEST_SHA = "25e0c513e471b4752d48faa03844ff8d7be1eb532286b4f05eda78a23f09301c"
CANONICAL_DB = "sempervigil_darkstart"
BUDGET = Decimal("90")
MAX_TOTAL = Decimal("0.011264")


class PreflightError(ValueError):
    pass


def digest(value):
    encoded = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return sha256(encoded.encode("utf-8")).hexdigest()


def load_cells(path):
    content = path.read_bytes()
    if sha256(content).hexdigest() != MANIFEST_SHA:
        raise PreflightError("extraction_manifest_pin_mismatch")
    return json.loads(content)["extraction"]


def select_cells(cells, batch):
    if batch == CONTINUATION:
        return [cell for cell in cells if cell["route"] != ARTICLE_PRODUCTS]
    if batch == REVISED_PRODUCTS:
        return [{**cell, "key": f"{NAMESPACE}-{REVISED_PRODUCTS}:{cell['fixture_class']}"}
                for cell in cells if cell["route"] == ARTICLE_PRODUCTS]
    return cells


def plan_cell(conn, cell, revision, snapshot_hash):
    key, route = cell["key"], cell["route"]
    snapshot = revision["snapshot"]
    text = cell["request"]["text"]
    items = cell["request"]["expected_items"]
    input_hash = sha256(text.encode("utf-8")).hexdigest()
    if input_hash != cell["input_sha256"]:
        raise PreflightError(f"extraction_input_pin_mismatch:{key}")
    try:
        provider, base, model, messages, params, schema = router._prepare_inference_revision(
            conn, revision, text,
        )
        router.require_official_connection(provider)
        current_provider = router.get_provider(conn, provider["id"])
        if not current_provider or not current_provider.get("is_enabled"):
            raise ValueError("extraction_provider_unavailable")
        router.require_official_connection(current_provider)
        pinned_model = snapshot["route"]["attempts"][0]["model"]
        current_model = router.get_model(conn, pinned_model.get("id"))
        if (not current_model or not current_model.get("is_enabled")
                or current_model["provider_id"] != provider["id"]
                or current_model["model_name"] != model):
            raise ValueError("extraction_model_identity_unavailable")
        payload = router._openai_chat_payload(
            base + "/chat/completions", model, messages, params,
            {"private_evidence": True, "json_response_format_enabled": True},
        )
        normalize_items(route, {"items": items})
    except ValueError as exc:
        raise PreflightError(f"extraction_revision_preflight_failed:{key}:{exc}") from None
    serialized = openai_budget.serialized_payload(payload)
    if (payload["max_completion_tokens"] != 512 or len(serialized) > 8192
            or not router._validate_json(schema, {"items": items})["ok"]):
        raise PreflightError(f"extraction_payload_or_schema_outside_bounds:{key}")
    return {
        "key": key, "route": route, "fixture_class": cell["fixture_class"],
        "input_sha256": input_hash, "expected_items_sha256": digest(items),
        "revision_id": revision["revision_id"], "snapshot_sha256": snapshot_hash,
        "prompt_sha256": digest(snapshot["prompt"]), "schema_sha256": digest(schema),
        "messages_sha256": digest(messages), "provider_id": provider["id"], "base_url": base,
        "model_id": pinned_model["id"], "model": model, "max_completion_tokens": 512,
        "payload_sha256": sha256(serialized).hexdigest(), "payload_bytes": len(serialized),
        "reserve_usd": str(openai_budget._reserved_cost(payload)),
    }


def prepare(conn, cells, bindings, directory, *, canonical_role, operator, batch=None):
    if not canonical_role.strip() or not operator.strip():
        raise PreflightError("canonical_role_and_operator_required")
    if conn.execute("SELECT current_database(), current_user").fetchone() != (CANONICAL_DB, canonical_role):
        raise PreflightError("canonical_database_identity_required")
    if openai_budget.configured_cap() != BUDGET:
        raise PreflightError("canonical_90_usd_budget_required")
    wanted_routes = {cell["route"] for cell in cells}
    if not isinstance(bindings, dict) or set(bindings) != wanted_routes:
        raise PreflightError("exact_extraction_draft_pins_required")

    revisions = {}
    pointers = {}
    for route, pin in bindings.items():
        if not isinstance(pin, dict) or set(pin) != {"revision_id", "snapshot_sha256"}:
            raise PreflightError("invalid_draft_pin")
        try:
            revision = inference_config.get_revision(conn, pin["revision_id"])
        except inference_config.RevisionNotFound:
            raise PreflightError(f"pinned_draft_unavailable:{route}") from None
        if revision["route_key"] != route or digest(revision["snapshot"]) != pin["snapshot_sha256"]:
            raise PreflightError(f"extraction_draft_pin_mismatch:{route}")
        pointers[route] = inference_config.get_current(conn, route)
        if pointers[route]["revision_id"] == revision["revision_id"]:
            raise PreflightError(f"extraction_draft_already_active:{route}")
        revisions[route] = revision

    planned = [plan_cell(conn, cell, revisions[cell["route"]], bindings[cell["route"]]["snapshot_sha256"])
               for cell in cells]
    total = sum(Decimal(cell["reserve_usd"]) for cell in planned)
    if total > MAX_TOTAL:
        raise PreflightError("extraction_reservation_outside_bounds")
    budget = openai_budget.status(conn)
    headroom = BUDGET - Decimal(budget["reserved_usd"]) - Decimal(budget["charged_usd"])
    if headroom < total:
        raise PreflightError("canonical_budget_headroom_insufficient")
    plan = {
        "manifest_sha256": MANIFEST_SHA, "database": CANONICAL_DB, "db_role": canonical_role,
        "operator": operator, "operator_uid": os.geteuid(), "receipt_directory": str(directory.resolve()),
        "route_pointers": pointers, "budget_period": budget["period"], "monthly_cap_usd": str(BUDGET),
        "reserve_usd": str(total), "cells": planned,
    }
    if batch is not None:
        plan["batch"] = batch
    return plan, revisions, headroom


def require_fresh(conn, plan, directory):
    batch = plan.get("batch")
    seal = f"{NAMESPACE}-{batch}" if batch else NAMESPACE
    if batch and not (directory / f"{NAMESPACE}.admitted.json").is_file():
        raise PreflightError("original_extraction_seal_required")
    if os.path.lexists(directory / f"{seal}.admitted.json"):
        raise PreflightError("extraction_run_already_admitted")
    for cell in plan["cells"]:
        key = cell["key"]
        if (
            any(os.path.lexists(directory / f"{key}.{suffix}.json") for suffix in ("admitted", "result"))
            or conn.execute(
                "SELECT 1 FROM openai_budget_calls WHERE stage=%s LIMIT 1", (key,),
            ).fetchone()
            or conn.execute("""
                SELECT 1 FROM inference_config_evaluations WHERE revision_id=%s AND input_sha256=%s
            """, (cell["revision_id"], cell["input_sha256"])).fetchone()
        ):
            raise PreflightError(f"extraction_prior_attempt:{key}")
    return seal


def execute(conn, cells, bindings, directory, *, canonical_role, operator, plan_sha, ceiling, batch=None):
    if ceiling is None or not ceiling.is_finite() or not 0 < ceiling <= MAX_TOTAL:
        raise PreflightError("reviewed_extraction_ceiling_required")
    plan, revisions, _ = prepare(
        conn, cells, bindings, directory, canonical_role=canonical_role, operator=operator, batch=batch,
    )
    if digest(plan) != plan_sha or Decimal(plan["reserve_usd"]) > ceiling:
        raise PreflightError("reviewed_extraction_plan_or_ceiling_mismatch")
    # Both the revision executor and evaluation writer commit, so retain the lock
    # across all eight cells on the CLI's dedicated connection.
    locked, = conn.execute(
        "SELECT pg_try_advisory_lock(hashtextextended(%s, 0))", (NAMESPACE,),
    ).fetchone()
    if not locked:
        raise PreflightError("extraction_run_already_running")
    seal = require_fresh(conn, plan, directory)
    seal_run(conn, [pin["key"] for pin in plan["cells"]], directory, MANIFEST_SHA,
             ceiling, seal=seal, plan_sha256=plan_sha)

    for cell, pin in zip(cells, plan["cells"], strict=True):
        key = pin["key"]
        if openai_budget.status(conn)["period"] != plan["budget_period"]:
            raise PreflightError("canonical_budget_period_changed")
        stage = {**pin, "plan_sha256": plan_sha}
        write_new(directory / f"{key}.admitted.json", stage)
        revision = revisions[pin["route"]]
        request = cell["request"]
        try:
            result = router.run_inference_revision(
                conn, revision, request["text"], admission_stage=key,
                expected_payload_sha256=pin["payload_sha256"],
            )
        except Exception as exc:
            code = ("revision_provider_secret_unavailable"
                    if isinstance(exc, ValueError) and str(exc) == "revision_provider_secret_unavailable"
                    else type(exc).__name__)
            raise PreflightError(f"extraction_attempt_stopped:{key}:{code}") from None
        rows = conn.execute("""
            SELECT id::text, period, status, reserved_usd, charged_usd, model
            FROM openai_budget_calls WHERE stage=%s
        """, (key,)).fetchall()
        if len(rows) != 1:
            raise PreflightError(f"extraction_accounting_unconfirmed:{key}")
        call_id, period, status, reserved, charged, model = rows[0]
        if (period != plan["budget_period"] or status != "charged"
                or reserved != Decimal(pin["reserve_usd"]) or not 0 <= charged <= reserved
                or model != pin["model"]):
            raise PreflightError(f"extraction_accounting_unconfirmed:{key}")
        expected = normalize_items(pin["route"], {"items": request["expected_items"]})
        evaluation = inference_config.record_evaluation(
            conn, revision, pin["input_sha256"], result, expected=expected, replace=False,
        )
        write_new(directory / f"{key}.result.json", {
            **stage, "call_id": call_id, "period": period, "charged_usd": str(charged),
            **{field: evaluation[field] for field in
               ("schema_valid", "qualification_passed", "expected_items_empty")},
        })
        if not evaluation["qualification_passed"]:
            raise PreflightError(f"extraction_qualification_failed:{key}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("manifest", type=Path)
    parser.add_argument("bindings", type=Path, help="JSON keyed by route, each with revision_id and snapshot_sha256")
    parser.add_argument("receipt_directory", type=Path, help="Persistent, operator-owned mode-0700 directory")
    parser.add_argument("--canonical-role", required=True)
    parser.add_argument("--operator", required=True)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--plan", action="store_true")
    mode.add_argument("--plan-sha256")
    parser.add_argument("--max-reservation", type=Decimal)
    parser.add_argument("--batch", choices=(CONTINUATION, REVISED_PRODUCTS))
    args = parser.parse_args()
    directory = args.receipt_directory
    try:
        info = directory.lstat()
        if (not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid()
                or stat.S_IMODE(info.st_mode) != 0o700):
            raise PreflightError("private_receipt_directory_required")
        cells = select_cells(load_cells(args.manifest), args.batch)
        bindings = json.loads(args.bindings.read_bytes())
        if not os.environ.get("SV_DB_URL", "").strip():
            raise PreflightError("canonical_database_binding_required")
        try:
            connection = psycopg.connect(get_db_url(), application_name="sempervigil-issue25-extraction")
        except psycopg.OperationalError:
            raise PreflightError("canonical_database_connection_unavailable") from None
        with connection as conn:
            if args.plan:
                conn.execute("SET TRANSACTION ISOLATION LEVEL READ COMMITTED READ ONLY")
                plan, _, headroom = prepare(
                    conn, cells, bindings, directory,
                    canonical_role=args.canonical_role, operator=args.operator, batch=args.batch,
                )
                require_fresh(conn, plan, directory)
                print(json.dumps({"plan_sha256": digest(plan), "available_usd": str(headroom), "plan": plan}))
            else:
                execute(conn, cells, bindings, directory, canonical_role=args.canonical_role,
                        operator=args.operator, plan_sha=args.plan_sha256, ceiling=args.max_reservation,
                        batch=args.batch)
                print(f"{len(cells)} extraction evaluations qualified.")
    except PreflightError as exc:
        parser.exit(1, f"{exc}. Inspect private receipts and ledger.\n")
    except Exception as exc:
        parser.exit(1, f"Extraction stopped ({type(exc).__name__}). Inspect private receipts and ledger.\n")


if __name__ == "__main__":
    main()
