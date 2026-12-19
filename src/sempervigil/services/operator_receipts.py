"""Durable private receipts for one-shot inference operations."""

import json
import os


def write_new(path, value):
    # Exclusive, owner-only files. Keep an interrupted admission as a permanent hold.
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w") as stream:
        json.dump(value, stream, ensure_ascii=False, default=str)
        stream.flush()
        os.fsync(stream.fileno())
    fd = os.open(path.parent, os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def seal_run(conn, keys, directory, manifest_hash, planned_maximum, *, seal, plan_sha256=None):
    if (not manifest_hash or planned_maximum is None or not planned_maximum.is_finite()
            or planned_maximum <= 0):
        raise ValueError("reviewed_manifest_and_reservation_required")
    marker = directory / f"{seal}.admitted.json"
    if os.path.lexists(marker):
        raise ValueError("context_run_already_admitted")
    for key in keys:
        ledger = conn.execute(
            "SELECT status FROM openai_budget_calls WHERE stage=%s LIMIT 1", (key,)
        ).fetchone()
        if ledger or any(os.path.lexists(directory / f"{key}.{suffix}.json")
                         for suffix in ("admitted", "result")):
            raise ValueError("context_run_stopped_inspect_ledger_and_receipts")
    receipt = {
        "manifest_sha256": manifest_hash,
        "max_reservation_usd": str(planned_maximum),
        "request_keys": keys,
    }
    if plan_sha256 is not None:
        receipt["plan_sha256"] = plan_sha256
    write_new(marker, receipt)
