#!/usr/bin/env python3
"""Add token accounting to the retained worker's existing ledger settlement."""

import ast
from pathlib import Path
import sys


path = Path(sys.argv[1])
source = path.read_text()
old_sql = "status=%s, response_id=COALESCE(response_id,%s) WHERE id=%s"
new_sql = "status=%s, response_id=COALESCE(response_id,%s), usage_metrics=%s::jsonb WHERE id=%s"
old_args = '''                 str(response.get("id")) if isinstance(response, dict) and response.get("id") else None,
                 identity))'''
new_args = old_args.replace("                 identity))", "                 _retained_token_usage(response), identity))")

if source.count(old_sql) != 1 or source.count(old_args) != 1:
    raise SystemExit("Retained settlement differs from the verified legacy shape")

helper = '''
def _retained_token_usage(response):
    usage = response.get("usage") if isinstance(response, dict) else None
    if not isinstance(usage, dict):
        return None
    counts = {
        "input_tokens": usage.get("input_tokens", usage.get("prompt_tokens")),
        "output_tokens": usage.get("output_tokens", usage.get("completion_tokens")),
    }
    measured = {key: value for key, value in counts.items() if type(value) is int and value >= 0}
    return json.dumps(measured) if measured else None


'''
finish_start = source.index("def finish(")
patched = (source[:finish_start] + helper + source[finish_start:]).replace(old_sql, new_sql).replace(old_args, new_args)
ast.parse(patched)
path.write_text(patched)
