"""Raise public bullet caps without replacing any retained builder code."""

import ast
from pathlib import Path
import sys

PUBLIC_SERIALIZERS = {
    "_serialize_feed_article_item",
    "_refresh_feed_data_files",
    "_write_product_data_files",
    "_write_vendor_product_indexes",
}
BULLET_LIST = ast.dump(ast.parse("[str(item).strip() for item in bullets if str(item).strip()]", mode="eval").body)


def apply_overlay(source: bytes) -> bytes:
    lines = source.splitlines(keepends=True)
    module = ast.parse(source)
    edits = []
    for function in module.body:
        if not isinstance(function, ast.FunctionDef) or function.name not in PUBLIC_SERIALIZERS:
            continue
        caps = [
            node.slice.upper for node in ast.walk(function)
            if isinstance(node, ast.Subscript) and ast.dump(node.value) == BULLET_LIST
            and isinstance(node.slice, ast.Slice) and node.slice.lower is None and node.slice.step is None
            and isinstance(node.slice.upper, ast.Constant) and node.slice.upper.value == 8
        ]
        if len(caps) != 1:
            raise ValueError(f"Expected exactly one eight-bullet cap in {function.name}")
        edits.append(caps[0])
    if len(edits) != len(PUBLIC_SERIALIZERS):
        raise ValueError("Expected all four public serializers")
    for cap in sorted(edits, key=lambda node: (node.lineno, node.col_offset), reverse=True):
        line = lines[cap.lineno - 1]
        if cap.lineno != cap.end_lineno or line[cap.col_offset:cap.end_col_offset] != b"8":
            raise ValueError("Unexpected bullet cap literal")
        lines[cap.lineno - 1] = line[:cap.col_offset] + b"10" + line[cap.end_col_offset:]
    result = b"".join(lines)
    compile(result, "worker.py", "exec")
    return result


if __name__ == "__main__":
    worker = Path(sys.argv[1])
    worker.write_bytes(apply_overlay(worker.read_bytes()))
