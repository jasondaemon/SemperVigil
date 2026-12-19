"""Compare candidate extraction output with a frozen fixture using production parsers."""

import json


EXTRACTION_ROUTES = frozenset({
    "article_enrich_products",
    "cve_enrich_products",
    "article_enrich_threat_actors",
    "cve_enrich_threat_actors",
})


def require_local_schema(schema: object) -> None:
    if not isinstance(schema, dict) or schema.get("type") != "object":
        raise ValueError("extraction_requires_object_schema")
    pending = [schema]
    while pending:
        value = pending.pop()
        if isinstance(value, dict):
            for key in ("$ref", "$dynamicRef", "$recursiveRef"):
                if key in value and not str(value[key]).startswith("#"):
                    raise ValueError("extraction_external_schema_reference")
            pending.extend(value.values())
        elif isinstance(value, list):
            pending.extend(value)


def normalize_items(route: str, payload: object) -> list[str]:
    if not isinstance(payload, dict) or set(payload) != {"items"}:
        raise ValueError("extraction_requires_items_object")
    items = payload["items"]
    if not isinstance(items, list) or len(items) > 100 or any(
        not isinstance(item, dict) for item in items
    ):
        raise ValueError("extraction_invalid_items")
    if not items:
        return []

    from .. import worker

    if route.endswith("_products"):
        if any(
            not isinstance(item.get("vendor"), str)
            or not isinstance(item.get("product"), str)
            or not isinstance(item.get("versions", []), (list, str))
            for item in items
        ):
            raise ValueError("extraction_invalid_product_fields")
        parsed, reason = worker._parse_product_items(
            {"parsed": payload}, allow_versions=route == "cve_enrich_products",
        )
    else:
        if any(
            not isinstance(item.get("name"), str)
            or not isinstance(item.get("aliases") or [], (list, str))
            for item in items
        ):
            raise ValueError("extraction_invalid_actor_fields")
        parsed, reason = worker._parse_threat_actor_items({"parsed": payload})
        parsed = [worker._normalize_threat_actor_item(item) for item in parsed]
    if reason or len(parsed) != len(items) or any(item is None for item in parsed):
        raise ValueError("extraction_items_rejected_by_worker")
    return sorted(json.dumps(item, sort_keys=True, allow_nan=False) for item in parsed)
