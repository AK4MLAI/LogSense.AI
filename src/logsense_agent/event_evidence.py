from .event_codec import JsonObject

IDENTITY_FIELDS = ("application", "service", "component", "host", "instance", "environment")
SEMANTIC_FIELDS = ("category", "action", "outcome", "event_type")
OUTCOMES = ("success", "failure", "not_applicable")


def object_or_empty(value: object) -> JsonObject:
    return value if isinstance(value, dict) else {}


def evidence_text(value: object, limit: int) -> str | None:
    if isinstance(value, str) and len(value) <= limit and value.strip() and len(value.encode("utf-8")) <= limit:
        return value
    return None


def _excluded_fields(value: object, field: str, *, only_errors: bool = False) -> set[str]:
    result: set[str] = set()
    if isinstance(value, list):
        for item in value:
            row = object_or_empty(item)
            name = row.get(field)
            if isinstance(name, str) and (not only_errors or row.get("reason") in ("invalid", "conflict")):
                result.add(name)
    return result


def upstream_evidence(event: JsonObject, *, limit: int, attributes: dict[str, str]) -> dict[str, str]:
    result: dict[str, str] = {}
    identity = object_or_empty(event.get("identity"))
    if identity.get("identity_version") == "1.0":
        dimensions = object_or_empty(identity.get("dimensions"))
        for field in IDENTITY_FIELDS:
            item = object_or_empty(dimensions.get(field))
            if item.get("status") == "resolved" and (value := evidence_text(item.get("value"), limit)) is not None:
                result[field] = value
    semantic = object_or_empty(event.get("semantic"))
    if semantic.get("semantic_version") == "1.0":
        disputes = _excluded_fields(semantic.get("conflicts"), "field")
        errors = _excluded_fields(semantic.get("extraction_issues"), "attribute", only_errors=True)
        extracted = object_or_empty(semantic.get("attributes"))
        for field in SEMANTIC_FIELDS:
            value = evidence_text(semantic.get(field), limit)
            if field == "outcome" and value not in OUTCOMES:
                continue
            if field not in disputes and value is not None and value != "unknown":
                result[f"semantic.{field}"] = value
        for name, field in attributes.items():
            value = evidence_text(extracted.get(field), limit)
            if field not in errors and field not in disputes and value is not None and value != "unknown":
                result[f"semantic.{name}"] = value
    return result
