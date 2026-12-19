"""Single-attempt official OpenAI transport for private evidence reviews."""
from . import openai_budget
from .llm import router
from .services.ai_service import load_provider_secret

BASE_URL = "https://api.openai.com/v1"


def require_configuration(profile: dict, model: dict, provider: dict) -> None:
    if (not profile.get("is_enabled") or not model.get("is_enabled")
            or not provider.get("is_enabled") or provider.get("type") != "openai_compatible"
            or str(provider.get("base_url")).rstrip("/") != BASE_URL
            or model.get("provider_id") != provider.get("id")
            or model.get("model_name") not in openai_budget.PRICES):
        raise ValueError("private_review_official_openai_required")


def complete(conn, *, job_id: str, stage: str, model: dict, provider: dict,
             system: str, text: str, response_format: dict, max_tokens: int) -> str:
    if openai_budget.configured_cap() is None:
        raise ValueError("private_review_openai_budget_required")
    secret = load_provider_secret(conn, provider["id"])
    if not secret:
        raise ValueError("private_review_openai_secret_required")
    name = model["model_name"]
    payload = {
        "model": name,
        "messages": [{"role": "system", "content": system}, {"role": "user", "content": text}],
        "response_format": response_format,
        "max_completion_tokens": max_tokens,
        "store": False,
        "service_tier": "default",
    }
    if name.startswith("gpt-4o-mini"):
        payload["temperature"] = 0
    else:
        payload["reasoning_effort"] = "none"
    response = router._http_request(
        "POST", BASE_URL + "/chat/completions", router._auth_headers(provider["type"], secret),
        payload, provider, context={"stage": stage, "job_id": job_id, "no_retry": True, "private_evidence": True},
    )
    choices = response.get("choices") or []
    if len(choices) == 1 and choices[0].get("finish_reason") == "stop":
        message = choices[0].get("message") or {}
        content = message.get("content")
        if not message.get("refusal") and isinstance(content, str) and content:
            return content
    raise ValueError("private_review_openai_incomplete_or_refused")
