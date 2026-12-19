"""Exercise an explicitly designated disposable SemperVigil DEV deployment.

Install Playwright 1.61.0 and run `python -m playwright install chromium --only-shell`
on a host that supports Chromium sandboxing. Use an isolated HTTPS admin origin
that can reach the app login directly. Configure SV_ADMIN_TOKEN,
SV_INFERENCE_REVISIONS_ENABLED=1 and a positive SV_OPENAI_MONTHLY_BUDGET_USD.
Provide the enabled Luna provider ID, a synthetic article with no pending job,
an enabled legacy summary profile, and a worker that consumes llm_local
summary jobs. Leave the summary revision pointer on legacy routing. Keep
schedulers, publishers and unrelated workers disabled for this fixture run.

The expected worker input file contains these UTF-8 lines, with a final newline:

    Title: <article title>
    Source: <source name>
    Published: <stored timestamp, or unknown>
    URL: <original URL, or normalized URL>

    Content:
    <content_text, or summary, or title>

The runner sends one evaluation and admits one summary job. The target decides
whether these calls use a test transport or its configured capped OpenAI
provider. It restores the active pointer and leaves immutable history and the
completed fixture job available for inspection.
"""

import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
import time
from urllib.parse import urlsplit
from uuid import uuid4

from playwright.sync_api import expect, sync_playwright

ROUTE = "summarize_article"
PATH = f"/api/v1/inference-config/routes/{ROUTE}"
JOB_TYPE = "summarize_article_llm"


def checked(response, status=200):
    assert response.status == status, f"{response.status} from {urlsplit(response.url).path}; expected {status}"
    return response.json()


def snapshot(provider, name):
    return {
        "prompt": {"system_template": "Return one JSON object summarizing only the supplied facts.",
                   "user_template": "{{input}}"},
        "schema": {"type": "object", "required": ["summary"],
                   "properties": {"summary": {"type": "string", "minLength": 1}}},
        "profile": {"name": name, "params": {"max_completion_tokens": 512}},
        "route": {"attempts": [{"provider": {"id": provider, "type": "openai_compatible"},
                                "model": {"model_name": "gpt-6-luna"}}]},
    }


def queue_check(api, article_id, revision_id, expected_hash, process_job):
    url = f"/admin/api/articles/{article_id}/summarize"
    queued = checked(api.post(url))
    assert queued["status"] == "queued", queued
    job_id = queued["job_id"]
    if process_job:
        pending = checked(api.post(url))
        assert pending == {"status": "already_queued", "job_id": job_id}, pending
        process_job(job_id)
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        jobs = checked(api.get("/jobs", params={"job_type": JOB_TYPE, "page_size": 100}))
        job = next((item for item in jobs["items"] if item["id"] == job_id), None)
        if job and job["status"] not in {"queued", "running"}:
            assert job["status"] == "succeeded", job["status"]
            assert job["result"]["revision_id"] == revision_id
            assert job["result"]["input_sha256"] == expected_hash
            return job_id
        time.sleep(1)
    raise AssertionError(f"Fixture job {job_id} did not complete within 90 seconds")


def exercise(base_url, token, provider, article_id, expected_hash, process_job=None):
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(chromium_sandbox=True)
        context = browser.new_context(base_url=base_url)
        context.route("**/*", lambda route: route.continue_()
                      if route.request.url.startswith(base_url + "/") else route.abort())
        page = context.new_page()
        api = context.request
        unauthorized = api.get("/ui/ai/revisions", max_redirects=0)
        assert unauthorized.status == 303 and unauthorized.headers["location"] == "/ui/login"
        assert api.get(PATH + "/revisions", max_redirects=0).status == 401
        assert api.post(PATH + "/revisions", data={"snapshot": {}}, max_redirects=0).status == 401
        page.goto("/ui/ai/revisions")
        expect(page.get_by_role("heading", name="Admin Login")).to_be_visible()
        page.get_by_label("Token", exact=True).fill("invalid-qa-" + uuid4().hex)
        page.get_by_role("button", name="Login", exact=True).click()
        expect(page.get_by_text("Invalid token", exact=True)).to_be_visible()
        page.get_by_label("Token", exact=True).fill(token)
        with page.expect_response(lambda response: response.url == base_url + "/ui/login"
                                  and response.request.method == "POST") as login:
            page.get_by_role("button", name="Login", exact=True).click()
        assert login.value.ok
        page.wait_for_url("**/ui/")
        page.goto("/ui/ai")
        expect(page.get_by_role("heading", name="AI Configuration")).to_be_visible()

        state = checked(api.get(PATH + "/revisions"))["current"]
        assert state["revision_id"] is None, "Fixture requires legacy routing before the run"
        current = page.locator("#inference-current")
        status = page.locator("#inference-status")
        expect(current).to_contain_text("Existing routing:")

        name = "Synthetic revision QA " + uuid4().hex
        spec = snapshot(provider, name)
        page.get_by_text("Advanced snapshot JSON", exact=True).click()
        editor = page.get_by_label("Complete configuration snapshot")
        editor.fill(json.dumps(spec))
        page.get_by_role("button", name="Apply JSON to editor").click()
        prompt = page.get_by_label("System instructions")
        prompt.fill(spec["prompt"]["system_template"] + " Preserve uncertainty.")
        spec["prompt"]["system_template"] += " Preserve uncertainty."
        page.get_by_role("button", name="Save draft").click()
        expect(status).to_have_text("Draft saved.")
        revision = checked(api.get(PATH + "/revisions"))["revisions"][0]
        assert revision["snapshot"] == spec
        revision_id = revision["revision_id"]
        expect(page.get_by_label("Configuration to edit and evaluate")).to_have_value(revision_id)
        expect(prompt).to_have_value(spec["prompt"]["system_template"])

        reason = f"{name}: checked fixture"
        transition = {"revision_id": revision_id, "expected_revision_id": None,
                      "expected_generation": state["generation"], "reason": reason}
        denied = api.post(PATH + "/activate", data=transition)
        assert checked(denied, 409)["detail"] == "inference_config_evaluation_required"
        assert checked(api.get(PATH + "/revisions"))["current"] == state

        article = checked(api.get(f"/api/v1/inference-config/articles/{article_id}/input"))
        page.get_by_label("Find stored articles").fill(article["title"])
        page.get_by_role("button", name="Search", exact=True).click()
        page.get_by_label("Evaluation article").select_option(str(article_id))
        evaluation_url = f"{base_url}{PATH}/revisions/{revision_id}/evaluate"
        with page.expect_response(evaluation_url, timeout=90_000) as evaluation:
            page.get_by_role("button", name="Evaluate saved revision").click()
        assert evaluation.value.ok, f"Evaluation returned HTTP {evaluation.value.status}"
        result = evaluation.value.json()
        assert result["revision_id"] == revision_id
        assert result["input_sha256"] == article["input_sha256"]
        assert result["article_id"] == article_id
        assert result["schema_valid"] and result["parsed"]["summary"].strip()
        expect(page.locator("#inference-output")).to_contain_text(result["parsed"]["summary"])
        expect(page.locator("#inference-result")).to_contain_text("Output passed schema validation")
        assert checked(api.get(PATH + "/revisions"))["current"] == state

        reason_field = page.get_by_label("Reason for changing the active revision")
        reason_field.fill(reason)
        page.get_by_role("button", name="Activate selected revision").click()
        rollback_reason = f"{name}: restored legacy"
        try:
            expect(current).to_contain_text(f"Active revision: {name}")
            stale = api.post(PATH + "/activate", data=transition)
            assert checked(stale, 409)["detail"] == "inference_config_current_changed"
            job_id = queue_check(api, article_id, revision_id, expected_hash, process_job)
            reason_field.fill(rollback_reason)
            page.get_by_role("button", name="Restore existing routing").click()
            expect(current).to_contain_text("Existing routing:")
            expect(page.locator("#inference-audit")).to_contain_text(rollback_reason)
            audit = checked(api.get(PATH + "/audit"))["audit"][:2]
            assert [(row["action"], row["from_revision_id"], row["to_revision_id"], row["reason"])
                    for row in audit] == [
                ("rollback", revision_id, None, rollback_reason),
                ("activate", None, revision_id, reason),
            ]
            return revision_id, job_id
        finally:
            active = checked(api.get(PATH + "/revisions"))["current"]
            if active["revision_id"] == revision_id:
                checked(api.post(PATH + "/rollback", data={
                    "revision_id": None, "expected_revision_id": revision_id,
                    "expected_generation": active["generation"], "reason": rollback_reason,
                }))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--isolated-dev-url", required=True)
    parser.add_argument("--provider-id", required=True)
    parser.add_argument("--article-id", required=True, type=int)
    parser.add_argument("--worker-input-file", required=True,
                        help="File with exact expected UTF-8 worker input, including trailing newline")
    args = parser.parse_args()
    target = urlsplit(args.isolated_dev_url.rstrip("/"))
    if (target.scheme != "https" or not target.hostname or target.username or target.password
            or target.path or target.query or target.fragment):
        parser.error("Supply the isolated DEV HTTPS origin without credentials or a path")
    token = os.environ.get("SV_QA_ADMIN_TOKEN", "").strip()
    if not token:
        parser.error("Set SV_QA_ADMIN_TOKEN to the isolated DEV admin token")
    digest = sha256(Path(args.worker_input_file).read_bytes()).hexdigest()
    revision, job = exercise(target.geturl(), token, args.provider_id, args.article_id, digest)
    print(f"Passed browser lifecycle and worker result checks for revision {revision}, job {job}")
