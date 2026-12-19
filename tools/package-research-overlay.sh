#!/bin/sh
set -eu

test "$(git rev-parse HEAD)" = "$SOURCE_SHA"
prefix=src/sempervigil
delta_base=a108c0b60662bc56ef8568e22b1c93ad0a9a9853
dockerfile=docker/release-overlay/Dockerfile
files="$prefix/storage.py"
context_lines=3
case "$IMAGE_KIND" in
  metadata-research-event-followup-dev)
    digest=2fff4ef93e8b7f629ede31e97eae554b222a2664c5a9c7f9e71d81c69607c881
    retained=bef95d467c0616f5a0e07145ef17f8207b9421f6
    delta_base=$retained
    files="$prefix/event_attention.py $prefix/event_attention_api.py $prefix/event_attention_mcp.py $prefix/migrations_pg.py $prefix/storage.py"
    smoke='import os; os.environ.update(SV_ENV="dev", SV_EVENT_ATTENTION_DEV_ENABLED="1", SV_EVENT_FOLLOWUP_DEV_ENABLED="1"); from sempervigil.admin import app; from sempervigil import event_followup, event_followup_editorial; paths=app.openapi()["paths"]; assert event_followup.enabled() and "/v1/event-review/pending" in paths and "/v1/event-attention/drafts" in paths'
    ;;
  metadata-research-event-dev-admin)
    digest=45747e20267c7ebf41fa0fac6549820860d0b0c9841370c8ebfa356f04ce7214
    retained=c47ff7e4fbffd70bfb1cbf2cf3515ca120aee21d
    delta_base=$retained
    files="$prefix/admin.py $prefix/migrations_pg.py"
    smoke='import os; os.environ.update(SV_ENV="dev", SV_EVENT_ATTENTION_DEV_ENABLED="1"); from sempervigil.admin import app; from sempervigil import event_attention_mcp, event_attention_seed; assert "/v1/event-attention/work/{lane}" in app.openapi()["paths"]'
    ;;
  metadata-research-admin)
    digest=019352da2750afc9f36f802a47fbc03d51c7f94d9ceda757e1ebc8f0fd3f3f11
    retained=a108c0b60662bc56ef8568e22b1c93ad0a9a9853
    dockerfile=docker/release-overlay/Dashboard.Dockerfile
    files="$files $prefix/admin.py $prefix/migrations_pg.py"
    smoke='from pathlib import Path; from sempervigil.admin import app; from sempervigil.admin_research_api import router; assert any(Path("/app/admin-web/dist/assets").glob("Research-*.js")); assert callable(router) and "/v1/research-editorial/ready" in app.openapi()["paths"]'
    ;;
  metadata-research-orchestrator)
    digest=43ebd2bb768813283e5ab37bdfdca0655349aa50bce2f77de75d42b39c5f6196
    retained=322b5c7c1899430180d468b7a00947c28220af70
    dockerfile=docker/release-overlay/ResearchOrchestrator.Dockerfile
    files="$files $prefix/orchestrator.py"
    # The retained runtime omits the adjacent illustration tick. Keep the
    # identical CVE/queue calls as the insertion anchors.
    context_lines=1
    smoke='import inspect, shutil; from sempervigil import orchestrator; assert shutil.which("pdftotext"); assert "enqueue_arxiv_due" in inspect.getsource(orchestrator.run_once); assert "research_arxiv_acquire" in inspect.getsource(orchestrator._drain_discovery_queue)'
    ;;
  metadata-research-illustrations)
    digest=c8b761c7c3ce6eb4e227c021eace8bd82b8312c06726cb7b54c3f4b4806cc6c0
    retained=aa5c45e5cbbcf1c4bf388f7803d23d61cea600ce
    files="$files $prefix/article_illustration.py"
    smoke='import inspect; from sempervigil import article_illustration; assert "pending_illustration_rows" in inspect.getsource(article_illustration._candidate)'
    ;;
  metadata-research-builder)
    digest=e517455eda175100fce81f3b370d10f5e3ad3730c6d3cbca3149fe77310aabb3
    retained=b8d80571ba527671ad831ee1b50614225affc311
    files="$files $prefix/worker.py"
    smoke='from sempervigil import builder, worker; assert callable(builder.main) and not worker._is_public_feed_article({"source_id":"sempervigil-research"})'
    ;;
  metadata-token-usage-worker)
    digest=e86daf6ef3cada06e9843da307065c4604ef9724a505d37a4d330ecdda33f5d8
    retained=db76d3221f1599b46469bb33c43aab518b91b223
    files="$prefix/openai_budget.py"
    smoke='import json; from sempervigil.openai_budget import _retained_token_usage; assert json.loads(_retained_token_usage({"usage":{"prompt_tokens":120,"completion_tokens":40}})) == {"input_tokens":120,"output_tokens":40}; assert _retained_token_usage({}) is None'
    ;;
  metadata-event-retire-worker|metadata-event-retire-orchestrator)
    kind=${IMAGE_KIND#metadata-event-retire-}
    if [ "$kind" = worker ]; then
        digest=1a701f551f6dc3841c30d5137291e3456a4ce37f8c377648f69f2b9a4a353e90
        retained=2c25a0415cad30235f1fdd2c907a9cc3f8adc1fe
        worker_hash=c89b325290d568f5de474e4cf7524b6f5aafda3f2d7bae3bcb23aea443056e9d
    else
        digest=19cd3538267ea47c582e509a304778a54afe2d3def1470bcb1d721c17018aac7
        retained=cd8d1a86fd8ba1c4643912bdca159f8dac2c5a8c
        worker_hash=2b6518819ba5db54689e65fe357257b43821444a7d86ed46e6fc3125ef66fd95
    fi
    files="$prefix/worker.py"
    smoke='import inspect, os; from sempervigil import worker; os.environ.pop("SV_EVENT_OPENAI_MIGRATION_ENABLED", None); assert not worker._article_event_derivation_enabled(None); assert "legacy_article_event_derivation_retired" in inspect.getsource(worker.run_claimed_job)'
    ;;
  *) exit 1 ;;
esac

base="$IMAGE_REPOSITORY@sha256:$digest"
context=$(mktemp -d)
export DOCKER_CONFIG
DOCKER_CONFIG=$(mktemp -d)
container=
cleanup() {
    if [ -n "$container" ]; then docker rm "$container" >/dev/null; fi
    rm -rf "$context" "$DOCKER_CONFIG"
}
trap cleanup EXIT
printf '%s' "${REGISTRY_PASSWORD:?}" | docker login "$REGISTRY_HOST" \
    --username "${REGISTRY_USERNAME:?}" --password-stdin
unset REGISTRY_PASSWORD
docker pull "$base"
docker logout "$REGISTRY_HOST"
test "$(docker image inspect --format '{{index .Config.Labels "org.opencontainers.image.revision"}}' "$base")" = "$retained"
container=$(docker create "$base")
for file in $files; do
    mkdir -p "$context/$(dirname "$file")"
    docker cp "$container:/app/$file" "$context/$file"
done
if [ "$IMAGE_KIND" = metadata-token-usage-worker ]; then
    python3 tools/retain-openai-token-usage.py "$context/$prefix/openai_budget.py"
elif [ -n "${worker_hash:-}" ]; then
    printf '%s  %s\n' "$worker_hash" "$context/$prefix/worker.py" | sha256sum -c -
    python3 tools/retire-retained-event-derivation.py "$context/$prefix/worker.py" "$kind"
else
    # Apply only the Research hunks to the retained baseline files.
    git diff -U"$context_lines" "$delta_base" "$SOURCE_SHA" -- $files > "$context/changes.patch"
    test -s "$context/changes.patch"
    git -C "$context" apply --check "$context/changes.patch"
    git -C "$context" apply "$context/changes.patch"
    rm "$context/changes.patch"
    if [ "$IMAGE_KIND" = metadata-research-event-followup-dev ]; then
        git archive "$SOURCE_SHA" "$prefix/event_followup.py" "$prefix/event_followup_editorial.py" \
            "$prefix/event_dev_preview.py" | tar -x -C "$context"
    elif [ "$IMAGE_KIND" = metadata-research-event-dev-admin ]; then
        git archive "$SOURCE_SHA" "$prefix/event_attention.py" "$prefix/event_attention_api.py" \
            "$prefix/event_attention_mcp.py" "$prefix/event_attention_seed.py" | tar -x -C "$context"
    else
        research_files=$(git ls-tree -r --name-only "$SOURCE_SHA" "$prefix" | grep -E '/research_(arxiv|editorial|mcp)[^/]*\.py$')
        git archive "$SOURCE_SHA" $research_files | tar -x -C "$context"
    fi
fi
if [ "$IMAGE_KIND" = metadata-research-admin ]; then
    git archive "$SOURCE_SHA" admin-web "$prefix/admin_research_api.py" | tar -x -C "$context"
fi

image="$IMAGE_REPOSITORY:sha-$SOURCE_SHA-$GITHUB_RUN_ID-${GITHUB_RUN_ATTEMPT:-1}"
docker build --platform linux/amd64 --file "$dockerfile" \
    --build-arg "BASE_IMAGE=$base" --build-arg "SOURCE_REVISION=$SOURCE_SHA" --tag "$image" "$context"
docker run --rm --network none --entrypoint python "$image" -c "$smoke"
