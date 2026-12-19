#!/bin/sh
set -eu

test "$(git rev-parse HEAD)" = "$SOURCE_SHA"
prefix=src/sempervigil
component=${IMAGE_KIND#metadata-events-followup-prod-}
dockerfile=docker/release-overlay/Dockerfile
modules="$prefix/event_attention.py $prefix/event_followup.py $prefix/event_followup_editorial.py $prefix/event_dev_preview.py"
files=
preimages=
postimages=
case "$component" in
  beta-catalog-proof-builder)
    digest=c7b76ec541ebe717bb9968880610f02a9c65eeee3511f2b94403035af71bb783
    retained=119f74810f51e5f494af5bf475bb2bc8511e3d16
    dockerfile=docker/release-overlay/Builder.Dockerfile
    modules="$prefix/event_followup_activation.py $prefix/beta_catalog_proof.py $prefix/beta_proof_report.py"
    preimages="b04a888528b0e7d664dd5fc5eebc8c9cb50c655e2232e87297008d53083b588c  $prefix/event_followup_activation.py
3e2fdcfab009a60fd9a3e310db865db827017a939481129c093652a1e06bc3ed  tools/hugo-build.sh"
    smoke='from sempervigil.beta_catalog_proof import capture, finalize; from sempervigil.event_followup_activation import activate; from sempervigil.builder import run_once; assert all(map(callable, (capture, finalize, activate, run_once)))'
    ;;
  editorial-admin|editorial-builder|editorial-illustrations)
    modules="$prefix/event_followup_editorial.py $prefix/event_dev_preview.py"
    preimages="411fe86b2b066191560b4ab8f2f29cab60954744753707e9911aee90ed5626b9  $prefix/event_followup_editorial.py
702276da54787a47dce36629629cc32b387478cf89d0f58218214cacfbc5088b  $prefix/event_dev_preview.py"
    case "$component" in
      editorial-admin)
        digest=6a6499bbf48085b03cb2cfc0a0d6b9a9e37740005a45f1cd74366cf56cdfe326
        retained=a90be79386b293bfbacb19a6a4f5e2c5f4bb8f29
        files="$prefix/event_attention_api.py $prefix/event_followup_migrate.py"
        source_patch="$PWD/docker/release-overlay/editorial-chat-admin.patch"
        preimages="$preimages
ffc0b2190023628413c98e50614b499a50c20c9c15b734b08f9545be84b4453a  $prefix/event_attention_api.py
99c60eecf6bd5160f5eaf3b98208f7c72d28bea9e1f988f4af53ef99f0542c48  $prefix/event_followup_migrate.py"
        smoke='import os; os.environ.update(SV_ENV="prod",SV_EVENT_ATTENTION_PROD_ENABLED="1",SV_EVENT_FOLLOWUP_PROD_ENABLED="1"); from sempervigil.admin import app; from sempervigil.event_followup_migrate import apply; paths=app.openapi()["paths"]; assert callable(apply) and "post" in paths["/v1/event-attention/editorial/topics"] and "post" in paths["/v1/event-attention/editorial/{slug}/{revision_sha}/approve"] and "/v1/event-review/pending" in paths'
        ;;
      editorial-builder)
        digest=38bcd746e8a1e137dc7f65e85c2c89761abb3e11f5050ece6a3a5f116495c359
        retained=8cef6b1c3f20d7dda1d2be5be6edcfa248d08b5e
        modules="$modules $prefix/event_followup_release.py $prefix/event_followup_activation.py"
        preimages="$preimages
8017bd2995d0f50219c9e2f9ae4581aeca7ad58aec2f0e6cd9712e4561dc0992  $prefix/event_followup_release.py
0b0c35429f5bf1ed1e6c741b2f1249ba676208472932a68535ff343c29ba3ae8  $prefix/event_followup_activation.py
2f0d3f94333816dc4fc39e4d43a1e89cfce14bdc69e2c060da05ae570bbd6c6e  $prefix/builder.py
3e2fdcfab009a60fd9a3e310db865db827017a939481129c093652a1e06bc3ed  tools/hugo-build.sh"
        smoke='from sempervigil.builder import run_once; from sempervigil.event_followup_activation import acknowledge_build, activate, dirty_snapshot, recover; from sempervigil.event_followup_release import prepare_ready_reports; assert all(map(callable, (run_once, acknowledge_build, activate, dirty_snapshot, recover, prepare_ready_reports)))'
        ;;
      editorial-illustrations)
        digest=4e9d883abf8e379a20bac479d3e9d71c2fc7f4da094a92ac0087268d0212b123
        retained=bed90e45566b7521fd0bf78ea31ca99aff6047f3
        modules="$modules $prefix/event_illustration.py $prefix/article_illustration.py $prefix/event_followup_release.py"
        preimages="$preimages
d1b528e45e2a77eb63f4345edaad54fceae7e837b14190804e1621a050346bb4  $prefix/event_illustration.py
66a2c4e718e5d0094e352d29ef6d0747831b232c890f6c909e81502923305af6  $prefix/article_illustration.py
8017bd2995d0f50219c9e2f9ae4581aeca7ad58aec2f0e6cd9712e4561dc0992  $prefix/event_followup_release.py"
        smoke='from sempervigil.article_illustration import enqueue_current, handle; from sempervigil.event_illustration import editorial_art_direction; assert callable(enqueue_current) and callable(handle) and "Summary: fixture" in editorial_art_direction("Title", "fixture")'
        ;;
    esac
    ;;
  admin-queued-evidence)
    digest=6a6499bbf48085b03cb2cfc0a0d6b9a9e37740005a45f1cd74366cf56cdfe326
    retained=a90be79386b293bfbacb19a6a4f5e2c5f4bb8f29
    modules="$prefix/event_attention_api.py $prefix/event_followup.py"
    preimages="ffc0b2190023628413c98e50614b499a50c20c9c15b734b08f9545be84b4453a  $prefix/event_attention_api.py
ab55a2fc73b999325513c3767f6a34e2f39d83689b4ed5aab5ad6819bfe681af  $prefix/event_followup.py"
    postimages="f32ead723ef059a19c3f398735e578e9a3cc675cb8d289daff054b94eb2b0e5a  $prefix/event_attention_api.py
e47eae2c01566aa68eb014a642f2cfaa119fbc943801db29b0a273db9cbb0d65  $prefix/event_followup.py"
    smoke='import os; os.environ.update(SV_ENV="prod",SV_EVENT_ATTENTION_PROD_ENABLED="1",SV_EVENT_FOLLOWUP_PROD_ENABLED="1"); from sempervigil.admin import app; paths=app.openapi()["paths"]; assert "post" in paths["/v1/event-attention/work/article/evidence"] and "/v1/event-review/pending" in paths'
    ;;
  gateway-ca-history)
    digest=fde87df1933439e046f607e497755cf765a20455f6f73dd13ca2dc60e6f2e764
    retained=292deeba24d53f2a6bdf6f718f3c1248f0263151
    files="$prefix/breach_gateway.py"
    modules=
    source_patch="$PWD/docker/release-overlay/breach-gateway-ca-history.patch"
    preimages="cf6e19aa2e07cfee8bf96d1c1cddc1d299bc3082b3f9e015dccdc73240cb3d2f  $prefix/breach_gateway.py"
    postimages="24fa0b9534458f077cab71ea0aabd0feaaa02d6beedb33b05957f5834d2bb529  $prefix/breach_gateway.py"
    smoke='from sempervigil import breach_gateway as g; g.validate_request("ca", "html", g.adapters.CA_LIST); g.validate_request("ca", "csv", g.adapters.CA_CSV); [g.validate_request("ca", "html", f"{g.adapters.CA_LIST}?page={page}") for page in range(1, 4)]; assert ("json", g.adapters.socrata_listing_url("de", 12)) in g.LISTINGS["de"]'
    ;;
  admin-breach-event-request)
    digest=6a6499bbf48085b03cb2cfc0a0d6b9a9e37740005a45f1cd74366cf56cdfe326
    retained=a90be79386b293bfbacb19a6a4f5e2c5f4bb8f29
    dockerfile=docker/release-overlay/Dashboard.Dockerfile
    modules="$prefix/admin_breaches_api.py $prefix/event_attention.py $prefix/event_attention_api.py $prefix/event_followup_migrate.py admin-web"
    smoke='from sempervigil.admin_breaches_api import router; from sempervigil.event_attention import BREACH_ADVANCE_SCHEMA, advance_breach; assert "override_origin_sequence" in BREACH_ADVANCE_SCHEMA and callable(advance_breach); assert any(route.path.endswith("/event-request") and "POST" in route.methods for route in router(lambda: None, lambda: None).routes)'
    ;;
  collector-history)
    digest=ba8d53b5956b5b6a8426f30944051af3786ef511bf9d563c50260b545eac3bfc
    retained=a90be79386b293bfbacb19a6a4f5e2c5f4bb8f29
    files="$prefix/breach_adapters.py $prefix/breach_gateway.py $prefix/breach_jobs.py"
    modules=
    source_patch="$PWD/docker/release-overlay/breach-history.patch"
    smoke='import inspect; from sempervigil import breach_adapters as a, breach_jobs as j, breach_gateway as g; assert callable(a.collect_history); g.validate_request("ca", "html", a.california_history_url(1)); assert "enqueue_source" in inspect.getsource(j._check_locked) and "admit_breach_observation" in inspect.getsource(j._save_notice)'
    ;;
  admin-notice-summary|builder-notice-summary|collector-notice-summary|local-llm-notice-summary)
    modules="$prefix/breach_summary.py"
    smoke='from sempervigil import breach_summary as s; assert s.OUTPUT_SCHEMA["required"] == ["summary"] and s._render_notice({"summary":"The organization reported an incident."})'
    case "$component" in
      admin-notice-summary)
        digest=28be5fcb15634ccbae4f892b78297cbd25b5729e931a74f20ce7e9dff83b1a42
        retained=4dea02d151fc531777c1064e29bf9a7a82727d76
        modules="$modules $prefix/inference_config_api.py"
        ;;
      collector-notice-summary)
        digest=7a17933962bec2a6b0c827447dc0d4de22846041b32b796b6197bc3348210326
        retained=4dea02d151fc531777c1064e29bf9a7a82727d76
        ;;
      builder-notice-summary)
        digest=2e59bee4f5c11401f03df076e972a7701e58d9d8cc427f37dc4e9bd6a06007f8
        retained=bc875833c6e9344609bf318972eca4bc7570ac48
        smoke="$smoke; from sempervigil.event_followup_activation import acknowledge_build, dirty_snapshot"
        ;;
      local-llm-notice-summary)
        digest=d1b1e525671822e0e6350d5792e69289ce2f929f97b5d691148dcfb8606faecb
        retained=dfed21632c781fcded466da5a910da46e1342751
        smoke="$smoke; from sempervigil import worker; assert s.JOB_TYPE in worker.WORKER_JOB_TYPES and s.JOB_TYPE in worker.HANDLED_JOB_TYPES"
        ;;
    esac
    ;;
  admin)
    digest=a14714679943b18cbe92b6beee9adb04b729b9845f8a559ec8a8d443cc17bd7a
    retained=292deeba24d53f2a6bdf6f718f3c1248f0263151
    files="$prefix/admin.py"
    dockerfile=docker/release-overlay/Dashboard.Dockerfile
    modules="$modules $prefix/event_attention_api.py $prefix/event_attention_mcp.py $prefix/event_followup_migrate.py $prefix/event_followup_transfer.py $prefix/event_followup_release.py $prefix/event_illustration.py $prefix/breach_reports.py $prefix/breach_summary.py $prefix/admin_breaches_api.py $prefix/inference_config_api.py admin-web"
    smoke='import os; os.environ.update(SV_ENV="prod",SV_EVENT_ATTENTION_PROD_ENABLED="1",SV_EVENT_FOLLOWUP_PROD_ENABLED="1"); from sempervigil.admin import app; from sempervigil.event_followup_migrate import apply; paths=app.openapi()["paths"]; assert callable(apply) and "/v1/event-review/pending" in paths and "/v1/research-editorial/ready" in paths'
    ;;
  builder)
    digest=d1f706f9b2a3f38e2c8500f594f297639c7063d73d09d2d3f2ff54940c03b711
    retained=9d29c623b01130b95c0faa26c8fdb40cba930f7f
    dockerfile=docker/release-overlay/Builder.Dockerfile
    modules="$prefix/event_followup_release.py $prefix/event_followup_activation.py $prefix/event_illustration.py $prefix/breach_summary.py tools/hugo-build.sh"
    smoke='from sempervigil import breach_summary; from sempervigil.builder import run_once; from sempervigil.event_followup_activation import acknowledge_build, activate, dirty_snapshot, recover; from sempervigil.event_activation import activate_release; assert callable(breach_summary.read) and all(map(callable,(run_once,acknowledge_build,activate,dirty_snapshot,recover,activate_release)))'
    ;;
  collector)
    digest=fde87df1933439e046f607e497755cf765a20455f6f73dd13ca2dc60e6f2e764
    retained=292deeba24d53f2a6bdf6f718f3c1248f0263151
    files="$prefix/breach_jobs.py"
    modules="$modules $prefix/breach_reports.py $prefix/breach_summary.py"
    smoke='import inspect; from sempervigil import breach_jobs; assert "admit_breach_observation" in inspect.getsource(breach_jobs._save_notice) and "authority_gateway" in inspect.getsource(breach_jobs._check_locked)'
    ;;
  illustrations)
    digest=d303f0f32998bea221acf44ad7a43fae0abd418fc59a6005bbf65d6ac6b28df5
    retained=20a5ce33beb520b85751ea43bdabb6665ab3a698
    modules="$prefix/article_illustration.py $prefix/event_illustration.py $prefix/event_followup_release.py"
    smoke='import inspect; from sempervigil import article_illustration, event_illustration; assert callable(event_illustration.stage) and "event_illustration.pending" in inspect.getsource(article_illustration._candidate)'
    ;;
  vpn-fetch|local-llm)
    if [ "$component" = vpn-fetch ]; then
        digest=6eed688fe4fba68eee0285a500409fe579e339aa52ae97817f4345c00cc68a4b
        retained=756e302120eb279e6536aaa0ea65628ae8f6ae60
        storage_sha=e23bc1f9d8ffb8f746dbad7ffea8aae900ad010737b6b7090a21b811cb7aae30
    else
        digest=45bcd68bbadb3cfe49a315c23cfffa7adfe03a3cac0446b6f37174812fb370fc
        retained=ca9dc759bab6eba855ddd85e65c3b665d0bea4bb
        storage_sha=0f68331207351bc964069e31e5bff1417112ac81596516329a29b790ce5badb6
        worker_sha=7002f7ad394270fb8fc32e785ea7a7fe2105d54935845513e4b30256363c32ab
        modules="$modules $prefix/breach_reports.py $prefix/breach_summary.py"
    fi
    files="$prefix/storage.py"
    if [ "$component" = local-llm ]; then
        files="$files $prefix/worker.py"
    fi
    smoke='import inspect, logging; from sempervigil import storage; assert all("admit_article" in inspect.getsource(fn) for fn in (storage.update_article_content,storage.update_article_summary))'
    if [ "$component" = local-llm ]; then
        smoke="$smoke; from sempervigil import breach_summary, worker; from sempervigil.llm.router import run_inference_revision; assert breach_summary.JOB_TYPE in worker.QUEUE_WORKER_TYPES['llm_local']; assert worker._validate_allowed_types([breach_summary.JOB_TYPE], breach_summary.JOB_TYPE, logging.getLogger('package-smoke')) == [breach_summary.JOB_TYPE]; assert 'job_id' in inspect.signature(run_inference_revision).parameters; assert 'summarize_breach_report_llm' in inspect.getsource(worker.run_claimed_job)"
    fi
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
if [ -n "$preimages" ]; then
    printf '%s\n' "$preimages" |
        docker run --rm -i --network none --workdir /app --entrypoint sha256sum "$base" -c -
fi
container=$(docker create "$base")
for file in $files; do
    mkdir -p "$context/$(dirname "$file")"
    docker cp "$container:/app/$file" "$context/$file"
done
if [ -n "$files" ]; then
    if [ -n "${source_patch:-}" ]; then
        (cd "$context" && git apply --check "$source_patch" && git apply "$source_patch")
    elif [ -n "${storage_sha:-}" ]; then
        printf '%s  %s\n' "$storage_sha" "$context/$prefix/storage.py" | sha256sum -c -
        python3 tools/stage-event-followup-production.py news "$context"
        if [ "$component" = local-llm ]; then
            printf '%s  %s\n' "$worker_sha" "$context/$prefix/worker.py" | sha256sum -c -
            python3 tools/stage-event-followup-production.py summary-worker "$context"
        fi
    else
        python3 tools/stage-event-followup-production.py "$component" "$context"
    fi
fi
if [ "$component" = beta-catalog-proof-builder ]; then
    mkdir -p "$context/tools"
    docker cp "$container:/app/tools/hugo-build.sh" "$context/tools/hugo-build.sh"
    python3 tools/stage-beta-catalog-proof.py "$context/tools/hugo-build.sh"
    sh -n "$context/tools/hugo-build.sh"
fi
if [ "$component" = builder ]; then
    mkdir -p "$context/tools"
    docker cp "$container:/app/tools/hugo-build.sh" "$context/tools/hugo-build.sh.retained"
fi
if [ "$component" = admin-queued-evidence ]; then
    sh tools/stage-events-queued-evidence.sh "$context"
elif [ -n "$modules" ]; then
    git archive "$SOURCE_SHA" $modules | tar -x -C "$context"
fi
if [ -n "$postimages" ]; then
    (cd "$context" && printf '%s\n' "$postimages" | sha256sum -c -)
fi
if [ "$component" = builder ]; then
    cmp "$context/tools/hugo-build.sh.retained" "$context/tools/hugo-build.sh"
    rm "$context/tools/hugo-build.sh.retained"
fi
image="$IMAGE_REPOSITORY:sha-$SOURCE_SHA-$GITHUB_RUN_ID-${GITHUB_RUN_ATTEMPT:-1}"
docker build --platform linux/amd64 --file "$dockerfile" \
    --build-arg "BASE_IMAGE=$base" --build-arg "SOURCE_REVISION=$SOURCE_SHA" --tag "$image" "$context"
if [ -n "$postimages" ]; then
    printf '%s\n' "$postimages" |
        docker run --rm -i --network none --workdir /app --entrypoint sha256sum "$image" -c -
fi
docker run --rm --network none --entrypoint python "$image" -c "$smoke"
if [ "$component" = builder ] || [ "$component" = editorial-builder ] || [ "$component" = beta-catalog-proof-builder ]; then
    docker run --rm --network none --entrypoint hugo "$image" version | grep -F 'v0.154.5'
fi
