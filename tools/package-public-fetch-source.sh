#!/bin/sh
set -eu

test "$(git rev-parse HEAD)" = "$SOURCE_SHA"
base=fdb89ea63d0ebfb8ddc0624558239c29e259b4b7
git cat-file -e "$base^{commit}"
context=$(mktemp -d)
trap 'rm -rf "$context"' EXIT

git archive "$base" | tar -x -C "$context"
git archive "$SOURCE_SHA" docker/ingest/PublicFetch.Dockerfile docker/ingest/public-fetch-python.lock \
    src/sempervigil/event_attention.py src/sempervigil/event_followup.py src/sempervigil/investigation.py \
    | tar -x -C "$context"
python3 tools/stage-event-followup-production.py news "$context"

image="$IMAGE_REPOSITORY:sha-$SOURCE_SHA-$GITHUB_RUN_ID-${GITHUB_RUN_ATTEMPT:-1}"
docker build --pull --no-cache --platform linux/amd64 \
    --file "$context/docker/ingest/PublicFetch.Dockerfile" --build-arg "SOURCE_REVISION=$SOURCE_SHA" \
    --build-arg "FETCH_BASE_REVISION=$base" --tag "$image" "$context"
test "$(docker image inspect --format '{{index .Config.Labels "org.opencontainers.image.revision"}}' "$image")" = "$SOURCE_SHA"
test "$(docker image inspect --format '{{index .Config.Labels "net.jasondaemon.sempervigil.fetch.base-revision"}}' "$image")" = "$base"
docker run --rm --network none --entrypoint python "$image" -c '
import inspect, shutil, subprocess, sys
from sempervigil import event_followup, storage, worker
assert sys.version_info[:3] == (3, 11, 16)
assert worker.QUEUE_WORKER_TYPES["fetch_public"] == ["ingest_source", "fetch_article_content"]
assert callable(event_followup.admit_article)
assert all("admit_article" in inspect.getsource(fn) for fn in (storage.update_article_content, storage.update_article_summary))
assert shutil.which("curl")
assert subprocess.check_output(["dpkg-query", "-W", "-f=${Version}", "curl"], text=True) == "7.88.1-10+deb12u15"
'
