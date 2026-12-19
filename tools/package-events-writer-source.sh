#!/bin/sh
set -eu

test "$(git rev-parse HEAD)" = "$SOURCE_SHA"
context=$(mktemp -d)
trap 'rm -rf "$context"' EXIT
git archive "$SOURCE_SHA" src/sempervigil docker/events-writer | tar -x -C "$context"
case "$IMAGE_KIND" in
    metadata-events-writer-source)
        sh tools/stage-events-queued-evidence.sh "$context"
        smoke=smoke.py
        ;;
    metadata-events-editorial-writer-source)
        smoke=editorial-smoke.py
        ;;
    *) exit 1 ;;
esac
lock_sha=$(sha256sum "$context/docker/events-writer/requirements.lock" | cut -d ' ' -f 1)
image="$IMAGE_REPOSITORY:sha-$SOURCE_SHA-$GITHUB_RUN_ID-${GITHUB_RUN_ATTEMPT:-1}"
docker build --pull --platform linux/amd64 --file "$context/docker/events-writer/Dockerfile" \
    --build-arg "SOURCE_REVISION=$SOURCE_SHA" --build-arg "LOCK_SHA256=$lock_sha" \
    --tag "$image" "$context"
test "$(docker image inspect --format '{{index .Config.Labels "net.jasondaemon.sempervigil.events-writer.lock-sha256"}}' "$image")" = "$lock_sha"
docker run --rm -i --network none --entrypoint python "$image" - \
    < "$context/docker/events-writer/$smoke"
