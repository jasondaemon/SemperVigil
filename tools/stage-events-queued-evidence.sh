#!/bin/sh
set -eu

repo=$PWD
context=$1
prefix=src/sempervigil
retained=a90be79386b293bfbacb19a6a4f5e2c5f4bb8f29

# The candidate branch also contains owner-request UI behavior absent on API725.
# Apply only the reviewed evidence patch to the exact shared Admin/writer schema.
git archive "$retained" "$prefix/event_attention_api.py" "$prefix/event_followup.py" |
    tar -x -C "$context"
(
    cd "$context"
    sha256sum -c <<EOF
ffc0b2190023628413c98e50614b499a50c20c9c15b734b08f9545be84b4453a  $prefix/event_attention_api.py
ab55a2fc73b999325513c3767f6a34e2f39d83689b4ed5aab5ad6819bfe681af  $prefix/event_followup.py
EOF
    git apply --check "$repo/docker/events-writer/queued-evidence.patch"
    git apply "$repo/docker/events-writer/queued-evidence.patch"
    sha256sum -c <<EOF
f32ead723ef059a19c3f398735e578e9a3cc675cb8d289daff054b94eb2b0e5a  $prefix/event_attention_api.py
e47eae2c01566aa68eb014a642f2cfaa119fbc943801db29b0a273db9cbb0d65  $prefix/event_followup.py
EOF
)
