# Portable Events writer

The existing Forgejo package workflow builds `metadata-events-writer-source` as a Linux/amd64 image. The build downloads hash-checked wheels from PyPI and installs them in a network-disabled layer. The image includes no launcher credential or destination. Supply the existing writer role configuration when running it.

Refresh the lock only with a reviewed dependency change.

```sh
uv --no-config --no-cache --no-python-downloads pip compile \
  docker/events-writer/requirements.in --default-index https://pypi.org/simple \
  --python-version 3.11.16 --python-platform x86_64-manylinux_2_28 \
  --only-binary :all: --generate-hashes --no-annotate --no-header \
  --output-file docker/events-writer/requirements.lock
```

For the isolated paired test in issue #49, use the immutable writer image together with the Admin image built by `metadata-events-followup-prod-admin-queued-evidence`. Their common staging script verifies and applies the reviewed API725 evidence patch. The writer smoke checks runtime versions, exact files, and MCP tool discovery. Run the existing PostgreSQL fixture separately to qualify the complete pair.
