# SemperVigil Helm Chart

This chart is the Kubernetes packaging layer for SemperVigil.

Design constraints:
- Docker Compose remains supported.
- PostgreSQL is required for application function.
- Production uses the direct publisher. The chart provides the build worker; the environment selects the publication backend. See [the publication pipeline](../../../docs/BUILD_PIPELINE.md).
- Storage path contracts remain:
  - /data
  - /site-src
  - /site
- Fetch-worker VPN egress isolation must be preserved.
- Public exposure is limited to the web component by default.
- Component names must remain explicitly SemperVigil-prefixed.

The chart renders the application workloads and their shared configuration. Keep environment-specific values and secret material outside the chart defaults.

## Image Publishing

The chart expects published container images for:
- `ghcr.io/<owner>/sempervigil-ingest`
- `ghcr.io/<owner>/sempervigil-builder`

The existing Forgejo `package-ingest.yml` dispatch accepts an exact, CI-green
`source_sha` and optional `image_kind` (`ingest` by default, or `builder`). It
publishes to the matching private Forgejo registry repository and reports a
verified digest and source revision. The builder recipe checks its packaged rendering tools and runs the article feed serializer without network access. Building an image
does not change a deployed workload.

For an image-delivery migration, record the currently running image IDs and
their source, then verify the candidate's runtime configuration, output parity,
and registry pull on each eligible node. Pin the reviewed digest in both the
main and applicable init container references, keeping the old image available
for rollback. A freshly built builder is a separate candidate from a retained
overlay image; validate publication parity before switching between them.

Forgejo is the source for production images. The public GitHub source mirror does not drive production deployment.

## Fetch worker restarts

The VPN fetch worker saves the pod's original resolver configuration during
initialization. If Gluetun restarts with its own loopback resolver still in
place, the startup script restores that copy before starting Gluetun. The copy
lives only for the lifetime of the pod. Custom VPN images must provide a
POSIX shell, grep, cat and the Gluetun entrypoint at `/gluetun-entrypoint`.
The deployment counts a pod as available after 30 seconds of continuous readiness.

Leave `workerFetch.skipRecursivePermissions` at its default of `false` on new
volumes. For large, initialized volumes, verify that the worker can write to
each required directory before enabling it. The init container will still
create directories but skip recursive ownership repair. Set the option back
to `false` when restoring or replacing volumes.
