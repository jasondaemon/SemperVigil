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
