# Build and publication pipeline

Production CyberNews uses SemperVigil’s direct publisher. Application image
packaging and public content publication are separate operations.

## Public content

```text
Workers → PostgreSQL → orchestrator → build_site → direct publisher → nginx
```

1. Ingest and processing workers store normalized articles, CVEs, and other
   results in PostgreSQL. The orchestrator admits a `build_site` job when
   eligible content or site inputs are dirty.
2. The build worker claims the job, refreshes the current feed projections and
   index, and prepares qualified Events where that feature is enabled.
3. With `SV_PUBLICATION_BACKEND=direct`, the worker calls the deployment’s
   `SV_DIRECT_PUBLISH_ENTRYPOINT` with `--prepare` and a generation ID. The
   publisher stages and validates the candidate, then activates it. A failed
   candidate leaves the prior public release available.
4. nginx serves the active static release from the read-only site volume.
   The feed archive and podcast artifacts are served from shared locations
   independently of the static release directory.

### Storage and operational checks

| Location | Purpose |
| --- | --- |
| `/data` | Application data and private working files. |
| `/log` | Service and build logs. |
| `/site` | Publisher output and shared artifacts. |
| `/site/current` | Active public release on deployments using the release pointer. |
| `/site/shared/feed` | Daily feed index and day files shared across releases. |
| `/site-src` | Source-side inputs and compatibility mount where configured. It is not the active web root. |

The builder reports publisher output and phase timings in the job log. Some
log filenames and configuration keys still use their original compatibility
names. Identify the backend from the running build worker’s configuration and
publisher output.

Request a build through Admin or the authenticated
`POST /admin/api/build/request` endpoint. Check the job result and verify the
served output separately with [publication checks](PUBLICATION_CHECKS.md).
The public web container listens on port 8080 and should only need read access
to the published files.

Normal feed refreshes reuse unchanged pages of history. Use the dedicated archive
job for an explicitly requested historical rebuild. A current index timestamp
does not prove that every day was rebuilt. Avoid replacing a healthy publication
or rebuilding the archive while diagnosing a single-day discrepancy.

## Application image builds

[Forgejo packages runtime images](REGISTRY_RELEASE.md) from an exact verified
source revision. Image packaging does not deploy the image or publish content.
Roll out reviewed digests through the [Kubernetes release procedure](KUBERNETES_RELEASE.md).
