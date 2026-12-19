# Kubernetes release

Version application code in Forgejo and publish the reviewed source snapshot to the
public GitHub mirror. Forgejo produces the production image. Manage live image
digests, secrets, and workload configuration through the private platform repo.

1. Verify the exact source revision in Forgejo. Package the appropriate image as
   described in [Registry releases](REGISTRY_RELEASE.md).
2. Prepare a scoped platform change pinned to the verified registry digest.
   Review the rendered change against the live resources using a server-side dry
   run. Keep the previous image and settings as the rollback reference.
3. Check the affected queues before replacing workers. If a rollout would
   interrupt jobs, stop admission and allow active work to drain.
4. Apply only the affected resources. Confirm readiness and the running digest,
   then verify the relevant queue, API and served public output.
5. Record the source revision, package receipt, digest, validation, and rollback
   reference. A publication check verifies what the public server actually serves.

If the change requires a content rebuild, request it through the normal
[publication pipeline](BUILD_PIPELINE.md). Image packaging and rollout do not
substitute for a successful publication job.
