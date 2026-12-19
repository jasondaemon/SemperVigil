# Forgejo image releases

Use Forgejo for production package verification and image builds. The public
GitHub repository is a sanitized source mirror.

1. Commit and push the application revision to Forgejo. Confirm required checks
   on that exact commit.
2. Dispatch **Package SemperVigil ingest** with the full `source_sha` and the
   appropriate supported `image_kind`. The workflow validates the source and
   recipe. For the available recipes, consult the workflow in the build-source
   repository.
3. Record the verified registry digest and OCI source revision from the package
   receipt. Keep registry credentials in the deployment secret store.
4. Follow the [Kubernetes release procedure](KUBERNETES_RELEASE.md) to roll out
   the reviewed digest. A successful package build leaves the running workload
   on its existing image until the platform change is applied.

To roll back, restore the previous known-good digest and the corresponding
platform values for the affected component.
