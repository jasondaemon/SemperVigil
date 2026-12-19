"""Publish an append-only annotated Forgejo tag for a verified OCI release."""

from datetime import datetime, timezone
import hashlib
import json
import os
import re
import subprocess
import urllib.error
import urllib.request


def docker(*args):
    return subprocess.check_output(["docker", *args])


def manifest(ref, digest):
    raw = docker("buildx", "imagetools", "inspect", "--raw", ref)
    # The CLI may append a line terminator. Accept only bytes matching the digest.
    for candidate in (raw, raw.removesuffix(b"\n")):
        if "sha256:" + hashlib.sha256(candidate).hexdigest() == digest:
            return json.loads(candidate)
    raise ValueError("registry manifest bytes do not match the digest")


def receipt(repository, source, run, attempt, kind, verified_ref):
    tag = f"sha-{source}-{run}-{attempt}"
    image = f"{repository}:{tag}"
    prefix = repository + "@"
    if not verified_ref.startswith(prefix):
        raise ValueError("verified digest belongs to another repository")
    index = verified_ref.removeprefix(prefix)
    if not re.fullmatch(r"sha256:[0-9a-f]{64}", index):
        raise ValueError("invalid verified digest")
    top = manifest(f"{repository}@{index}", index)
    amd64 = index
    if "manifests" in top:
        amd64, = [
            item["digest"] for item in top["manifests"]
            if item.get("platform", {}).get("os") == "linux"
            and item.get("platform", {}).get("architecture") == "amd64"
        ]
    pinned = f"{repository}@{amd64}"
    child = manifest(pinned, amd64)
    subprocess.run(["docker", "pull", "--platform", "linux/amd64", pinned], check=True)
    platform, = json.loads(docker("image", "inspect", pinned))
    revision = platform["Config"]["Labels"]["org.opencontainers.image.revision"]
    if (platform["Os"], platform["Architecture"]) != ("linux", "amd64"):
        raise ValueError("pulled manifest platform is not linux/amd64")
    if revision != source:
        raise ValueError("pulled OCI revision does not match source")
    config_digest = child["config"]["digest"]
    if not re.fullmatch(r"sha256:[0-9a-f]{64}", config_digest):
        raise ValueError("invalid manifest config digest")
    # Docker's classic store reports the config ID. The containerd store
    # reports its target descriptor, which is the child manifest for this pull.
    if platform["Id"] not in (config_digest, amd64):
        raise ValueError("pulled image ID is neither its config nor its manifest")
    return dict(schema=1, source_sha=source, oci_revision=revision, image_kind=kind,
                image_tag=image, index_digest=index, manifest_digest=amd64,
                config_digest=config_digest, os="linux", arch="amd64", ci_run_id=run,
                attempt=attempt, verified_at=datetime.now(timezone.utc).isoformat(timespec="seconds"))


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def post(path, body):
    api = os.environ["FORGEJO_REPOSITORY_API_URL"].rstrip("/")
    req = urllib.request.Request(api + path, method="POST", headers={
        "Authorization": "token " + os.environ["FORGEJO_TOKEN"],
        "Content-Type": "application/json",
    }, data=json.dumps(body).encode())
    with urllib.request.build_opener(NoRedirect).open(req, timeout=30) as response:
        return json.load(response)


def report_failure(run, attempt, source, phase, error):
    details = dict(run=run, attempt=attempt, source=source, phase=phase,
                   error=type(error).__name__)
    if isinstance(error, urllib.error.HTTPError):
        details["http_status"] = error.code
    if isinstance(error, subprocess.CalledProcessError):
        details["exit_code"] = error.returncode
    message = "Package receipt failure: " + json.dumps(details, sort_keys=True)
    print(message, flush=True)
    try:
        post("/issues/25/comments", {"body": message})
    except Exception as reporting_error:
        status = reporting_error.code if isinstance(reporting_error, urllib.error.HTTPError) else None
        print(f"Repository diagnostic write failed: {type(reporting_error).__name__}, HTTP {status}")
    raise SystemExit(1) from None


def main():
    source = os.environ["SOURCE_SHA"]
    run = os.environ["GITHUB_RUN_ID"]
    attempt = os.environ.get("GITHUB_RUN_ATTEMPT", "1")
    if not re.fullmatch(r"[0-9a-f]{40}", source) or not all(
        re.fullmatch(r"[1-9][0-9]*", value) for value in (run, attempt)
    ):
        raise ValueError("invalid source or run identity")
    phase = "verify-oci-platform"
    try:
        print("Verifying OCI manifest and platform", flush=True)
        data = receipt(os.environ["IMAGE_REPOSITORY"], source, run, attempt,
                       os.environ["IMAGE_KIND"], os.environ["VERIFIED_IMAGE_REF"])
        message = json.dumps(data, sort_keys=True, separators=(",", ":"))
        tag = f"sv-image-receipt-{run}-{attempt}"
        phase = "create-receipt-tag"
        print("Creating annotated receipt tag", flush=True)
        result = post("/tags", {"tag_name": tag, "target": source, "message": message})
        phase = "verify-receipt-tag"
        if (result["name"] != tag or result["commit"]["sha"] != source
                or result["message"].strip() != message):
            raise ValueError("Forgejo tag readback differs from the published receipt")
        print(f"Release receipt: {tag} ({result['id']})")
    except (ValueError, OSError, KeyError, TypeError, subprocess.CalledProcessError) as error:
        report_failure(run, attempt, source, phase, error)


if __name__ == "__main__":
    main()
