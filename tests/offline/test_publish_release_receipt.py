import json
from pathlib import Path
import runpy
import urllib.error
from unittest.mock import patch

import pytest

pytestmark = pytest.mark.offline


publisher = runpy.run_path(str(Path(__file__).parents[2] / "tools/publish-release-receipt.py"))


def test_failure_report_only_contains_sanitized_metadata(capsys):
    report = publisher["report_failure"]
    source = "a" * 40
    error = urllib.error.HTTPError("https://example.invalid/private", 403, "private payload", {}, None)
    with patch.dict(report.__globals__, {"post": lambda path, body: writes.append((path, body))}):
        writes = []
        with pytest.raises(SystemExit, match="1"):
            report("587", "1", source, "create-receipt-tag", error)
    [(path, payload)] = writes
    assert path == "/issues/25/comments"
    assert json.loads(payload["body"].removeprefix("Package receipt failure: ")) == {
        "run": "587", "attempt": "1", "source": source, "phase": "create-receipt-tag",
        "error": "HTTPError", "http_status": 403,
    }
    assert "private" not in capsys.readouterr().out


def test_verified_digest_must_belong_to_the_image_repository():
    receipt = publisher["receipt"]
    with patch.dict(receipt.__globals__, {"docker": lambda *args: b"[{}]"}):
        with pytest.raises(ValueError, match="another repository"):
            receipt("example.invalid/image", "a" * 40, "587", "1", "ingest", "other.invalid/image@sha256:" + "b" * 64)


@pytest.mark.parametrize("store", ["classic", "containerd", "unrelated"])
def test_pull_identity_keeps_manifest_and_config_digests_distinct(store):
    repository = "example.invalid/image"
    source = "a" * 40
    index = "sha256:" + "b" * 64
    child = "sha256:" + "c" * 64
    config = "sha256:" + "d" * 64
    image_id = {"classic": config, "containerd": child, "unrelated": "sha256:" + "e" * 64}[store]
    receipt = publisher["receipt"]

    def manifest(ref, digest):
        assert ref == f"{repository}@{digest}"
        if digest == index:
            return {"manifests": [{"digest": child, "platform": {"os": "linux", "architecture": "amd64"}}]}
        assert digest == child
        return {"config": {"digest": config}}

    def docker(*args):
        assert args == ("image", "inspect", f"{repository}@{child}")
        return json.dumps([{"Id": image_id, "Os": "linux", "Architecture": "amd64",
                            "Config": {"Labels": {"org.opencontainers.image.revision": source}}}])

    with patch.dict(receipt.__globals__, {"manifest": manifest, "docker": docker}), patch("subprocess.run") as pull:
        args = repository, source, "587", "1", "ingest", f"{repository}@{index}"
        if store == "unrelated":
            with pytest.raises(ValueError, match="neither its config nor its manifest"):
                receipt(*args)
        else:
            data = receipt(*args)
            assert data["index_digest"] == index
            assert data["manifest_digest"] == child
            assert data["config_digest"] == config
        pull.assert_called_once_with(["docker", "pull", "--platform", "linux/amd64",
                                      f"{repository}@{child}"], check=True)
