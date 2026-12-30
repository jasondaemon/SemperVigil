"""Exercise the rendered startup script without touching host DNS."""

import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

pytestmark = [pytest.mark.offline, pytest.mark.skipif(not shutil.which("helm"), reason="requires Helm")]
CHART = Path(__file__).resolve().parents[2] / "deploy/helm/sempervigil"


@pytest.mark.parametrize("skip", [False, True])
def test_fetch_restart(tmp_path, skip):
    args = ["helm", "template", "demo", str(CHART), "-s", "templates/worker-fetch.yaml"]
    if skip:
        args += ["--set", "workerFetch.skipRecursivePermissions=true"]
    deployment = yaml.safe_load(subprocess.check_output(args))
    assert deployment["spec"]["minReadySeconds"] == 30
    pod = deployment["spec"]["template"]["spec"]
    init = pod["initContainers"][0]
    assert f"SV_FIX_SITE_PERMS={int(not skip)} " in init["args"][0]
    assert "cp /etc/resolv.conf /pod-dns/resolv.conf" in init["args"][0]
    vpn = next(c for c in pod["containers"] if c["name"] == "sempervigil-vpn")
    assert {"name": "pod-dns", "mountPath": "/pod-dns", "readOnly": True} in vpn["volumeMounts"]
    assert {"name": "pod-dns", "emptyDir": {}} in pod["volumes"]

    shell, flags, script = vpn["command"]
    assert script.strip().endswith("exec /gluetun-entrypoint")
    script = script.replace("/etc/resolv.conf", "current").replace("/pod-dns/resolv.conf", "saved")
    script = script.replace("exec /gluetun-entrypoint", "exec true")
    current = tmp_path / "current"
    saved = tmp_path / "saved"
    saved.write_text("nameserver 192.0.2.1\nsearch example.test\n")
    current.write_text("nameserver 192.0.2.2\n")
    subprocess.run([shell, flags, script], cwd=tmp_path, check=True)
    assert current.read_text() == "nameserver 192.0.2.2\n"
    current.write_text("nameserver 127.0.0.1\n")
    subprocess.run([shell, flags, script], cwd=tmp_path, check=True)
    assert current.read_text() == saved.read_text()
