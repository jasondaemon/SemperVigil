"""Assemble scoped builder/orchestrator release contexts from verified Git bytes."""

from hashlib import sha256
from pathlib import Path
import re
import subprocess
import sys

APP = "src/sempervigil/"
RETRY = "ab774d38808e1f87d372e3eed8ac993d3d92c846"
FEED = "85132be591e373b693ab93fd661bbb98a4609d8a"
BUILDER = "30b6943518cd1cf162af9cd9589d06859d5cd197"
ORCHESTRATOR = "8e744ca6a5fae5c9bf3694a271e85a7c7e50545b"


def git(*args):
    return subprocess.check_output(["git", *args])


def require_digest(path, expected):
    if sha256(path.read_bytes()).hexdigest() != expected:
        raise SystemExit(f"Retained source hash mismatch: {path.name}")


def apply(context, diff):
    subprocess.run(["git", "apply", "--check"], input=diff, cwd=context, check=True)
    subprocess.run(["git", "apply"], input=diff, cwd=context, check=True)


def build_builder(context):
    worker_path = context / (APP + "worker.py")
    storage_path = context / (APP + "storage.py")
    worker_path.write_bytes(git("cat-file", "blob", "1ffb61ae4266f31a74663a48a2d16e3f2ae37412"))
    storage = storage_path.read_text()
    for column in ("a.title", "a.content_text", "a.summary_llm", "cve_id", "description_text"):
        before = f"{column} ILIKE"
        if storage.count(before) != 1:
            raise SystemExit(f"Unexpected retained search expression: {column}")
        storage = storage.replace(before, f"{column} LIKE")
    storage_path.write_text(storage)
    require_digest(worker_path, "2cf95e7e615cb747234b0c1f9c61601412d72eeae1819425f053f0c633173c31")
    require_digest(storage_path, "e200bcbcd06880e28361b77502df12bb3dc974a97d9d47b7adc3dd39c86bfba2")
    require_digest(context / "tools/hugo-build.sh", "5d4a0473b4126188125673cb0d54ad0e18213eefb3ecfde77bf6e84cb26acb4a")
    old = worker_path.read_text()
    new = git("show", f"{FEED}:{APP}worker.py").decode()
    constant = re.search(r"^_VERIFIED_ARTICLE_TAGS = .*\n\n\n", new, re.MULTILINE).group()
    for name in ("_serialize_feed_article_item", "_build_feed_day_payload"):
        marker = f"def {name}("
        start, replacement_start = old.index(marker), new.index(marker)
        end = old.index("\ndef ", start + len(marker))
        replacement_end = new.index("\ndef ", replacement_start + len(marker))
        replacement = new[replacement_start:replacement_end]
        if name == "_serialize_feed_article_item":
            # The retained builder has its own summary formatting and bullet limit.
            summary_start = replacement.index("    nist_family = None")
            summary_end = replacement.index("    article_id =")
            summary = old[old.index("    nist_family = None", start):old.index("    article_id =", start)]
            replacement = (
                constant + replacement[:summary_start] + summary + replacement[summary_end:]
            ).replace(" | summary_tags)", ")")
        old = old[:start] + replacement + old[end:]
    worker_path.write_text(old)
    for file in ("feed_inventory.py", "services/article_metadata_publication_read.py"):
        path = context / (APP + file)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(git("show", f"{FEED}:{APP}{file}"))


def build_orchestrator(context):
    require_digest(context / (APP + "worker.py"), "15b192eebdc31b987087ccaed6d317ed17ba1e560b810d453a9d3003c43d382d")
    require_digest(context / (APP + "storage.py"), "f99ff439f00e63d4dd71ecb06d0baec8398109d472f7affeb27bbab423277d63")
    diff = git("diff", RETRY + "^", RETRY, "--", APP + "storage.py")
    apply(context, diff)
    diff = git("diff", RETRY + "^", RETRY, "--", APP + "worker.py")
    header, *hunks = re.split(rb"(?=^@@ -)", diff, flags=re.MULTILINE)
    selected = [h for h in hunks if b"_maybe_enqueue_auto_catchup" in h.splitlines()[0]
                or b"    CONTEXT_AUTO_RETRY_HOLD," in h]
    # The orchestrator uses the SQL filter directly. It does not need the
    # worker-only front-door and hosted fallback checks or their import.
    selected = [h for h in selected if b"skip_held=True" in h]
    if len(selected) != 1:
        raise SystemExit("Expected exactly one catch-up hunk")
    apply(context, header + selected[0])


if __name__ == "__main__":
    kind, output = sys.argv[1:]
    revision, overlay = {
        "builder": (BUILDER, build_builder), "orchestrator": (ORCHESTRATOR, build_orchestrator),
    }[kind]
    root = Path(output).resolve()
    root.mkdir(parents=True, exist_ok=True)
    if any(root.iterdir()):
        raise SystemExit("Release source context must be empty")
    subprocess.run(["tar", "-x", "-C", root], input=git("archive", revision), check=True)
    overlay(root)
    for name in ("worker.py", "storage.py", "orchestrator.py", "feed_inventory.py"):
        path = root / (APP + name)
        if path.exists():
            compile(path.read_text(), str(path), "exec")
