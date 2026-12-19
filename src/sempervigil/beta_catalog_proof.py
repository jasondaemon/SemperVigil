"""Produce private evidence from the inputs accepted by an ordinary Publisher run."""

from datetime import date, timedelta
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import shutil
from tempfile import TemporaryDirectory
from urllib.parse import parse_qs, urlsplit

from bs4 import BeautifulSoup

from .beta_proof_report import verify_report


SLUG = re.compile(r"[a-z0-9]+(?:-[a-z0-9]+)*")
NOTICE = re.compile(r"[a-z]{2}-[a-f0-9]{24}")
HERO = re.compile(r"illustrations/([1-9][0-9]*)/hero\.webp")
PRISM = "prism-medical-products-2026-10-18"
PRISM_PACKET = "c446ee17e1ed0e5831bd96fd83499421c7b7839e803a2b304f072f211c347762"
PRISM_HERO = "4a4a809dc09aec95efa3839f779e2d355b8af472b1455e5c8efc8709ff0405ca"
LIMIT = 16 * 1024 * 1024
DATE_LABELS = {
    "ca": "Reported to the Attorney General",
    "de": "Consumer notice date",
    "vt": "Reported to the Attorney General",
    "wa": "Submitted to the Attorney General",
}


def _read(path):
    if path.is_symlink() or not path.is_file():
        raise ValueError(f"Missing or unsafe proof member: {path.name}")
    with path.open("rb") as stream:
        body = stream.read(LIMIT + 1)
    if not body or len(body) > LIMIT:
        raise ValueError(f"Invalid proof member size: {path.name}")
    return body


def _directory(path):
    if path.is_symlink() or not path.is_dir():
        raise ValueError(f"Missing or unsafe proof directory: {path.name}")
    return path


def _dump(value):
    return (json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")) + "\n").encode()


def _sha(body):
    return sha256(body).hexdigest()


def _write(path, data):
    with path.open("xb") as stream:
        stream.write(data)
        stream.flush()
        os.fsync(stream.fileno())


def _sync(directory):
    descriptor = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _image_digest(release, image, html):
    path, alt = "/" + image["url"].lstrip("/"), image["alt"]
    report = BeautifulSoup(html, "lxml")
    images = [(urlsplit(img.get("src", "")).path, img.get("alt"))
              for img in report.select("article[data-event-report] [data-event-body] img")]
    if images.count((path, alt)) != 1:
        raise ValueError("Accepted report artwork is absent from the rendered release")
    if match := HERO.fullmatch(path.lstrip("/")):
        directory = _directory(release.parent.parent / "shared" / "illustrations" / match[1])
        ready = directory / "ready.json"
        before = _read(ready)
        record = json.loads(before)
        body = _read(directory / "hero.webp")
        digest = _sha(body)
        if (record.get("status") != "ready" or record.get("sha256") != digest
                or record.get("bytes") != len(body) or _read(ready) != before):
            raise ValueError("Ready artwork does not match its existing receipt")
        return path, digest
    if path != f"/events-art/{PRISM}.webp":
        raise ValueError("Unrecognized legacy report artwork")
    digest = _sha(_read(_directory(release / "events-art") / Path(path).name))
    if digest != PRISM_HERO:
        raise ValueError("Legacy Prism artwork bytes differ from audited publication")
    return path, digest


def _matching_breaches(source, release):
    generated = _directory(_directory(source / "content" / "breach-reports") / "filings")
    public = _directory(_directory(release / "events") / "breach-data")
    expected = {path.stem: path for path in generated.glob("*.md") if NOTICE.fullmatch(path.stem)}
    actual = {path.stem: path for path in public.glob("*.json") if NOTICE.fullmatch(path.stem)}
    if expected.keys() != actual.keys():
        raise ValueError("Public breach inventory differs from accepted filing inputs")
    members = {}
    eligible = {}
    for slug, source_path in expected.items():
        filing = json.loads(_read(source_path))
        path = actual[slug]
        body = _read(path)
        report = json.loads(body)
        status = filing.get("summary_status")
        public_status = report.get("summaryStatus")
        if (filing.get("url") != f"/breach-reports/{slug}/"
                or any(report.get(public_key) != filing.get(source_key)
                       for public_key, source_key in (("title", "title"), ("authority", "authority"),
                                                       ("filingDate", "date"), ("filingURL", "filing_url"),
                                                       ("facts", "filing_facts"), ("documentStatus", "document_status")))
                or report.get("dateLabel") != DATE_LABELS.get(slug[:2], "Filing or notice date")
                or ("" if public_status is None else public_status) != ("" if status is None else status)
                or report.get("summary", "") != (filing.get("summary", "") if status == "ready" else "")):
            raise ValueError("Public breach records differ from accepted filing inputs")
        if status == "ready" and filing.get("summary", "").strip():
            eligible[slug] = (filing["title"], filing["date"])
        members["release/" + path.relative_to(release).as_posix()] = _sha(body)
    index_bytes = _read(release / "events/index.html")
    index = BeautifulSoup(index_bytes, "lxml")
    observed = {}
    for anchor in index.select("a[data-breach-id]"):
        slug = anchor["data-breach-id"]
        url = urlsplit(anchor.get("href", ""))
        same_origin = (not url.scheme and not url.netloc) or (
            url.scheme == "https" and url.netloc == "cybernews.jasondaemon.net"
        )
        if (slug in observed or not same_origin or url.path != "/events/" or url.fragment
                or parse_qs(url.query) != {"breach": [slug]}):
            raise ValueError("Public Events contains an invalid breach reader identity")
        row = anchor.find_parent("li")
        date = row.select_one("time") if row else None
        observed[slug] = (" ".join(anchor.get_text().split()), date.get("datetime") if date else None)
    if observed != eligible:
        raise ValueError("Public Events breach reader rows differ from eligible filings")
    members["release/events/index.html"] = _sha(index_bytes)
    return members


def _feed_snapshot(source, release, digests):
    roots = (release.parent.parent / "shared/feed", source / "static/feed")

    def member(name, expected):
        for root in roots:
            path = root / name
            if path.exists() or path.is_symlink():
                data = _read(path)
                if _sha(data) == expected:
                    return data
                break
        raise ValueError(f"Public feed bytes differ from the rendered release: {name}")

    index = member("index.json", digests["index"])
    index_data = json.loads(index)
    latest = date.fromisoformat(index_data["latest_day"])
    day = latest.isoformat()
    if day != index_data["latest_day"] or day not in index_data["days"]:
        raise ValueError("Rendered feed index has no valid latest edition")
    days = (day, (latest - timedelta(days=1)).isoformat())
    return {"index.json": index, **{f"days/{day}.json": member(f"days/{day}.json", digests["days"][day])
                                   for day in days if day in index_data["days"]}}


def capture(source, release, private, accepted, approved_legacy_digest=PRISM_PACKET):
    """Capture bytes from the already-validated activation loop, before switch."""
    root = private / "beta-catalog-proofs"
    root.mkdir(mode=0o700, exist_ok=True)
    _directory(root)
    if root.stat().st_mode & 0o077:
        raise ValueError("Beta proof directory must be private")
    target = root / f"{release.name}.pending"
    if target.exists() or target.is_symlink():
        raise ValueError("A proof capture already exists for this generation")
    build = _read(release / ".buildinfo.json")
    files = {"release/.buildinfo.json": _sha(build)}
    if json.loads(build).get("release") != release.name:
        raise ValueError("Invalid Publisher build marker")
    sections_bytes = _read(release / "edition-sections.json")
    files["release/edition-sections.json"] = _sha(sections_bytes)
    sections = json.loads(sections_bytes)
    feed = _feed_snapshot(source, release, sections["feedInputs"]) if "feedInputs" in sections else {}
    rows = {row["url"]: row for key in ("events", "editorials") for row in sections[key]}
    packets = {}
    inventory = {}
    artwork = {}
    legacy = {}
    for slug, (body, packet, html_sha) in accepted.items():
        report, metadata = packet["report"], packet["release"]
        section = report.get("publication_section") or "events"
        if (not metadata.get("first_published_at") or metadata.get("lead_on_activation")
                or metadata["revision_sha"] is None):
            raise ValueError("Report ordering must be settled before private proof capture")
        html_path = f"{section}/{slug}/index.html"
        html = _read(release / html_path)
        if _sha(html) != html_sha:
            raise ValueError("Rendered report changed after activation validation")
        verify_report(html, report, report["public_byline"] if section == "editorial" else "SemperVigil Events")
        files[f"release/{html_path}"] = html_sha
        packets[slug] = body
        inventory[slug] = metadata["revision_sha"]
        path, digest = _image_digest(release, packet["image"], html)
        artwork[path] = digest
        row = rows.pop(f"/{section}/{slug}/", None)
        if row and (row["title"], row["summary"], row["image"]) != (
                report["title"], report["summary"]["text"], packet["image"]):
            raise ValueError("Section row differs from accepted report")
    if rows.keys() == {f"/events/{PRISM}/"}:
        row = rows.pop(f"/events/{PRISM}/")
        body = _read(source / "assets" / "editorial-events" / "prism.json")
        if _sha(body) != approved_legacy_digest:
            raise ValueError("Legacy Prism packet does not match the audited public projection")
        packet = json.loads(body)
        report = packet["report"]
        if (row["title"], row["summary"], row["image"]) != (
                report["title"], report["summary"]["text"], packet["image"]):
            raise ValueError("Legacy Prism row differs from audited projection")
        html = _read(release / "events" / PRISM / "index.html")
        verify_report(html, report, "SemperVigil Events")
        path, digest = _image_digest(release, row["image"], html)
        artwork[path] = digest
        packets["prism"] = body
        legacy[PRISM] = "prism"
    if rows:
        raise ValueError("Section catalog contains an uncovered report")
    for section in ("events", "editorial"):
        # The extractor verifies completeness of revision-marked public pages.
        for path in _directory(release / section).glob("*/index.html"):
            if SLUG.fullmatch(path.parent.name):
                _directory(path.parent)
                member = "release/" + path.relative_to(release).as_posix()
                digest = _sha(_read(path))
                if files.setdefault(member, digest) != digest:
                    raise ValueError("Report changed during proof capture")
    files.update(_matching_breaches(source, release))

    with TemporaryDirectory(dir=root, prefix=".capture-") as temporary:
        stage = Path(temporary) / "capture"
        stage.mkdir(mode=0o700)
        (stage / "packets").mkdir(mode=0o700)
        for slug, body in packets.items():
            member = f"packets/{slug}.json"
            _write(stage / member, body)
            files[member] = _sha(body)
        for name, body in feed.items():
            member = "feed/" + name
            path = stage / member
            path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            _write(path, body)
            files[member] = _sha(body)
        for member, value in (("served-inventory", inventory), ("legacy-map", legacy)):
            if value or member == "served-inventory":
                body = _dump(value)
                _write(stage / member, body)
                files[member] = _sha(body)
        _write(stage / "candidate.json", _dump(
            {"version": 1, "generation": release.name, "files": files, "artwork": artwork}))
        _sync(stage / "packets")
        if feed:
            if (stage / "feed/days").is_dir():
                _sync(stage / "feed/days")
            _sync(stage / "feed")
        _sync(stage)
        stage.rename(target)
        _sync(root)


def finalize(current, receipt, private, generation):
    """Publish private proof only after the existing settlement has succeeded."""
    if not re.fullmatch(r"\d{14}", generation):
        raise ValueError("Invalid beta proof generation")
    target = f"releases/{generation}"
    root = _directory(private / "beta-catalog-proofs")
    pending = _directory(root / f"{generation}.pending")
    final = root / generation
    receipt_bytes = _read(receipt)
    if (os.readlink(current) != target or receipt_bytes != (target + "\n").encode()
            or not (current.parent / target / "index.html").is_file() or final.exists() or final.is_symlink()):
        raise ValueError("Beta proof cannot be finalized for an unsettled generation")
    proof = json.loads(_read(pending / "candidate.json"))
    if proof.get("generation") != generation:
        raise ValueError("Private proof generation changed")
    release = current.parent / target
    for member, expected in proof["files"].items():
        path = release / member.removeprefix("release/") if member.startswith("release/") else pending / member
        if _sha(_read(path)) != expected:
            raise ValueError("Accepted proof member changed before settlement")
    proof["files"]["receipt"] = _sha(receipt_bytes)
    _write(pending / "receipt", receipt_bytes)
    body = _dump(proof)
    _write(pending / "proof.json", body)
    _sync(pending)
    pending.rename(final)
    _sync(root)
    # The existing build lock excludes capture and extraction here. Once a newer
    # proof is finalized, an older pending directory cannot satisfy settlement.
    complete = sorted((p for p in root.iterdir() if re.fullmatch(r"\d{14}", p.name)
                       and p.name <= generation and p.is_dir() and not p.is_symlink()), reverse=True)
    for prior in complete[2:]:
        shutil.rmtree(prior, ignore_errors=True)
    for prior in root.glob("*.pending"):
        if (re.fullmatch(r"\d{14}\.pending", prior.name) and prior.stem < generation
                and prior.is_dir() and not prior.is_symlink()):
            shutil.rmtree(prior, ignore_errors=True)
    return _sha(body)


if __name__ == "__main__":
    import sys

    current, receipt, private, generation = sys.argv[1:]
    digest = finalize(Path(current), Path(receipt), Path(private), generation)
    print(f"Private beta catalog proof: generation={generation} sha256={digest}")
