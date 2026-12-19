"""Project retained public filing facts into ordinary Hugo Breach Reports."""

from datetime import date
from hashlib import sha256
import json
import logging
import os
import re
from urllib.parse import urlsplit

from .utils import atomic_write_json


AUTHORITIES = {
    "ca": ("California Department of Justice", {"oag.ca.gov", "www.oag.ca.gov"}),
    "de": ("Delaware Department of Justice", {"data.delaware.gov"}),
    "vt": ("Vermont Attorney General", {"ago.vermont.gov"}),
    "wa": ("Washington Attorney General", {"data.wa.gov", "www.atg.wa.gov"}),
}
DATE_FACTS = {
    "incident_listed_dates": "Incident dates listed",
    "incident_listed_date": "Incident date listed",
    "incident_start_date": "Incident start",
    "incident_end_date": "Incident end",
    "discovery_date": "Discovery date",
    "awareness_date": "Awareness date",
}
COUNT_SCOPES = {"DE residents", "WA residents", "VT residents", "reported total"}
DOCUMENT_STATES = {
    "text_ready": "Filing text available",
    "partial_text": "Filing text is partial",
    "text_truncated": "Filing text is truncated",
    "ocr_needed": "Filing text awaits OCR",
    "not_applicable": "Public register entry",
    "unsupported": "Filing text format unavailable",
    "extract_failed": "Filing text unavailable",
    "fetch_failed": "Filing document could not be retrieved",
    "retention_limit": "Filing document exceeded the retention limit",
}
GENERATED_NAME = re.compile(r"[a-z]{2}-[a-f0-9]{24}\.md")


def enabled():
    return os.getenv("SV_BREACH_REPORTS_ENABLED") == "1" and os.getenv("SV_ENV") in {"dev", "prod"}


def _date(value):
    try:
        return date.fromisoformat(value).isoformat()
    except (TypeError, ValueError):
        return None


def _public_report(row):
    source, key, organization, url, filed, facts, status = row
    authority, hosts = AUTHORITIES[source]
    parts = urlsplit(url)
    if parts.scheme != "https" or parts.netloc not in hosts or not filed:
        raise ValueError("Breach Report requires a dated official filing")
    name = " ".join(organization.split())
    if not name or len(name) > 250 or any(ord(char) < 32 for char in name):
        raise ValueError("Breach Report has an invalid organization name")
    slug = f"{source}-{sha256(key.encode()).hexdigest()[:24]}"
    details = []
    for fact in facts:
        field, value = fact.get("field"), fact.get("value")
        if field in DATE_FACTS:
            values = value if isinstance(value, list) else [value]
            dates = sorted({day for item in values if (day := _date(item))})
            if dates:
                details.append({"label": DATE_FACTS[field], "value": ", ".join(dates)})
        elif field == "affected_count" and type(value) is int and value >= 0 and fact.get("scope") in COUNT_SCOPES:
            details.append({"label": f"Affected count ({fact['scope']})", "value": f"{value:,}"})
    return {
        "title": name,
        "date": filed.isoformat(),
        "url": f"/breach-reports/{slug}/",
        "type": "breach-reports",
        "authority": authority,
        "filing_url": url,
        "summary": f"{authority} lists a breach notice for {name} dated {filed.isoformat()}.",
        "filing_facts": details,
        "document_status": DOCUMENT_STATES.get(status, "Filing text availability unverified"),
    }


def narrative_evidence(report):
    """Give the summary stage only the exact facts allowed on the public page."""
    return {
        "authority": report["authority"],
        "organization": report["title"],
        "filing_date": report["date"],
        "facts": [{"id": i, **fact} for i, fact in enumerate(report["filing_facts"], 1)],
    }


def render_narrative(report, selection):
    """Render a model's ordered fact selections without accepting new claims."""
    if not isinstance(selection, dict) or set(selection) != {"fact_ids"}:
        raise ValueError("Invalid Breach Report summary result")
    ids = selection["fact_ids"]
    facts = report["filing_facts"]
    if (not isinstance(ids, list) or not 1 <= len(ids) <= 3
            or any(type(i) is not int or not 1 <= i <= len(facts) for i in ids)
            or len(ids) != len(set(ids))):
        raise ValueError("Breach Report summary contains unsupported or repeated facts")
    sentences = [report["summary"]]
    for fact_id in ids:
        fact = facts[fact_id - 1]
        label, value = fact["label"], fact["value"]
        if label.startswith("Affected count ("):
            scope = label.removeprefix("Affected count (").removesuffix(")")
            if scope == "reported total":
                sentences.append(f"The filing lists {value} affected people in total.")
            else:
                sentences.append(f"The filing lists {value} affected {scope}.")
        else:
            sentences.append(f"The filing lists {value} for {label.lower()}.")
    return " ".join(sentences)


def prepare_site(conn, source):
    """Run under the existing Hugo source lock; retain stable authority-key URLs."""
    from . import breach_summary
    from .services.inference_config import get_current

    summary_enabled = breach_summary.enabled()
    revision = get_current(conn, breach_summary.STAGE)["revision_id"] if summary_enabled else None
    rows = conn.execute("""SELECT source_id,authority_record_key,organization,detail_url,reported_date,facts,extraction_status,id
                           FROM breach_notices WHERE source_id=ANY(%s) AND reported_date IS NOT NULL
                           ORDER BY source_id,authority_record_key""", (list(AUTHORITIES),)).fetchall()
    directory = source / "content" / "breach-reports" / "filings"
    directory.mkdir(parents=True, exist_ok=True)
    if directory.is_symlink() or directory.parent.is_symlink():
        raise ValueError("Invalid Breach Report source directory")
    generated = set()
    for row in rows:
        try:
            report = _public_report(row[:7])
        except ValueError:
            logging.getLogger(__name__).warning("Skipped invalid public breach filing from %s", row[0])
            continue
        if summary_enabled:
            result = breach_summary.read(conn, row[7], revision, expected_report=report)
            report["summary_status"] = result["status"]
            if result["summary"]:
                report["summary"] = result["summary"]
                from .content_topics import saved_topics

                topics = saved_topics(conn, "breach", report["url"].split("/")[-2],
                                     report["title"], result["summary"])
                if topics is not None:
                    report["topics"] = topics
        name = report["url"].split("/")[-2]
        path = directory / f"{name}.md"
        if not GENERATED_NAME.fullmatch(path.name):
            raise ValueError("Invalid Breach Report slug")
        generated.add(path)
        if path.is_symlink():
            raise ValueError("Invalid Breach Report source path")
        if not path.exists() or json.loads(path.read_bytes()) != report:
            atomic_write_json(path, report)
    for path in directory.iterdir():
        if GENERATED_NAME.fullmatch(path.name) and path not in generated and not path.is_symlink():
            path.unlink()
