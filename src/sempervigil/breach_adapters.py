"""Bounded parsers for the four reviewed public breach notice endpoints."""
from __future__ import annotations

from collections import Counter
import csv
from dataclasses import dataclass, field
from datetime import date, datetime
import hashlib
import io
import json
import re
from urllib.parse import urlencode, urljoin, urlsplit

from bs4 import BeautifulSoup

CA_LIST = "https://www.oag.ca.gov/privacy/databreach/list"
CA_CSV = CA_LIST + "-export"
VT_LIST = "https://ago.vermont.gov/categories/security-breach-notices"
DE_API = "https://data.delaware.gov/resource/dir6-wx8v.json"
WA_API = "https://data.wa.gov/resource/sb4j-ca4h.json"
SOURCE_IDS = ("ca", "de", "wa", "vt")
PARSER_VERSION = "1"
CA_HEADERS = ("Organization Name", "Date(s) of Breach", "Reported Date")
CA_CSV_HEADERS = ("Organization Name", "Date(s) of Breach  (if known)", "Reported Date")
VT_HEADERS = (
    "Date Reported to AGO", "Reporting Organization Name", "Reporting Organization Type",
    "Number of VT Residents Affected", "Categories of Data Breached",
)


class SourceFormatError(ValueError):
    """Source data did not satisfy the reviewed contract."""


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def version_hash(value):
    return sha256(json.dumps(value, sort_keys=True, ensure_ascii=True, allow_nan=False).encode())


@dataclass
class Notice:
    key: str
    organization: str
    organization_role: str
    detail_url: str
    reported_date: str | None
    date_kind: str
    raw_fields: dict
    facts: list
    response_url: str
    response_sha256: str
    source_locator: str
    document_urls: list[str] = field(default_factory=list)
    provenance: dict = field(default_factory=dict)


def _date(raw):
    if not isinstance(raw, str):
        return None
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}(?:T[\d:.]+)?", raw):
        try:
            return date.fromisoformat(raw[:10]).isoformat()
        except ValueError:
            return None
    for pattern in ("%m/%d/%Y", "%m-%d-%Y"):
        try:
            return datetime.strptime(raw, pattern).date().isoformat()
        except ValueError:
            continue
    return None


def _count(raw):
    if not isinstance(raw, (str, int)) or isinstance(raw, bool):
        return None
    value = str(raw).strip()
    if re.fullmatch(r"(?:[0-9]{1,12}|[0-9]{1,3}(?:,[0-9]{3}){1,3})", value):
        return int(value.replace(",", ""))
    return None


def _fact(raw, key, name, transform=None, scope=None):
    value = raw.get(key)
    fact = {"field": name, "value": transform(value) if transform else value,
            "raw": value, "locator": key}
    if scope:
        fact["scope"] = scope
    return fact


def _table_rows(body, headers):
    soup = BeautifulSoup(body, "html.parser")
    for table in soup.find_all("table"):
        rows = table.find_all("tr")
        if rows and tuple(td.get_text(strip=True) for td in rows[0].find_all("th")) == headers:
            for index, row in enumerate(rows[1:], 1):
                cells = row.find_all("td", recursive=False)
                if len(cells) != len(headers):
                    raise SourceFormatError("Unexpected table row shape")
                yield index, cells
            return
    raise SourceFormatError("Reviewed table headers not found")


def _rows(response, headers):
    for index, cells in _table_rows(response.body, headers):
        yield index, cells, dict(zip(headers, (cell.get_text().strip() for cell in cells)))


def _organization(value):
    if not isinstance(value, str) or not value.strip() or len(value) > 1000:
        raise SourceFormatError("Missing or oversized organization")
    return value.strip()


def _provenance(response):
    return {"url": response.url, "sha256": response.digest,
            "etag": response.etag, "last_modified": response.last_modified}


def _ca_key(values):
    return tuple(re.sub(r"\s+", "", value) if i == 1 else " ".join(value.split()).casefold()
                 for i, value in enumerate(values))


def california(fetch, limit):
    csv_response = fetch(CA_CSV, "csv")
    html = fetch(CA_LIST, "html")
    reader = csv.reader(io.StringIO(csv_response.body.decode("utf-8-sig")), strict=True)
    if tuple(next(reader, ())) != CA_CSV_HEADERS:
        raise SourceFormatError("Unexpected California CSV headers")
    index_by_fields = {}
    for line, fields in enumerate(reader, 2):
        if len(fields) != len(CA_CSV_HEADERS):
            raise SourceFormatError("Unexpected California CSV row shape")
        key = _ca_key(fields)
        index_by_fields.setdefault(key, []).append((line, dict(zip(CA_CSV_HEADERS, fields))))
    notices = []
    for index, cells, raw in _rows(html, CA_HEADERS):
        if len(notices) >= limit:
            break
        links = cells[0].select("a[href]")
        if len(links) != 1:
            raise SourceFormatError("Missing California detail link")
        detail_url = urljoin(html.url, links[0]["href"])
        match = re.fullmatch(r"/ecrime/databreach/reports/(sb24-\d+)", urlsplit(detail_url).path)
        if match is None:
            raise SourceFormatError("Unexpected California detail path")
        csv_matches = index_by_fields.get(_ca_key(raw.values()), ())
        if len(csv_matches) != 1:
            raise SourceFormatError("California HTML/CSV row match is missing or ambiguous")
        csv_line, csv_raw = csv_matches[0]
        date_key = CA_HEADERS[2]
        reported = _date(raw[date_key])
        if reported is None:
            raise SourceFormatError("Invalid California reported date")
        facts = [
            _fact(raw, date_key, "reported_to_authority", _date),
            _fact(raw, CA_HEADERS[1], "incident_listed_dates",
                  lambda value: [day for part in value.split(",") if (day := _date(part.strip()))]),
        ]
        notices.append(Notice(
            match[1], _organization(raw[CA_HEADERS[0]]), "notifier", detail_url, reported,
            "reported_to_authority", {"listing": raw, "csv": csv_raw}, facts,
            html.url, html.digest, f"table row {index}", provenance={
                "csv": {**_provenance(csv_response), "row": csv_line},
                "listing": _provenance(html),
            },
        ))
    return notices


def california_detail(notice, fetch):
    detail = fetch(notice.detail_url, "html")
    soup = BeautifulSoup(detail.body, "html.parser")
    region = soup.select_one(".field-name-field-sb24-attachment")
    if region is None:
        raise SourceFormatError("California sample notice field missing")
    links = [{"label": a.get_text(strip=True), "url": urljoin(detail.url, a["href"])}
             for a in region.select("a[href]")]
    if not 1 <= len(links) <= 3:
        raise SourceFormatError("California attachment count outside DEV bounds")
    notice.raw_fields["detail"] = {"attachment_links": links}
    notice.provenance["detail"] = _provenance(detail)
    notice.document_urls = list(dict.fromkeys(link["url"] for link in links))


def socrata(source, fetch, limit):
    de = source == "de"
    endpoint = DE_API if de else WA_API
    date_key, id_key, name_key = (
        ("date_of_notice", "record_id", "company_name") if de
        else ("datesubmitted", "id", "name")
    )
    kind = "consumer_notice_date" if de else "submitted_to_authority"
    query = {"$limit": limit, "$where": f"{date_key} is not null",
             "$order": f"{date_key} DESC, " + (":id DESC" if de else "id DESC")}
    if de:
        query["$select"] = "*,:id as record_id"
    response = fetch(endpoint + "?" + urlencode(query), "json")
    rows = json.loads(response.body)
    if not isinstance(rows, list) or not 1 <= len(rows) <= limit:
        raise SourceFormatError("Unexpected Socrata row count")
    notices = []
    for row in rows:
        if not isinstance(row, dict):
            raise SourceFormatError("Unexpected Socrata row type")
        key = row.get(id_key)
        key_pattern = r"row-[a-z0-9.~_-]{3,80}" if de else r"[0-9]{1,20}"
        if not isinstance(key, str) or not re.fullmatch(key_pattern, key):
            raise SourceFormatError("Missing or unexpected Socrata record identifier")
        reported = _date(row.get(date_key))
        if reported is None:
            raise SourceFormatError("Invalid Socrata notice/receipt date")
        facts = [_fact(row, date_key, kind, _date)]
        if de:
            facts += [
                _fact(row, "date_of_breach", "incident_listed_date", _date),
                _fact(row, "breach_discovered", "discovery_date", _date),
                _fact(row, "de_residents_affected", "affected_count", _count, "DE residents"),
                _fact(row, "total_affected", "affected_count", _count, "reported total"),
                _fact(row, "information_breached", "information_breached"),
            ]
        else:
            facts += [
                _fact(row, "dateaware", "awareness_date", _date),
                _fact(row, "datestart", "incident_start_date", _date),
                _fact(row, "dateend", "incident_end_date", _date),
                _fact(row, "washingtoniansaffected", "affected_count", _count, "WA residents"),
                _fact(row, "washingtoniansaffectedrange", "affected_range", scope="WA residents"),
            ]
        link = row.get("sample_of_notice") if de else None
        if link is not None and (not isinstance(link, dict) or not isinstance(link.get("url"), str)):
            raise SourceFormatError("Unexpected Delaware sample notice link shape")
        detail_query = {"$where": f":id = '{key}'" if de else f"id = {key}", "$limit": 1}
        notices.append(Notice(
            key, _organization(row.get(name_key)), "listed_company" if de else "listed_organization",
            endpoint + "?" + urlencode(detail_query), reported, kind, row, facts,
            response.url, response.digest, f"{id_key}={key}", [link["url"]] if link else [],
            provenance={"listing": _provenance(response)},
        ))
    return notices


def _vermont_date(raw):
    # The authority table contains occasional duplicated date delimiters.
    return _date(re.sub(r"-{2,}", "-", raw))


def vermont(fetch, limit):
    response = fetch(VT_LIST, "html")
    notices = []
    for index, _, raw in _rows(response, VT_HEADERS):
        reported = _vermont_date(raw[VT_HEADERS[0]])
        if reported is None:
            raise SourceFormatError("Invalid Vermont reported date")
        organization = _organization(raw[VT_HEADERS[1]])
        key = version_hash([reported, " ".join(organization.casefold().split())])
        facts = [
            _fact(raw, VT_HEADERS[0], "reported_to_authority", _vermont_date),
            _fact(raw, VT_HEADERS[3], "affected_count", _count, "VT residents"),
            _fact(raw, VT_HEADERS[2], "reporting_organization_type"),
            _fact(raw, VT_HEADERS[4], "information_breached"),
        ]
        notices.append(Notice(
            key, organization, "reporting_organization", response.url, reported,
            "reported_to_authority", raw, facts, response.url, response.digest, f"table row {index}",
            provenance={"identity": "reported date and normalized reporting organization",
                        "listing": _provenance(response)},
        ))
    duplicates = {key for key, count in Counter(n.key for n in notices).items() if count > 1}
    # This table has no record IDs. Ambiguous identities require source review.
    selected = sorted(notices, key=lambda n: (n.reported_date, n.key), reverse=True)[:limit]
    if any(n.key in duplicates for n in selected):
        raise SourceFormatError("Ambiguous Vermont date and reporting organization identity")
    return selected


def collect(source, fetch, limit):
    if source == "ca":
        notices = california(fetch, limit)
    elif source == "vt":
        notices = vermont(fetch, limit)
    elif source in ("de", "wa"):
        notices = socrata(source, fetch, limit)
    else:
        raise ValueError("Unknown breach source")
    if not notices or len({n.key for n in notices}) != len(notices):
        raise SourceFormatError("Empty listing or duplicate authority record key")
    return notices
