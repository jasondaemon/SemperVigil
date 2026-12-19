"""Check the rendered public report against the exact reviewed source fields."""

from datetime import date

from bs4 import BeautifulSoup


def _text(node):
    return " ".join(node.get_text().split()) if node else ""


def _direct_text(node):
    return " ".join("".join(node.find_all(string=True, recursive=False)).split())


def _refs(node):
    return [a.get("href") for a in node.find_all("a", recursive=False)] if node else []


def _expected_refs(record):
    return [f"#event-source-{index}" for index in (record.get("citations") or [])]


def _passages(nodes, expected):
    return [(_direct_text(node), _refs(node)) for node in nodes] == [
        (" ".join(item["text"].split()), _expected_refs(item)) for item in expected]


def _visible_dates(row):
    dates = [date.fromisoformat(row[key]) for key in ("start", "end") if row.get(key)]
    return [(stamp.isoformat(), f"{stamp:%b} {stamp.day}, {stamp.year}") for stamp in dates]


def verify_report(html, report, byline):
    article = BeautifulSoup(html, "lxml").select_one("article[data-event-report]")
    if not article or _text(article.select_one(".editorial-headline")) != " ".join(report["title"].split()):
        raise ValueError("Rendered report title differs from reviewed projection")
    if _text(article.select_one("[data-event-attribution]")) != byline:
        raise ValueError("Rendered report attribution differs from reviewed projection")
    body = article.select_one("[data-event-body]")
    if not body or not _passages(body.select(".editorial-deck > p"), [report["summary"]]):
        raise ValueError("Rendered report summary differs from reviewed projection")

    timeline = body.select(".event-timeline > li")
    ordered = sorted(report.get("timeline") or [], key=lambda row: row["start"])
    observed = [([(stamp.get("datetime"), _text(stamp)) for stamp in item.select("time")],
                 _text(item.h4), item.find_all("p", recursive=False)) for item in timeline]
    if len(observed) != len(ordered) or any(
            dates != _visible_dates(row)
            or label != " ".join(row["label"].split()) or not _passages(paragraphs, [row])
            for (dates, label, paragraphs), row in zip(observed, ordered)):
        raise ValueError("Rendered report timeline differs from reviewed projection")

    charts = body.select("figure.event-comparison")
    if len(charts) != len(report.get("charts") or []):
        raise ValueError("Rendered report chart count differs from reviewed projection")
    for chart, expected in zip(charts, report.get("charts") or []):
        if (_text(chart.select_one("figcaption > h3")) != " ".join(expected["title"].split())
                or _text(chart.select_one("figcaption > p")) != " ".join(expected["caption"].split())):
            raise ValueError("Rendered report chart label differs from reviewed projection")
        observed = [(_text(row.strong), _direct_text(row), _refs(row),
                     (row.find("meter") or {}).get("value"))
                    for row in chart.select("ul > li")]
        wanted = [(" ".join(row["label"].split()), f'{row["value"]:,} {expected["unit"]}'.strip(),
                   _expected_refs(row), str(row["value"])) for row in expected["values"]]
        if observed != wanted:
            raise ValueError("Rendered report chart values or citations differ from reviewed projection")

    prose = []
    sources = None
    technical = None
    for section in body.find_all("section", recursive=False):
        heading = _text(section.find("h3", recursive=False))
        if section.select_one(".event-timeline"):
            continue
        if heading == "Sources" and sources is None:
            sources = section
        elif heading == "Technical Analysis" and technical is None:
            technical = section
        else:
            prose.append((heading, section.find_all("p", recursive=False)))
    expected = report.get("sections") or []
    if len(prose) != len(expected) or any(
            heading != " ".join(row["heading"].split()) or not _passages(paragraphs, row["paragraphs"])
            for (heading, paragraphs), row in zip(prose, expected)):
        raise ValueError("Rendered report sections differ from reviewed projection")

    analysis = report.get("technical_analysis")
    if bool(technical) != bool(analysis):
        raise ValueError("Rendered technical analysis differs from reviewed projection")
    if analysis:
        techniques = technical.select("ul > li")
        expected = analysis.get("techniques") or []
        if (not _passages(technical.find_all("p", recursive=False), analysis.get("findings") or [])
                or len(techniques) != len(expected)):
            raise ValueError("Rendered technical evidence differs from reviewed projection")
        for node, row in zip(techniques, expected):
            link = node.find("a", recursive=False)
            target = row["attack_id"].replace(".", "/")
            if (not link or link.get("href") != f"https://attack.mitre.org/techniques/{target}/"
                    or _text(link) != f'{row["attack_id"]} · {row["name"]}'
                    or _direct_text(node) != f'({row["confidence"]})'
                    or not _passages(node.find_all("p", recursive=False), [row["evidence"]])):
                raise ValueError("Rendered technique evidence differs from reviewed projection")

    observed = [(item.get("id"), (item.a or {}).get("href"), _text(item.a))
                for item in sources.select("ol > li")] if sources else []
    expected = [(f"event-source-{index}", item["url"], " ".join(item["title"].split()))
                for index, item in enumerate(report.get("sources") or [], 1)]
    if observed != expected or any(
            anchor["href"][1:] not in {item[0] for item in expected}
            for anchor in body.select('a[href^="#event-source-"]')):
        raise ValueError("Rendered report sources or citation targets differ from reviewed projection")
