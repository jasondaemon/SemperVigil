"""Render the reviewed Events vertical slice as a private, static preview."""

from datetime import date
import argparse
from hashlib import sha256
from html import escape
import json
import os
from pathlib import Path
from typing import Literal
from urllib.parse import urlsplit

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator


class PreviewRecord(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)


class Citation(PreviewRecord):
    title: str = Field(min_length=1, max_length=300)
    url: str = Field(max_length=2048)

    @field_validator("url")
    @classmethod
    def safe_link(cls, value):
        url = urlsplit(value)
        if (url.scheme != "https" or not url.hostname or url.username is not None
                or any(ord(char) <= 32 or char == "\\" for char in value)):
            raise ValueError("cite a direct HTTPS source")
        return value


class Paragraph(PreviewRecord):
    text: str = Field(min_length=1)
    citations: list[int] = Field(min_length=1)


class Section(PreviewRecord):
    heading: str = Field(min_length=1)
    paragraphs: list[Paragraph] = Field(min_length=1)


class Technique(PreviewRecord):
    attack_id: str = Field(pattern=r"^T[0-9]{4}(?:\.[0-9]{3})?$")
    name: str = Field(min_length=1, max_length=140)
    confidence: Literal["Documented", "Reasoned inference"]
    evidence: Paragraph


class TechnicalAnalysis(PreviewRecord):
    findings: list[Paragraph] = Field(min_length=1)
    techniques: list[Technique] = Field(default_factory=list)


class Milestone(Paragraph):
    start: date
    end: date | None = None
    label: str = Field(min_length=1)

    @model_validator(mode="after")
    def ordered_dates(self):
        if self.end and self.end < self.start:
            raise ValueError("timeline end precedes start")
        return self


class ChartValue(PreviewRecord):
    label: str = Field(min_length=1)
    value: int = Field(ge=0, strict=True)
    citations: list[int] = Field(min_length=1)


class ComparisonChart(PreviewRecord):
    title: str = Field(min_length=1)
    unit: str = Field(min_length=1)
    caption: str = Field(min_length=1)
    values: list[ChartValue] = Field(min_length=2)


class EventDraft(PreviewRecord):
    title: str = Field(min_length=1)
    public_byline: str | None = Field(default=None, min_length=1, max_length=160)
    publication_section: Literal["editorial"] | None = None
    summary: Paragraph
    sections: list[Section] = Field(min_length=1)
    sources: list[Citation] = Field(min_length=1)
    technical_analysis: TechnicalAnalysis | None = None
    timeline: list[Milestone] | None = None
    charts: list[ComparisonChart] | None = None

    @model_validator(mode="after")
    def citations_exist(self):
        if self.publication_section == "editorial" and not self.public_byline:
            raise ValueError("Editorial requires a public byline")
        paragraphs = [self.summary, *(p for s in self.sections for p in s.paragraphs)]
        if self.technical_analysis:
            paragraphs.extend(self.technical_analysis.findings)
            paragraphs.extend(t.evidence for t in self.technical_analysis.techniques)
        visual_evidence = [*(self.timeline or []), *(v for c in self.charts or [] for v in c.values)]
        if any(not 1 <= n <= len(self.sources) for item in [*paragraphs, *visual_evidence] for n in item.citations):
            raise ValueError("citation is outside the source list")
        return self


class BreachReport(Citation):
    authority: str = Field(min_length=1, max_length=240)
    published: date
    summary: str = Field(min_length=1, max_length=700)


def _digest(value) -> str:
    encoded = json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode()
    return sha256(encoded).hexdigest()


def draft_digest(draft: EventDraft) -> str:
    return _digest(draft.model_dump(mode="json", exclude_none=True))


def _recent(breaches):
    return sorted(breaches, key=lambda b: b.published, reverse=True)[:10]


def sidebar_digest(breaches: list[BreachReport]) -> str:
    return _digest([record.model_dump(mode="json") for record in _recent(breaches)])


def render_preview(draft: EventDraft, breaches: list[BreachReport], *, reviewed_digest: str,
                   reviewed_sidebar_digest: str) -> str:
    """Render only text matching both operator-supplied review pins."""
    if reviewed_digest != draft_digest(draft):
        raise ValueError("review no longer matches this draft")
    if reviewed_sidebar_digest != sidebar_digest(breaches):
        raise ValueError("review no longer matches the Breach Reports sidebar")

    def references(numbers):
        return " ".join(f'<a href="#source-{n}" aria-label="Source {n}">[{n}]</a>'
                        for n in dict.fromkeys(numbers))

    def paragraph(prose):
        return f'<p>{escape(prose.text)} {references(prose.citations)}</p>'

    def time_label(day):
        return f'<time datetime="{day}">{day:%b} {day.day}, {day.year}</time>'

    timeline = ""
    if draft.timeline:
        milestones = []
        for point in sorted(draft.timeline, key=lambda p: p.start):
            period = time_label(point.start)
            if point.end and point.end != point.start:
                period += " – " + time_label(point.end)
            milestones.append(f'<li><div class="timeline-date">{period}</div>'
                              f'<h3>{escape(point.label)}</h3>{paragraph(point)}</li>')
        timeline = '<section><h2>Event timeline</h2><ol class="timeline">' + "".join(milestones) + '</ol></section>'

    charts = []
    for chart in draft.charts or []:
        maximum = max(point.value for point in chart.values) or 1
        rows = "".join(f'<li><div><strong>{escape(point.label)}</strong> '
                       f'<span>{point.value:,} {escape(chart.unit)} {references(point.citations)}</span></div>'
                       f'<div class="chart-track" aria-hidden="true">'
                       f'<div class="chart-bar" style="width:{100 * (point.value / maximum):.4f}%"></div></div></li>'
                       for point in chart.values)
        charts.append(f'<figure class="event-chart"><figcaption><h2>{escape(chart.title)}</h2>'
                      f'<p>{escape(chart.caption)}</p></figcaption><ul>{rows}</ul></figure>')

    sections = "".join(f'<section><h3>{escape(s.heading)}</h3>'
                       + "".join(map(paragraph, s.paragraphs)) + "</section>" for s in draft.sections)
    technical = ""
    if draft.technical_analysis:
        entries = ""
        for item in draft.technical_analysis.techniques:
            technique_path = item.attack_id.replace(".", "/")
            entries += (f'<li><a href="https://attack.mitre.org/techniques/{technique_path}/" rel="noreferrer">'
                        f'{escape(item.attack_id)} · {escape(item.name)}</a> '
                        f'({escape(item.confidence)}){paragraph(item.evidence)}</li>')
        mappings = f'<h4>MITRE ATT&amp;CK mappings</h4><ul>{entries}</ul>' if entries else ""
        technical = ('<section><h3>Technical Analysis</h3>'
                     + "".join(map(paragraph, draft.technical_analysis.findings)) + mappings + "</section>")
    citations = "".join(f'<li id="source-{n}"><a href="{escape(s.url, quote=True)}" '
                        f'rel="noreferrer">{escape(s.title)}</a></li>'
                        for n, s in enumerate(draft.sources, 1))
    reports = "".join(f'<article><h3><a href="{escape(b.url, quote=True)}" rel="noreferrer">'
                      f'{escape(b.title)}</a></h3><p class="byline">{escape(b.authority)} · '
                      f'Filing or notice date <time datetime="{b.published}">{b.published}</time></p>'
                      f'<p>{escape(b.summary)}</p></article>' for b in _recent(breaches))
    return f'''<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="robots" content="noindex,nofollow"><title>Events · CyberNews DEV</title>
<style>
* {{ box-sizing: border-box; }}
body {{ margin: 0 auto; max-width: 90rem; padding: 1rem clamp(1rem, 3vw, 3rem); background: #eee7d8; color: #251f19; font: 1rem/1.55 Georgia, serif; }}
.masthead {{ border-block: double #251f19; text-align: center; padding: .5rem 0; font-size: clamp(2.5rem, 8vw, 6rem); line-height: 1; font-weight: bold; }}
.edition {{ border-bottom: 2px solid; padding: .6rem 0; font: 600 .95rem system-ui; }}
main {{ display: grid; grid-template-columns: minmax(0, 2.25fr) minmax(0, 1fr); gap: clamp(1.5rem, 4vw, 4rem); }}
.lead h1 {{ font-size: clamp(2rem, 4.5vw, 4rem); line-height: 1.03; margin: .35em 0; }}
aside {{ border-inline-start: 1px solid #847969; padding-inline-start: 1.25rem; }}
aside article {{ border-top: 1px solid #a49989; }}
h3 {{ line-height: 1.2; margin-bottom: .35rem; }}
.byline {{ color: #57483b; font: 600 .875rem system-ui; }}
.deck {{ font-size: 1.2rem; }}
.timeline {{ list-style: none; margin: 1rem 0 2rem .5rem; padding: 0 0 0 1.25rem; border-inline-start: 2px solid #92614a; }}
.timeline li {{ position: relative; padding: 0 0 .75rem; }}
.timeline li::before {{ content: ""; position: absolute; inset-inline-start: -1.6rem; top: .25rem; width: .58rem; height: .58rem; border-radius: 50%; background: #803a24; outline: 3px solid #eee7d8; }}
.timeline h3 {{ margin-top: .2rem; }}
.timeline p {{ margin-top: .35rem; }}
.timeline-date {{ color: #683722; font: 700 .88rem system-ui; }}
.event-chart {{ margin: 1.5rem 0; padding: .75rem 1rem; border-block: 1px solid #a49989; background: #e7deca; }}
.event-chart h2 {{ margin: .25rem 0; }}
.event-chart ul {{ list-style: none; margin: 0; padding: 0; }}
.event-chart li {{ margin: .8rem 0; }}
.event-chart li span {{ margin-inline-start: .25rem; font-variant-numeric: tabular-nums; }}
.chart-track {{ margin-top: .25rem; height: .55rem; background: #cabc9f; }}
.chart-bar {{ height: 100%; background: #803a24; }}
a {{ color: #743623; }}
@media (max-width: 46rem) {{ main {{ grid-template-columns: minmax(0, 1fr); }} aside {{ border-inline-start: 0; padding-inline-start: 0; border-top: 2px solid; }} }}
</style></head><body>
<header><div class="masthead">CYBERNEWS</div><div class="edition">Events · Private DEV preview</div></header>
<main><article class="lead" aria-labelledby="event-title">
<h1 id="event-title">{escape(draft.title)}</h1><p class="byline">{escape(draft.public_byline or 'SemperVigil Events')}</p>
<div class="deck">{paragraph(draft.summary)}</div>{timeline}{''.join(charts)}{sections}{technical}<section><h3>Sources</h3><ol>{citations}</ol></section>
</article><aside aria-labelledby="breach-reports"><h2 id="breach-reports">Recent Breach Reports</h2>
{reports or '<p>No Breach Reports in this preview.</p>'}</aside></main></body></html>'''


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("draft", type=Path)
    parser.add_argument("breaches", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--reviewed-digest", required=True)
    parser.add_argument("--reviewed-sidebar-digest", required=True)
    args = parser.parse_args()
    draft = EventDraft.model_validate_json(args.draft.read_bytes())
    breaches = [BreachReport.model_validate(row) for row in json.loads(args.breaches.read_bytes())]
    rendered = render_preview(draft, breaches, reviewed_digest=args.reviewed_digest,
                              reviewed_sidebar_digest=args.reviewed_sidebar_digest)
    # Never overwrite an existing operator artifact or create a group-readable copy.
    with os.fdopen(os.open(args.output, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600),
                   "w", encoding="utf-8") as out:
        out.write(rendered)


if __name__ == "__main__":
    main()
