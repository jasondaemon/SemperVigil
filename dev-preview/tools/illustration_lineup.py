#!/usr/bin/env python3
"""Select one illustration candidate from the current DEV newspaper edition."""

import argparse
import json
import re
from pathlib import Path

STYLES = (
    ("oxblood-engraving-v2", "Letterpress engraving with fine crosshatching and an oxblood accent."),
    ("teal-risograph-v2", "Two-ink risograph with a muted teal accent, grain and crisp silhouettes."),
    ("indigo-technical-v2", "Retro technical lithograph with a smoky indigo accent and precise linework."),
    ("ochre-halftone-v2", "Newspaper screenprint with a muted ochre accent, stippling and halftone."),
)
FEATURE_COUNT = 5


def plan(edition, ready, in_flight, unavailable=()):
    featured = {}
    for row in edition["items"]:
        if not isinstance(row, dict) or row.get("kind") != "article":
            continue
        summary = row.get("summary")
        if not isinstance(summary, str) or not summary.strip():
            continue
        article_id = str(row.get("article_id", row.get("id", "")))
        if re.fullmatch(r"[0-9]+", article_id):
            featured.setdefault(article_id, row)
        if len(featured) == FEATURE_COUNT:
            break

    lead = next(iter(featured), None)
    eligible = list(featured)
    covered = sum(article_id in ready for article_id in eligible)
    candidate = None
    # An active generation owns the single slot, even if a new edition replaced its article.
    if not in_flight:
        for article_id in eligible:
            row = featured[article_id]
            summary = row.get("summary")
            if article_id in ready or article_id in unavailable or not isinstance(summary, str) or not summary.strip():
                continue
            version, art_direction = STYLES[int(article_id) % len(STYLES)]
            candidate = {
                "article_id": article_id,
                "key": f"{article_id}:{version}",
                "style_version": version,
                "art_direction": art_direction + " Depict recognizable modern cyber objects appropriate to the story. "
                "Use an editorial illustration on warm paper, with no readable text, logos or documentary claims.",
                "title": row.get("title"),
                "summary": summary,
            }
            break

    return {
        "day": edition["day"],
        "featured_ids": list(featured),
        "lead_id": lead,
        "lead_ready": lead in ready,
        "ready_count": covered,
        "target_count": len(eligible),
        "candidate": candidate,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("edition", type=Path)
    parser.add_argument("--ready", action="append", default=[], metavar="ARTICLE_ID")
    parser.add_argument("--in-flight", action="append", default=[], metavar="GENERATION_KEY")
    args = parser.parse_args()
    print(json.dumps(plan(json.loads(args.edition.read_text()), set(args.ready), set(args.in_flight))))
