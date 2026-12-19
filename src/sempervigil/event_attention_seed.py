"""Seed an explicit, bounded DEV fixture from retained revision identifiers."""

import argparse
from contextlib import closing
import json
import os

from .event_attention import connect, enqueue


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--article-revision", action="append", default=[])
    parser.add_argument("--breach-observation", action="append", type=int, default=[])
    args = parser.parse_args()
    if not (os.getenv("SV_ENV") == "dev" and os.getenv("SV_EVENT_ATTENTION_DEV_ENABLED") == "1"):
        parser.error("Events fixture seeding requires the private DEV gate")
    if not 1 <= len(args.article_revision) + len(args.breach_observation) <= 25:
        parser.error("select between 1 and 25 exact retained revisions")
    if any(not 1 <= value < 2**63 for value in args.breach_observation):
        parser.error("invalid breach observation identifier")
    if any(not 1 <= len(value) <= 128 for value in args.article_revision):
        parser.error("invalid article revision identifier")
    with closing(connect()) as conn, conn.transaction():
        receipt = {lane: [enqueue(conn, lane, revision) for revision in revisions]
                   for lane, revisions in (("article", args.article_revision),
                                            ("breach", args.breach_observation))}
    print(json.dumps(receipt))


if __name__ == "__main__":
    main()
