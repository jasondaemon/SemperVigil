"""Shared input format for article summary and context inference."""

import re
from bisect import bisect_left


_PARAGRAPH_BREAK = re.compile(r"\r?\n(?:[ \t]*\r?\n)+")
_SENTENCE_BREAK = re.compile(r"(?<=[.!?])[ \t]+")
_MIN_BODY_CHARS = 600
_MIN_DISTINCT_PASSAGES = 4
_MAX_SEPARATOR_CHARS = 256


def article_content(article: dict) -> str:
    return article.get("content_text") or article.get("summary") or article.get("title") or ""


def _has_substantive_passages(passages: list[str]) -> bool:
    return len({part for part in passages if len(part.split()) >= 6}) >= _MIN_DISTINCT_PASSAGES


def _deduplicate_flattened_prefix(content: str, passages: list[str], ends: list[int]) -> str:
    # Flattened extraction can place a short label between two copies and erase
    # the boundary before the second one. Only allow this match for a full prefix
    # ending at a sentence boundary and repeated exactly at a word boundary.
    anchor = re.match(r"\S+(?:[ \t]+\S+){7}", content)
    if not anchor:
        return content

    minimum = max(_MIN_BODY_CHARS, (len(content) + 2) // 3)
    search_end = (len(content) + _MAX_SEPARATOR_CHARS) // 2 + anchor.end()
    second = content.find(anchor[0], minimum, search_end)
    while second != -1:
        index = bisect_left(ends, second) - 1
        if index >= 0 and content[second - 1] in " \t":
            body_end = ends[index]
            duplicate_end = second + body_end
            if (
                minimum <= body_end < second <= body_end + _MAX_SEPARATOR_CHARS
                and content[body_end:second].strip()
                and duplicate_end <= len(content)
                and (duplicate_end == len(content) or content[duplicate_end] in " \t")
                and content[second:duplicate_end] == content[:body_end]
                and _has_substantive_passages(passages[:index + 1])
            ):
                return content[:second].rstrip(" \t") + content[duplicate_end:]
        second = content.find(anchor[0], second + 1, search_end)
    return content


def _deduplicate_main_body(content: str) -> str:
    """Remove an exact copy of a substantial, repeated body."""
    if len(content) < 2 * _MIN_BODY_CHARS:
        return content

    # Extraction can flatten paragraphs. Only use sentence boundaries on
    # flattened input, and insist on several distinct substantive passages.
    boundary = _PARAGRAPH_BREAK if "\n" in content else _SENTENCE_BREAK
    breaks = list(boundary.finditer(content))
    starts = [0, *(match.end() for match in breaks)]
    ends = [*(match.start() for match in breaks), len(content)]
    passages = [content[start:end] for start, end in zip(starts, ends)]
    positions: dict[str, list[int]] = {}
    for index, passage in enumerate(passages):
        positions.setdefault(passage, []).append(index)

    for second, passage in enumerate(passages):
        for first in positions[passage]:
            count = second - first
            if count <= 0:
                break
            if count < _MIN_DISTINCT_PASSAGES or second + count > len(passages):
                continue
            body_end = ends[second - 1]
            body_length = body_end - starts[first]
            # A short repeated extract can be intentional, even if both copies
            # contain several paragraphs. Require a majority of the input.
            if body_length < _MIN_BODY_CHARS or 3 * body_length < len(content):
                continue
            body = content[starts[first]:body_end]
            duplicate_end = ends[second + count - 1]
            if content[starts[second]:duplicate_end] != body:
                continue
            if not _has_substantive_passages(passages[first:second]):
                continue
            # Keep the original separators and any unique opening or closing text.
            return content[:body_end] + content[duplicate_end:]
    if boundary is _SENTENCE_BREAK:
        return _deduplicate_flattened_prefix(content, passages, ends)
    return content


def render_article_input(article: dict, source_name: str, content: str) -> str:
    if content == article.get("content_text"):
        content = _deduplicate_main_body(content)
    return (
        f"Title: {article.get('title')}\n"
        f"Source: {source_name}\n"
        f"Published: {article.get('published_at') or 'unknown'}\n"
        f"URL: {article.get('original_url') or article.get('normalized_url')}\n\n"
        f"Content:\n{content}\n"
    )
