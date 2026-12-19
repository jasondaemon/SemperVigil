from hashlib import sha256

import pytest

from sempervigil.article_inference_input import article_content, render_article_input

pytestmark = pytest.mark.offline

PASSAGES = (
    "The community garden committee agreed to move the seed library into the main hall after the spring inventory showed that visitors could not find it.",
    "Volunteers counted every packet and recorded its planting season, its preferred soil temperature, and the date when it was last checked for moisture.",
    "The library will offer morning and evening pickup windows so that residents with different working hours can collect seeds during the first week.",
    "The committee plans to assess the change after the autumn harvest by asking residents whether the location and the labeling made the library easier to use.",
    "Each gardening group will contribute a short note about one technique that worked well this year so readers can learn from different growing conditions.",
)
INTRO = "This edition includes a short update from the garden's volunteer coordinator."
OUTRO = "The next printed newsletter will include the address of the meeting room."
HEADER = (
    "Title: Garden newsletter\nSource: Garden club\nPublished: unknown\n"
    "URL: https://example.org/newsletter\n\nContent:\n"
)


def article_with(key, text):
    return {"title": "Garden newsletter", "normalized_url": "https://example.org/newsletter", key: text}


@pytest.mark.parametrize("separator", ("\n\n", "\r\n \r\n", " "))
def test_deduplicates_exact_main_body_and_keeps_unique_opening_and_closing(separator):
    body = separator.join(PASSAGES)
    raw = separator.join((INTRO, body, body, OUTRO))
    article = article_with("content_text", raw)
    raw_digest = sha256(raw.encode()).hexdigest()
    expected = HEADER + separator.join((INTRO, body, OUTRO)) + "\n"

    def render():
        return render_article_input(article, "Garden club", article_content(article))

    assert render() == expected
    assert sha256(render().encode()).hexdigest() == sha256(expected.encode()).hexdigest()
    assert sha256(article_content(article).encode()).hexdigest() == raw_digest


def test_repeated_headings_with_different_sections_and_repeated_single_paragraph_are_kept():
    raw = "\n\n".join(("Garden update", *PASSAGES, "Garden update", PASSAGES[0], *reversed(PASSAGES[1:])))
    article = article_with("content_text", raw)
    assert render_article_input(article, "Garden club", raw) == HEADER + raw + "\n"


@pytest.mark.parametrize("separator", ("\n\n", " "))
def test_keeps_near_matches_and_repeated_fragments(separator):
    body = separator.join(PASSAGES)
    revised = body.replace("morning and evening", "weekend and weekday")
    article = article_with("content_text", separator.join((body, revised)))
    assert render_article_input(article, "Garden club", article_content(article)) == (
        HEADER + article["content_text"] + "\n"
    )
    fragment = separator.join(PASSAGES[:2])
    raw = separator.join((INTRO, fragment, fragment, *PASSAGES[2:], OUTRO))
    assert render_article_input(article_with("content_text", raw), "Garden club", raw) == HEADER + raw + "\n"


def test_keeps_repeated_multi_sentence_paragraph_in_structured_body():
    paragraph = " ".join(PASSAGES)
    raw = "\n\n".join((INTRO, paragraph, paragraph, OUTRO))
    assert render_article_input(article_with("content_text", raw), "Garden club", raw) == HEADER + raw + "\n"


def test_keeps_fallback_summary_verbatim():
    body = "\n\n".join(PASSAGES)
    raw = "\n\n".join((body, body))
    article = article_with("summary", raw)
    assert render_article_input(article, "Garden club", article_content(article)) == HEADER + raw + "\n"


def test_flattened_full_prefix_copy_with_unique_separator_and_suffix():
    body = " ".join(f"Edition {edition}. " + " ".join(PASSAGES) for edition in range(21))
    separator = "For readers who prefer the original print edition please see the reference below"
    suffix = f"{OUTRO} {PASSAGES[0]} {PASSAGES[1]}"
    raw = f"{body} {separator} {body} {suffix}"
    article = article_with("content_text", raw)
    assert render_article_input(article, "Garden club", raw) == HEADER + f"{body} {separator} {suffix}\n"


def test_flattened_full_prefix_copy_requires_exact_match():
    body = " ".join(PASSAGES)
    changed = body.replace("different growing conditions", "unfamiliar growing conditions")
    raw = f"{body} Newsletter appendix {changed} {OUTRO}"
    assert render_article_input(article_with("content_text", raw), "Garden club", raw) == HEADER + raw + "\n"
