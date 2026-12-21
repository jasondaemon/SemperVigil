"""Incremental static projection for the CyberNews podcast."""
import argparse
from contextlib import closing
from datetime import date, datetime, time, timezone
from email.utils import format_datetime
from html import escape
import json
import logging
import os
from pathlib import Path
import re
import shutil
import tempfile
from urllib.parse import urlsplit
from uuid import UUID
from xml.etree import ElementTree as ET

from . import podcast_release as release
from .podcast import EASTERN, SHOW, read_episode

ITUNES = "http://www.itunes.com/dtds/podcast-1.0.dtd"
ATOM = "http://www.w3.org/2005/Atom"
DESCRIPTION = (
    "A cybersecurity podcast hosted by Jason Daemon and the CyberNews AI team. "
    "Hear what happened in security news, breaches, vulnerabilities, and research, "
    "why it matters, and what defenders can do next."
)
SHOW_ART = "/podcast/studio-cover.jpg"
SHOW_SHARE_ART = "/podcast/studio-share.jpg"
SHOW_ART_ALT = "Engraved illustration of Jason Daemon and Jorge, a bronze robot, at podcast microphones"
DISCLOSURE = (
    "Each episode is an AI-generated dramatization of a newsroom conversation, grounded in current "
    "cybersecurity news and the sources in the show notes. The discussion offers ideas to investigate "
    "and actions to consider. Your team knows your environment best, so validate and test any "
    "recommendation before applying it. CyberNews cannot take responsibility for adverse effects "
    "from changes made in your organization."
)
REPLACEMENT_SLOT = 3
PODCAST_NAV = '<a href="/podcast/" data-main-site aria-current="page">Podcasts</a>'
ET.register_namespace("itunes", ITUNES)
ET.register_namespace("atom", ATOM)


TITLE_PREFIX = re.compile(r"^(?:CyberNews[, ]+)?(Daily Edition|Agent Roundtable)\s*[-–—:]\s*", re.I)
NOTE_LINK = re.compile(r"\[([^\]\n]+)\]\((https?://[^\s()<>]+(?:\([^\s()<>]*\)[^\s()<>]*)*)\)", re.I)


def episode_title(episode):
    title = episode["title"]
    prefix = TITLE_PREFIX.match(title)
    show = "Agent Roundtable" if (
        prefix and prefix[1].casefold() == "agent roundtable"
        or episode.get("edition_slot") == 2
    ) else "Daily Edition"
    return f"{show} - {title[prefix.end():] if prefix else title}"


def notes_markup(text, *, links=True):
    parts = []
    offset = 0
    for match in NOTE_LINK.finditer(text):
        label, url = match.groups()
        try:
            address = urlsplit(url)
            if (not address.hostname or address.username is not None or "\\" in url
                    or any(ord(character) < 32 for character in url)):
                continue
        except ValueError:
            continue
        parts.append(escape(text[offset:match.start()]) if links else text[offset:match.start()])
        parts.append(f'<a href="{escape(url)}">{escape(label)}</a>' if links else label)
        offset = match.end()
    parts.append(escape(text[offset:]) if links else text[offset:])
    return "".join(parts)


def media_path(episode):
    return f"/podcast/{episode.get('media_id', episode['id'])}/"


def audio_path(episode):
    path = media_path(episode) + "episode.mp3"
    if episode.get("media_id"):
        # The replacement media path may have been queried before publication.
        path += f"?v={episode['audio']['sha256'][:16]}"
    return path


def rss(episodes, contact, origin=release.ORIGIN):
    root = ET.Element("rss", version="2.0")
    channel = ET.SubElement(root, "channel")
    for name, value in (("title", SHOW), ("link", origin + "/podcast/"),
                        ("description", DESCRIPTION), ("language", "en-US"),
                        (f"{{{ITUNES}}}author", "Jason Daemon"),
                        (f"{{{ITUNES}}}explicit", "false"),
                        (f"{{{ITUNES}}}type", "episodic")):
        ET.SubElement(channel, name).text = value
    ET.SubElement(channel, f"{{{ATOM}}}link", href=origin + "/podcast/feed.xml",
                  rel="self", type="application/rss+xml")
    ET.SubElement(channel, f"{{{ITUNES}}}image", href=origin + SHOW_ART)
    ET.SubElement(channel, f"{{{ITUNES}}}category", text="Technology")
    if contact:
        owner = ET.SubElement(channel, f"{{{ITUNES}}}owner")
        ET.SubElement(owner, f"{{{ITUNES}}}name").text = "CyberNews"
        ET.SubElement(owner, f"{{{ITUNES}}}email").text = contact
    for episode in episodes:
        item = ET.SubElement(channel, "item")
        uri = f"/podcast/{episode['id']}/"
        for name, value in (("title", episode_title(episode)), ("description", notes_markup(episode["description"])),
                            ("link", origin + uri), ("pubDate", format_datetime(episode["published_at"], usegmt=True)),
                            (f"{{{ITUNES}}}episode", str(episode["episode_number"])),
                            (f"{{{ITUNES}}}duration", str(episode["audio"]["duration_seconds"]))):
            ET.SubElement(item, name).text = value
        ET.SubElement(item, "guid", isPermaLink="false").text = episode["guid"]
        ET.SubElement(item, "enclosure", url=origin + audio_path(episode), type="audio/mpeg",
                      length=str(episode["audio"]["byte_length"]))
        ET.SubElement(item, f"{{{ITUNES}}}image", href=origin + media_path(episode) + "cover.png")
        for topic in episode["script"].get("topics", []):
            ET.SubElement(item, "category").text = topic
    return ET.tostring(root, encoding="utf-8", xml_declaration=True)


def newspaper_chrome(front_page):
    """Use the masthead, mobile menu and footer from the current published edition."""
    head = front_page.partition("</head>")[0]
    styles = re.findall(r'<link rel="(?:stylesheet|icon|apple-touch-icon)"[^>]*>', head)
    header = re.search(r'<header><div class="masthead">.*?</header>', front_page, re.S)
    mobile = re.search(r'<details class="mobile-edition-menu"[^>]*>.*?</nav></details>', front_page, re.S)
    footer = re.search(r'<footer class="newspaper-footer">.*?</footer>', front_page, re.S)
    if not (styles and header and mobile and footer):
        raise ValueError("The current CyberNews edition is missing its page chrome")

    def navigation(fragment):
        fragment = re.sub(r'<a href="/podcast/"[^>]*>Podcasts</a>', '', fragment)
        fragment = re.sub(r'(<a href="/" data-main-site) aria-current=(?:"page"|page)', r'\1', fragment)
        return fragment.replace(
            '<a href="/events/" data-main-site>Events</a>',
            '<a href="/events/">Events</a>' + PODCAST_NAV,
        )

    return "".join(styles), navigation(header.group()), navigation(mobile.group()), footer.group()


def page(content, *, title, path, description=DESCRIPTION, image=SHOW_SHARE_ART,
         image_alt=SHOW_ART_ALT, image_size=(1200, 630), structured=None, chrome=None):
    canonical = release.ORIGIN + path
    social_image = release.ORIGIN + image
    image_width, image_height = image_size
    structured_data = json.dumps(structured, ensure_ascii=False).replace("<", "\\u003c") if structured else ""
    schema = f'<script type="application/ld+json">{structured_data}</script>' if structured_data else ""
    nav = (("Front Page", "/"), ("Editorials", "/editorial/"),
           ("Vulnerabilities", "/vulnerabilities/"), ("Research", "/research/"),
           ("Events", "/events/"), ("Podcasts", "/podcast/"), ("Metrics", "/metrics/"),
           ("About", "/about/"), ("Search", "/search/"))
    links = "".join(f'<a href="{href}"{" aria-current=page" if href == "/podcast/" else ""}>{label}</a>'
                    for label, href in nav)
    styles, header, mobile, footer = chrome or (
        '<link rel="icon" href="/favicon.ico">',
        f'<header class="podcast-fallback"><a href="/">CYBERNEWS</a>'
        f'<p>BY JASONDAEMON.NET</p><nav aria-label="Edition">{links}</nav></header>',
        "",
        '<footer class="newspaper-footer"><span>CYBERNEWS · BY '
        '<a href="https://www.jasondaemon.net/">JASONDAEMON.NET</a></span><a href="#edition">Back to top</a></footer>',
    )
    mobile_tools = f'<div class="edition-tools podcast-mobile">{mobile}</div>' if mobile else ""
    return f'''<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>{escape(title)} | CyberNews</title><meta name="description" content="{escape(description)}">
<link rel="canonical" href="{canonical}"><link rel="alternate" type="application/rss+xml" title="Podcast RSS" href="/podcast/feed.xml">
{styles}<link rel="stylesheet" href="/podcast/podcast.css?v=2">
<link rel="stylesheet" href="/podcast/front-player.css"><script defer src="/podcast/front-player.js?v=3"></script>
<meta property="og:title" content="{escape(title)}"><meta property="og:description" content="{escape(description)}">
<meta property="og:site_name" content="CyberNews"><meta property="og:type" content="website">
<meta property="og:url" content="{canonical}"><meta property="og:image" content="{social_image}">
<meta property="og:image:width" content="{image_width}"><meta property="og:image:height" content="{image_height}">
<meta property="og:image:alt" content="{escape(image_alt)}">
<meta name="twitter:card" content="summary_large_image"><meta name="twitter:title" content="{escape(title)}">
<meta name="twitter:description" content="{escape(description)}"><meta name="twitter:image" content="{social_image}">
<meta name="twitter:image:alt" content="{escape(image_alt)}">
{schema}
</head><body><a class="skip" href="#edition">Skip to content</a><div class="paper">
{header}<main id="edition">{mobile_tools}<div class="podcast-content">{content}</div></main>
{footer}</div></body></html>'''.encode()


def disclosure():
    return f'<aside class="podcast-disclosure" aria-label="About this audio"><p>{DISCLOSURE}</p></aside>'


def latest_news_section(research_page):
    # The canonical Research page already projects the shared news rail using the
    # site's current edition, archive fallback and canonical news links.
    rail = re.search(r'<aside class="headline-rail"[^>]*>(.*?)</aside>', research_page, re.S)
    if not rail:
        return ""
    return next((section for section in re.findall(r'<section class="rail-section">.*?</section>', rail[1], re.S)
                 if re.search(r'<h3>(?:<a\b[^>]*>)?News<', section)), "")


def episode_sidebar(current, recent, news):
    items = []
    for entry in recent:
        if entry["id"] == current["id"]:
            continue
        items.append(f'<li><a class="headline-link" href="/podcast/{entry["id"]}/">{escape(episode_title(entry))}</a>'
                     f'<p>Edition <time datetime="{entry["edition_date"]}">{entry["edition_date"]}</time></p></li>')
        if len(items) == 3:
            break
    episodes = ('<section class="rail-section"><h3><a href="/podcast/">Recent episodes</a></h3>'
                '<ul>' + "".join(items) + '</ul></section>') if items else ""
    return f'<aside class="headline-rail" aria-label="Recent coverage">{episodes}{news}</aside>' if episodes or news else ""


def episode_page(episode, chrome=None, recent=(), news=""):
    path = f"/podcast/{episode['id']}/"
    topics = episode["script"].get("topics", [])
    sources = {source["url"]: source for segment in episode["script"]["segments"] for source in segment["sources"]
               if urlsplit(source["url"]).scheme in {"http", "https"}}
    show_notes = "".join(f'<li><a href="{escape(url)}">{escape(source["title"])}</a> · {escape(source["publisher"])}</li>'
                         for url, source in sources.items())
    content = f'''<article><p><a href="/podcast/">All episodes</a></p><h2>{escape(episode_title(episode))}</h2>
<p class="meta">Episode {episode["episode_number"]} · {episode["edition_date"]}</p>
<div class="front-podcast podcast-detail-player">{player_art(episode)}</div>
<p class="podcast-notes">{notes_markup(episode["description"])}</p>'''
    if topics:
        content += "<h2>Topics</h2><ul>" + "".join(f"<li>{escape(topic)}</li>" for topic in topics) + "</ul>"
    if show_notes:
        content += "<h2>Show notes</h2><ul>" + show_notes + "</ul>"
    content += "</article>" + disclosure()
    sidebar = episode_sidebar(episode, recent, news)
    if sidebar:
        content = f'<div class="podcast-episode-layout"><div class="podcast-episode-main">{content}</div>{sidebar}</div>'
    return page(content, title=episode_title(episode), path=path,
                description=notes_markup(episode["description"], links=False), image=media_path(episode) + "cover.png",
                image_alt=f'Editorial illustration for {episode_title(episode)}', image_size=(1500, 1500), chrome=chrome)


def archive(episodes, chrome=None):
    content = f'''<section class="podcast-intro" aria-label="{SHOW} podcast">
<p>{DESCRIPTION}</p><a href="/podcast/feed.xml">Podcast RSS</a></section>'''
    content += disclosure()
    if not episodes:
        content += "<p>The first episode is in production.</p>"
    for episode in episodes:
        path = f"/podcast/{episode['id']}/"
        content += f'''<article class="listing">
<div class="front-podcast podcast-listing-player">{player_art(episode)}</div>
<div><p class="meta">{episode["edition_date"]} · Episode {episode["episode_number"]}</p>
<h2><a href="{path}">{escape(episode_title(episode))}</a></h2>
<p class="podcast-notes">{notes_markup(episode["description"])}</p></div></article>'''
    origin = release.ORIGIN
    structured = {
        "@context": "https://schema.org",
        "@type": "PodcastSeries",
        "name": SHOW,
        "description": DESCRIPTION,
        "url": origin + "/podcast/",
        "webFeed": origin + "/podcast/feed.xml",
        "image": origin + SHOW_ART,
        "inLanguage": "en-US",
        "author": {"@type": "Person", "name": "Jason Daemon", "url": origin + "/about/"},
        "publisher": {"@type": "Organization", "name": "CyberNews", "url": origin},
    }
    return page(content, title=f"{SHOW} Podcast", path="/podcast/", structured=structured, chrome=chrome)


def player_art(episode):
    path = media_path(episode)
    audio = audio_path(episode)
    title = escape(episode_title(episode))
    duration = episode["audio"]["duration_seconds"]
    minutes, seconds = divmod(duration, 60)
    return f'''<div class="front-podcast-art">
<img src="{path}hero.webp" alt="" width="360" height="240" loading="lazy" decoding="async">
<a class="front-podcast-play" data-podcast-play href="{audio}" aria-label="Play {title}"><span aria-hidden="true">▶</span></a>
<div class="front-podcast-transport" data-podcast-transport hidden>
<input aria-label="Seek in episode" data-podcast-seek type="range" min="0" max="{duration}" step="1" value="0" disabled>
<span class="front-podcast-time" data-podcast-time aria-hidden="true">0:00 / {minutes}:{seconds:02d}</span>
</div>
<audio preload="none" hidden data-podcast-audio src="{audio}"></audio>
</div>'''


def front_player(episode):
    path = f"/podcast/{episode['id']}/"
    minutes, seconds = divmod(episode["audio"]["duration_seconds"], 60)
    return f'''<section class="rail-section front-podcast" aria-label="Latest podcast episode">
<h3><a href="/podcast/">CyberNews’s Latest Podcast</a></h3>
{player_art(episode)}
<a class="headline-link" href="{path}">{escape(episode_title(episode))}</a>
<p class="story-meta"><time datetime="{episode['edition_date']}">{episode['edition_date']}</time> · {minutes}:{seconds:02d}</p>
</section>'''.encode()


def atomic_write(path, data):
    if path.is_file() and path.read_bytes() == data:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as stream:
        staged = Path(stream.name)
        try:
            stream.write(data)
            stream.flush()
            staged.chmod(0o644)
            os.replace(staged, path)
        finally:
            staged.unlink(missing_ok=True)


def install_media(root, episode, art, chrome=None):
    audio = episode["audio"]
    destination = root / str(episode["id"])
    if destination.is_dir():
        release.verify_audio(destination / "episode.mp3", audio)
        if not all((destination / name).is_file() for name in ("hero.webp", "cover.png", "index.html")):
            raise ValueError("Published podcast directory is incomplete")
        return
    source = release.AUDIO_ROOT / str(episode["id"]) / audio["filename"]
    release.verify_audio(source, audio)
    # The web route rejects dot paths. Stage on the same mount for a single rename.
    with tempfile.TemporaryDirectory(dir=root, prefix=".podcast-stage-") as tmp:
        stage = Path(tmp)
        (stage / "episode").mkdir(mode=0o755)
        staged = stage / "episode"
        for src, name in ((source, "episode.mp3"), (art / "hero.webp", "hero.webp"),
                          (art / "podcast-cover.png", "cover.png")):
            shutil.copyfile(src, staged / name)
            (staged / name).chmod(0o644)
        atomic_write(staged / "index.html", episode_page(episode, chrome))
        staged.rename(destination)


def publication_due(episode, now):
    day = date.fromisoformat(episode["edition_date"])
    slot = episode["edition_slot"]
    if slot == REPLACEMENT_SLOT:
        return False
    if day < date(2026, 12, 19):
        return True
    if slot == 1:
        return now >= datetime.combine(day, time(4), EASTERN)
    if slot == 2:
        return day.weekday() in (1, 4) and now >= datetime.combine(day, time(11), EASTERN)
    return False


def configured_replacements():
    value = os.getenv("SV_PODCAST_REPLACEMENT", "").strip()
    replacements = {}
    originals = set()
    for pair in value.split(",") if value else ():
        original, replacement = (str(UUID(item.strip())) for item in pair.split(":"))
        if original == replacement or original in originals or replacement in replacements:
            raise ValueError("Podcast replacements require distinct originals and replacement episodes")
        originals.add(original)
        replacements[replacement] = original
    if originals.intersection(replacements):
        raise ValueError("Podcast replacements cannot replace another replacement episode")
    return replacements


def tick(conn, root, art_root, contact):
    if not conn.execute("SELECT pg_try_advisory_xact_lock(hashtext('podcast-publication'))").fetchone()[0]:
        return
    replacements = configured_replacements()
    release.stage_illustrations(conn, audio_replacements=replacements)
    root.mkdir(mode=0o755, parents=True, exist_ok=True)
    canonical_pages = root.parent / ".cybernews-incremental/beta/.canonical"
    edition = canonical_pages / "front/index.html"
    chrome = newspaper_chrome(edition.read_text()) if edition.is_file() else None
    research = canonical_pages / "research/index.html"
    news = latest_news_section(research.read_text()) if research.is_file() else ""
    rows = conn.execute("""SELECT p.episode_id, p.illustration_id, p.published_at
        FROM podcast_releases p JOIN podcast_audio a
          ON a.episode_id=p.episode_id AND a.revision=p.revision AND a.sha256=p.audio_sha256
        LEFT JOIN article_illustration_assignments asset
          ON asset.article_id=p.illustration_id AND asset.published_at IS NOT NULL AND asset.retired_at IS NULL
        WHERE p.approved_at IS NOT NULL
          AND (p.published_at IS NOT NULL OR asset.article_id IS NOT NULL OR p.episode_id::text = ANY(%s))
        ORDER BY p.published_at DESC NULLS FIRST, p.approved_at DESC""", (list(replacements),)).fetchall()
    entries = []
    published_art = {str(episode_id): art_id for episode_id, art_id, published in rows if published is not None}
    replacement_entries = {}
    now = conn.execute("SELECT date_trunc('second', now())").fetchone()[0]
    for episode_id, illustration_id, published in rows:
        episode = read_episode(conn, episode_id)
        is_replacement = episode["edition_slot"] == REPLACEMENT_SLOT
        if is_replacement:
            original_id = replacements.get(str(episode_id))
            if original_id not in published_art:
                continue
            original = read_episode(conn, original_id)
            if (not original or original["edition_slot"] != 1
                    or original["edition_date"] != episode["edition_date"]):
                continue
            if not published or illustration_id is None:
                illustration_id = published_art[original_id]
        art = art_root / str(illustration_id)
        if not published and not all((art / file).is_file() for file in ("ready.json", "hero.webp", "podcast-cover.png")):
            continue
        fresh = published is None
        if fresh:
            if not is_replacement and not publication_due(episode, now):
                continue
            published = now
        episode["published_at"] = published.astimezone(timezone.utc)
        if fresh or not (root / str(episode["id"]) / "index.html").is_file():
            try:
                install_media(root, episode, art, chrome)
            except (OSError, ValueError):
                if not fresh:
                    raise
                # An unavailable new artifact should not block other completed episodes.
                logging.getLogger(__name__).exception("Podcast episode %s could not be staged", episode_id)
                continue
        if is_replacement:
            replacement_entries[original_id] = episode
        else:
            entries.append(episode)
    released = entries.copy()
    for index, episode in enumerate(entries):
        if replacement_entry := replacement_entries.get(str(episode["id"])):
            entries[index] = dict(
                replacement_entry, id=episode["id"], media_id=replacement_entry["id"],
                edition_slot=episode["edition_slot"], guid=episode["guid"],
                episode_number=episode["episode_number"], published_at=episode["published_at"],
            )
            released.append(replacement_entry)
    entries.sort(key=lambda e: (e["published_at"], e["episode_number"]), reverse=True)
    for episode in entries:
        atomic_write(root / str(episode["id"]) / "index.html", episode_page(episode, chrome, entries[:4], news))
    atomic_write(root / "index.html", archive(entries, chrome))
    atomic_write(root / "feed.xml", rss(entries, contact))
    atomic_write(root / "front-player.html", front_player(entries[0]) if entries else b"")
    for episode in released:
        conn.execute("""UPDATE podcast_releases SET published_at=COALESCE(published_at,%s), projected_at=now()
                        WHERE episode_id=%s AND published_at IS NULL""",
                     (episode["published_at"], episode["id"]))


def main():
    import psycopg
    from .db import get_db_url

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("illustrations", type=Path)
    args = parser.parse_args()
    with closing(psycopg.connect(get_db_url())) as conn, conn.transaction():
        tick(conn, args.root, args.illustrations, os.getenv("SV_PODCAST_CONTACT_EMAIL", ""))


if __name__ == "__main__":
    main()
