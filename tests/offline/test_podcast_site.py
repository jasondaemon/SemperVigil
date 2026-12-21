from datetime import datetime
from html.parser import HTMLParser
import unittest
from unittest.mock import patch
from xml.etree import ElementTree

from sempervigil.podcast_site import archive, configured_replacements, episode_page, front_player, publication_due, rss


class Players(HTMLParser):
    def __init__(self, page):
        super().__init__()
        self.wrappers = 0
        self.buttons = 0
        self.native_controls = 0
        self.feed(page.decode())

    def handle_starttag(self, tag, attrs):
        params = dict(attrs)
        self.wrappers += "front-podcast" in params.get("class", "").split()
        self.buttons += "data-podcast-play" in params
        self.native_controls += tag == "audio" and "controls" in params


class PodcastSiteTest(unittest.TestCase):
    def setUp(self):
        self.episode = {
            "id": "daily",
            "edition_slot": 1,
            "edition_date": "2026-12-22",
            "episode_number": 8,
            "title": "CyberNews, Daily Edition — The morning headlines",
            "description": "Read [Redis](https://redis.io/?one=1&two=2) and [unsafe](javascript:alert(1)) <i>.",
            "guid": "existing-guid",
            "published_at": datetime.fromisoformat("2026-12-22T09:00:00+00:00"),
            "audio": {"duration_seconds": 600, "byte_length": 123},
            "script": {"segments": []},
        }
        self.panel = dict(self.episode, edition_slot=2, id="roundtable", title="Inside the cluster")

    def test_each_episode_gets_one_compact_player(self):
        for expected, page in (
            (2, archive([self.episode, self.panel])),
            (1, episode_page(self.episode)),
            (1, front_player(self.episode)),
        ):
            with self.subTest(expected=expected):
                players = Players(page)
                self.assertEqual((players.wrappers, players.buttons, players.native_controls), (expected, expected, 0))

    def test_titles_and_show_note_links(self):
        page = archive([self.episode, self.panel]).decode()
        self.assertIn("Daily Edition - The morning headlines", page)
        self.assertIn("Agent Roundtable - Inside the cluster", page)
        self.assertIn('<a href="https://redis.io/?one=1&amp;two=2">Redis</a>', page)
        self.assertIn("&lt;i&gt;", page)
        self.assertNotIn('href="javascript:', page)

    def test_replacement_keeps_public_identity_and_points_to_new_media(self):
        replacement = dict(self.episode, media_id="new-audio", audio={**self.episode["audio"], "sha256": "a"*64})
        item = ElementTree.fromstring(rss([replacement], None)).find("channel/item")
        self.assertEqual(item.findtext("guid"), self.episode["guid"])
        self.assertTrue(item.findtext("link").endswith("/podcast/daily/"))
        self.assertTrue(item.find("enclosure").attrib["url"].endswith("/podcast/new-audio/episode.mp3?v=" + "a"*16))
        self.assertIn('/podcast/new-audio/episode.mp3?v=' + "a"*16, episode_page(replacement).decode())

    def test_replacement_configuration_keeps_prior_episode_swaps(self):
        original = ["00000000-0000-4000-8000-000000000001", "00000000-0000-4000-8000-000000000002"]
        replacement = ["00000000-0000-4000-8000-000000000003", "00000000-0000-4000-8000-000000000004"]
        value = ",".join(f"{old}:{new}" for old, new in zip(original, replacement, strict=True))
        with patch.dict("os.environ", {"SV_PODCAST_REPLACEMENT": value}):
            self.assertEqual(configured_replacements(), dict(zip(replacement, original, strict=True)))
        duplicate = f"{original[0]}:{replacement[0]},{original[0]}:{replacement[1]}"
        with patch.dict("os.environ", {"SV_PODCAST_REPLACEMENT": duplicate}):
            with self.assertRaises(ValueError):
                configured_replacements()

    def test_publication_windows_use_eastern_time(self):
        self.assertFalse(publication_due(self.episode, datetime.fromisoformat("2026-12-22T08:59:00+00:00")))
        self.assertTrue(publication_due(self.episode, datetime.fromisoformat("2026-12-22T09:00:00+00:00")))
        self.assertFalse(publication_due(self.panel, datetime.fromisoformat("2026-12-22T15:59:00+00:00")))
        self.assertTrue(publication_due(self.panel, datetime.fromisoformat("2026-12-22T16:00:00+00:00")))
        self.assertFalse(publication_due(dict(self.panel, edition_date="2026-12-21"), self.episode["published_at"]))
        self.assertFalse(publication_due(dict(self.episode, edition_date="2026-12-17", edition_slot=3),
                                         self.episode["published_at"]))
        self.assertTrue(publication_due(dict(self.episode, edition_date="2027-07-16"),
                                        datetime.fromisoformat("2027-07-16T08:00:00+00:00")))
