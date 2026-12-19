import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase

from sempervigil import beta_catalog_proof as proof


GENERATION = "20261210180411"
NOTICE = "de-" + "a" * 24


class BetaCatalogProofTest(TestCase):
    def setUp(self):
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        root = Path(temporary.name)
        self.source = root / "source"
        self.site = root / "site"
        self.release = self.site / "releases" / GENERATION
        self.private = root / "private"
        self.private.mkdir()
        self.bundles = self.private / "beta-catalog-proofs"
        self.receipt = self.private / "last-settled-release"
        self.current = self.site / "current"
        self.source_packets = self.source / "assets" / "editorial-events"
        self.source_packets.mkdir(parents=True)
        (self.release / "events/breach-data").mkdir(parents=True)
        (self.release / "editorial").mkdir()
        self.filings = self.source / "content/breach-reports/filings"
        self.filings.mkdir(parents=True)
        self.accepted = {}
        self.sections = {"events": [], "editorials": []}
        self.image_files = []
        self._add_report("example", "events", 99, "SemperVigil Events")
        self._add_report("opinion", "editorial", 100, "Jason Daemon and Jorge (AI editorial assistant)")
        filing = {"title": "Filing", "date": "2026-12-10", "authority": "Delaware",
                  "filing_url": "https://data.delaware.gov/filing", "filing_facts": [],
                  "document_status": "Filing text available", "summary_status": "ready",
                  "summary": "Published filing.", "url": f"/breach-reports/{NOTICE}/"}
        (self.filings / f"{NOTICE}.md").write_bytes(proof._dump(filing))
        self.notice = self.release / f"events/breach-data/{NOTICE}.json"
        self.notice.write_bytes(proof._dump({"title": "Filing", "filingDate": "2026-12-10",
            "authority": "Delaware", "filingURL": filing["filing_url"], "facts": [],
            "documentStatus": filing["document_status"], "summaryStatus": "ready", "summary": filing["summary"],
            "dateLabel": "Consumer notice date"}))
        self.events = self.release / "events/index.html"
        self.events.write_text(f'<ul><li><a href="/events/?breach={NOTICE}" data-breach-id="{NOTICE}">Filing</a>'
                               '<time datetime="2026-12-10">Dec 10</time></li></ul>')
        (self.release / ".buildinfo.json").write_bytes(proof._dump({"release": GENERATION}))
        self.catalog = self.release / "edition-sections.json"
        self.catalog.write_bytes(proof._dump(self.sections))

    def _add_report(self, slug, section, article, byline):
        image = {"url": f"illustrations/{article}/hero.webp", "alt": "Approved art"}
        ready = self.site / "shared" / "illustrations" / str(article)
        ready.mkdir(parents=True)
        hero = b"RIFF\x01\x00\x00\x00WEBP" + slug.encode()
        image_file = ready / "hero.webp"
        image_file.write_bytes(hero)
        self.image_files.append(image_file)
        (ready / "ready.json").write_bytes(proof._dump({"status": "ready", "bytes": len(hero), "sha256": proof._sha(hero)}))
        metadata = {"revision_sha": proof._sha(slug.encode()), "draft_sha": proof._sha(hero),
                    "first_published_at": "2026-12-10T00:00:00Z"}
        report = {"title": slug.title(), "summary": {"text": slug + " summary"}, "publication_section": section,
                  "public_byline": byline, "sources": [{"title": "Filing", "url": "https://example.test/case"}]}
        packet = {"slug": slug, "release": metadata, "image": image, "report": report}
        (self.release / section / slug).mkdir()
        html = (f'<meta name="event-editorial-revision" content="{metadata["revision_sha"]}">'
                f'<meta name="event-editorial-draft" content="{metadata["draft_sha"]}">'
                f'<meta name="author" content="{byline}"><meta name="description" content="{report["summary"]["text"]}">'
                f'<article data-event-report><h2 class="editorial-headline">{report["title"]}</h2>'
                f'<p data-event-attribution>{byline}</p><div data-event-body>'
                f'<img src="/{image["url"]}" alt="{image["alt"]}"><div class="editorial-deck">'
                f'<p>{report["summary"]["text"]}</p></div><section><h3>Sources</h3>'
                '<ol><li id="event-source-1"><a href="https://example.test/case">Filing</a></li></ol>'
                '</section></div></article>').encode()
        (self.release / section / slug / "index.html").write_bytes(html)
        body = proof._dump(packet)
        (self.source_packets / f"{slug}.json").write_bytes(body)
        self.accepted[slug] = (body, packet, proof._sha(html))
        self.sections["events" if section == "events" else "editorials"].append(
            {"url": f"/{section}/{slug}/", "title": report["title"], "summary": report["summary"]["text"], "image": image})

    def settle(self):
        self.current.symlink_to(f"releases/{GENERATION}")
        self.receipt.write_text(f"releases/{GENERATION}\n")
        (self.release / "index.html").write_text("<html>Current</html>")

    def test_finalizes_only_after_settlement_and_keeps_accepted_packet_bytes(self):
        proof.capture(self.source, self.release, self.private, self.accepted)
        pending = self.bundles / (GENERATION + ".pending")
        bundle = self.bundles / GENERATION
        self.assertFalse(bundle.exists())
        self.assertFalse((pending / "proof.json").exists())
        self.settle()
        (self.source_packets / "example.json").write_text("later mutable source")
        digest = proof.finalize(self.current, self.receipt, self.private, GENERATION)
        self.assertFalse(pending.exists())
        self.assertEqual((bundle / "packets/example.json").read_bytes(), self.accepted["example"][0])
        raw = (bundle / "proof.json").read_bytes()
        self.assertEqual(proof._sha(raw), digest)
        result = json.loads(raw)
        self.assertEqual(result["files"][f"release/events/breach-data/{NOTICE}.json"], proof._sha(self.notice.read_bytes()))
        self.assertEqual(result["artwork"]["/illustrations/99/hero.webp"], proof._sha(self.image_files[0].read_bytes()))
        self.assertFalse((self.release / "proof.json").exists())

    def test_settlement_retires_only_superseded_private_bundles(self):
        proof.capture(self.source, self.release, self.private, self.accepted)
        oldest = self.bundles / "20261210170000"
        previous = self.bundles / "20261210175000"
        abandoned = self.bundles / "20261210180000.pending"
        future = self.bundles / "20261210190000.pending"
        unrelated = self.bundles / "manual.pending"
        link = self.bundles / "20261210160000.pending"
        for bundle in (oldest, previous, abandoned, future, unrelated):
            bundle.mkdir()
        link.symlink_to(unrelated, target_is_directory=True)
        self.settle()
        original_notice = self.notice.read_bytes()
        self.notice.write_bytes(b"changed")
        with self.assertRaisesRegex(ValueError, "changed before settlement"):
            proof.finalize(self.current, self.receipt, self.private, GENERATION)
        self.assertTrue(abandoned.is_dir())
        self.assertTrue(oldest.is_dir())

        self.notice.write_bytes(original_notice)
        proof.finalize(self.current, self.receipt, self.private, GENERATION)
        self.assertFalse(oldest.exists())
        self.assertFalse(abandoned.exists())
        self.assertTrue(previous.is_dir())
        self.assertTrue((self.bundles / GENERATION / "proof.json").is_file())
        self.assertTrue(future.is_dir())
        self.assertTrue(unrelated.is_dir())
        self.assertTrue(link.is_symlink())

    def test_proof_retains_only_the_rendered_index_and_two_editions(self):
        feed = self.site / "shared/feed"
        (feed / "days").mkdir(parents=True)
        day, prior = "2026-12-10", "2026-12-09"
        index = proof._dump({"latest_day": day, "days": [day, prior, "2026-12-08"]})
        editions = {day: b'{"items": [1]}', prior: b'{"items": [2]}'}
        for edition, data in editions.items():
            (feed / "days" / f"{edition}.json").write_bytes(data)
        (feed / "index.json").write_bytes(index)
        self.catalog.write_bytes(proof._dump({**self.sections, "feedInputs": {
            "index": proof._sha(index), "days": {edition: proof._sha(body) for edition, body in editions.items()}
        }}))
        (feed / "index.json").write_bytes(index + b" ")
        with self.assertRaisesRegex(ValueError, "Public feed bytes differ"):
            proof.capture(self.source, self.release, self.private, self.accepted)
        self.assertFalse((self.bundles / (GENERATION + ".pending")).exists())
        (feed / "index.json").write_bytes(index)
        proof.capture(self.source, self.release, self.private, self.accepted)
        (feed / "index.json").write_bytes(index + b" ")
        self.settle()
        proof.finalize(self.current, self.receipt, self.private, GENERATION)
        bundle = self.bundles / GENERATION
        manifest = json.loads((bundle / "proof.json").read_bytes())
        self.assertEqual((bundle / "feed/index.json").read_bytes(), index)
        self.assertEqual({k for k in manifest["files"] if k.startswith("feed/")},
                         {"feed/index.json", f"feed/days/{day}.json", f"feed/days/{prior}.json"})

    def test_missing_breach_or_changed_art_never_produces_a_proof(self):
        original = self.notice.read_bytes()
        self.notice.unlink()
        with self.assertRaisesRegex(ValueError, "breach inventory"):
            proof.capture(self.source, self.release, self.private, self.accepted)
        self.notice.write_bytes(original)
        self.image_files[0].write_bytes(b"changed")
        with self.assertRaisesRegex(ValueError, "artwork does not match"):
            proof.capture(self.source, self.release, self.private, self.accepted)
        self.assertEqual(list(self.bundles.iterdir()), [])

    def test_changed_release_bytes_prevent_finalization(self):
        proof.capture(self.source, self.release, self.private, self.accepted)
        self.settle()
        self.notice.write_text("{}")
        with self.assertRaisesRegex(ValueError, "changed before settlement"):
            proof.finalize(self.current, self.receipt, self.private, GENERATION)
        self.assertFalse((self.bundles / GENERATION).exists())

    def test_real_template_fields_and_reader_membership(self):
        notice = json.loads(self.notice.read_bytes())
        self.notice.write_bytes(proof._dump({**notice, "dateLabel": "Reported to the Attorney General"}))
        with self.assertRaisesRegex(ValueError, "records differ"):
            proof.capture(self.source, self.release, self.private, self.accepted)
        self.notice.write_bytes(proof._dump(notice))
        good_index = self.events.read_text()
        self.events.write_text(good_index.replace('href="/events/', 'href="https://other.invalid/events/'))
        with self.assertRaisesRegex(ValueError, "invalid breach reader"):
            proof.capture(self.source, self.release, self.private, self.accepted)
        self.events.write_text("<ol></ol>")
        with self.assertRaisesRegex(ValueError, "reader rows differ"):
            proof.capture(self.source, self.release, self.private, self.accepted)
        filing = self.filings / f"{NOTICE}.md"
        projection = json.loads(filing.read_bytes())
        del projection["summary_status"]
        filing.write_bytes(proof._dump(projection))
        self.notice.write_bytes(proof._dump({**notice, "summaryStatus": None, "summary": ""}))
        proof.capture(self.source, self.release, self.private, self.accepted)

    def test_report_markers_cannot_hide_changed_sources(self):
        html = self.release / "events/example/index.html"
        altered = html.read_bytes().replace(b"https://example.test/case", b"https://example.test/other")
        html.write_bytes(altered)
        body, packet, _ = self.accepted["example"]
        self.accepted["example"] = (body, packet, proof._sha(altered))
        with self.assertRaisesRegex(ValueError, "sources or citation targets"):
            proof.capture(self.source, self.release, self.private, self.accepted)

    def test_displayed_timeline_dates_must_match_machine_dates(self):
        from sempervigil.beta_proof_report import verify_report
        html = self.release / "events/example/index.html"
        report = self.accepted["example"][1]["report"]
        report["timeline"] = [{"start": "2026-12-10", "label": "First notice", "text": "Notice appeared."}]
        rendered = html.read_text().replace('<section><h3>Sources',
            '<section><ol class="event-timeline"><li><time datetime="2026-12-10">Dec 10, 2026</time>'
            '<h4>First notice</h4><p>Notice appeared.</p></li></ol></section><section><h3>Sources')
        verify_report(rendered.encode(), report, "SemperVigil Events")
        with self.assertRaisesRegex(ValueError, "timeline differs"):
            verify_report(rendered.replace("Dec 10, 2026", "Dec 11, 2026").encode(), report, "SemperVigil Events")
