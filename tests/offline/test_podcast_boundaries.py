"""Check audible story separation and segment-only cue selection."""
import importlib.util
from hashlib import sha256
from io import BytesIO
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
from urllib.error import HTTPError

path = Path(__file__).resolve().parents[2] / 'deploy/podcast/anvil-job.py'
spec = importlib.util.spec_from_file_location('podcast_job', path)
job = importlib.util.module_from_spec(spec)
spec.loader.exec_module(job)
review_spec = importlib.util.spec_from_file_location("podcast_review", path.with_name("automation.py"))
review = importlib.util.module_from_spec(review_spec)
review_spec.loader.exec_module(review)


class BoundaryTests(unittest.TestCase):
    def test_private_preview_applies_show_pronunciation_without_rewriting_source(self):
        with TemporaryDirectory() as folder:
            root = Path(folder)
            script = root / "script.txt"
            script.write_text("Redis issued an update.")
            bundle = root / "bundle.json"
            bundle.write_text(json.dumps({
                "status": "private_preview_cleared",
                "review_run": "test-review",
                "script_sha256": sha256(script.read_bytes()).hexdigest(),
                "episode_id": "test-episode",
                "edition": "test-edition",
                "turns": [{
                    "speaker": "jason", "text": script.read_text(), "direction": "Read clearly.",
                    "pronunciations": {"rEDIS": "RED iss", "Asterinas": "asterinas"},
                }],
            }))
            requests = [{"voices": [{"name": "Jason", "id": "profile"}]}, {"id": "test-job"}]
            with patch.object(job, "tool", side_effect=requests) as tool:
                job.submit(object(), bundle, script, path.with_name("theme.json"))
            turn = tool.call_args.args[2]["sections"][0]
            self.assertEqual(turn["text"], "Redis issued an update.")
            self.assertEqual(turn["pronunciations"]["Redis"], "reddiss")
            self.assertEqual(turn["pronunciations"]["Asterinas"], "asterinas")
            self.assertNotIn("rEDIS", turn["pronunciations"])

    def test_rubric_excludes_cues_from_speaker_count(self):
        solo = [{"voice": None, "cues": "Intro"}, {"voice": "jason", "text": "Here is the outlook."}]
        panel = [*solo, {"voice": "jorge", "text": "Here is what the report supports."}]
        self.assertEqual(review.delivery_rubric({"segments": solo}), review.SOLO_REVIEW)
        self.assertEqual(review.delivery_rubric({"segments": panel}), review.PANEL_REVIEW)
        atlas_panel = [*panel, {"voice": "atlas", "text": "Welcome to Agent Roundtable."}]
        self.assertIn(review.ROUNDTABLE_PRIMER_REVIEW, review.delivery_rubric({"segments": atlas_panel}))

    def test_focused_review_uses_approved_baseline_for_small_changes(self):
        turns = [{"kind": "narration", "voice": "jason", "text": f"Turn {n}."} for n in range(1, 6)]
        baseline = {"title": "Daily Edition - Test", "segments": turns}
        revised = {"title": baseline["title"], "segments": [dict(turn) for turn in turns]}
        revised["segments"][3]["text"] = "Corrected fourth turn."
        episode = {"script": revised, "review_baseline": {
            "revision": "approved", "script": baseline, "recent_holds": ["Verify the fourth turn."],
        }}
        scope = review.focused_review_input(episode)
        self.assertEqual(scope["approved_revision"], "approved")
        self.assertEqual([change["spoken_turn"] for change in scope["changes"]], [4])
        self.assertEqual([item["segment"] for item in scope["unchanged_neighbors"]], [3, 5])
        self.assertEqual(scope["recent_holds"], ["Verify the fourth turn."])
        revised["segments"][1]["text"] = "New opening."
        self.assertIsNone(review.focused_review_input(episode))

    def test_oversized_review_notes_use_the_existing_retry_budget(self):
        def codex_result(command, **kwargs):
            Path(command[command.index("-o") + 1]).write_text(json.dumps({
                "decision": "hold", "notes": "x" * (review.REVIEW_NOTES_LIMIT + 1),
            }))
            return review.subprocess.CompletedProcess(command, 0)

        episode = {"id": "episode", "current_revision": "rev", "script": {
            "segments": [{"voice": "jason", "text": "Here is the outlook."}],
        }}
        with (
            patch.object(review.subprocess, "run", side_effect=codex_result),
            patch.object(review, "api", return_value={"review_decision": None, "review_attempts": 1}) as api,
        ):
            result = review.review(episode)

        self.assertIn("retry scheduled", result)
        api.assert_called_once_with("review", "episode/review-error", {
            "revision": "rev", "error": "Ada's review notes must contain 1–4000 characters.",
        })

    def test_full_rereview_keeps_prior_decisions_in_view_after_segment_removal(self):
        first = {"voice": "jason", "text": "This is the opening."}
        removed = {"voice": "jason", "text": "This story was outside the edition window."}
        closing = {"voice": "jason", "text": "Here is the revised closing."}
        episode = {
            "current_revision": "new",
            "script": {"segments": [first, closing]},
            "review_baseline": {
                "revision": "approved",
                "script": {"segments": [first, removed]},
                "recent_holds": ["Remove the story outside the edition window."],
            },
        }
        with patch.object(review, "run_review", return_value={"decision": "pass", "notes": "Fixed."}) as run:
            review.review_verdict(episode)

        run.assert_called_once()
        self.assertEqual(run.call_args.args[1]["prior_review"], {
            "approved_revision": "approved",
            "unchanged_segments": [1],
            "recent_holds": episode["review_baseline"]["recent_holds"],
        })
        self.assertEqual(run.call_args.args[1]["script"], episode["script"])

    def test_rejected_review_submission_records_field_without_echoing_notes(self):
        response = HTTPError("", 422, "Unprocessable Entity", {}, BytesIO(json.dumps({
            "detail": [{"loc": ["body", "notes"], "input": "draft review text"}],
        }).encode()))
        episode = {"id": "episode", "current_revision": "rev"}
        verdict = {"decision": "hold", "notes": "draft review text"}
        with (
            patch.object(review, "review_verdict", return_value=verdict),
            patch.object(review, "api", side_effect=[
                response, {"review_decision": None, "review_attempts": 3},
            ]) as api,
        ):
            result = review.review(episode)

        self.assertIn("attempts exhausted", result)
        self.assertNotIn(verdict["notes"], result)
        self.assertEqual(api.call_args.args, ("review", "episode/review-error", {
            "revision": "rev", "error": "Podcast API rejected Ada's verdict with HTTP 422 (fields: notes).",
        }))

    def test_markers_only_affect_the_preceding_turn(self):
        segments = [{'text': 'Opening'}, {'text': 'Story one', 'performance': '[story_start] Clear'},
                    {'text': 'Continued'}, {'text': 'Consumer', 'performance': '[segment_start]'},
                    {'text': 'Story two', 'performance': '[story_start] Clear'}]
        policy = {'segment_transitions': ['a' * 32, 'b' * 32]}
        def apply():
            sections = [{'text': s['text'], 'performance': {'context': s.get('performance', '')}}
                        for s in segments]
            job.apply_boundaries(sections, segments, policy, 'episode-one')
            return sections
        sections = apply()
        self.assertEqual(sections, apply())
        self.assertEqual(sections[0]['pause_ms'], 1400)
        self.assertNotIn('cue_after', sections[0])
        self.assertNotIn('pause_ms', sections[1])
        self.assertIn(sections[2]['cue_after'], policy['segment_transitions'])
        self.assertEqual(sections[3]['pause_ms'], 1400)
        self.assertNotIn('cue_after', sections[3])
        self.assertNotIn('performance', sections[3])
        self.assertEqual(sections[2]['pause_ms'], 250)
        self.assertEqual(sections[4]['performance']['context'], 'Clear')

    def test_transport_timeout_leaves_the_current_job_eligible_for_retry(self):
        episode = {"id": "episode", "current_revision": "rev",
                   "production": {"anvil_job_id": "current-job"}}
        with (
            patch.object(review, "anvil", side_effect=ValueError("Anvil transport timeout")) as anvil,
            patch.object(review, "api") as api,
            patch("builtins.print") as log,
        ):
            self.assertIsNone(review.audio(episode))
        anvil.assert_called_once_with("status", "current-job")
        api.assert_not_called()
        log.assert_called_once_with("episode audio handoff will retry: Anvil transport timeout")

    def test_audio_recovery_targets_clipping_and_real_transcript_edits(self):
        expected = ["The PHP API is ready.", "Correct the setting.", "Close the review."]
        dialogue = {"recognized_text": "The P H P A P I is ready. Check the setting. Close the review.",
                    "turns": [{}, {}, {"raw_clipped_samples": 1}]}
        validation = {"raw_clipped_samples": 1, "long_silence_warning": False}
        theme = path.with_name("theme.json")
        first = job.audio_recovery(expected, dialogue, validation, {"audio_repair_attempts": 0}, theme)
        self.assertEqual((first["action"], first["turns"]), ("repair", [2, 3]))
        with self.assertRaisesRegex(ValueError, "blocked publication.*Unverified speaking turns: 2, 3"):
            job.audio_recovery(expected, dialogue, validation, {"audio_repair_attempts": 3}, theme)

    def test_audio_repair_selects_the_disputed_sentence_and_reports_pinned_audio(self):
        expected = ["The setup is ready. Install patch 4690. The review is closed."]
        heard = ["The setup is ready. Install patch 4960. The review is closed."]
        dialogue = {"sample_rate": 1000, "turns": [{
            "speech_units": ["The setup is ready.", "Install patch 4690.", "The review is closed."],
            "start_sample": 2000, "end_sample": 7200,
            "speech_unit_ranges": [[2000, 3600], [3800, 5100], [5300, 7200]],
        }]}
        validation = {"raw_clipped_samples": 0, "long_silence_warning": False}
        theme = path.with_name("theme.json")
        options = {"turn_transcripts": [[heard[0]]], "audio_url": "/api/v1/jobs/pinned/artifacts/master/mp3"}
        repair = job.audio_recovery(expected, dialogue, validation, {"audio_repair_attempts": 1},
                                    theme, **options)
        self.assertEqual(repair["sentence_repairs"], {"1": [2]})
        with self.assertRaisesRegex(ValueError, r"4690.*4960.*/mp3#t=3.55,5.35"):
            job.audio_recovery(expected, dialogue, validation, {"audio_repair_attempts": 2},
                               theme, **options)

    def test_registered_names_get_one_local_retry_then_can_clear_on_a_close_reading(self):
        theme = path.with_name("theme.json")
        validation = {"raw_clipped_samples": 0, "long_silence_warning": False}
        for name, cue, heard in (("Ivanti", "ee von tee", "Yvonne Te"), ("Nomios", "NOH-mee-ohs", "No Meo")):
            expected = [f"The report says {name} confirmed 4690 cases."]
            recognized = [[f"The report says {heard} confirmed 4690 cases."]]
            dialogue = {"turns": [{"speech_units": expected, "pronunciation_overrides": {name: cue}}]}
            first = job.audio_recovery(expected, dialogue, validation, {}, theme, recognized)
            self.assertEqual(first["sentence_repairs"], {"1": [1]})
            self.assertIsNone(job.audio_recovery(expected, dialogue, validation, {"audio_repair_attempts": 1},
                                                theme, recognized))
            for other in (f"{heard} confirmed 4960", f"{heard} never confirmed 4690",
                          "Microsoft confirmed 4690", "confirmed 4690"):
                changed = [[f"The report says {other} cases."]]
                self.assertIsNotNone(job.audio_recovery(expected, dialogue, validation,
                                                       {"audio_repair_attempts": 1}, theme, changed))

    def test_spoken_equivalents_do_not_hold_natural_delivery(self):
        from transcript_check import equivalent

        pairs = [
            ("A service applications use to reach Microsoft.", "A service application used to reach Microsoft."),
            ("When we only need it to do one job.", "When we only needed to do one job."),
            ("It’s aware of the report.", "It is aware of the report."),
            ("Say a help desk reads incoming mail.", "Saya help desk reads incoming mail."),
            ("I’d open the official Eurostar app.", "Either open the official Eurostar app."),
            ("It announced GPT-6.2 Cyber for select customers.", "It announced GPT 6.2S WIBIR for selected customers."),
        ]
        for expected, heard in pairs:
            with self.subTest(heard=heard):
                self.assertTrue(equivalent(expected, heard))
        for expected, heard in (
            ("They announced GPT-6.2 Cyber.", "They announced GPT 6.3S WIBIR."),
            ("We only need it to do one job.", "We never needed to do one job."),
            ("A service applications use to reach Microsoft.", "A service application used to reach Google."),
            ("I investigated the breach.", "He investigated the breach."),
            ("I’d use that same route.", "It used a different route."),
        ):
            with self.subTest(heard=heard):
                self.assertFalse(equivalent(expected, heard))

    def test_mastered_sentence_evidence_resolves_only_nonmaterial_disputes(self):
        expected = ["The team issued a notice. Install patch 4690."]
        dialogue = {"turns": [{"speech_units": ["The team issued a notice.", "Install patch 4690."]}],
                    "turn_verification": {"sentences": {"1": {
                        "1": "The team issued a notice.", "2": "Install patch 4690.",
                    }}}}
        validation = {"raw_clipped_samples": 0, "long_silence_warning": False}
        theme = path.with_name("theme.json")
        self.assertIsNone(job.audio_recovery(expected, dialogue, validation, {}, theme,
                          [["The theme issued a notice. Install patch 4690."]]))
        self.assertEqual(job.audio_recovery(expected, dialogue, validation, {}, theme,
                         [["The theme issued a notice. Install patch 4960."]])["sentence_repairs"],
                         {"1": [2]})
        self.assertTrue(job.audio_recovery(expected, dialogue, validation, {}, theme,
                        [["The team issued a notice. Do not install patch 4690."]]))

    def test_widespread_transcript_differences_keep_the_approved_script(self):
        expected = ["Our cat looked outside.", "The small bell rang.", "A bright flag moved."]
        dialogue = {"recognized_text": "Our dog looked outside. The small horn rang. A bright kite moved.",
                    "turns": [{}, {}, {}]}
        validation = {"raw_clipped_samples": 0, "long_silence_warning": False}
        theme = path.with_name("theme.json")
        for attempts in (0, 1):
            result = job.audio_recovery(expected, dialogue, validation, {"audio_repair_attempts": attempts}, theme)
            self.assertEqual((result["action"], result["turns"]), ("repair", [1, 2, 3]))
        with self.assertRaisesRegex(ValueError, "blocked publication"):
            job.audio_recovery(expected, dialogue, validation, {"audio_repair_attempts": 2}, theme)

    def test_pronunciation_cue_gets_a_targeted_repair(self):
        expected = ["Orlen said its staffed stations were still closed.", "That is the update."]
        dialogue = {"recognized_text": "Orlen said its staff stations were still closed. That is the update.",
                    "turns": [{}, {}]}
        validation = {"raw_clipped_samples": 0, "long_silence_warning": False}
        result = job.audio_recovery(expected, dialogue, validation, {"audio_repair_attempts": 2},
                                    path.with_name("theme.json"))
        self.assertEqual(result["turns"], [1])
        self.assertEqual(result["overrides"], {1: {"staffed": "staft"}})

    def test_legacy_cue_comment_is_stripped_and_the_spoken_take_is_repaired(self):
        raw = "TOW-ron, first syllable rhymes with cow"
        self.assertEqual(job.pronunciation_cues([f"TAURON={raw}", "Other=stress the first syllable"]),
                         {"TAURON": "TOW-ron"})
        dialogue = {"turns": [{"pronunciation_overrides": {"TAURON": raw}}]}
        validation = {"raw_clipped_samples": 0, "long_silence_warning": False}
        result = job.audio_recovery(["TAURON reopened."], dialogue, validation, {"audio_repair_attempts": 2},
                                    path.with_name("theme.json"), [["TAURON reopened."]])
        self.assertEqual(result["turns"], [1])
        self.assertEqual(result["overrides"], {1: {"TAURON": "TOW-ron"}})

    def test_name_variants_preserve_words_and_numbers_around_the_name(self):
        from transcript_check import turn_transcript_edits

        aliases = {"Ivanti": ["Ivan T"], "Nomios": ["Noh Meos"]}
        target = ["Ivanti attributed the report to Nomios and found 18 cases."]
        good = [["Ivan T attributed the report to Noh Meos and found 18 cases."]]
        self.assertEqual(turn_transcript_edits(target, good, aliases), [])
        wrong_number = [[good[0][0].replace("18", "80")]]
        self.assertEqual([e["changed"] for e in turn_transcript_edits(target, wrong_number, aliases)], ["18"])
        unnamed = [["The report found 18 cases."]]
        self.assertTrue(turn_transcript_edits(target, unnamed, aliases))
        almost = [["Ivante attributed the report to Nomios and found 18 cases."]]
        self.assertTrue(turn_transcript_edits(target, almost))
        self.assertEqual(turn_transcript_edits(target, almost, proper_names=[{"ivanti"}]), [])
        changed_verb = [[almost[0][0].replace("found", "fund")]]
        self.assertEqual([e["changed"] for e in turn_transcript_edits(
            target, changed_verb, proper_names=[{"ivanti"}])], ["found"])

    def test_listening_approval_is_pinned_and_preserves_other_audio_checks(self):
        expected = ["Orlen reopened.", "Install patch 4690."]
        transcripts = [["Orland reopened.", "Install patch 4690."]]
        dialogue = {"turns": [{"artifact": "heard-take", "raw_clipped_samples": 1},
                              {"artifact": "other-take"}]}
        policy = {"listening_approvals": {"job": {
            "mp3_sha256": "heard-mp3", "turns": {"1": "heard-take"},
        }}}
        theme = path.with_name("theme.json")
        audio = {"sha256": "heard-mp3"}
        validation = {"raw_clipped_samples": 0, "long_silence_warning": False}
        approved = job.listening_approved_turns(policy, "job", audio, dialogue)
        self.assertEqual(approved, (1,))
        self.assertEqual(job.listening_approved_turns(policy, "job", {"sha256": "new-mp3"}, dialogue), ())
        self.assertEqual(job.listening_approved_turns(policy, "other-job", audio, dialogue), ())
        self.assertEqual(job.listening_approved_turns(
            policy, "job", audio, {"turns": [{"artifact": "new-take"}]}), ())
        self.assertIsNone(job.audio_recovery(expected, dialogue, validation, {}, theme, transcripts,
                                            listened_turns=approved))
        bad_patch = [[transcripts[0][0], "Install patch 4691."]]
        self.assertEqual(job.audio_recovery(expected, dialogue, validation, {}, theme, bad_patch,
                                            listened_turns=approved)["turns"], [2])
        self.assertEqual(job.audio_recovery(expected, dialogue, {**validation, "raw_clipped_samples": 1},
                                            {}, theme, transcripts, listened_turns=approved)["turns"], [1])

    def test_abrupt_final_word_triggers_a_targeted_retry(self):
        expected = ["We’ll get into what happened."]
        transcripts = [["We'll get into what happ-"], ["We'll get into what happened."]]
        turn = {"end_sample": 120000, "speech_end_sample": 118080}
        dialogue = {"sample_rate": 48000, "turns": [turn]}
        validation = {"raw_clipped_samples": 0, "long_silence_warning": False}
        theme = path.with_name("theme.json")
        result = job.audio_recovery(expected, dialogue, validation, {}, theme, transcripts)
        self.assertEqual(result["turns"], [1])
        turn["speech_end_sample"] = 115440
        self.assertIsNone(job.audio_recovery(expected, dialogue, validation, {}, theme, transcripts))

    def test_long_headline_tease_synthesizes_the_last_sentence_separately(self):
        text = ("We are following the news across the weekend, including service outages, recovery updates, "
                "and questions about where customers can get help. We’ll get into what happened.")
        section = {"text": text}
        job.split_headline_signoff(section)
        self.assertEqual(section["text"], text)
        self.assertEqual(section["within_turn_pauses"],
                         [{"after": "and questions about where customers can get help.", "pause_ms": 200}])

    def test_repair_keeps_previous_cues_and_approved_text(self):
        from anvil_client import Client

        script = {"segments": [
            {"voice": "jason", "text": "Orlen gave an update."},
            {"voice": "jason", "text": "The staffed stations were still closed."},
        ]}
        current = {"edition_slot": 1, "edition_date": "2026-12-21", "title": "Daily Edition - Test",
                   "script": script, "production": {"review_decision": "pass", "anvil_job_id": "old-job"}}
        prior = [{"pronunciation_overrides": {"Orlen": "OR len"}}, {}]
        result = [{"voices": [{"name": "Jason", "id": "profile"}]}, {"id": "new-job", "status": "queued"}]
        with (
            TemporaryDirectory() as folder,
            patch.object(job, "audio_api"),
            patch.object(job, "reviewed_episode", return_value=current),
            patch.object(Client, "authorized"),
            patch.object(job, "tool", side_effect=result) as tool,
        ):
            theme = Path(folder) / "theme.json"
            theme.write_text(json.dumps({
                "intro": "a" * 32, "outro": "b" * 32, "daily_headlines": "c" * 32,
                "public_music_approved": True, "public_voice_references": {"jason": "d" * 32},
            }))
            job.render("episode", "revision", theme,
                       repair=("old-job", [2], {2: {"staffed": "staft"}}, prior))
        request = tool.call_args.args[2]
        self.assertEqual(request["regenerate_turns"], [2])
        self.assertEqual([section["text"] for section in request["sections"]],
                         [segment["text"] for segment in script["segments"]])
        self.assertEqual(request["sections"][0]["pronunciations"]["Orlen"], "OR len")
        self.assertNotIn("seed", request["sections"][0])
        self.assertEqual(request["sections"][1]["pronunciations"]["staffed"], "staft")

    def test_audio_recovery_checks_formatting_and_missing_recognition(self):
        theme = path.with_name("theme.json")
        expected = ["Node dot J S and P H P F P M need the patch. Use 9.4.0.33."]
        valid = {"recognized_text": "Node.js and PHP FPM need the patch. Use 9.4.0.33.", "turns": [{}]}
        validation = {"raw_clipped_samples": 0, "long_silence_warning": False}
        self.assertIsNone(job.audio_recovery(expected, valid, validation, {}, theme))
        different_version = dict(valid, recognized_text=valid["recognized_text"].replace(".33", ".34"))
        self.assertEqual(job.audio_recovery(expected, different_version, validation, {}, theme)["turns"], [1])
        missing = dict(valid, recognized_text=None)
        self.assertEqual(job.audio_recovery(expected, missing, validation, {}, theme)["action"], "repair")
        with self.assertRaisesRegex(ValueError, "no usable recognition"):
            job.audio_recovery(expected, missing, validation, {"audio_repair_attempts": 2}, theme)
        silence = dict(validation, long_silence_warning=True, longest_quiet_seconds=13)
        self.assertEqual(job.audio_recovery(expected, valid, silence, {}, theme)["action"], "repair")

    def test_worker_resumes_interruption_and_reports_terminal_failure(self):
        production = {"anvil_job_id": "job", "checkpoint_resume_attempts": 0}
        episode = {"id": "episode", "current_revision": "rev", "production": production}
        interruption = {"status": "interrupted"}
        inference_failure = {"status": "failed", "error_code": "inference_failed"}
        for status in (interruption, inference_failure):
            with (self.subTest(status=status),
                  patch.object(review, "api", return_value={"checkpoint_resume_attempts": 1}) as api,
                  patch.object(review, "anvil", side_effect=[status, {"status": "queued"}]) as anvil):
                self.assertIsNone(review.audio(episode))
                api.assert_called_once_with("audio", "episode/production", {
                    "revision": "rev", "anvil_job_id": "job", "reserve_checkpoint_resume": True,
                })
                anvil.assert_called_with("resume", "job")

        production["checkpoint_resume_attempts"] = 2
        with (patch.object(review, "api") as api,
              patch.object(review, "anvil", return_value=inference_failure) as anvil):
            problem = review.audio(episode)
            anvil.assert_called_once_with("status", "job")
            self.assertIn("requires attention", problem)
            self.assertIn("after two checkpoint retries", api.call_args.args[2]["error"])

    def test_worker_routes_overlong_episodes_back_to_maya(self):
        episode = {"id": "episode", "current_revision": "rev", "production": {"anvil_job_id": "job"},
                   "script": {"segments": [{"kind": "intro_music"}, {"text": "Opening."}, {"text": "End."}]}}
        with (patch.object(review, "api") as api,
              patch.object(review, "anvil", return_value={"status": "failed",
                                                        "message": "The raw episode exceeds 25 minutes."})):
            self.assertIsNone(review.audio(episode))
            notes = api.call_args.args[2]["audio_wording_notes"]
            self.assertIn("1, 2", notes)
            self.assertIn("Shorten the script", notes)

    def test_temporary_dns_failure_keeps_active_render_in_queue(self):
        episode = {"id": "episode", "current_revision": "rev", "production": {"anvil_job_id": "job"}}
        with (patch.object(review, "api") as api,
              patch.object(review, "anvil", side_effect=ValueError(
                  "[Errno -3] Temporary failure in name resolution")),
              patch("builtins.print") as log):
            self.assertIsNone(review.audio(episode))
        api.assert_not_called()
        self.assertIn("audio handoff will retry", log.call_args.args[0])

    def test_exhausted_reviewer_errors_report_failure(self):
        episode = {"id": "episode", "current_revision": "rev"}
        state = {"review_decision": None, "review_attempts": 3}
        with (patch.object(review, "review_verdict", side_effect=ValueError("review unavailable")),
              patch.object(review, "api", return_value=state) as api):
            self.assertIn("attempts exhausted", review.review(episode))
            self.assertEqual(api.call_args.args[1], "episode/review-error")

    def test_terminal_failure_is_visible_after_correction_queue_is_checked(self):
        episode = {"id": "episode", "current_revision": "rev"}
        with (patch("sys.argv", ["automation.py", "audio"]),
              patch.object(review, "api", side_effect=[{"items": [episode]}, episode]),
              patch.object(review, "audio", return_value="episode requires attention"),
              patch.object(review, "wake_correction", return_value=[]) as wake):
            with self.assertRaisesRegex(SystemExit, "episode requires attention"):
                review.main()
            wake.assert_called_once()

    def test_turn_verification_is_bound_to_the_recording_and_checks_each_turn(self):
        dialogue = {"turns": [{"artifact": "take-one"}, {"artifact": "take-two"}],
                    "recognized_text": "This legacy transcript is irrelevant."}
        dialogue["turn_verification"] = {
            "schema": 1, "job": "job-one", "mp3_sha256": "digest", "turns": ["take-one", "take-two"],
            "transcripts": {"whisper-small.en-mlx": ["The amount was £102,900.", "Install patch 4690."],
                            "whisper-small-multilingual": ["The amount was 102,900.", "Install patch 40690."]},
        }
        transcripts = job.checked_turn_transcripts(dialogue, "job-one", {"sha256": "digest"})
        checked = job.audio_recovery(
            ["The amount was 102900 pounds.", "Install patch 4690."], dialogue,
            {"raw_clipped_samples": 0, "long_silence_warning": False}, {}, path.with_name("theme.json"), transcripts)
        self.assertIsNone(checked)
        with self.assertRaisesRegex(ValueError, "does not match"):
            job.checked_turn_transcripts(dialogue, "other-job", {"sha256": "digest"})
        with self.assertRaisesRegex(ValueError, "Unverified speaking turns: 2"):
            job.audio_recovery(
                ["The amount was 102900 pounds.", "Install patch 4691."], dialogue,
                {"raw_clipped_samples": 0, "long_silence_warning": False},
                {"audio_repair_attempts": 2}, path.with_name("theme.json"), transcripts)

    def test_transcript_normalizes_scales_without_losing_money_or_identifiers(self):
        from transcript_check import equivalent

        self.assertTrue(equivalent("ten point nine million", "10,900,000"))
        self.assertTrue(equivalent("two point four five million", "2,450,000"))
        self.assertFalse(equivalent("two point four five million", "2,540,000"))
        self.assertTrue(equivalent("One billion dollars", "$1 billion"))
        self.assertTrue(equivalent("Jay Deen spoke Sunday.", "Jay Dean spoke Sunday."))
        self.assertFalse(equivalent("Jay Deen spoke Sunday.", "Jay Dean spoke Saturday."))
        self.assertTrue(equivalent("Four lookalike apps.", "Four look alike apps."))
        self.assertFalse(equivalent("Four lookalike apps.", "Five look alike apps."))
        self.assertFalse(equivalent("One billion dollars", "one billion"))
        self.assertFalse(equivalent("Patch BNSF four six nine zero", "Patch BNSF 40690"))
        self.assertTrue(equivalent("Install version twenty-seven point three point one.", "Install version 27.3.1."))
        self.assertFalse(equivalent("Install version twenty-seven point three point one.", "Install version 27.3.2."))
        self.assertTrue(equivalent("From twenty twenty through twenty twenty-one.", "From 2020 through 2021."))
        self.assertFalse(equivalent("From twenty twenty through twenty twenty-one.", "From 2020 through 2022."))
        self.assertTrue(equivalent("Upgrade to nine point four point zero point zero three three.",
                                   "Upgrade to 9.4.0.033."))
        self.assertFalse(equivalent("Upgrade to nine point four point zero point zero three three.",
                                    "Upgrade to 9.4.0.33."))
        self.assertTrue(equivalent("Breached in twenty twenty-four.", "Breached in 2024."))
        self.assertTrue(equivalent("The deadline is December thirty-first, twenty twenty-six.",
                                   "The deadline is December 31, 2026."))
        self.assertFalse(equivalent("The deadline is December thirty-first, twenty twenty-six.",
                                    "The deadline is December 30, 2026."))
        self.assertTrue(equivalent("LiteLLM and DMARC", "Light L L M and dee-mark"))
        self.assertFalse(equivalent("LiteLLM and DMARC", "Lite L L M and DKIM"))
        self.assertTrue(equivalent("It reopened at 1:17 Saturday morning.", "It reopened at 1.17 Saturday morning."))
        self.assertFalse(equivalent("It reopened at 1:17 Saturday morning.", "It reopened at 1.27 Saturday morning."))
        self.assertTrue(equivalent("Requires version C 26.11.", "Requires version C26 11."))
        self.assertFalse(equivalent("Requires version C 26.11.", "Requires version C26 01."))
        self.assertTrue(equivalent("Mitel named MiCollab and MiVoice.", "My Tel named my collab and my voice."))
        self.assertFalse(equivalent("Mitel named MiCollab and MiVoice.", "My Tel named my collab and another product."))

    def test_segment_marker_requires_audio_pool(self):
        with self.assertRaises(ValueError):
            job.apply_boundaries([{}, {}], [{'text': 'a'}, {'text': 'b', 'performance': '[segment_start]'}], {}, 'id')


if __name__ == '__main__':
    unittest.main()
