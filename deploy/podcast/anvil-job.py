"""Submit a reviewed CyberNews dialogue or stage a completed Anvil preview."""
import argparse
from contextlib import closing
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import random
import sys
from tempfile import NamedTemporaryFile
from urllib.parse import urlsplit
from urllib.request import Request, build_opener
from uuid import UUID

def authorized_anvil_client():
    from anvil_client import Client

    return Client.authorized()


def theme_assets(theme_path):
    theme = json.loads(theme_path.read_text())
    assets = {role: theme.get(role) for role in ("intro", "outro")}
    if not all(isinstance(asset, str) and re.fullmatch(r"[a-f0-9]{32}", asset)
               for asset in assets.values()):
        raise ValueError("Configure both approved Anvil music assets in the CyberNews theme file.")
    return assets


def tool(client, name, arguments):
    from anvil_mcp import call

    response = call(client, name, arguments)
    return json.loads(response["content"][0]["text"])


def submit(client, bundle_path, script_path, theme_path):
    bundle = json.loads(bundle_path.read_text())
    revision = sha256(script_path.read_bytes()).hexdigest()
    if bundle.get("status") != "private_preview_cleared" or bundle.get("script_sha256") != revision:
        raise ValueError("A reviewed script and matching private preview bundle are required.")
    if not bundle.get("review_run"):
        raise ValueError("The bundle requires an independent review receipt.")
    voices = tool(client, "list_voice_profiles", {})["voices"]
    names = {"jason": "Jason", "natalia": "Natália", "jorge": "Jorge",
             "kate": "Kate", "alex": "Alex", "ada": "Ada", "atlas": "Atlas"}
    defaults = pronunciation_guide(theme_path, json.loads(theme_path.read_text()))
    sections = []
    for turn in bundle["turns"]:
        name = names[turn["speaker"]]
        matches = [voice for voice in voices if voice["name"].casefold() == name.casefold()]
        if len(matches) != 1:
            raise ValueError(f"Expected one authorized Anvil voice named {name}.")
        section = {"speaker": name, "profile": matches[0]["id"], "text": turn["text"],
                   "performance": {"context": turn["direction"]}}
        # These timing controls apply after this turn. Zero is an explicit setting.
        for field in ("transition", "pause_ms", "overlap_ms", "pace"):
            if field in turn:
                section[field] = turn[field]
        if cues := merged_pronunciations(defaults, turn.get("pronunciations", {})):
            section["pronunciations"] = cues
        sections.append(section)
    music = theme_assets(theme_path)
    theme_revision = sha256(json.dumps([music, sections], sort_keys=True).encode()).hexdigest()
    request = {"name": f"CyberNews {bundle['edition']} private preview",
               "assembly": "conversation", "delivery_format": "mp3", "sections": sections,
               **music,
               "idempotency_key": f"cybernews-{bundle['episode_id']}-{revision[:20]}-{theme_revision[:12]}"}
    return tool(client, "assemble_episode", request)


def stage(client, job, folder):
    status = tool(client, "get_job_status", {"job": job})
    if status["status"] not in {"complete", "completed"}:
        print(json.dumps({key: status.get(key) for key in ("id", "status", "message", "error")}))
        return 1
    delivery = status["delivery"]["mp3"]
    path = urlsplit(delivery["url"]).path
    if not re.fullmatch(rf"/api/v1/jobs/{job}/artifacts/[a-f0-9]{{32}}/mp3", path):
        raise ValueError("The receipt does not point to this job's MP3.")
    audio = client.request(path, limit=48 * 1024 * 1024)
    if sha256(audio).hexdigest() != delivery["sha256"] or len(audio) != delivery["bytes"]:
        raise ValueError("The MP3 did not match its receipt.")
    timeline = tool(client, "get_episode_dialogue", {"job": job})
    folder.mkdir(mode=0o700, parents=True, exist_ok=True)
    for name, data in (
        ("preview.mp3", audio),
        ("anvil-receipt.json", json.dumps(status, indent=2).encode()),
        ("anvil-dialogue.json", json.dumps(timeline, indent=2).encode()),
    ):
        target = folder / name
        with NamedTemporaryFile(dir=folder, delete=False) as stream:
            temporary = Path(stream.name)
            try:
                stream.write(data)
                stream.close()
                temporary.replace(target)
            finally:
                temporary.unlink(missing_ok=True)
    print(json.dumps({"job": job, "bytes": len(audio), "sha256": delivery["sha256"]}))
    return 0


def audio_api(episode):
    origin = os.environ["SV_PODCAST_MCP_ORIGIN"].rstrip("/")
    configured = urlsplit(origin)
    if ((configured.scheme != "https"
         and origin != "http://sempervigil-admin:8000")
            or configured.path or configured.query or configured.fragment or configured.username
            or not configured.hostname):
        raise ValueError("Invalid SemperVigil audio origin")
    credential = Path(os.environ["SV_PODCAST_AUDIO_TOKEN_FILE"]).read_text().strip()
    from urllib.request import HTTPRedirectHandler

    class NoRedirect(HTTPRedirectHandler):
        def redirect_request(self, *args, **kwargs):
            return None

    opener = build_opener(NoRedirect())
    episode_url = f"{origin}/v1/podcast/audio/{episode}"

    def send(path="", method="GET", body=None, content_type="application/json"):
        request = Request(episode_url + path, method=method, data=body, headers={
            "Authorization": f"Bearer {credential}", "Content-Type": content_type,
        })
        with closing(opener.open(request, timeout=90)) as response:
            return json.load(response)

    return send


def reviewed_episode(send, revision):
    current = send()
    if current["current_revision"] != revision:
        raise ValueError("The episode no longer has the reviewed script revision.")
    return current


def spoken_cue(value):
    """Keep the spoken form only, including in older drafts that mixed in notes."""
    spoken = re.split(r"[,;:()\n]", value, maxsplit=1)[0].strip()
    if (not 0 < len(spoken) <= 100 or len(spoken.split()) > 12
            or not re.fullmatch(r"[\w .’'\-–]+", spoken)
            or re.search(r"\b(?:syllables?|rhymes?|pronounc\w*|stress\w*|sounds like|as in)\b",
                         spoken, re.IGNORECASE)):
        return None
    return spoken


def pronunciation_cues(entries):
    cues = {}
    for entry in entries:
        written, separator, spoken = entry.partition("=")
        written = written.strip()
        if separator and 0 < len(written) <= 80 and "\n" not in written and (cue := spoken_cue(spoken)):
            cues[written] = cue
    return cues


def pronunciation_guide(theme_path, policy):
    name = policy.get("pronunciation_guide")
    if name is None:
        return policy.get("pronunciation_defaults", {})
    if not isinstance(name, str) or not re.fullmatch(r"[a-zA-Z0-9_-]+\.json", name):
        raise ValueError("The pronunciation guide must be a JSON file beside the theme")
    guide = json.loads(theme_path.with_name(name).read_text())
    if not isinstance(guide, dict):
        raise ValueError("The pronunciation guide must map written names to spoken cues")
    cues = {}
    used = set()
    for written, entry in guide.items():
        spoken = entry.get("spoken") if isinstance(entry, dict) else None
        if (not isinstance(spoken, str) or "=" in written
                or pronunciation_cues([f"{written}={spoken}"]) != {written: spoken}
                or written.casefold() in used):
            raise ValueError(f"Invalid or duplicate pronunciation entry: {written}")
        used.add(written.casefold())
        cues[written] = spoken
    return cues


def merged_pronunciations(defaults, episode_cues):
    locked = {term.casefold() for term in defaults}
    return {term: cue for term, cue in episode_cues.items() if term.casefold() not in locked} | defaults


def apply_boundaries(sections, segments, policy, episode):
    """Apply nonspoken program/story markers to the preceding Anvil turn."""
    pool = policy.get("segment_transitions", [])
    if any(not isinstance(asset, str) or not re.fullmatch(r"[a-f0-9]{32}", asset) for asset in pool):
        raise ValueError("Invalid segment transition asset")
    rng = random.Random(str(episode))  # Stable when repairing/retrying the same episode.
    for index, segment in enumerate(s for s in segments if s.get("text")):
        direction = segment.get("performance") or ""
        # Control markers are not vocal performance instructions.
        if section_direction := sections[index].get("performance"):
            context = re.sub(r"^\[(?:story|segment)_start\]\s*", "", section_direction["context"]).strip()
            if context:
                section_direction["context"] = context
            else:
                sections[index].pop("performance")
        if not index:
            continue
        previous = sections[index - 1]
        if direction.startswith("[segment_start]"):
            if not pool:
                raise ValueError("A segment boundary requires the approved transition pool")
            previous.update(cue_after=rng.choice(pool), pause_ms=policy.get("segment_pause_ms", 250), overlap_ms=0)
        elif direction.startswith("[story_start]"):
            previous.update(pause_ms=policy.get("story_pause_ms", 1400), overlap_ms=0)


def split_headline_signoff(section):
    """Synthesize the final sentence separately in longer headline teases."""
    text = " ".join(section["text"].split())
    sentences = re.split(r"(?<=[.!?]) (?=[A-Z])", text)
    if len(text.split()) < 25 or len(sentences) < 2 or len(sentences[-1].split()) < 4:
        return
    anchor = " ".join(sentences[-2].split()[-8:])
    if len(anchor) <= 200 and len(re.findall(r"(?<!\w)" + re.escape(anchor) + r"(?!\w)", text)) == 1:
        section["within_turn_pauses"] = [{"after": anchor, "pause_ms": 200}]


def render(episode, revision, theme_path, *, repair=None, sentence_repairs=None):
    send = audio_api(episode)
    current = reviewed_episode(send, revision)
    if not (current.get("production") and current["production"]["review_decision"] == "pass"):
        raise ValueError("An independent pass must be recorded for this exact revision.")
    client = authorized_anvil_client()
    music = theme_assets(theme_path)
    policy = json.loads(theme_path.read_text())
    spoken_roles = {segment["voice"] for segment in current["script"]["segments"] if segment.get("text")}
    slot = current.get("edition_slot")
    if slot == 3 or (slot == 1 and current.get("edition_date", "") >= "2026-12-19"):
        if spoken_roles != {"jason"}:
            raise ValueError("Daily Edition after the cutover requires only Jason.")
        music["opening_bed"] = policy["daily_headlines"]
    if slot == 2:
        if "atlas" not in spoken_roles or len(spoken_roles) < 2 or "jason" in spoken_roles:
            raise ValueError("Agent Roundtable requires Atlas and at least one other agent.")
        music["intro"] = policy["roundtable_intro"]
    references = policy.get("public_voice_references", {})
    if not policy.get("public_music_approved"):
        raise ValueError("Podcast theme public-use clearance is missing.")
    voices = {v["name"]: v["id"] for v in tool(client, "list_voice_profiles", {})["voices"]}
    roles = {"jason": "Jason", "natalia": "Natália", "jorge": "Jorge", "kate": "Kate",
             "alex": "Alex", "ada": "Ada", "atlas": "Atlas"}
    defaults = pronunciation_guide(theme_path, policy)
    cues = merged_pronunciations(defaults, pronunciation_cues(current["script"].get("pronunciations", [])))
    sections = []
    for segment in current["script"]["segments"]:
        if not segment.get("text"):
            continue
        name = roles.get(segment["voice"])
        if name not in voices or not re.fullmatch(r"[a-f0-9]{32}", references.get(segment["voice"], "")):
            raise ValueError(f"No approved Anvil voice for {segment['voice']}")
        section = {"speaker": name, "profile": voices[name], "engine": "qwenbase",
                   "reference": references[segment["voice"]], "text": segment["text"]}
        if segment.get("performance"):
            section["performance"] = {"context": segment["performance"][:300]}
        if cues:
            section["pronunciations"] = cues
        if "opening_bed" in music and not sections:
            section["pause_ms"] = 850
            split_headline_signoff(section)
        sections.append(section)
    apply_boundaries(sections, current["script"]["segments"], policy, episode)
    render_key = sha256(json.dumps([music, sections], sort_keys=True).encode()).hexdigest()[:18]
    request = {
        "name": current["title"], "assembly": "conversation", "dialogue_processing": "balanced",
        "delivery_format": "mp3", "sections": sections, **music,
        "idempotency_key": f"cybernews-{episode}-{revision[:20]}-{render_key}",
    }
    if repair:
        job, turns, overrides, previous_turns = repair
        production = current["production"]
        if production["anvil_job_id"] != job or production.get("audio_repair_attempts", 0) >= 2 + bool(overrides):
            raise ValueError("The failed job is no longer eligible for automatic repair.")
        attempt = production.get("audio_repair_attempts", 0) + 1
        for index, (section, previous) in enumerate(zip(sections, previous_turns, strict=True), 1):
            prior_cues = {term: clean for term, value in (previous.get("pronunciation_overrides") or {}).items()
                          if (clean := spoken_cue(value))}
            cues = merged_pronunciations(overrides.get(index, {}), prior_cues)
            if cues:
                section["pronunciations"] = merged_pronunciations(cues, section.get("pronunciations", {}))
            if index in turns:
                section["seed"] = int(sha256(f"{revision}:{attempt}:{index}".encode()).hexdigest()[:8], 16)
        request.update(reuse_job=job, regenerate_turns=turns,
                       idempotency_key=f"cybernews-{episode}-{revision[:20]}-repair-{attempt}-{job[:12]}")
        if sentence_repairs:
            request["sentence_repairs"] = sentence_repairs
    elif reuse_job := current["production"].get("audio_reuse_job_id"):
        source = tool(client, "get_job_status", {"job": reuse_job})
        if source["status"] in {"complete", "completed"}:
            request["reuse_job"] = reuse_job
    result = tool(client, "assemble_episode", request)
    if not result.get("id"):
        raise ValueError("Anvil refused the episode request")
    print(json.dumps({key: result[key] for key in ("id", "status")} | {"repair": bool(repair), "pronunciation_repair": bool(repair and repair[2])}))
    return 0


def checked_turn_transcripts(dialogue, job, media):
    evidence = dialogue.get("turn_verification")
    if evidence is None:
        return None
    models = {"whisper-small.en-mlx", "whisper-small-multilingual"}
    supported = models | {"whisper-large-v3-turbo"}
    transcripts = evidence.get("transcripts", {})
    turns = dialogue["turns"]
    if (evidence.get("schema") != 1 or evidence.get("job") != job
            or evidence.get("mp3_sha256") != media["sha256"]
            or evidence.get("turns") != [turn["artifact"] for turn in turns]
            or not models <= set(transcripts) <= supported
            or any(not isinstance(values, list) or len(values) != len(turns)
                   or any(not isinstance(value, str) or len(value) > 8000 for value in values)
                   for values in transcripts.values())):
        raise ValueError("The turn verification receipt does not match the rendered audio.")
    sentences = evidence.get("sentences", {})
    if not isinstance(sentences, dict) or len(sentences) > len(turns):
        raise ValueError("Invalid sentence verification receipt.")
    for turn_index, units in sentences.items():
        if not turn_index.isascii() or not turn_index.isdecimal() or not 1 <= int(turn_index) <= len(turns):
            raise ValueError("Invalid sentence verification turn.")
        count = len(turns[int(turn_index)-1].get("speech_units", []))
        if not isinstance(units, dict) or len(units) > count or any(
            not unit.isascii() or not unit.isdecimal() or not 1 <= int(unit) <= count
            or not isinstance(text, str) or len(text) > 2000 for unit, text in units.items()
        ):
            raise ValueError("Invalid sentence verification evidence.")
    return list(transcripts.values())


def listening_approved_turns(policy, job, media, dialogue):
    """Accept a listening decision only for the exact mastered audio and take."""
    approval = policy.get("listening_approvals", {}).get(job)
    if not approval or approval["mp3_sha256"] != media["sha256"]:
        return ()
    approved = approval["turns"]
    return tuple(index for index, turn in enumerate(dialogue["turns"], 1)
                 if turn["artifact"] == approved.get(str(index)))


def terminal_cutoff_turns(expected, dialogue, transcripts):
    """Use corroborating timing and a transcribed unfinished last word."""
    from transcript_check import normalize

    rate = dialogue.get("sample_rate", 48000)
    cutoffs = set()
    for index, (target, turn, *observations) in enumerate(
        zip(expected, dialogue["turns"], *transcripts, strict=True), 1
    ):
        tail = turn.get("end_sample", 0) - turn.get("speech_end_sample", 0)
        if not 0 < tail <= .045 * rate:
            continue
        words = normalize(target)
        if not words:
            continue
        for observation in observations:
            if not re.search(r"[a-zA-Z][-–—]\s*$", observation):
                continue
            heard = normalize(observation)
            if (heard and heard[:-1] == words[:-1] and len(heard[-1]) >= 3
                    and heard[-1] != words[-1] and words[-1].startswith(heard[-1])):
                cutoffs.add(index)
                break
    return cutoffs


def sentence_indexes(expected, units, differences):
    from itertools import accumulate
    from transcript_check import normalize

    words = [normalize(unit) for unit in units]
    if not words or [word for sentence in words for word in sentence] != normalize(expected):
        return []
    if any("reference_start" not in edit for edit in differences):
        return []
    offsets = [(edit["reference_start"], edit["reference_end"]) for edit in differences]
    bounds = [0, *accumulate(map(len, words))]
    return [index for index, (start, end) in enumerate(zip(bounds, bounds[1:]), 1)
            if any(start <= left <= end if left == right else left < end and right > start
                   for left, right in offsets)]


def supported_sentence_edit(expected, dialogue, edit, aliases, names, phonetics=None):
    from transcript_check import normalize, recognized_words

    # Keep amounts, dates, versions and negations on the stricter turn gate.
    material = re.compile(
        r"\d|n['’]t\b|\b(?:no|not|never|none|without|cannot|dollars?|euros?|pounds?|yen|cents?|percent|"
        r"monday|tuesday|wednesday|thursday|friday|saturday|sunday|january|february|march|april|may|june|"
        r"july|august|september|october|november|december)\b"
    )
    if any(material.search(edit[field]) for field in ("changed", "recognized")):
        return False
    turn = edit["turns"][0]
    units = dialogue["turns"][turn - 1].get("speech_units", [])
    choices = sentence_indexes(expected[turn - 1], units, [edit])
    sentences = dialogue.get("turn_verification", {}).get("sentences", {}).get(str(turn), {})
    return bool(choices) and all(
        (reference := normalize(units[index-1])) ==
        recognized_words(reference, sentences.get(str(index), ""), aliases, names, phonetics)
        for index in choices
    )


def disputed_sentences(expected, dialogue, edits, whole_turns):
    groups = {}
    for edit in edits:
        if len(edit["turns"]) == 1:
            groups.setdefault(edit["turns"][0], []).append(edit)
    repairs = {}
    remaining = 32
    for turn, differences in groups.items():
        if turn in whole_turns:
            continue
        units = dialogue["turns"][turn - 1].get("speech_units", [])
        if not units:
            continue
        selected = sentence_indexes(expected[turn - 1], units, differences)
        if 0 < len(selected) <= remaining:
            repairs[str(turn)] = selected
            remaining -= len(selected)
    return repairs


def audio_recovery(expected, dialogue, validation, production, theme,
                   turn_transcripts=None, *, listened_turns=(), audio_url=None):
    """Repair audio against the approved script or report the failed verification."""
    from transcript_check import equivalent, normalize, transcript_edits, turn_transcript_edits

    recognized = dialogue.get("recognized_text") or ""
    has_transcript = turn_transcripts is not None or bool(recognized.strip())
    policy = json.loads(theme.read_text())
    cutoffs = set()
    attempts = production.get("audio_repair_attempts", 0)
    if turn_transcripts is not None:
        names = [
            {word for term in (turn.get("pronunciation_overrides") or {})
             if term.isalpha() and term[0].isupper() and not term.isupper()
             for word in normalize(term)}
            for turn in dialogue["turns"]
        ]
        aliases = policy.get("name_aliases", {})
        phonetics = [
            {" ".join(normalize(term)): [term, cue, *aliases.get(term, ())]
             for term, cue in (turn.get("pronunciation_overrides") or {}).items()
             if term[0].isupper() and not term.isupper() and not any(char.isdigit() for char in term)
             and spoken_cue(cue)}
            for turn in dialogue["turns"]
        ] if attempts else [{} for _ in dialogue["turns"]]
        edits = [edit for edit in turn_transcript_edits(
            expected, turn_transcripts, aliases, proper_names=names, phonetics=phonetics)
                 if edit["turns"][0] not in listened_turns
                 and not supported_sentence_edit(expected, dialogue, edit, aliases, names[edit["turns"][0]-1],
                                                 phonetics[edit["turns"][0]-1])]
        cutoffs = terminal_cutoff_turns(expected, dialogue, turn_transcripts)
    else:
        edits = transcript_edits(expected, recognized) if (
            has_transcript and not equivalent(" ".join(expected), recognized)
        ) else []
    clip_count = validation.get("raw_clipped_samples", 0)
    silence = bool(validation.get("long_silence_warning"))
    clipped = {index for index, turn in enumerate(dialogue["turns"], 1)
               if clip_count and turn.get("raw_clipped_samples", 0)}
    wording = {turn for edit in edits for turn in edit["turns"]}
    malformed_cues = {}
    for index, (text, turn) in enumerate(zip(expected, dialogue["turns"], strict=True), 1):
        for term, value in (turn.get("pronunciation_overrides") or {}).items():
            clean = spoken_cue(value)
            if clean != value and re.search(r"(?<!\w)" + re.escape(term) + r"(?!\w)", text, re.IGNORECASE):
                malformed_cues.setdefault(index, {})[term] = clean or term
    problems = []
    if clip_count:
        where = " in spoken turns " + ", ".join(map(str, sorted(clipped))) if clipped else ""
        problems.append(f"Anvil detected {clip_count} clipped raw samples{where}.")
    if silence:
        quiet = validation.get("longest_quiet_seconds")
        duration = f" ({quiet} seconds)" if quiet is not None else ""
        problems.append(f"Anvil detected an excessive continuous pause{duration}.")
    if not has_transcript:
        problems.append("Anvil returned no usable recognition text.")
    if cutoffs:
        problems.append("Possible cut-off final word in speaking turns "
                        + ", ".join(map(str, sorted(cutoffs))) + ".")
    if malformed_cues:
        problems.append("Pronunciation instructions were embedded in speaking turns "
                        + ", ".join(map(str, sorted(malformed_cues))) + ".")

    if not (problems or wording):
        return None

    affected = sorted(clipped | wording | cutoffs | set(malformed_cues))
    # When quality diagnostics cannot identify a turn, allow a whole-episode retry from fresh takes.
    retry_turns = list(range(1, len(expected) + 1)) if (silence or not has_transcript or clip_count and not clipped) else affected
    fallback = policy.get("pronunciation_repair", {})
    overrides = {}
    for edit in edits:
        for turn in edit["turns"]:
            applied = dialogue["turns"][turn - 1].get("pronunciation_overrides") or {}
            # Keep the syllables and stress of an approved cue, trying spaces
            # where the first take used hyphens between syllables.
            candidates = {
                " ".join(normalize(term)): (term, re.sub(r"(?<=[^\W\d_])-(?=[^\W\d_])", " ", clean))
                for term, cue in applied.items()
                if (clean := spoken_cue(cue))
            }
            candidates.update({" ".join(normalize(term)): (term, cue) for term, cue in fallback.items()})
            active_cues = {" ".join(normalize(term)): cue for term, cue in applied.items()}
            for normalized, (written, spoken) in candidates.items():
                if not normalized or active_cues.get(normalized) == spoken:
                    continue
                if re.search(rf"(?<![\w']){re.escape(normalized)}(?![\w'])", edit["changed"]):
                    overrides.setdefault(turn, {})[written] = spoken
    for turn, cues in malformed_cues.items():
        overrides.setdefault(turn, {}).update(cues)
    if retry_turns and (attempts < 2 or attempts < 3 and overrides):
        whole_turns = (set(retry_turns) if silence or not has_transcript or clip_count and not clipped
                       else clipped | cutoffs | set(malformed_cues))
        sentences = disputed_sentences(expected, dialogue, edits, whole_turns)
        return {"action": "repair", "theme": theme, "turns": retry_turns, "overrides": overrides,
                "sentence_repairs": sentences}

    detail = " ".join(problems) or "Transcript still differs after bounded Anvil repairs."
    if affected:
        detail += " Unverified speaking turns: " + ", ".join(map(str, affected)) + "."
    if audio_url:
        first_turn = edits[0]["turns"][0] if edits else (affected[0] if affected else None)
        audio = audio_url
        if first_turn and (rate := dialogue.get("sample_rate")):
            turn = dialogue["turns"][first_turn - 1]
            start, end = turn["start_sample"], turn["end_sample"]
            if edits and (ranges := turn.get("speech_unit_ranges")):
                first_edit = edits[0]
                units = sentence_indexes(expected[first_turn-1], turn.get("speech_units", []), [first_edit])
                if units and len(ranges) == len(turn["speech_units"]):
                    first, last = ranges[units[0]-1][0], ranges[units[-1]-1][1]
                    if start <= first < last <= end:
                        start, end = max(start, first-rate//4), min(end, last+rate//4)
            audio += f"#t={start / rate:.2f},{end / rate:.2f}"
        detail = f"Private Anvil audio {audio}. {detail}"
    if edits:
        edit = edits[0]
        detail = (f"Turn {edit['turns'][0]} expected {edit['changed'][:65]!r}, "
                  f"recognized {edit['recognized'][:65]!r}. {detail}")
    raise ValueError(f"Audio verification blocked publication. {detail}")


def deliver(job, folder, episode, revision, review):
    """Send a completed, public-rights-cleared Anvil artifact to the scoped audio API."""
    send = audio_api(episode)
    current = reviewed_episode(send, revision)
    production = current.get("production")
    if not production or production["review_decision"] != "pass" or production["anvil_job_id"] != job:
        raise ValueError("The recording must match the independently reviewed production job.")
    if stage(authorized_anvil_client(), job, folder):
        return 1
    receipt = json.loads((folder / "anvil-receipt.json").read_text())
    media = receipt["delivery"]["mp3"]
    filename = media["sha256"] + ".mp3"
    expected = [re.sub(r"\s+", " ", segment["text"]).strip()
                for segment in current["script"]["segments"] if segment.get("text")]
    dialogue = json.loads((folder / "anvil-dialogue.json").read_text())
    actual = [re.sub(r"\s+", " ", turn["text"]).strip() for turn in dialogue["turns"]]
    if actual != expected:
        raise ValueError("The Anvil dialogue does not match the saved script.")
    if media["seconds"] > 25 * 60:
        if production.get("audio_wording_attempts", 0) >= 5:
            raise ValueError("The completed episode exceeds the 25-minute publication limit after five script corrections.")
        print(json.dumps({
            "wording_turns": list(range(1, len(expected) + 1)),
            "quality_notes": f"The render is {round(media['seconds'])} seconds. Shorten the script so the full mix is under "
                             "1500 seconds with a buffer. Preserve coverage and the existing turn count.",
        }))
        return 0
    validation = receipt.get("validation")
    if not validation or not {"raw_clipped_samples", "long_silence_warning"} <= validation.keys():
        raise ValueError("Anvil did not return the required raw clipping and silence measurements.")
    transcripts = checked_turn_transcripts(dialogue, job, media)
    theme = Path(__file__).with_name("theme.json")
    listened_turns = (
        listening_approved_turns(json.loads(theme.read_text()), job, media, dialogue)
        if transcripts is not None else ()
    )
    recovery = audio_recovery(expected, dialogue, validation, production, theme, transcripts,
                              listened_turns=listened_turns, audio_url=media.get("url"))
    if recovery:
        return render(episode, revision, recovery["theme"],
                      repair=(job, recovery["turns"], recovery["overrides"], dialogue["turns"]),
                      sentence_repairs=recovery["sentence_repairs"])
    if listened_turns:
        turns = ", ".join(map(str, listened_turns))
        verified = f"Editor approved speaking turns {turns} by listening to the pinned audio."
        if len(listened_turns) < len(expected):
            verified += " The remaining turns matched an unprompted recognizer."
    else:
        verified = ("Unprompted recognition supported the pinned audio after speech normalization."
                    if transcripts else "Transcript matches after formatting normalization.")
    send("/production", "POST", json.dumps({"revision": revision, "anvil_job_id": job,
         "audio_check": verified + " No clipping or long silence."}).encode())
    send("/audio/" + filename, "PUT", (folder / "preview.mp3").read_bytes(), "audio/mpeg")
    result = send("/audio", "POST", json.dumps({
        "revision": revision, "filename": filename, "byte_length": media["bytes"],
        "duration_seconds": max(1, round(media["seconds"])), "sha256": media["sha256"],
        "anvil_job_id": job, "review_reference": review, "publication_rights_confirmed": True,
    }).encode(), "application/json")
    print(json.dumps({key: result[key] for key in ("id", "status", "current_revision")}))
    return 0


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser()
    mode = parser.add_subparsers(dest="mode", required=True)
    start = mode.add_parser("submit")
    start.add_argument("bundle", type=Path)
    start.add_argument("script", type=Path)
    start.add_argument("--theme", type=Path, default=os.environ.get("CYBERNEWS_PODCAST_THEME_FILE",
                       Path(__file__).with_name("theme.json")))
    finish = mode.add_parser("stage")
    finish.add_argument("job")
    finish.add_argument("folder", type=Path)
    status_args = mode.add_parser("status")
    status_args.add_argument("job")
    resume_args = mode.add_parser("resume")
    resume_args.add_argument("job")
    mode.add_parser("check")
    render_args = mode.add_parser("render")
    render_args.add_argument("episode", type=UUID)
    render_args.add_argument("revision")
    render_args.add_argument("--theme", type=Path, default=os.environ.get("CYBERNEWS_PODCAST_THEME_FILE",
                             Path(__file__).with_name("theme.json")))
    delivery = mode.add_parser("deliver")
    delivery.add_argument("job")
    delivery.add_argument("folder", type=Path)
    delivery.add_argument("episode", type=UUID)
    delivery.add_argument("revision")
    delivery.add_argument("--review-reference", required=True)
    delivery.add_argument("--public-rights-confirmed", action="store_true", required=True)
    args = parser.parse_args()
    if args.mode in {"deliver", "render"}:
        if not re.fullmatch(r"[a-f0-9]{64}", args.revision):
            parser.error("Supply the exact saved script revision")
        if args.mode == "render":
            return render(args.episode, args.revision, args.theme)
        return deliver(args.job, args.folder, args.episode, args.revision, args.review_reference)
    client = authorized_anvil_client()
    if args.mode == "check":
        caps = tool(client, "get_capabilities", {})
        if "episode" not in caps.get("actions", ()):
            raise ValueError("The configured Anvil grant does not allow episode production.")
        print(json.dumps({"project": caps["project"], "episode": True}))
        return 0
    if args.mode in {"status", "resume"}:
        operation = "resume_episode" if args.mode == "resume" else "get_job_status"
        result = tool(client, operation, {"job": args.job})
        if not result.get("status"):
            raise ValueError("Anvil job status is unavailable.")
        print(json.dumps({key: result.get(key) for key in ("status", "error_code", "message")}))
        return 0
    if args.mode == "submit":
        print(json.dumps(submit(client, args.bundle, args.script, args.theme)))
        return 0
    return stage(client, args.job, args.folder)


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (KeyError, ValueError, OSError) as exc:
        sys.exit(str(exc))
