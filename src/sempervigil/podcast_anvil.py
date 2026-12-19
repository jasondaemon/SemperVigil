"""Map an independently approved conversational script to Anvil's episode tool."""
from hashlib import sha256
import json
import re

TRANSITIONS = {"interjection", "quick", "normal", "thoughtful", "beat", "transition"}
CAST = {"jason", "natalia", "jorge", "kate", "alex", "ada"}


def script_revision(script):
    encoded = json.dumps(script, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return sha256(encoded.encode()).hexdigest()


def assemble_request(episode_id, script, review, profiles, intro=None, outro=None):
    revision = script_revision(script)
    if review.get("outcome") != "pass" or review.get("revision") != revision:
        raise ValueError("An independent pass for the exact script revision is required")
    if any(item.get("material") and not item.get("resolved") for item in review.get("findings", [])):
        raise ValueError("Unresolved material review findings")
    if not re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", episode_id):
        raise ValueError("Invalid episode identity")

    speakers = {speaker["id"]: speaker["name"] for speaker in script["speakers"]}
    if not 2 <= len(speakers) <= 4 or "jason" not in speakers or speakers.keys() - CAST:
        raise ValueError("Use Jason and approved contributor roles")
    if "ada" in speakers and review.get("reviewer", "").casefold() in {"ada", ""}:
        raise ValueError("An on-air reviewer requires a different independent reviewer")

    sections = []
    turn_ids = set()
    for turn in script["turns"]:
        speaker = turn["speaker"]
        voice = profiles.get(speaker)
        if speaker not in speakers or not voice:
            raise ValueError(f"Missing approved profile for {speaker}")
        if turn["id"] in turn_ids:
            raise ValueError("Duplicate dialogue turn")
        turn_ids.add(turn["id"])
        speech = turn["text"]
        direction = turn["performance"]
        transition = direction["transition"]
        intent = direction["intent"]
        if not 0 < len(speech.strip()) <= 1200 or transition not in TRANSITIONS or not 0 < len(intent.strip()) <= 300:
            raise ValueError(f"Turn {turn['id']} exceeds the current Anvil contract")
        sections.append({
            "speaker": speakers[speaker], "profile": voice, "text": speech,
            "transition": transition, "performance": {"intent": intent},
        })
    if not 1 <= len(sections) <= 32 or sum(len(s["text"]) for s in sections) > 24000:
        raise ValueError("The script exceeds the current Anvil text limits")
    request = {
        "name": script["title"], "assembly": "conversation", "sections": sections,
        "delivery_format": "mp3", "idempotency_key": f"cybernews-{episode_id}-{revision[:16]}",
    }
    if intro:
        request["intro"] = intro
    if outro:
        request["outro"] = outro
    return request
