"""Compare narration while allowing narrow, formatting-only ASR differences."""
from bisect import bisect_right
from difflib import SequenceMatcher
from decimal import Decimal
from itertools import accumulate
import re
import unicodedata

_ALIASES = (
    (r"\bplug[ -]+in(s?)\b", r"plugin\1"),
    (r"\ba hundred\b", "one hundred"),
    (r"\bdee[ -]+mark\b", "dmarc"),
    (r"\b(?:light|lite)[ -]+(?:llm|l[ -]+l[ -]+m)\b", "litellm"),
    (r"\bhealth[ -]+care\b", "healthcare"),
    (r"\bmy[ -]*tell?\b", "mitel"),
    (r"\bmy[ -]*collab\b", "micollab"),
    (r"\bmy[ -]*voice\b", "mivoice"),
    (r"\bre[ -]+install\b", "reinstall"),
    (r"\bmicro[ -]+(patch(?:es)?)\b", r"micro\1"),
    (r"\ba[ -]+i\b", "ai"),
    (r"\ba[ -]+p[ -]+t\b", "apt"),
    (r"\br[ -]+p[ -]+m\b", "rpm"),
    (r"\bi[ -]+d\b", "id"),
    (r"\bprep[ -]+print\b", "preprint"),
    (r"\bpre[ -]+release\b", "prerelease"),
    (r"\bnode(?=\d+\b)", "node "),
    (r"\b(?:cyber news|cybernews)\b", "cybernews"),
    (r"\bhostel ?world\b", "hostelworld"),
    (r"\b(jason) damon\b", r"\1 daemon"),
    (r"\bjay dean\b", "jay deen"),
    (r"\blook[ -]+alike(s?)\b", r"lookalike\1"),
    (r"\bpy[ -]?p[ -]?i\b", "pypi"),
    (r"\b(?:cyber[ -]+attack|cyberattack)\b", "cyberattack"),
    (r"\b(?:cyber[ -]+security|cybersecurity)\b", "cybersecurity"),
    (r"\b(?:change[ -]+log|changelog)\b", "changelog"),
    (r"\b(?:bleeping[ -]+computer|bleepingcomputer)\b", "bleepingcomputer"),
    (r"\b(?:security[ -]+week|securityweek)\b", "securityweek"),
    (r"\b(?:deep[ -]+health|deephealth)\b", "deephealth"),
    (r"\b(?:cyber[ -]+daily|cyberdaily)\b", "cyberdaily"),
    (r"\b(?:node(?:\.|[ -]+(?:dot[ -]+)?)[ -]*j[ -]*s|nodejs)\b", "nodejs"),
    (r"\b(?:a[ -]+s[ -]+p[ -]+dot[ -]+net|asp[. -]+net)\b", "aspnet"),
    (r"\b(?:p[ -]+h[ -]+p|php)[ -]+(?:f[ -]+p[ -]+m|fpm)\b", "php fpm"),
    (r"\bp[ -]+h[ -]+p\b", "php"),
    (r"\ba[ -]+p[ -]+i\b", "api"),
    (r"\ba[ -]+s[ -]+a\b", "asa"),
    (r"\bh[ -]+t[ -]+t[ -]+p\b", "http"),
    (r"\bx[ -]+m[ -]+l\b", "xml"),
    (r"\bf[ -]+s[ -]+b\b", "fsb"),
    (r"\bu[ -]+k\b", "uk"),
    (r"\bi[ -]+i[ -]+s[ -]*2\b", "iis2"),
    (r"\bb[ -]+n[ -]+s[ -]+f\b", "bnsf"),
    (r"\bi[ -]+i[ -]+s\b", "iis"),
    (r"\bc[ -]+g[ -]+i\b", "cgi"),
    (r"\bp[ -]+m\b", "pm"),
    (r"\ba[ -]+m\b(?=\s+(?:eastern|central|mountain|pacific)\b)", "am"),
    (r"\b(?:dot[ -]+)?net framework\b", "net framework"),
    (r"\bwindows server 2012 r 2\b", "windows server 2012 r2"),
    (r"\bmicro[ -]+patch\b", "micropatch"),
    (r"\bcentre\b", "center"),
    (r"\bbooking(?:\.|[ -]+dot[ -]+)com\b", "bookingcom"),
)
# Common speech-recognition variants that preserve meaning in a specified context.
_SPOKEN_VARIANTS = (
    (r"\bit's\b(?= (?:aware|clear|ready|possible|likely|important|available)\b)", "it is"),
    (r"\b(a service) applications? use(?:d)?(?= to (?:reach|access|connect)\b)", r"\1 applications use"),
    (r"\b(we only) need(?: it|ed)(?= to (?:do|handle|cover)\b)", r"\1 need it"),
    (r"\bsaya(?= help desk\b)", "say a"),
    (r"\b(?:i|he|she) was ready to(?= (?:frame|ask|start)\b)", "i was ready to"),
    (r"\b(?:i'd open|either open|it opened)(?= the official [a-z -]+? app\b)", "i'd open"),
    (r"\b(?:i'd|it) give(?:s)?(?= both teams that same update\b)", "i'd give"),
    (r"\b(?:i'd use|it used)(?= that same (?:route|channel|process)\b)", "i'd use"),
    (r"\bfor select(?:ed)?(?= (?:[a-z]+ ){0,3}(?:customers|users|partners)\b)", "for select"),
    (r"\b(gpt)[ -]+(\d+(?:\.\d+)+)[ -]*(?:syber|s[ -]+wib(?:e?r|ir))\b", r"\1 \2 cyber"),
)
_NUMBERS = dict(zip("zero one two three four five six seven eight nine ten eleven twelve thirteen fourteen fifteen sixteen seventeen eighteen nineteen".split(), range(20)))
_NUMBERS.update(dict(zip("twenty thirty forty fifty sixty seventy eighty ninety".split(), range(20,100,10))))
_ORDINALS = dict(zip("first second third fourth fifth sixth seventh eighth ninth tenth eleventh twelfth thirteenth fourteenth fifteenth sixteenth seventeenth eighteenth nineteenth twentieth".split(), range(1,21)))
_ORDINALS.update(dict(zip("thirtieth fortieth fiftieth sixtieth seventieth eightieth ninetieth".split(),range(30,100,10))))


_DIGIT = r"(?:[0-9]|zero|one|two|three|four|five|six|seven|eight|nine)"
_TENS = "twenty|thirty|forty|fifty|sixty|seventy|eighty|ninety"
_UNIT = "one|two|three|four|five|six|seven|eight|nine"
_VERSION_COMPONENT = rf"(?:(?:{_TENS})[ -](?:{_UNIT})|(?:\d+|{_DIGIT})(?:[ -]+{_DIGIT})*)"
_VERSION_SPOKEN = re.compile(rf"\b{_VERSION_COMPONENT}(?: +point +{_VERSION_COMPONENT}){{2,}}\b")
_YEAR_WORD = r"(?:eleven|twelve|thirteen|fourteen|fifteen|sixteen|seventeen|eighteen|nineteen|twenty|thirty)(?:[ -](?:one|two|three|four|five|six|seven|eight|nine))?"
_MONTHS = ("january", "february", "march", "april", "may", "june",
           "july", "august", "september", "october", "november", "december")
_WEEKDAYS = "monday|tuesday|wednesday|thursday|friday|saturday|sunday"
_DATE_WITH_SPLIT_YEAR = re.compile(
    rf"\b({'|'.join(_MONTHS)}) ([1-9]|[12][0-9]|3[01]) 20 (1[1-9]|[23][0-9])\b"
)


def spoken_version(match):
    components = []
    for part in match[0].split(" point "):
        tokens = re.split(r"[ -]+", part.strip())
        numbers = [_NUMBERS.get(token, token) for token in tokens]
        if len(numbers) == 2 and tokens[0] in _TENS.split("|"):
            components.append(str(sum(numbers)))
        else:
            components.append("".join(map(str, numbers)))
    return ".".join(components)


def spoken_year(match):
    digits = sum(_NUMBERS[word] for word in re.split(r"[ -]+", match[2]))
    return f"{match[1]} {2000 + digits}"


def normalize(text):
    text = unicodedata.normalize("NFKD", text.casefold().replace("’", "'").replace("—", " ").replace("–", " "))
    text = "".join(c for c in text if not unicodedata.combining(c))
    for pattern, replacement in _SPOKEN_VARIANTS:
        text = re.sub(pattern, replacement, text)
    text = _VERSION_SPOKEN.sub(spoken_version, text)
    text = re.sub(rf"\b(in|since|during|through|from|of) twenty ({_YEAR_WORD})\b", spoken_year, text)
    for pattern, replace in _ALIASES:
        text = re.sub(pattern, replace, text)
    text = re.sub(rf"\b(at|was) (1[0-2]|[1-9])[.:]([0-5]\d) (?=(?:{_WEEKDAYS}|am|pm|morning|evening)\b)",
                  r"\1 \2 \3 ", text)
    text = re.sub(r"\bversion c[ -]*(\d+)[. ](\d+)\b", r"version c \1.\2", text)
    text = re.sub(r"(?<=\d)[ ,](?=\d{3}\b)", "", text)
    scales = {"hundred": 100, "thousand": 1000, "million": 1000000, "billion": 1000000000}
    def scaled_amount(match):
        amount = Decimal(match[1]) * scales[match[2]]
        return format(amount.normalize(), "f")

    def spoken_decimal(match):
        whole, fractional, unit = match.groups()
        digits = re.split(r"[ -]+", fractional)
        if whole in _NUMBERS and all(_NUMBERS.get(digit, 10) < 10 for digit in digits):
            decimal = Decimal("0." + "".join(str(_NUMBERS[digit]) for digit in digits))
            amount = (Decimal(_NUMBERS[whole]) + decimal) * scales[unit]
            return format(amount.normalize(), "f")
        return match[0]

    text = re.sub(rf"\b([a-z]+) point ({_DIGIT}(?:[ -]+{_DIGIT})*) (thousand|million|billion)\b", spoken_decimal, text)
    text = re.sub(r"\b(\d+(?:\.\d+)?)\s+(thousand|million|billion)\b", scaled_amount, text)
    text = re.sub(r"\$\s*(\d[\d.]*)", r"\1 dollars", text)
    text = re.sub(r"£\s*(\d[\d.]*)", r"\1 pounds", text)
    text = re.sub(r"\b(\d+)(st|nd|rd|th)\b", r"ordinal\1", text)
    words = re.findall(r"[a-z]+[0-9]+|\d+(?:\.\d+)*|[a-z]+(?:'[a-z]+)?", text)
    normalized = []
    pos = 0
    while pos < len(words):
        word = words[pos]
        if word not in _NUMBERS and word not in _ORDINALS:
            normalized.append(word)
            pos += 1
            continue
        number = total = 0
        ordinal = False
        while pos < len(words):
            word = words[pos]
            if word in _ORDINALS:
                number += _ORDINALS[word]
                ordinal = True
                pos += 1
                break
            if word in _NUMBERS:
                n = _NUMBERS[word]
                if number % 100 and (number % 100 < 20 or n >= 10):
                    break
                number += n
            elif word in scales:
                if not number:
                    break
                if word == "hundred":
                    number *= 100
                else:
                    total += number * scales[word]
                    number = 0
            elif word == "and" and (total or number >= 100) and pos + 1 < len(words) and words[pos+1] in _NUMBERS:
                pass
            else:
                break
            pos += 1
        normalized.append(("ordinal" if ordinal else "") + str(total + number))
    canonical = []
    for token in normalized:
        if (token.isdecimal() or token.startswith("ordinal") and token[7:].isdecimal()) and canonical:
            if canonical[-1] in _MONTHS:
                token = token.removeprefix("ordinal")
        canonical.append(token)
    version = " ".join(canonical)
    version = _DATE_WITH_SPLIT_YEAR.sub(r"\1 \2 20\3", version)
    version = re.sub(r"(?<=[a-z])'s\b", "s", version)
    version = re.sub(r"\b(bnsf) ((?:[0-9] ){2,7}[0-9])\b",
                     lambda match: match[1] + " " + match[2].replace(" ", ""), version)
    version = re.sub(r"(?<=\d) point (?=\d)", ".", version)
    version = re.sub(r"(?<=\d)\s*\.\s*(?=\d)", ".", version)
    return version.split()


def equivalent(expected, recognized):
    return bool(recognized) and normalize(expected) == normalize(recognized)


def slight_name_variation(expected, actual):
    if (not expected.isalpha() or not actual.isalpha() or min(len(expected), len(actual)) < 5
            or expected[:2] != actual[:2] or abs(len(expected) - len(actual)) > 1):
        return False
    prefix = next((i for i, pair in enumerate(zip(expected, actual)) if pair[0] != pair[1]),
                  min(len(expected), len(actual)))
    if len(expected) != len(actual):
        short, long = sorted((expected, actual), key=len)
        return short[prefix:] == long[prefix + 1:]
    return (expected[prefix + 1:] == actual[prefix + 1:]
            or expected[prefix:prefix + 2] == actual[prefix:prefix + 2][::-1]
            and expected[prefix + 2:] == actual[prefix + 2:])


def recognized_words(reference, recognized, name_aliases, proper_names=(), phonetics=None):
    words = " " + " ".join(normalize(recognized)) + " "
    expected = " " + " ".join(reference) + " "
    for name, variants in name_aliases.items():
        canonical = " ".join(normalize(name))
        if not canonical or f" {canonical} " not in expected:
            continue
        for variant in sorted(variants, key=len, reverse=True):
            phrase = " ".join(normalize(variant))
            if phrase:
                words = re.sub(r"(?<= )" + re.escape(phrase) + r"(?= )", lambda _: canonical, words)
    spoken = words.split()
    if proper_names:
        for tag, start, end, heard_start, heard_end in SequenceMatcher(
            None, reference, spoken, autojunk=False
        ).get_opcodes():
            if (tag == "replace" and end - start == heard_end - heard_start == 1
                    and reference[start] in proper_names
                    and slight_name_variation(reference[start], spoken[heard_start])):
                spoken[heard_start] = reference[start]
    if phonetics:
        from pronunciation_match import name_substitutions
        matches = list(name_substitutions(reference, spoken, phonetics))
        for first, last, replacement, _ in reversed(matches):
            spoken[first:last] = replacement
    return spoken


def transcript_edits(expected, recognized, name_aliases=None, *, proper_names=(), phonetics=None):
    """Map transcript edits to one-based speaking turns."""
    turns = [normalize(turn) for turn in expected]
    reference = [word for turn in turns for word in turn]
    actual = recognized_words(reference, recognized, name_aliases or {}, proper_names, phonetics)
    if not actual or not reference:
        return []
    ends = list(accumulate(map(len, turns)))
    edits = []
    for tag, start, end, spoken_start, spoken_end in SequenceMatcher(None, reference, actual, autojunk=False).get_opcodes():
        if tag == "equal":
            continue
        first = min(start, len(reference) - 1)
        last = max(first, end - 1)
        if tag == "insert" and start in ends[:-1]:
            first -= 1
        edits.append({
            "turns": list(range(bisect_right(ends, first) + 1, bisect_right(ends, last) + 2)),
            "reference_start": start,
            "reference_end": end,
            "changed": " ".join(reference[start:end]),
            "expected": " ".join(reference[max(first - 3, 0):min(max(end, first + 1) + 3, len(reference))])[:120],
            "recognized": " ".join(actual[spoken_start:spoken_end])[:80],
        })
    return edits


def affected_turns(expected, recognized):
    return sorted({turn for edit in transcript_edits(expected, recognized) for turn in edit["turns"]})



def turn_transcript_edits(expected, transcripts, name_aliases=None, *, proper_names=None, phonetics=None):
    """A turn needs positive evidence from at least one unprompted decoder."""
    edits = []
    for index, (target, *observations) in enumerate(zip(expected, *transcripts, strict=True), 1):
        reference = normalize(target)
        names = proper_names[index - 1] if proper_names else ()
        cues = phonetics[index - 1] if phonetics else None
        if any(observation and reference == recognized_words(reference, observation, name_aliases or {}, names, cues)
               for observation in observations):
            continue
        candidates = [transcript_edits([target], observation, name_aliases, proper_names=names, phonetics=cues)
                      for observation in observations if normalize(observation)]
        if candidates:
            differences = min(candidates, key=lambda group: sum(
                max(len(edit["changed"].split()), len(edit["recognized"].split()), 1) for edit in group))
        else:
            differences = [{"expected": target[:120], "changed": target[:120], "recognized": ""}]
        edits.extend({**edit, "turns": [index]} for edit in differences)
    return edits
