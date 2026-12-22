"""Compare phonetic variants of an explicitly identified name in its sentence."""
import re
import unicodedata
from difflib import SequenceMatcher


def words(text):
    folded = unicodedata.normalize("NFKD", text.casefold().replace("’", "'"))
    folded = "".join(char for char in folded if not unicodedata.combining(char))
    return re.findall(r"[a-z0-9]+(?:'[a-z]+)?", folded)


def sound(text):
    joined = "".join(word.removesuffix("h") for word in words(text)).replace("'", "")
    joined = re.sub(r"ph", "f", joined)
    joined = re.sub(r"([a-z])\1+", r"\1", joined)
    return joined.replace("y", "i")


def name_distance(heard, variants):
    """Return a distance only for a close reading of one of the supplied spellings."""
    if not heard or any(not word.isalpha() for word in heard):
        return None
    spoken = sound(" ".join(heard))
    stem = re.sub("[aeiou]", "", spoken)
    if len(stem) < 2:
        return None
    scores = []
    for variant in variants:
        target = sound(variant)
        signature = re.sub("[aeiou]", "", target)
        a, b = stem.removesuffix("s"), signature.removesuffix("s")
        similarity = SequenceMatcher(None, target, spoken, autojunk=False).ratio()
        if a == b and similarity >= .64:
            scores.append(1 - similarity)
        elif min(len(a), len(b)) >= 3 and similarity >= .80:
            shorter, longer = sorted((a, b), key=len)
            if len(longer) == len(shorter) + 1 and any(
                longer[:index] + longer[index+1:] == shorter for index in range(len(longer))
            ):
                scores.append(1 - similarity + .10)
    return min(scores, default=None)


def name_substitutions(reference, heard, pronunciations):
    """Align changes to registered names without absorbing neighboring words."""
    registered = {tuple(words(name)): [name, *forms] for name, forms in pronunciations.items()}
    for tag, start, end, first, last in SequenceMatcher(None, reference, heard, autojunk=False).get_opcodes():
        if tag != "replace" or (start == 0 and end == len(reference)):
            continue
        variants = registered.get(tuple(reference[start:end]))
        if not variants:
            continue
        distance = name_distance(heard[first:last], variants)
        if distance is not None:
            yield first, last, reference[start:end], distance


def sentence_distance(written, observed, pronunciations):
    reference, heard = words(written), words(observed)
    if not reference or not heard:
        return None
    if reference == heard:
        return 0.0
    score = 0.0
    for first, last, replacement, distance in reversed(list(name_substitutions(reference, heard, pronunciations))):
        heard[first:last] = replacement
        score += distance
    return score if reference == heard else None
