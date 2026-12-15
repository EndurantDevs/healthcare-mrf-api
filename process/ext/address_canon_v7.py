# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""V7 canonical address text, unit, and street normalization helpers."""

from __future__ import annotations

import re

from process.ext.address_pub28 import (
    PUB28_DIRECTIONAL_MAP,
    PUB28_INVALID_UNIT_VALUES,
    PUB28_STREET_SUFFIX_MAP,
    PUB28_UNIT_DESIGNATOR_MAP,
    PUB28_UNIT_NO_RANGE,
)

ASCII_UPPER_CHARS = "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
ASCII_LOWER_CHARS = "abcdefghijklmnopqrstuvwxyz"
UNICODE_SPACE_CHARS = (
    "\u00a0\u202f\u2009\u200a\u2007\u2006\u2005\u2004\u2003\u2002\u2001\u2000\u2008\u1680\u205f\u3000\u2028\u2029\u0085"
)
DIACRITIC_FROM_CHARS = "ÀÁÂÃÄÅÇÈÉÊËÌÍÎÏÑÒÓÔÕÖÙÚÛÜÝàáâãäåçèéêëìíîïñòóôõöùúûüýÿ\u2013\u2014\u2212\u2018\u2019"
DIACRITIC_TO_CHARS = "aaaaaaceeeeiiiinooooouuuuyaaaaaaceeeeiiiinooooouuuuyy---''"
TEXT_FOLD_TRANSLATION_MAP = str.maketrans(
    ASCII_UPPER_CHARS + DIACRITIC_FROM_CHARS + UNICODE_SPACE_CHARS,
    ASCII_LOWER_CHARS + DIACRITIC_TO_CHARS + (" " * len(UNICODE_SPACE_CHARS)),
)

DIRECTION_WORD_TO_LETTER_MAP = {
    "north": "n",
    "south": "s",
    "east": "e",
    "west": "w",
    "northeast": "ne",
    "northwest": "nw",
    "southeast": "se",
    "southwest": "sw",
    "n": "n",
    "s": "s",
    "e": "e",
    "w": "w",
    "ne": "ne",
    "nw": "nw",
    "se": "se",
    "sw": "sw",
}

TENS_WORD_TO_INT_MAP = {
    "twenty": 20,
    "thirty": 30,
    "forty": 40,
    "fifty": 50,
    "sixty": 60,
    "seventy": 70,
    "eighty": 80,
    "ninety": 90,
}
UNITS_ORDINAL_TO_INT_MAP = {
    "first": 1,
    "second": 2,
    "third": 3,
    "fourth": 4,
    "fifth": 5,
    "sixth": 6,
    "seventh": 7,
    "eighth": 8,
    "ninth": 9,
}
UNITS_CARDINAL_TO_INT_MAP = {
    "one": 1,
    "two": 2,
    "three": 3,
    "four": 4,
    "five": 5,
    "six": 6,
    "seven": 7,
    "eight": 8,
    "nine": 9,
}
ORDINAL_SUFFIX_BY_DIGIT_MAP = {1: "st", 2: "nd", 3: "rd"}

UNIT_RANK_BY_PREFIX_MAP = {
    "bldg": 1,
    "wing": 2,
    "fl": 3,
    "lbby": 4,
    "bsmt": 4,
    "frnt": 4,
    "rear": 4,
    "side": 4,
    "lowr": 4,
    "uppr": 4,
    "ph": 4,
    "ste": 5,
    "apt": 5,
    "unit": 5,
    "ofc": 5,
    "rm": 5,
    "dept": 5,
    "spc": 5,
    "lot": 5,
    "trlr": 5,
    "pier": 5,
    "slip": 5,
    "hngr": 5,
    "key": 5,
    "stop": 5,
}
SORTED_UNIT_RANK_PREFIXES = tuple(sorted(UNIT_RANK_BY_PREFIX_MAP, key=lambda prefix: (-len(prefix), prefix)))

V7_SINGLE_LETTER_UNIT_PREFIXES = frozenset({"apt", "ste", "unit", "bldg", "rm", "ofc", "lot", "spc"})
V7_SPACED_UNIT_SUFFIX_PREFIXES = frozenset({"ste", "apt", "unit", "rm", "bldg"})
V7_DIR_WORD_UNIT_PREFIXES = frozenset({"ste", "apt", "unit", "bldg", "fl", "rm", "ofc"})
V7_ROUTE_DESIGNATOR_TOKENS = frozenset({"interstate", "us", "sr", "sh", "cr", "fm", "ih", "i"})
V7_NAMED_ROUTE_DESIGNATOR_TOKENS = frozenset({"interstate", "us", "sr", "sh", "cr", "fm", "ih"})

ORDINAL_WORD_MAP = {
    "first": "1",
    "second": "2",
    "third": "3",
    "fourth": "4",
    "fifth": "5",
    "sixth": "6",
    "seventh": "7",
    "eighth": "8",
    "ninth": "9",
    "tenth": "10",
    "eleventh": "11",
    "twelfth": "12",
    "thirteenth": "13",
    "fourteenth": "14",
    "fifteenth": "15",
    "sixteenth": "16",
    "seventeenth": "17",
    "eighteenth": "18",
    "nineteenth": "19",
    "twentieth": "20",
    "thirtieth": "30",
}

TEXT_UNIT_KEYS = tuple(sorted((key for key in PUB28_UNIT_DESIGNATOR_MAP if key != "#"), key=len, reverse=True))
TEXT_UNIT_PATTERN = "|".join(re.escape(key) for key in TEXT_UNIT_KEYS)
FLOOR_VALUE_V7_PATTERN = "|".join(
    [
        r"[0-9]+(?:st|nd|rd|th)?",
        *(re.escape(word) for word in sorted(ORDINAL_WORD_MAP, key=len, reverse=True)),
        "ground",
        "gnd",
    ]
)

UNIT_VALUE_CORE_PATTERN = (
    r"(?:[a-z]\s+[0-9]{1,5}[a-z]?"
    r"|[a-z0-9][a-z0-9-]*(?:\s*[/&]\s*[a-z0-9-]+)?"
    r"(?:\s+(?:northeast|northwest|southeast|southwest|north|south|east|west|ne|nw|se|sw|[a-z]))?)"
)
UNIT_GLUED_VALUE_PATTERN = (
    r"[0-9][a-z0-9-]*(?:\s*[/&]\s*[a-z0-9-]+)?"
    r"(?:\s+(?:northeast|northwest|southeast|southwest|north|south|east|west|ne|nw|se|sw|[a-z]))?"
)
UNIT_BODY_PATTERN = (
    rf"(?:(#)\s*({UNIT_VALUE_CORE_PATTERN})"
    rf"|({TEXT_UNIT_PATTERN})(?:"
    rf"(?:\.?\s*[-:/]\s*|\.\s*|\s+)(?:(?:no|num|number)(?:\.\s*|\s+))?(?:#\s*)?({UNIT_VALUE_CORE_PATTERN})?"
    rf"|(?:\.?\s*#\s*)({UNIT_VALUE_CORE_PATTERN})"
    rf"|({UNIT_GLUED_VALUE_PATTERN})"
    rf"|(?=\.?[\s.,;:)-]*$)"
    rf"))"
)

UNIT_V7_RE = re.compile(rf"^\s*\(?\s*{UNIT_BODY_PATTERN}\s*\)?[\s.,;:-]*$", re.IGNORECASE)
UNIT_TAIL_V7_RE = re.compile(
    rf"(^|[\s,(/-]){UNIT_BODY_PATTERN}\s*\)?[\s.,;:-]*$",
    re.IGNORECASE,
)
GLUED_HASH_TAIL_RE = re.compile(
    rf"([a-z0-9])(#)\s*({UNIT_VALUE_CORE_PATTERN})\s*\)?[\s.,;:-]*$",
    re.IGNORECASE,
)
FLOOR_V7_RE = re.compile(
    rf"^\s*\(?\s*({FLOOR_VALUE_V7_PATTERN})\s+(?:floor|flr|fl)\.?\s*\)?[\s.,;:-]*$",
    re.IGNORECASE,
)
FLOOR_TAIL_V7_RE = re.compile(
    rf"(^|[\s,(/-])({FLOOR_VALUE_V7_PATTERN})\s+(?:floor|flr|fl)\.?\s*\)?[\s.,;:-]*$",
    re.IGNORECASE,
)
PMB_TAIL_V7_RE = re.compile(
    r"(^|[\s,(/-])pmb\.?\s*[-:/#]?\s*(?:#\s*)?[0-9]+[a-z]?\s*\)?[\s.,;:-]*$",
    re.IGNORECASE,
)
NUMERIC_ORDINAL_V7_RE = re.compile(r"^0*([1-9][0-9]*)(?:st|nd|rd|th)$")
ORDINAL_TYPO_V7_RE = re.compile(r"^0*([1-9][0-9]*)[hdt]$")
GLUED_DIR_ORD_V7_RE = re.compile(r"^(ne|nw|se|sw|n|s|e|w)0*([1-9][0-9]*)(?:st|nd|rd|th)$")
UNIT_LEADING_ZERO_RE = re.compile(r"^0+([1-9][0-9]*[a-z]?)$")
PURE_HOUSE_DIGITS_RE = re.compile(r"^[0-9]+$")
STREET_SUFFIX_SET = frozenset(PUB28_STREET_SUFFIX_MAP)
DIRECTIONAL_SET = frozenset(PUB28_DIRECTIONAL_MAP)


def fold_address_text(raw_text: str | None) -> str:
    """Fold ASCII uppercase, Latin-1 accents, Unicode dashes, quotes, and spaces deterministically."""
    return (raw_text or "").translate(TEXT_FOLD_TRANSLATION_MAP)


def normalize_po_box_text(folded_text: str) -> str:
    """Canonicalize PO Box labels and absorb '#NNN' before unit extraction."""
    normalized = re.sub(r"\bpost\s+office\s+box\b\.?", " pobox ", folded_text)
    normalized = re.sub(r"\bp\s*\.?\s*o\s*\.?\s*box\b\.?", " pobox ", normalized)
    normalized = re.sub(r"\bp\s*\.\s*o\s*\.\s*b\.?\b\.?", " pobox ", normalized)
    normalized = re.sub(r"\bpob\b\.?", " pobox ", normalized)
    return re.sub(r"\bpobox\.?\s*(?:no\.?\s*)?#\s*([0-9a-z]+)", r"pobox \1", normalized)


def strip_unit_leading_zeros(cleaned_value: str) -> str:
    """Strip leading zeros on numeric or numeric-plus-letter unit values."""
    matched = UNIT_LEADING_ZERO_RE.match(cleaned_value)
    return matched.group(1) if matched else cleaned_value


def floor_value_norm_v7(raw_value: str | None) -> str:
    """Normalize a single floor designator value, rejecting internal spaces or separators."""
    trimmed = re.sub(r"^[^a-z0-9]+|[^a-z0-9]+$", "", fold_address_text(raw_value))
    if not trimmed or re.search(r"[^a-z0-9]", trimmed):
        return ""
    if trimmed in {"ground", "gnd"}:
        return "g"
    numeric = NUMERIC_ORDINAL_V7_RE.match(trimmed)
    if numeric:
        digits = numeric.group(1)
        return digits if len(digits) <= 3 else ""
    pure_digits = re.match(r"^0*([1-9][0-9]*)$", trimmed)
    if pure_digits:
        digits = pure_digits.group(1)
        return digits if len(digits) <= 3 else ""
    return ORDINAL_WORD_MAP.get(trimmed, "")


def _unit_prefix_v7(raw_prefix: str | None) -> str | None:
    trimmed = fold_address_text(raw_prefix).strip()
    if trimmed == "#":
        return "ste"
    cleaned = re.sub(r"[^a-z0-9]", "", trimmed)
    return PUB28_UNIT_DESIGNATOR_MAP.get(cleaned)


def _normalize_hyphen_unit_atom(prefix: str, raw_atom: str) -> str:
    """Normalize one hyphenated or plain unit atom, collapsing only single-unit letter-digit hyphens."""
    segments = [seg for piece in raw_atom.split("-") if (seg := re.sub(r"[^a-z0-9]", "", piece))]
    if not segments:
        return ""
    if len(segments) == 1:
        return strip_unit_leading_zeros(segments[0])
    if len(segments) == 2:
        left, right = segments
        if left.isdigit() and right.isalpha():
            if prefix in V7_DIR_WORD_UNIT_PREFIXES and len(right) > 1 and right in DIRECTION_WORD_TO_LETTER_MAP:
                right = DIRECTION_WORD_TO_LETTER_MAP[right]
            return strip_unit_leading_zeros(left) + right
        if left.isalpha() and right.isdigit():
            return left + strip_unit_leading_zeros(right)
    return "-".join(strip_unit_leading_zeros(seg) for seg in segments)


def _normalize_compound_unit_core(prefix: str, raw_token: str) -> str:
    """Normalize a space-free unit token, preserving canonical '-' across compound separators."""
    parts = [norm for piece in re.split(r"[/&]", raw_token) if (norm := _normalize_hyphen_unit_atom(prefix, piece))]
    if not parts:
        return ""
    if len(parts) == 1:
        single = parts[0]
        if "-" not in single and prefix in V7_DIR_WORD_UNIT_PREFIXES and single in DIRECTION_WORD_TO_LETTER_MAP:
            return DIRECTION_WORD_TO_LETTER_MAP[single]
        return single
    return "-".join(parts)


def _normalize_single_unit_part(prefix: str, token_text: str) -> str:
    cleaned = _normalize_compound_unit_core(prefix, token_text)
    if not cleaned:
        return ""
    is_allowed_letter = prefix in V7_SINGLE_LETTER_UNIT_PREFIXES and len(cleaned) == 1 and cleaned.isalpha()
    if not is_allowed_letter and cleaned in PUB28_INVALID_UNIT_VALUES:
        return ""
    return f"{prefix}{cleaned}"


def _normalize_two_unit_parts(prefix: str, first_raw: str, second_raw: str) -> str:
    second_clean = re.sub(r"[^a-z0-9]", "", second_raw)
    second_has_sep = bool(re.search(r"[/&-]", second_raw))
    if re.fullmatch(r"[a-z]", first_raw) and re.fullmatch(r"[0-9]{1,5}[a-z]?", second_raw):
        if prefix not in V7_SPACED_UNIT_SUFFIX_PREFIXES:
            return ""
        cleaned = first_raw + strip_unit_leading_zeros(second_raw)
    elif not second_has_sep and second_clean in DIRECTION_WORD_TO_LETTER_MAP and len(second_clean) > 1:
        if prefix not in V7_DIR_WORD_UNIT_PREFIXES:
            return ""
        core = _normalize_compound_unit_core(prefix, first_raw)
        if not core:
            return ""
        cleaned = core + DIRECTION_WORD_TO_LETTER_MAP[second_clean]
    elif not second_has_sep and re.fullmatch(r"[a-z]", second_clean):
        if prefix not in V7_SPACED_UNIT_SUFFIX_PREFIXES:
            return ""
        core = _normalize_compound_unit_core(prefix, first_raw)
        if not core:
            return ""
        cleaned = core + second_clean
    else:
        return ""
    if not cleaned or cleaned in PUB28_INVALID_UNIT_VALUES:
        return ""
    return f"{prefix}{cleaned}"


def normalize_unit_value_v7(raw_prefix: str | None, raw_value: str | None) -> tuple[str, bool]:
    """Parse one unit designator and value into ``(canonical_unit, has_value)``."""
    prefix = _unit_prefix_v7(raw_prefix)
    if not prefix:
        return "", False
    folded = fold_address_text(raw_value).strip()
    if not folded:
        return (prefix, False) if prefix in PUB28_UNIT_NO_RANGE else ("", False)
    if prefix == "fl":
        floor_norm = floor_value_norm_v7(folded)
        if floor_norm:
            return f"fl{floor_norm}", True
        outer_trimmed = re.sub(r"^[^a-z0-9]+|[^a-z0-9]+$", "", folded)
        if re.fullmatch(r"[0-9]{4,}(?:st|nd|rd|th)?", outer_trimmed):
            return "", False
    compact = re.sub(r"\s*([/&])\s*", r"\1", folded)
    parts = compact.split()
    if len(parts) == 1:
        unit = _normalize_single_unit_part(prefix, parts[0])
        return (unit, bool(unit))
    if len(parts) == 2:
        unit = _normalize_two_unit_parts(prefix, parts[0], parts[1])
        return (unit, bool(unit))
    return "", False


def parse_unit_regex_match(matched: re.Match[str], *, has_lead_group: bool) -> tuple[str, bool]:
    """Extract ``(canonical_unit, has_value)`` from ``UNIT_V7_RE`` or ``UNIT_TAIL_V7_RE``."""
    offset = 1 if has_lead_group else 0
    raw_prefix = matched.group(1 + offset) or matched.group(3 + offset)
    raw_value = (
        matched.group(2 + offset)
        or matched.group(4 + offset)
        or matched.group(5 + offset)
        or matched.group(6 + offset)
        or ""
    )
    return normalize_unit_value_v7(raw_prefix, raw_value)


def tail_unit_v7(street_text: str) -> tuple[str, int, bool] | None:
    """Locate one trailing floor, standard unit, or glued ``#unit`` at the end of ``street_text``."""
    floor_pos = 0
    while floor_pos < len(street_text):
        floor_match = FLOOR_TAIL_V7_RE.search(street_text, floor_pos)
        if not floor_match:
            break
        floor_norm = floor_value_norm_v7(floor_match.group(2))
        if floor_norm:
            return f"fl{floor_norm}", floor_match.start(), True
        floor_pos = floor_match.start() + 1
    unit_pos = 0
    while unit_pos < len(street_text):
        unit_match = UNIT_TAIL_V7_RE.search(street_text, unit_pos)
        if not unit_match:
            break
        unit, has_value = parse_unit_regex_match(unit_match, has_lead_group=True)
        if unit:
            return unit, unit_match.start(), has_value
        unit_pos = unit_match.start() + 1
    if "pobox" not in street_text:
        hash_pos = 0
        while hash_pos < len(street_text):
            glued_hash = GLUED_HASH_TAIL_RE.search(street_text, hash_pos)
            if not glued_hash:
                break
            unit, has_value = normalize_unit_value_v7("#", glued_hash.group(3))
            if unit:
                return unit, glued_hash.start(2), has_value
            hash_pos = glued_hash.start(2) + 1
    return None


def _unit_part_sort_key(unit_text: str) -> tuple[int, str, str]:
    """Rank a normalized unit part from outer container to inner suite."""
    for prefix in SORTED_UNIT_RANK_PREFIXES:
        if unit_text.startswith(prefix):
            return (UNIT_RANK_BY_PREFIX_MAP[prefix], prefix, unit_text)
    return (9, "", unit_text)


def combine_unit_parts_v7(units: list[str]) -> str:
    """Deduplicate and order compound unit parts from outer container to inner suite."""
    unique_units = list(dict.fromkeys(unit for unit in units if unit))
    if len(unique_units) <= 1:
        return unique_units[0] if unique_units else ""
    unique_units.sort(key=_unit_part_sort_key)
    return "".join(unique_units)


def peel_additional_units_v7(street_text: str, collected_units: list[str]) -> str:
    """Iteratively peel trailing PMB tags and valued secondary units from ``street_text``."""
    current = street_text
    for _ in range(4):
        if "pobox" not in current:
            pmb_match = PMB_TAIL_V7_RE.search(current)
            if pmb_match:
                remainder = current[: pmb_match.start()]
                if len(re.findall(r"[a-z0-9]+", remainder)) >= 2:
                    current = remainder + " "
                    continue
        tail = tail_unit_v7(current)
        if not tail:
            break
        unit_extra, cut_at, has_value = tail
        if not has_value:
            break
        remainder = current[:cut_at]
        remainder_tokens = re.findall(r"[a-z0-9]+", remainder)
        if len(remainder_tokens) < 2:
            break
        if not (re.match(r"^[0-9]+[a-z]?$", remainder_tokens[0]) or remainder_tokens[0] == "pobox"):
            break
        collected_units.append(unit_extra)
        current = remainder + " "
    return current


def has_street_type_v7(tokens: list[str]) -> bool:
    """Return True when tokens after the house number carry a street suffix or numbered route."""
    if any(token in STREET_SUFFIX_SET for token in tokens[1:]):
        return True
    for index, token in enumerate(tokens[1:], start=1):
        if token in V7_ROUTE_DESIGNATOR_TOKENS and index + 1 < len(tokens) and re.search(r"[0-9]", tokens[index + 1]):
            return True
    return False


def has_named_street_type_v7(tokens: list[str]) -> bool:
    """Find a street type after a name, or a numbered street/route designator."""
    is_named = False
    for index, token in enumerate(tokens[1:], start=1):
        is_numbered = bool(re.search(r"[0-9]", "".join(tokens[index + 1 : index + 2])))
        if token in STREET_SUFFIX_SET and (is_named or is_numbered):
            return True
        if token in V7_NAMED_ROUTE_DESIGNATOR_TOKENS and is_numbered:
            return True
        is_named = is_named or token not in DIRECTIONAL_SET
    return False


def expand_street_tokens_v7(tokens: list[str]) -> list[str]:
    """Expand compound ordinal/cardinal words and glued directional-ordinals before street normalization."""
    expanded_tokens: list[str] = []
    index = 0
    total = len(tokens)
    while index < total:
        token = tokens[index]
        next_token = tokens[index + 1] if index + 1 < total else ""
        third_token = tokens[index + 2] if index + 2 < total else ""
        if token in TENS_WORD_TO_INT_MAP and third_token:
            if next_token in UNITS_ORDINAL_TO_INT_MAP and (third_token in STREET_SUFFIX_SET or third_token == "mile"):
                number = TENS_WORD_TO_INT_MAP[token] + UNITS_ORDINAL_TO_INT_MAP[next_token]
                suffix = ORDINAL_SUFFIX_BY_DIGIT_MAP.get(number % 10, "th")
                expanded_tokens.append(f"{number}{suffix}")
                index += 2
                continue
            if next_token in UNITS_CARDINAL_TO_INT_MAP and third_token == "mile":
                expanded_tokens.append(str(TENS_WORD_TO_INT_MAP[token] + UNITS_CARDINAL_TO_INT_MAP[next_token]))
                index += 2
                continue
        if next_token in STREET_SUFFIX_SET:
            glued = GLUED_DIR_ORD_V7_RE.match(token)
            if glued:
                expanded_tokens.append(glued.group(1))
                expanded_tokens.append(glued.group(2))
                index += 1
                continue
        expanded_tokens.append(token)
        index += 1
    return expanded_tokens
