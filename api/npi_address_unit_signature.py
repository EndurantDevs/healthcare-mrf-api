# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Closed-world unit-signature parsing and residue extraction for same-site collapse."""

from __future__ import annotations

import re
from collections.abc import Sequence
from dataclasses import dataclass
from functools import lru_cache

from process.ext.address_canon import _premise_unit_decision
from process.ext.address_canon_v7 import (
    CONTAINER_UNIT_PREFIXES,
    DIRECTION_WORD_TO_LETTER_MAP,
    FLOOR_LIST_SEP_RE,
    FLOOR_LIST_V7_PATTERN,
    FLOOR_VALUE_V7_PATTERN,
    MAILBOX_UNIT_PREFIXES,
    ORDINAL_WORD_MAP,
    SORTED_UNIT_RANK_PREFIXES,
    STREET_SUFFIX_SET,
    TENANT_UNIT_PREFIXES,
    WING_TAIL_V7_RE,
    WING_V7_RE,
    WING_VALUE_V7_PATTERN,
    floor_value_norm_v7,
    fold_address_text,
    wing_value_norm_v7,
)

# Multi-character Roman numerals only; single-letter I/V/X collide with Building I/V/X.
ROMAN_TO_ARABIC = {
    "ii": "2",
    "iii": "3",
    "iv": "4",
    "vi": "6",
    "vii": "7",
    "viii": "8",
    "ix": "9",
}
COMMERCIAL_TENANT_PREFIXES = frozenset({"ste", "unit", "rm"})
LEADING_ZERO_VALUE_RE = re.compile(r"^([a-z]*)0+([1-9][0-9]*[a-z]?)$")
HYPHEN_DIGITS_RE = re.compile(r"^([0-9]+)-([0-9]+)$")
LETTER_DIGIT_CONTAINER_RE = re.compile(r"^([a-z])([0-9]+[a-z]?)$")
_ORDINAL_WORDS_PATTERN = "|".join(re.escape(word) for word in sorted(ORDINAL_WORD_MAP, key=len, reverse=True))
_CARDINAL_FLOOR_WORD_MAP = {
    "one": "1",
    "two": "2",
    "three": "3",
    "four": "4",
    "five": "5",
    "six": "6",
    "seven": "7",
    "eight": "8",
    "nine": "9",
    "ten": "10",
    "eleven": "11",
    "twelve": "12",
    "thirteen": "13",
    "fourteen": "14",
    "fifteen": "15",
    "sixteen": "16",
    "seventeen": "17",
    "eighteen": "18",
    "nineteen": "19",
    "twenty": "20",
    "thirty": "30",
}
_CARDINAL_FLOOR_WORDS_PATTERN = "|".join(sorted(_CARDINAL_FLOOR_WORD_MAP, key=len, reverse=True))
_STREET_SUFFIX_NEG_AHEAD = (
    r"(?!\s+(?:st|street|rd|road|ave|avenue|blvd|boulevard|dr|drive|ln|lane|ct|court|cir|circle"
    r"|way|pl|place|pkwy|parkway|hwy|highway|ter|terrace|trl|trail|loop|sq|square|pike|expy|fwy)\b)"
)
_FLOOR_WORD_PATTERN = r"(?:floors|floor|flrs|flr|fl|levels|level|lvls|lvl)"
_FLOOR_PREFIX_DELIM = r"(?:\.?(?:\s*[:/#]\s*|\s+)|(?=[0-9]))"
_FLOOR_ENDPT_PATTERN = (
    rf"(?:0*[0-9]{{1,2}}(?:st|nd|rd|th)?|0*[0-9]{{1,2}}[a-z]|{FLOOR_VALUE_V7_PATTERN}|{_CARDINAL_FLOOR_WORDS_PATTERN}"
    r"|mezzanine|mezz|basement|bsmt|lower|upper|penthouse|ll|b1|b2|g|m)"
)
_SIGNED_FLOOR_RE = re.compile(
    rf"(?:\b{_FLOOR_WORD_PATTERN}\.?\s*-\s*0*[0-9]{{1,3}}[a-z]?\b"
    rf"|(?:^|[\s,;(])-\s*0*[0-9]{{1,3}}(?:st|nd|rd|th)?\s+{_FLOOR_WORD_PATTERN}\b)",
    re.IGNORECASE,
)
_MAILBOX_TOKEN_RE = re.compile(
    r"\b(?:pmb|private\s+mail\s*box|po\s*box|p\.?o\.?\s*box)(?=\b|[0-9#])",
    re.IGNORECASE,
)
PLACEHOLDER_UNIT_VALUES = frozenset({"range", "na", "none", "null", "tbd", "unknown", "xxx"})
_FLOOR_EXTRA_NORM = {
    **_CARDINAL_FLOOR_WORD_MAP,
    "ground": "g",
    "gnd": "g",
    "g": "g",
    "mezzanine": "m",
    "mezz": "m",
    "m": "m",
    "basement": "b",
    "bsmt": "b",
    "b1": "b1",
    "b2": "b2",
    "lower": "ll",
    "ll": "ll",
    "upper": "upper",
    "penthouse": "ph",
}
_STANDALONE_LEVEL_RE = re.compile(rf"\b(basement|mezzanine|penthouse)\b{_STREET_SUFFIX_NEG_AHEAD}", re.IGNORECASE)
_COMPOUND_UNIT_SEP_RE = re.compile(
    rf"[/&+;]|\band\b|,\s*(?=[a-z0-9#])(?!(?:ste|suite|suites|unit|units|apt|apts|apartment|apartments|rm|room|rooms"
    rf"|bldg|bldgs|building|buildings|twr|twrs|tower|towers|pav|pavilion|fl|flr|flrs|floor|floors"
    rf"|lvl|lvls|level|levels|wing|wings|north|south|east|west|ne|nw|se|sw|central|main|pmb"
    rf"|basement|mezzanine|penthouse)\b"
    rf"|[a-z]\s+wing\b"
    rf"|[0-9]{{1,2}}(?:st|nd|rd|th)?\s+(?:fl|flr|flrs|floor|floors|lvl|lvls|level|levels)\b"
    rf"|(?:{_ORDINAL_WORDS_PATTERN}|ground|gnd|mezzanine|mezz|basement|bsmt|lower|upper)"
    rf"\s+(?:fl|flr|flrs|floor|floors|lvl|lvls|level|levels)\b)",
    re.IGNORECASE,
)
_UNIT_SURFACE_START_RE = re.compile(
    rf"(?:\b(?:ste|suite|suites|unit|units|apt|apts|apartment|apartments|rm|room|rooms|pmb)(?=\b|[0-9#]){_STREET_SUFFIX_NEG_AHEAD}"
    rf"|\b(?:bldg|bldgs|building|buildings|twr|twrs|tower|towers|pav|pavilion|{_FLOOR_WORD_PATTERN}|wing|wings"
    rf"|basement|mezzanine|penthouse)(?=\b|[0-9#]){_STREET_SUFFIX_NEG_AHEAD}|#)",
    re.IGNORECASE,
)
_EXPLICIT_FLOOR_RANGE_RE = re.compile(
    rf"\b{_FLOOR_WORD_PATTERN}{_FLOOR_PREFIX_DELIM}{_FLOOR_ENDPT_PATTERN}"
    rf"\s*(?:-|through|thru|to|&|/|\band\b)\s*(?:{_FLOOR_WORD_PATTERN}{_FLOOR_PREFIX_DELIM})?{_FLOOR_ENDPT_PATTERN}\b"
    rf"|\b{_FLOOR_ENDPT_PATTERN}\s*(?:-|through|thru|to|&|/|\band\b)\s*"
    rf"{_FLOOR_ENDPT_PATTERN}\s+{_FLOOR_WORD_PATTERN}\b",
    re.IGNORECASE,
)
_DUPLICATE_UNIT_PHRASE_RE = re.compile(
    r"\b(bldg|building|twr|tower|pav|pavilion|ste|suite|apt|apartment|unit|rm|room|fl|floor)"
    r"\s*#?\s*([a-z0-9-]+)\b(?:\s*[,;/|-]?\s*\1\s*#?\s*\2\b)",
    re.IGNORECASE,
)
_REPEATED_UNIT_WORD_RE = re.compile(
    r"\b(suite|ste|building|bldg|tower|twr|room|rm|unit|apt|floor|fl)\s+\1\b",
    re.IGNORECASE,
)
_PLACEHOLDER_UNIT_RE = re.compile(
    r"\b(?:ste|suite|unit|apt|rm|room|bldg|building|fl|floor)\s*#?\s*(?:range|none|n/a|na|null|tbd|unknown|xxx)\b",
    re.IGNORECASE,
)
_PLURAL_UNIT_WORD_RE = re.compile(
    r"\b(?:suites|rooms|units|apartments|apts|bldgs|buildings|towers|twrs|floors|flrs|levels|lvls|wings)\b",
    re.IGNORECASE,
)
_RANGE_UNIT_PREFIX = r"(?:\b(?:ste|suite|unit|apt|apartment|rm|room|office|ofc|bldg|building|twr|tower|fl|flr|floor|lvl|level|wing)\.?\s*)?"
_RANGE_NUM_MARKER = r"(?:(?:number|num|nbr|no)\.?\s*|#\s*)?"
_RANGE_DESIGNATOR_PREFIX_WORDS = frozenset(
    {"ste", "unit", "rm", "room", "apt", "ofc", "bldg", "twr", "pav", "fl", "flr", "lvl", "no", "num", "nbr"}
)
_RANGE_INNER_SEP = r"(?:[ \t]*[-–—][ \t]*|[ \t]+)"
_RANGE_ALNUM_ENDPT = (
    rf"(?:[a-z]{{1,4}}{_RANGE_INNER_SEP}?)?[0-9]+"
    rf"(?:{_RANGE_INNER_SEP}(?!through\b|thru\b|to\b)[a-z]{{1,4}}|[a-z]{{1,4}}|-[0-9]+)?"
)
_EXPLICIT_UNIT_RANGE_RE = re.compile(
    rf"(?:(?:{_RANGE_UNIT_PREFIX}{_RANGE_NUM_MARKER}|\b){_RANGE_ALNUM_ENDPT}|\b(?:[a-z]|{_ORDINAL_WORDS_PATTERN}|{_CARDINAL_FLOOR_WORDS_PATTERN}))"
    r"[\s-]+(?:through|thru\.?|to)[\s-]+"
    rf"{_RANGE_UNIT_PREFIX}(?:{_RANGE_NUM_MARKER}{_RANGE_ALNUM_ENDPT}|(?:[a-z]|{_ORDINAL_WORDS_PATTERN}|{_CARDINAL_FLOOR_WORDS_PATTERN}))\b",
    re.IGNORECASE,
)
_UNIT_HYPHEN_SPAN_RE = re.compile(
    rf"(?:{_RANGE_UNIT_PREFIX}{_RANGE_NUM_MARKER}|\b)([0-9]+)(?:st|nd|rd|th)?(?P<dash>\s*[-–—]\s*)"
    rf"{_RANGE_UNIT_PREFIX}{_RANGE_NUM_MARKER}([0-9]+)(?:st|nd|rd|th)?\b",
    re.IGNORECASE,
)
_LETTER_RANGE_SPAN_RE = re.compile(
    rf"(?:\b(?:ste|suite|unit|apt|apartment|rm|room|office|ofc|bldg|building|twr|tower|fl|flr|floor|lvl|level|wing)[\s.#:-]*|^){_RANGE_NUM_MARKER}"
    rf"([a-z])\s*[-–—]\s*{_RANGE_UNIT_PREFIX}{_RANGE_NUM_MARKER}([a-z])\b",
    re.IGNORECASE,
)
_ALNUM_LETTER_RANGE_RE = re.compile(r"\b([0-9]+)([a-z])\s*[-–—]\s*(?:\1)?([a-z])\b", re.IGNORECASE)
_PREFIX_NUM_RANGE_RE = re.compile(r"\b([a-z]+)([0-9]+)\s*[-–—]\s*\1([0-9]+)\b", re.IGNORECASE)
_SUFFIX_NUM_RANGE_RE = re.compile(r"\b([0-9]+)([a-z]+)\s*[-–—]\s*([0-9]+)\2\b", re.IGNORECASE)
_PREFIX_TO_NUM_RANGE_RE = re.compile(r"^([a-z]+)([0-9]+)-([0-9]+)$", re.IGNORECASE)
_VALUE_LETTER_RANGE_RE = re.compile(r"^([a-z])-([a-z])$", re.IGNORECASE)
_VALUE_ALNUM_LETTER_RANGE_RE = re.compile(r"^([0-9]+)([a-z])-(?:\1)?([a-z])$", re.IGNORECASE)
_VALUE_PREFIX_NUM_RANGE_RE = re.compile(r"^([a-z]+)([0-9]+)-\1([0-9]+)$", re.IGNORECASE)
_VALUE_SUFFIX_NUM_RANGE_RE = re.compile(r"^([0-9]+)([a-z]+)-([0-9]+)\2$", re.IGNORECASE)
_VALUE_MIXED_ALNUM_RANGE_RE = re.compile(r"^([a-z]*)([0-9]+)([a-z]*)-([a-z]*)([0-9]+)([a-z]*)$", re.IGNORECASE)
_MIXED_ALNUM_RANGE_SPAN_RE = re.compile(
    rf"(?:{_RANGE_UNIT_PREFIX}{_RANGE_NUM_MARKER}|\b)"
    r"(?:(?P<p1>[a-z]{1,4})(?P<ih1a>-)?)?(?P<d1>[0-9]+)(?:(?P<ih1b>-)?(?P<s1>[a-z]{1,4}))??"
    rf"(?P<dash>\s*[-–—]\s*)(?P<rhs_pfx>{_RANGE_UNIT_PREFIX}{_RANGE_NUM_MARKER})"
    r"(?:(?P<p2>[a-z]{1,4})(?P<ih2a>-)?)?(?P<d2>[0-9]+)(?:(?P<ih2b>-)?(?P<s2>[a-z]{1,4}))?\b",
    re.IGNORECASE,
)
_EXPLICIT_INTERVAL_SEP_RE = re.compile(r"[ \t]+[-–—][ \t]*|[ \t]*[-–—][ \t]+|[ \t]*[–—][ \t]*|-")
_EXPLICIT_ENDPT_CORE = (
    rf"(?:(?P<p>[a-z]{{1,4}}){_RANGE_INNER_SEP}?(?P<d>[0-9]+)(?P<s>[a-z]{{0,4}})"
    rf"|(?P<d2>[0-9]+)(?:{_RANGE_INNER_SEP}?(?P<s2>[a-z]{{1,4}}))?)"
)
_EXPLICIT_LEFT_ENDPT_RE = re.compile(
    rf"(?:^|[\s,;(/])(?:{_RANGE_UNIT_PREFIX}{_RANGE_NUM_MARKER})?{_EXPLICIT_ENDPT_CORE}$",
    re.IGNORECASE,
)
_EXPLICIT_RIGHT_ENDPT_RE = re.compile(
    rf"^(?:{_RANGE_UNIT_PREFIX}{_RANGE_NUM_MARKER})?{_EXPLICIT_ENDPT_CORE}\b",
    re.IGNORECASE,
)
_TWO_PART_NUM_RANGE_SPAN_RE = re.compile(
    rf"(?:{_RANGE_UNIT_PREFIX}{_RANGE_NUM_MARKER}|\b)([0-9]+)-([0-9]+)"
    rf"(?:\s+[-–—]\s*|\s*[-–—]\s+|\s*[–—]\s*){_RANGE_UNIT_PREFIX}{_RANGE_NUM_MARKER}([0-9]+)-([0-9]+)\b",
    re.IGNORECASE,
)
_UNICODE_DASH_CHARS = ("–", "—")
_FLOOR_LIST_ANY_PATTERN = rf"(?:{FLOOR_LIST_V7_PATTERN}|{_FLOOR_ENDPT_PATTERN}(?:\s*[,/&-]|\s+and\s+){_FLOOR_ENDPT_PATTERN}|{_FLOOR_ENDPT_PATTERN})"
_FLOOR_SUFFIX_ENDPT_PATTERN = (
    rf"(?:0*[0-9]{{1,2}}(?:st|nd|rd|th)?|{_ORDINAL_WORDS_PATTERN}|ground|gnd|mezzanine|mezz|basement|bsmt|lower|upper)"
)
_FLOOR_SUFFIX_LIST_PATTERN = (
    rf"{_FLOOR_SUFFIX_ENDPT_PATTERN}(?:\s*(?:,\s*(?:&|\band\b)|[,/&-]|\band\b)\s*{_FLOOR_SUFFIX_ENDPT_PATTERN}){{0,4}}"
)
_FLOOR_PREFIX_ANY_RE = re.compile(
    rf"\b{_FLOOR_WORD_PATTERN}{_FLOOR_PREFIX_DELIM}({_FLOOR_LIST_ANY_PATTERN})\b",
    re.IGNORECASE,
)
_FLOOR_SUFFIX_ANY_RE = re.compile(
    rf"(?<!-)(?<!-\s)\b({_FLOOR_SUFFIX_LIST_PATTERN})\s+{_FLOOR_WORD_PATTERN}\b"
    rf"(?!\.?(?:\s*[:/]\s*|\s+)0*[0-9]{{1,3}}[a-z]?\b(?!\s*(?:st|nd|rd|th)?\s+{_FLOOR_WORD_PATTERN}\b))"
    rf"{_STREET_SUFFIX_NEG_AHEAD}",
    re.IGNORECASE,
)
_PRECEDING_FLOOR_CONTEXT_RE = re.compile(
    r"(?:\b(?:ste|suite|unit|apt|apartment|rm|room|bldg|building|twr|tower|ofc|office|no|num|number"
    r"|hwy|highway|route|rte|rt|rd|road|ave|avenue|st|street|blvd|boulevard|dr|drive"
    r"|pkwy|parkway|fwy|expy|cr|sr|fm)\.?\s*|#\s*)$",
    re.IGNORECASE,
)
_WING_PREFIX_ANY_RE = re.compile(rf"\bwing\s+({WING_VALUE_V7_PATTERN}|central|main|new|old)\b", re.IGNORECASE)
_WING_SUFFIX_ANY_RE = re.compile(
    rf"\b({WING_VALUE_V7_PATTERN}|central|main|new|old)\s+wing\b{_STREET_SUFFIX_NEG_AHEAD}",
    re.IGNORECASE,
)
_PRECEDING_UNIT_DESIGNATOR_RE = re.compile(
    r"(?:\b(?:ste|suite|unit|apt|apartment|rm|room|bldg|building|twr|tower|ofc|office)\.?\s*|#\s*)$",
    re.IGNORECASE,
)
_NAMED_CONTAINER_RE = re.compile(
    rf"\b([a-z]{{1,20}})\s+(tower|twr|building|bldg|pavilion|pav)\b{_STREET_SUFFIX_NEG_AHEAD}",
    re.IGNORECASE,
)
_CONTAINER_VALUE_PATTERN = (
    r"(?:[0-9]{1,4}[a-z]?(?:-[0-9a-z]{1,6})?|[a-z](?:[0-9]{1,5}[a-z]?|-[0-9]{1,5}[a-z]?)?"
    r"|ii|iii|iv|vi|vii|viii|ix|northeast|northwest|southeast|southwest|north|south|east|west|ne|nw|se|sw)"
)
_CONTAINER_TOKEN_RE = re.compile(
    rf"\b(?P<kind>building|bldg|tower|twr|pavilion|pav)(?=\b|[0-9#])"
    rf"(?:\.?\s*(?:no\.?|num\.?|number)\b)?[\s.#:-]*(?P<val>{_CONTAINER_VALUE_PATTERN})\b{_STREET_SUFFIX_NEG_AHEAD}",
    re.IGNORECASE,
)
_TENANT_BLANK_RE = re.compile(
    r"(?:\b(?P<kind>pmb|private\s+mail\s*box|po\s*box|p\.?o\.?\s*box"
    r"|(?:(?:ste|suite|unit|room|rm|apt|apartment|office|ofc)\.?\s+)?(?:ste|suite|unit|room|rm|apt|apartment|office|ofc))"
    r"(?=\b|[0-9#])|#)"
    r"(?:\.?\s*(?:no\.?|num\.?|number)\b)?[\s.#:-]*"
    r"(?P<val>[a-z0-9]+(?:(?:(?:-|\s*[/&]\s*)"
    r"(?!(?:ste|suite|suites|unit|units|room|rooms|rm|apt|apts|apartment|apartments|office|ofc|pmb"
    r"|bldg|bldgs|building|buildings|twr|twrs|tower|towers|pav|pavilion"
    r"|fl|flr|flrs|floor|floors|lvl|lvls|level|levels|wing|wings)(?=\b|[0-9#]))[a-z0-9]+)+|\s+[a-z](?=\b|[\s,])"
    r"(?!\s+(?:wing|fl|flr|floor|lvl|level|bldg|building|twr|tower)\b))?)",
    re.IGNORECASE,
)
_DEGLUE_NUM_PREFIX_RE = re.compile(r"^(?:number|num|nbr|no)(?=[0-9])")
_RESIDUE_UNIT_TOKEN_RE = re.compile(r"[a-z0-9]+(?:-[a-z0-9]+)?")
_STREET_SUFFIX_WORD_RE = re.compile(
    r"\b(?:st|street|rd|road|ave|avenue|blvd|boulevard|dr|drive|ln|lane|ct|court|cir|circle"
    r"|way|pl|place|pkwy|parkway|hwy|highway|ter|terrace|trl|trail|loop|sq|square|pike|expy|fwy)\b",
    re.IGNORECASE,
)
_NAMED_CONTAINER_KIND_BY_WORD = {
    "tower": "twr",
    "twr": "twr",
    "building": "bldg",
    "bldg": "bldg",
    "pavilion": "pav",
    "pav": "pav",
}
_NAMED_CONTAINER_DIRECTIONAL_WORDS = frozenset(
    "north south east west northeast northwest southeast southwest ne nw se sw n s e w".split()
)
_NAMED_CONTAINER_UNIT_EXCLUDED_WORDS = frozenset(
    (
        "ste suite suites unit units apt apts apartment apartments rm room rooms ofc office "
        "fl flr flrs floor floors lvl lvls level levels wing wings bldg bldgs building buildings "
        "twr twrs tower towers pav pavilion annex plaza pmb no num number the at in of on and or "
        "to for by with from"
    ).split()
)
_NAMED_CONTAINER_LINE1_EXCLUDED_WORDS = STREET_SUFFIX_SET | _NAMED_CONTAINER_UNIT_EXCLUDED_WORDS
_NON_TENANT_VALUE_WORDS = frozenset(
    (
        "building bldg buildings bldgs tower twr towers twrs pavilion pav plaza annex center park "
        "complex suite ste suites unit units room rm rooms apt apartment apartments office ofc "
        "floor fl flr floors level lvl levels wing wings pmb north south east west"
    ).split()
)
_RESIDUE_TOKEN_RE = re.compile(r"[a-z0-9]+")


@dataclass(frozen=True, slots=True)
class UnitSignature:
    """Closed-world parsed unit signature including any unconsumed unit-surface residue."""

    raw_unit: str
    containers: tuple[tuple[str, str], ...]
    tenants: tuple[tuple[str, str], ...]
    floors: tuple[str, ...]
    wings: tuple[str, ...]
    has_pmb: bool
    other_parts: tuple[str, ...]
    has_compound_sep: bool
    has_unparsed_multi_unit: bool
    is_placeholder_unit: bool
    hygiene_penalty: int
    residue: tuple[str, ...] = ()
    has_conflicting_residue: bool = False
    unparsed_tenants: tuple[tuple[str, str], ...] = ()


def strip_leading_zeros(unit_value: str) -> str:
    """Strip leading zeroes from a numeric or prefixed unit identifier."""
    match = LEADING_ZERO_VALUE_RE.match(unit_value)
    return f"{match.group(1)}{match.group(2)}" if match else unit_value


def norm_container_value(unit_value: str) -> str:
    """Normalize a container identifier across leading zeroes, multi-char Romans, and directions."""
    stripped = strip_leading_zeros(unit_value)
    mapped = ROMAN_TO_ARABIC.get(stripped, stripped)
    return DIRECTION_WORD_TO_LETTER_MAP.get(mapped, mapped)


def norm_containers(sig: UnitSignature) -> tuple[tuple[str, str], ...]:
    """Return normalized (prefix, value) container tuples for alias matching."""
    return tuple((prefix, norm_container_value(unit_value)) for prefix, unit_value in sig.containers)


def norm_tenant_value(unit_value: str) -> str:
    """Normalize a tenant identifier by stripping leading zeroes."""
    return strip_leading_zeros(unit_value)


def tenant_family(prefix: str) -> str:
    """Map commercial tenant prefixes (ste/unit/rm) into one compatible family."""
    return "commercial" if prefix in COMMERCIAL_TENANT_PREFIXES else prefix


def _safe_int(digits: str) -> int | None:
    return int(digits) if digits.isdigit() and len(digits) <= 18 else None


def is_numeric_range(left: str, right: str) -> bool:
    """Classify hyphenated digits as a multi-unit range rather than a single suite typo."""
    left_int, right_int = _safe_int(left), _safe_int(right)
    if left_int is None or right_int is None or right_int <= left_int:
        return False
    return True if len(left) == len(right) else right_int - left_int <= 10


def _is_mixed_alnum_range_groups(
    prefix_a: str,
    digits_a: str,
    suffix_a: str,
    prefix_b: str,
    digits_b: str,
    suffix_b: str,
) -> bool:
    if not any((prefix_a, suffix_a, prefix_b, suffix_b)):
        return False
    num_a, num_b = _safe_int(digits_a), _safe_int(digits_b)
    if num_a is None or num_b is None:
        return False
    p_a, p_b = prefix_a.lower(), prefix_b.lower()
    if p_a in _RANGE_DESIGNATOR_PREFIX_WORDS or p_b in _RANGE_DESIGNATOR_PREFIX_WORDS:
        return False
    if p_a == p_b:
        return num_b > num_a or (num_b == num_a and suffix_b.lower() > suffix_a.lower())
    return (not p_a or not p_b or p_b > p_a) and num_b >= num_a


def _parse_hyphen_negative_spec(
    lowered: str,
    *,
    include_all_ascending: bool = False,
) -> tuple[list[str], list[tuple[str, str, int, int]]]:
    if match := HYPHEN_DIGITS_RE.match(lowered):
        left, right = match.group(1), match.group(2)
        start, end = _safe_int(left), _safe_int(right)
        if start is None or end is None or end <= start:
            return [], []
        if is_numeric_range(left, right) or include_all_ascending:
            return [str(start), str(end)], [("", "", start, end)]
        return ([], [("", "", start + 1, end - 1)]) if end - start >= 2 else ([], [])
    if match := _VALUE_LETTER_RANGE_RE.match(lowered):
        start, end = ord(match.group(1)), ord(match.group(2))
        return ([chr(code) for code in range(start, end + 1)], []) if end > start else ([], [])
    if match := _VALUE_ALNUM_LETTER_RANGE_RE.match(lowered):
        num = norm_tenant_value(match.group(1))
        start, end = ord(match.group(2)), ord(match.group(3))
        return ([f"{num}{chr(code)}" for code in range(start, end + 1)], []) if end > start else ([], [])
    if match := (_VALUE_PREFIX_NUM_RANGE_RE.match(lowered) or _PREFIX_TO_NUM_RANGE_RE.match(lowered)):
        start, end = _safe_int(match.group(2)), _safe_int(match.group(3))
        if start is None or end is None or end <= start:
            return [], []
        prefix = match.group(1)
        return [f"{prefix}{start}", f"{prefix}{end}"], [(prefix, "", start, end)]
    if match := _VALUE_SUFFIX_NUM_RANGE_RE.match(lowered):
        start, end = _safe_int(match.group(1)), _safe_int(match.group(3))
        if start is None or end is None or end <= start:
            return [], []
        suffix = match.group(2)
        return [f"{start}{suffix}", f"{end}{suffix}"], [("", suffix, start, end)]
    if (match := _VALUE_MIXED_ALNUM_RANGE_RE.match(lowered)) and _is_mixed_alnum_range_groups(*match.groups()):
        p_a, d_a, _, p_b, d_b, _ = match.groups()
        left_tok, right_tok = lowered.split("-", 1)
        endpoints = [norm_tenant_value(left_tok), norm_tenant_value(right_tok)]
        num_a, num_b = _safe_int(d_a), _safe_int(d_b)
        intervals = (
            [(p_a.lower(), "*", num_a, num_b)]
            if p_a.lower() == p_b.lower() and num_a is not None and num_b is not None and num_b >= num_a
            else []
        )
        return endpoints, intervals
    return [], []


def deglue_num_token(raw_val: str) -> str:
    """Strip glued number designators (no/num/nbr/number) before digits on either side of a hyphen."""
    if "-" in raw_val:
        left, right = raw_val.split("-", 1)
        return f"{_DEGLUE_NUM_PREFIX_RE.sub('', left)}-{_DEGLUE_NUM_PREFIX_RE.sub('', right)}"
    return _DEGLUE_NUM_PREFIX_RE.sub("", raw_val)


def parse_negative_tenant_spec(
    raw_val: str,
    *,
    include_all_ascending: bool = False,
) -> tuple[tuple[str, ...], tuple[tuple[str, str, int, int], ...]]:
    """Parse a tenant token into concrete negative values and symbolic numeric intervals."""
    lowered = raw_val.strip().lower()
    base = norm_tenant_value(re.sub(r"\s*([/&])\s*", r"\1", lowered))
    if not base or base in PLACEHOLDER_UNIT_VALUES:
        return (), ()
    concrete_values: list[str] = [base]
    intervals: list[tuple[str, str, int, int]] = []
    if "/" in lowered or "&" in lowered:
        for part in re.split(r"[/&]+", lowered):
            part_vals, part_intervals = parse_negative_tenant_spec(part, include_all_ascending=include_all_ascending)
            concrete_values.extend(val for val in part_vals if val not in concrete_values)
            intervals.extend(iv for iv in part_intervals if iv not in intervals)
        return tuple(concrete_values), tuple(intervals)
    deglued = deglue_num_token(lowered)
    if deglued != lowered:
        deglued_norm = norm_tenant_value(deglued)
        if deglued_norm and deglued_norm not in concrete_values:
            concrete_values.append(deglued_norm)
    effective_val = deglued if deglued != lowered else lowered
    if "-" not in effective_val:
        return tuple(concrete_values), ()
    extra_vals, extra_intervals = _parse_hyphen_negative_spec(
        effective_val, include_all_ascending=include_all_ascending
    )
    concrete_values.extend(val for val in extra_vals if val and val not in concrete_values)
    intervals.extend(iv for iv in extra_intervals if iv not in intervals)
    return tuple(concrete_values), tuple(intervals)


def is_tenant_in_interval(interval: tuple[str, str, int, int], tval: str) -> bool:
    """Test whether a normalized tenant identifier falls inside a symbolic (prefix, suffix, start, end) range."""
    prefix, suffix, start, end = interval
    if prefix and not tval.startswith(prefix):
        return False
    rem = tval[len(prefix) :]
    if suffix == "*":
        rem = rem.rstrip("abcdefghijklmnopqrstuvwxyz")
    elif suffix:
        if not rem.endswith(suffix):
            return False
        rem = rem[: -len(suffix)]
    num = _safe_int(rem)
    return num is not None and start <= num <= end


def resolve_negative_tenants(
    raw_tenants: Sequence[tuple[str, str]],
    observed_tenants: frozenset[str] = frozenset(),
    *,
    include_all_ascending: bool = False,
) -> tuple[tuple[str, str], ...]:
    """Expand compounds and match symbolic range intervals against observed site tenants."""
    resolved_pairs: list[tuple[str, str]] = []
    seen_pairs: set[tuple[str, str]] = set()
    for t_prefix, raw_val in raw_tenants:
        concrete_vals, intervals = parse_negative_tenant_spec(raw_val, include_all_ascending=include_all_ascending)
        for val in concrete_vals:
            if (t_prefix, val) not in seen_pairs:
                seen_pairs.add((t_prefix, val))
                resolved_pairs.append((t_prefix, val))
        if intervals and observed_tenants:
            for cand in observed_tenants:
                if any(is_tenant_in_interval(iv, cand) for iv in intervals) and (t_prefix, cand) not in seen_pairs:
                    seen_pairs.add((t_prefix, cand))
                    resolved_pairs.append((t_prefix, cand))
    return tuple(resolved_pairs)


def ascending_endpoint_suppliers(
    raw_tenants: Sequence[tuple[str, str]],
    *,
    is_compound_source: bool = False,
) -> tuple[tuple[str, str, str], ...]:
    """Return (prefix, endpoint_val, supplier_token) tuples for unequal-width ascending hyphen ranges."""
    entries: list[tuple[str, str, str]] = []
    is_multi = is_compound_source or len({norm_tenant_value(val) for _, val in raw_tenants}) > 1
    for t_prefix, raw_val in raw_tenants:
        if "-" not in raw_val:
            continue
        for raw_part in re.split(r"[/&]+", raw_val.strip().lower()):
            part = raw_part.strip()
            cleaned_part = deglue_num_token(part)
            match = HYPHEN_DIGITS_RE.match(cleaned_part)
            if match is None:
                continue
            left, right = match.group(1), match.group(2)
            start, end = _safe_int(left), _safe_int(right)
            if start is None or end is None or end <= start or is_numeric_range(left, right):
                continue
            supplier = f"{start}-{end}" if not is_multi and cleaned_part == part else f"ext:{part}"
            for endpoint in (str(start), str(end)):
                if (t_prefix, endpoint, supplier) not in entries:
                    entries.append((t_prefix, endpoint, supplier))
    return tuple(entries)


def has_unresolved_ascending_hyphen(sig: UnitSignature) -> bool:
    """Return True when a signature still carries an ascending numeric hyphen token (e.g. 1-999999)."""
    for _, raw_val in (*sig.tenants, *sig.containers):
        if match := HYPHEN_DIGITS_RE.match(raw_val):
            left_n, right_n = _safe_int(match.group(1)), _safe_int(match.group(2))
            if left_n is not None and right_n is not None and right_n > left_n:
                return True
    return False


_COMPACT_FLOOR_WORDS = (
    r"first|second|third|fourth|fifth|sixth|seventh|eighth|ninth|tenth"
    r"|eleventh|twelfth|thirteenth|fourteenth|fifteenth|sixteenth|seventeenth|eighteenth|nineteenth|twentieth|thirtieth"
    r"|one|two|three|four|five|six|seven|eight|nine|ten|eleven|twelve|thirteen|fourteen|fifteen|sixteen|seventeen|eighteen|nineteen|twenty|thirty"
    r"|ground|gnd|main|lower|upper|sub|mezz|mezzanine|bsmt|basement|penthouse|ph|ll"
)
_QUALIFIER_RESIDUE_TOKEN_RE = re.compile(
    rf"^(?!fly$|flu$|swing$|ewing$)(?:"
    rf"(?:flr?s?|lvls?)(?:[0-9]+[a-z]?|[a-z]|{_COMPACT_FLOOR_WORDS})?"
    rf"|(?:[0-9]+(?:st|nd|rd|th)?|{_COMPACT_FLOOR_WORDS})(?:flr?s?|lvls?)"
    rf"|[a-z0-9]*(?:floors?|levels?|wings?)(?:[0-9]+[a-z]?|[a-z])?"
    rf"|(?:floors?|levels?|wings?)[a-z0-9]+"
    rf"|(?:sub)?(?:bsmt|basement)[0-9]?|mezz[0-9]?|mezzanine[0-9]?|gnd|ground|penthouse[0-9]?|ph[0-9]?|ll[0-9]?|lower|upper"
    rf")$"
)
_CONTAINER_RESIDUE_TOKEN_RE = re.compile(
    r"^(?!pavo$)(?:(?:bldg|building|twr|tower)[0-9a-z]*|pav(?:ilions?|illions?)?(?:[0-9]+[a-z]?|[a-z])?)$"
)


def has_qualifier_residue(sig: UnitSignature) -> bool:
    """Return True when leftover residue on a non-mailbox signature carries floor/level/wing meaning."""
    if sig.has_pmb or not (sig.residue or sig.has_conflicting_residue):
        return False
    return bool(sig.floors or sig.wings or any(_QUALIFIER_RESIDUE_TOKEN_RE.match(token) for token in sig.residue))


def has_container_residue(sig: UnitSignature) -> bool:
    """Return True when leftover residue on a non-mailbox signature names an unparsed building/tower/pavilion."""
    return not sig.has_pmb and any(_CONTAINER_RESIDUE_TOKEN_RE.match(token) for token in sig.residue)


def candidate_hyphen_join(raw_val: str, has_compound_sep: bool) -> tuple[str, str, str] | None:
    """Return (left, right, joined) digits when a non-range hyphenated suite could be a join typo."""
    if has_compound_sep:
        return None
    match = HYPHEN_DIGITS_RE.match(raw_val)
    if not match:
        return None
    left, right = match.group(1), match.group(2)
    if is_numeric_range(left, right):
        return None
    return norm_tenant_value(left), norm_tenant_value(right), norm_tenant_value(f"{left}{right}")


def candidate_container_pair(raw_val: str, has_compound_sep: bool) -> tuple[str, str] | None:
    """Return (container, tenant) when a single-token suite could be container+suite shorthand."""
    if has_compound_sep:
        return None
    if "-" in raw_val:
        left, right = raw_val.split("-", 1)
        if left.isdigit() and right.isdigit() and is_numeric_range(left, right):
            return None
        container_tok, tenant_tok = norm_container_value(left), norm_tenant_value(right)
        return (container_tok, tenant_tok) if container_tok and tenant_tok else None
    letter_match = LETTER_DIGIT_CONTAINER_RE.match(raw_val)
    return (letter_match.group(1), norm_tenant_value(letter_match.group(2))) if letter_match else None


def is_range_unit_value(unit_val: str) -> bool:
    """Detect whether an extracted hyphenated unit token denotes a multi-unit range."""
    if "-" not in unit_val:
        return False
    cleaned_val = deglue_num_token(unit_val.strip().lower())
    if match := HYPHEN_DIGITS_RE.match(cleaned_val):
        return is_numeric_range(match.group(1), match.group(2))
    if match := _VALUE_LETTER_RANGE_RE.match(cleaned_val):
        return match.group(2).lower() > match.group(1).lower()
    if match := _VALUE_ALNUM_LETTER_RANGE_RE.match(cleaned_val):
        return match.group(3).lower() > match.group(2).lower()
    if match := _VALUE_PREFIX_NUM_RANGE_RE.match(cleaned_val):
        left_n, right_n = _safe_int(match.group(2)), _safe_int(match.group(3))
        return left_n is not None and right_n is not None and right_n > left_n
    if match := _VALUE_SUFFIX_NUM_RANGE_RE.match(cleaned_val):
        left_n, right_n = _safe_int(match.group(1)), _safe_int(match.group(3))
        return left_n is not None and right_n is not None and right_n > left_n
    if match := _PREFIX_TO_NUM_RANGE_RE.match(cleaned_val):
        left_n, right_n = _safe_int(match.group(2)), _safe_int(match.group(3))
        return left_n is not None and right_n is not None and right_n > left_n
    if match := _VALUE_MIXED_ALNUM_RANGE_RE.match(cleaned_val):
        return _is_mixed_alnum_range_groups(*match.groups())
    return False


def is_ambiguous_range_or_compound(sig: UnitSignature) -> bool:
    """Return True when a unit signature represents multiple or range-encoded offices."""
    if sig.has_compound_sep or sig.has_unparsed_multi_unit:
        return True
    if len(sig.floors) > 1 or len(sig.wings) > 1:
        return True
    if len({norm_tenant_value(val) for _, val in sig.tenants}) > 1:
        return True
    if len({(prefix, norm_container_value(val)) for prefix, val in sig.containers}) > 1:
        return True
    return any(is_range_unit_value(unit_val) for _, unit_val in (*sig.tenants, *sig.containers))


def _split_unit_part(part: str) -> tuple[str, str]:
    for prefix in SORTED_UNIT_RANK_PREFIXES:
        if part.startswith(prefix):
            return prefix, part[len(prefix) :]
    return "", part


def _blank_spans(text: str, spans: Sequence[tuple[int, int]]) -> str:
    if not spans:
        return text
    chars = list(text)
    for start, end in spans:
        chars[start:end] = ["|"] * (end - start)
    return "".join(chars)


def _normalize_floor_parts(raw_floor_text: str) -> list[str]:
    if not raw_floor_text:
        return []
    parts: list[str] = []
    for raw_part in FLOOR_LIST_SEP_RE.split(raw_floor_text.strip().lower()):
        cleaned = re.sub(r"^[^a-z0-9-]+|[^a-z0-9]+$", "", raw_part)
        if not cleaned or cleaned.startswith("-"):
            continue
        if re.fullmatch(r"0+", cleaned):
            norm = "0"
        elif match := re.fullmatch(r"0+([a-z])", cleaned):
            norm = f"0{match.group(1)}"
        else:
            norm = floor_value_norm_v7(cleaned) or _FLOOR_EXTRA_NORM.get(cleaned, "")
            if not norm and re.fullmatch(r"0*[1-9][0-9]?[a-z]", cleaned):
                norm = strip_leading_zeros(cleaned)
        if norm and norm not in parts:
            parts.append(norm)
    return parts


def _extract_unparsed_tenants_from_text(text: str) -> list[tuple[str, str]]:
    if not text or not any(ch.isalnum() for ch in text):
        return []
    recovered_tenants: list[tuple[str, str]] = []
    for match in _TENANT_BLANK_RE.finditer(text):
        raw_val = match.group("val").strip().lower()
        kind_raw = re.sub(r"[^a-z]", "", (match.group("kind") or "").lower())
        if raw_val in _NON_TENANT_VALUE_WORDS or kind_raw in {"pmb", "privatemailbox", "pobox"}:
            continue
        if kind_raw in {"office", "ofc"} and not (any(ch.isdigit() for ch in raw_val) or len(raw_val) == 1):
            continue
        prefix = "apt" if kind_raw in {"apt", "apartment"} else "ste"
        candidates = (
            (norm_tenant_value(raw_val), norm_tenant_value(re.sub(r"[^a-z0-9]", "", raw_val)))
            if " " in raw_val and "/" not in raw_val and "&" not in raw_val
            else (norm_tenant_value(re.sub(r"\s*([/&])\s*", r"\1", raw_val)),)
        )
        for candidate_val in candidates:
            if (
                candidate_val
                and candidate_val not in PLACEHOLDER_UNIT_VALUES
                and (prefix, candidate_val) not in recovered_tenants
            ):
                recovered_tenants.append((prefix, candidate_val))
    return recovered_tenants


def _residue_veto_keys(
    sig: UnitSignature,
    ckey: tuple[tuple[str, str], ...],
) -> list[tuple[object, ...]]:
    keys: list[tuple[object, ...]] = []
    if sig.residue:
        for tok in sig.residue:
            if any(ch.isdigit() for ch in tok):
                raw_tok = deglue_num_token(tok)
                if norm_tok := norm_tenant_value(raw_tok):
                    keys.append(("tenant", "commercial", ckey, norm_tok))
                    keys.append(("tenant", "apt", ckey, norm_tok))
        for left_tok, right_tok in zip(sig.residue, sig.residue[1:]):
            is_num_letter = left_tok.isdigit() and len(right_tok) == 1 and right_tok.isalpha()
            is_letter_num = len(left_tok) == 1 and left_tok.isalpha() and right_tok.isdigit()
            if is_num_letter or is_letter_num:
                joined_tok = norm_tenant_value(f"{left_tok}{right_tok}")
                if joined_tok:
                    keys.append(("tenant", "commercial", ckey, joined_tok))
                    keys.append(("tenant", "apt", ckey, joined_tok))
    if not sig.tenants:
        for fl in sig.floors:
            fl_val = fl[2:] if fl.startswith("fl") else fl
            if len(fl_val) >= 3 and fl_val.isdigit():
                norm_fl = norm_tenant_value(fl_val)
                keys.append(("tenant", "commercial", ckey, norm_fl))
                keys.append(("tenant", "apt", ckey, norm_fl))
    return keys


def qualifier_veto_keys(
    sig: UnitSignature,
    observed_tenants: frozenset[str] = frozenset(),
) -> tuple[tuple[object, ...], ...]:
    """Return base (kind, family, containers, tenant) keys used for site-wide floor/wing ambiguity."""
    ckey = norm_containers(sig)
    resolved = resolve_negative_tenants(
        (*sig.tenants, *sig.unparsed_tenants), observed_tenants, include_all_ascending=True
    )
    keys: list[tuple[object, ...]] = [("tenant", tenant_family(t_prefix), ckey, t_val) for t_prefix, t_val in resolved]
    if sig.floors or sig.wings:
        keys.extend(_residue_veto_keys(sig, ckey))
    return tuple(dict.fromkeys(keys))


def _lstrip_tail_sep(text: str) -> str:
    return re.sub(r"^(?:[\s,.]+|-(?!\s*[0-9]))+", "", text).strip()


def _unit_surface_tail(folded_street: str) -> str:
    if not folded_street:
        return ""
    starts = [
        match.start()
        for pattern in (
            _UNIT_SURFACE_START_RE,
            _EXPLICIT_FLOOR_RANGE_RE,
            _SIGNED_FLOOR_RE,
            _FLOOR_PREFIX_ANY_RE,
            _FLOOR_SUFFIX_ANY_RE,
            _WING_PREFIX_ANY_RE,
            _WING_SUFFIX_ANY_RE,
        )
        if (match := pattern.search(folded_street)) is not None
    ]
    return folded_street[min(starts) :] if starts else ""


def _resolve_unit_surfaces(folded_l1: str, folded_l2: str, street_text: str) -> list[tuple[str, bool]]:
    street_core = re.sub(r"[\s,]+$", "", street_text.strip())
    is_swapped = bool(
        street_core
        and folded_l2
        and folded_l2.startswith(street_core)
        and (len(folded_l2) == len(street_core) or not folded_l2[len(street_core)].isalnum())
        and not folded_l1.startswith(street_core)
    )
    street_line, unit_line = (folded_l2, folded_l1) if is_swapped else (folded_l1, folded_l2)
    surfaces: list[tuple[str, bool]] = []
    if unit_line:
        surfaces.append((unit_line, True))
    tail_after_core = ""
    if (
        street_core
        and street_line.startswith(street_core)
        and (len(street_line) == len(street_core) or not street_line[len(street_core)].isalnum())
    ):
        tail_after_core = _lstrip_tail_sep(street_line[len(street_core) :])
    regex_tail = _unit_surface_tail(street_line)
    street_tail = tail_after_core if len(tail_after_core) >= len(regex_tail) else regex_tail
    if street_tail:
        surfaces.append((street_tail, False))
    return surfaces


def _extract_named_containers_from_surface(
    text: str,
    is_unit_line: bool,
    containers: list[tuple[str, str]],
    seen_containers: set[tuple[str, str]],
) -> str:
    excluded_words = _NAMED_CONTAINER_UNIT_EXCLUDED_WORDS if is_unit_line else _NAMED_CONTAINER_LINE1_EXCLUDED_WORDS
    matched_spans: list[tuple[int, int]] = []
    for match in _NAMED_CONTAINER_RE.finditer(text):
        raw_name = match.group(1).lower()
        if raw_name in excluded_words or _PRECEDING_UNIT_DESIGNATOR_RE.search(text[: match.start()]):
            continue
        matched_spans.append(match.span())
        prefix = _NAMED_CONTAINER_KIND_BY_WORD[match.group(2).lower()]
        norm_name = DIRECTION_WORD_TO_LETTER_MAP.get(raw_name, raw_name)
        norm_entry = (prefix, norm_container_value(norm_name))
        if norm_entry not in seen_containers:
            containers.append((prefix, norm_name))
            seen_containers.add(norm_entry)
    return _blank_spans(text, matched_spans)


def _extract_floors_and_blank(text: str, floors: list[str]) -> str:
    suffix_spans: list[tuple[int, int]] = []
    pos = 0
    while (match := _FLOOR_SUFFIX_ANY_RE.search(text, pos)) is not None:
        if _PRECEDING_FLOOR_CONTEXT_RE.search(text[: match.start()]):
            pos = match.start() + 1
            continue
        pos = match.end()
        normalized = _normalize_floor_parts(match.group(1))
        if not normalized:
            continue
        suffix_spans.append(match.span())
        floors.extend(val for val in normalized if val not in floors)
    rem_text = _blank_spans(text, suffix_spans)
    prefix_spans: list[tuple[int, int]] = []
    for match in _FLOOR_PREFIX_ANY_RE.finditer(rem_text):
        normalized = _normalize_floor_parts(match.group(1))
        if not normalized:
            continue
        prefix_spans.append(match.span())
        floors.extend(val for val in normalized if val not in floors)
    rem_text = _blank_spans(rem_text, prefix_spans)
    standalone_spans: list[tuple[int, int]] = []
    for match in _STANDALONE_LEVEL_RE.finditer(rem_text):
        if norm := _FLOOR_EXTRA_NORM.get(match.group(1).lower(), ""):
            standalone_spans.append(match.span())
            if norm not in floors:
                floors.append(norm)
    return _blank_spans(rem_text, standalone_spans)


def _extract_wings_and_blank(text: str, wings: list[str]) -> str:
    if (wing_match := WING_V7_RE.match(text)) and (norm := wing_value_norm_v7(wing_match.group(1))):
        if norm not in wings:
            wings.append(norm)
    for match in WING_TAIL_V7_RE.finditer(text):
        if not _PRECEDING_UNIT_DESIGNATOR_RE.search(text[: match.start(2)]):
            if (norm := wing_value_norm_v7(match.group(2))) and norm not in wings:
                wings.append(norm)
    prefix_spans: list[tuple[int, int]] = []
    for match in _WING_PREFIX_ANY_RE.finditer(text):
        raw_wing = match.group(1).lower()
        norm = wing_value_norm_v7(raw_wing) or (
            f"wing{raw_wing}" if raw_wing in {"central", "main", "new", "old"} else ""
        )
        if not norm:
            continue
        prefix_spans.append(match.span())
        if norm not in wings:
            wings.append(norm)
    rem_text = _blank_spans(text, prefix_spans)
    suffix_spans: list[tuple[int, int]] = []
    for match in _WING_SUFFIX_ANY_RE.finditer(rem_text):
        if _PRECEDING_UNIT_DESIGNATOR_RE.search(rem_text[: match.start()]):
            continue
        raw_wing = match.group(1).lower()
        norm = wing_value_norm_v7(raw_wing) or (
            f"wing{raw_wing}" if raw_wing in {"central", "main", "new", "old"} else ""
        )
        if not norm:
            continue
        suffix_spans.append(match.span())
        if norm not in wings:
            wings.append(norm)
    return _blank_spans(rem_text, suffix_spans)


def _extract_containers_and_blank(
    text: str,
    containers: list[tuple[str, str]],
    seen_containers: set[tuple[str, str]],
) -> str:
    matched_spans: list[tuple[int, int]] = []
    for match in _CONTAINER_TOKEN_RE.finditer(text):
        raw_val = match.group("val").strip().lower()
        prefix = _NAMED_CONTAINER_KIND_BY_WORD[match.group("kind").lower()]
        matched_spans.append(match.span())
        norm_entry = (prefix, norm_container_value(raw_val))
        if norm_entry not in seen_containers:
            containers.append((prefix, raw_val))
            seen_containers.add(norm_entry)
    return _blank_spans(text, matched_spans)


def _blank_recognized_tenants(
    text: str,
    known_tenants: frozenset[str],
    *,
    is_placeholder_unit: bool,
) -> str:
    matched_spans: list[tuple[int, int]] = []
    for match in _TENANT_BLANK_RE.finditer(text):
        raw_val = match.group("val").strip().lower()
        kind_raw = re.sub(r"[^a-z]", "", (match.group("kind") or "").lower())
        if raw_val in _NON_TENANT_VALUE_WORDS or kind_raw in {"pmb", "privatemailbox", "pobox"}:
            continue
        if kind_raw in {"office", "ofc"} and not (any(ch.isdigit() for ch in raw_val) or len(raw_val) == 1):
            continue
        clean_val = strip_leading_zeros(re.sub(r"[^a-z0-9]", "", raw_val))
        raw_norm = norm_tenant_value(raw_val)
        if (
            clean_val in known_tenants
            or raw_norm in known_tenants
            or (is_placeholder_unit and clean_val in PLACEHOLDER_UNIT_VALUES)
        ):
            matched_spans.append(match.span())
    return _blank_spans(text, matched_spans)


def _is_unit_hyphen_span_range(match: re.Match[str]) -> bool:
    left_s, right_s = match.group(1), match.group(3)
    if is_numeric_range(left_s, right_s):
        return True
    dash = match.group("dash")
    if not (any(ch.isspace() for ch in dash) or "–" in dash or "—" in dash):
        return False
    left_n, right_n = _safe_int(left_s), _safe_int(right_s)
    return left_n is not None and right_n is not None and right_n > left_n


def _is_mixed_alnum_span_match(match: re.Match[str]) -> bool:
    left_pfx, left_num, left_sfx = match.group("p1") or "", match.group("d1") or "", match.group("s1") or ""
    right_pfx, right_num, right_sfx = match.group("p2") or "", match.group("d2") or "", match.group("s2") or ""
    if not _is_mixed_alnum_range_groups(left_pfx, left_num, left_sfx, right_pfx, right_num, right_sfx):
        return False
    if not any(match.group(key) for key in ("ih1a", "ih1b", "ih2a", "ih2b")):
        return True
    dash = match.group("dash") or ""
    if any(ch.isspace() for ch in dash) or "–" in dash or "—" in dash or (match.group("rhs_pfx") or "").strip():
        return True
    same_pfx = (
        bool(left_pfx)
        and left_pfx.lower() == right_pfx.lower()
        and bool(match.group("ih1a"))
        and bool(match.group("ih2a"))
    )
    same_sfx = (
        bool(left_sfx)
        and left_sfx.lower() == right_sfx.lower()
        and bool(match.group("ih1b"))
        and bool(match.group("ih2b"))
    )
    return same_pfx or same_sfx


def _is_pair_num_range_match(match: re.Match[str]) -> bool:
    left_a, left_b = _safe_int(match.group(1)), _safe_int(match.group(2))
    right_a, right_b = _safe_int(match.group(3)), _safe_int(match.group(4))
    if left_a is None or left_b is None or right_a is None or right_b is None:
        return False
    return (left_a, left_b) < (right_a, right_b)


def _extract_explicit_endpt(match: re.Match[str]) -> tuple[str, str, str]:
    if match.group("d") is not None:
        return match.group("p") or "", match.group("d"), match.group("s") or ""
    return "", match.group("d2") or "", match.group("s2") or ""


def _has_explicit_alnum_interval(scan_text: str) -> bool:
    for sep in _EXPLICIT_INTERVAL_SEP_RE.finditer(scan_text):
        left_match = _EXPLICIT_LEFT_ENDPT_RE.search(scan_text[: sep.start()])
        right_match = _EXPLICIT_RIGHT_ENDPT_RE.match(scan_text[sep.end() :])
        if not (left_match and right_match):
            continue
        left_p, left_d, left_s = _extract_explicit_endpt(left_match)
        right_p, right_d, right_s = _extract_explicit_endpt(right_match)
        if not _is_mixed_alnum_range_groups(left_p, left_d, left_s, right_p, right_d, right_s):
            continue
        sep_text = sep.group(0)
        if any(ch.isspace() for ch in sep_text) or "–" in sep_text or "—" in sep_text:
            return True
        if (bool(left_p) and bool(right_p)) or (bool(left_s) and bool(right_s)):
            return True
    return False


def _has_range_span(scan_text: str) -> bool:
    if "-" not in scan_text and "–" not in scan_text and "—" not in scan_text:
        return False
    if any(_is_unit_hyphen_span_range(match) for match in _UNIT_HYPHEN_SPAN_RE.finditer(scan_text)):
        return True
    if any(match.group(2).lower() > match.group(1).lower() for match in _LETTER_RANGE_SPAN_RE.finditer(scan_text)):
        return True
    if any(match.group(3).lower() > match.group(2).lower() for match in _ALNUM_LETTER_RANGE_RE.finditer(scan_text)):
        return True
    if any(
        (left_n := _safe_int(match.group(2))) is not None
        and (right_n := _safe_int(match.group(3))) is not None
        and right_n > left_n
        for match in _PREFIX_NUM_RANGE_RE.finditer(scan_text)
    ):
        return True
    if any(
        (left_n := _safe_int(match.group(1))) is not None
        and (right_n := _safe_int(match.group(3))) is not None
        and right_n > left_n
        for match in _SUFFIX_NUM_RANGE_RE.finditer(scan_text)
    ):
        return True
    if any(_is_pair_num_range_match(match) for match in _TWO_PART_NUM_RANGE_SPAN_RE.finditer(scan_text)):
        return True
    if _has_explicit_alnum_interval(scan_text):
        return True
    return any(_is_mixed_alnum_span_match(match) for match in _MIXED_ALNUM_RANGE_SPAN_RE.finditer(scan_text))


def _has_unparsed_multi_unit_in_surfaces(surfaces: Sequence[tuple[str, bool]]) -> bool:
    return any(
        _PLURAL_UNIT_WORD_RE.search(text)
        or _EXPLICIT_FLOOR_RANGE_RE.search(text)
        or _EXPLICIT_UNIT_RANGE_RE.search(text)
        or _SIGNED_FLOOR_RE.search(text)
        or _has_range_span(text)
        for text, _ in surfaces
    )


def _compute_hygiene_flags(raw_l1: str, raw_l2: str) -> tuple[bool, int]:
    combined = f"{raw_l1} {raw_l2}".strip()
    if not combined:
        return False, 0
    is_placeholder = bool(_PLACEHOLDER_UNIT_RE.search(combined))
    penalty = (2 if _DUPLICATE_UNIT_PHRASE_RE.search(combined) else 0) + (
        1 if _REPEATED_UNIT_WORD_RE.search(combined) else 0
    )
    return is_placeholder, penalty


def _classify_unit_parts(
    raw_unit: str,
) -> tuple[list[tuple[str, str]], list[tuple[str, str]], list[str], list[str], list[str], bool]:
    containers: list[tuple[str, str]] = []
    tenants: list[tuple[str, str]] = []
    floors: list[str] = []
    wings: list[str] = []
    other_parts: list[str] = []
    has_pmb = False
    for part in (token for token in raw_unit.split("~") if token) if raw_unit else ():
        prefix, unit_value = _split_unit_part(part)
        if prefix in CONTAINER_UNIT_PREFIXES:
            containers.append((prefix, unit_value))
            continue
        if prefix in TENANT_UNIT_PREFIXES:
            tenants.append((prefix, unit_value))
            continue
        if prefix in MAILBOX_UNIT_PREFIXES:
            has_pmb = True
            continue
        if prefix == "fl":
            if part not in floors:
                floors.append(part)
            continue
        if prefix == "wing":
            if part not in wings:
                wings.append(part)
            continue
        other_parts.append(part)
    return containers, tenants, floors, wings, other_parts, has_pmb


def _append_residue_digit_tenants(rem: str, unparsed_tenants: list[tuple[str, str]]) -> None:
    if not any(ch.isdigit() for ch in rem):
        return
    rem_digits = _blank_spans(rem, [match.span() for match in _SIGNED_FLOOR_RE.finditer(rem)])
    for tok in _RESIDUE_UNIT_TOKEN_RE.findall(rem_digits.lower()):
        if (
            not any(ch.isdigit() for ch in tok)
            or _CONTAINER_RESIDUE_TOKEN_RE.match(tok)
            or _QUALIFIER_RESIDUE_TOKEN_RE.match(tok)
        ):
            continue
        norm_tok = norm_tenant_value(deglue_num_token(tok))
        if norm_tok and norm_tok not in PLACEHOLDER_UNIT_VALUES and ("ste", norm_tok) not in unparsed_tenants:
            unparsed_tenants.append(("ste", norm_tok))


def _scan_unit_surfaces(
    surfaces: Sequence[tuple[str, bool]],
    containers: list[tuple[str, str]],
    tenants: Sequence[tuple[str, str]],
    floors: list[str],
    wings: list[str],
    *,
    is_placeholder_unit: bool,
) -> tuple[tuple[str, ...], tuple[tuple[str, str], ...], bool]:
    known_tenants = frozenset(
        norm_val
        for _, val in tenants
        for norm_val in (norm_tenant_value(val.lower()), strip_leading_zeros(re.sub(r"[^a-z0-9]", "", val.lower())))
    )
    explicit_surface_tenants = {
        norm_tenant_value(re.sub(r"[^a-z0-9-]", "", deglue_num_token(val.lower())))
        for _, val in tenants
        if val and norm_tenant_value(val.lower()) not in PLACEHOLDER_UNIT_VALUES
    }
    seen_containers = {(prefix, norm_container_value(val)) for prefix, val in containers}
    residue_tokens: list[str] = []
    unparsed_tenants: list[tuple[str, str]] = []
    for text, is_unit_line in surfaces:
        rem = _extract_named_containers_from_surface(text, is_unit_line, containers, seen_containers)
        rem = _extract_floors_and_blank(rem, floors)
        rem = _extract_wings_and_blank(rem, wings)
        rem = _extract_containers_and_blank(rem, containers, seen_containers)
        for pair in _extract_unparsed_tenants_from_text(rem):
            if norm_explicit := norm_tenant_value(re.sub(r"[^a-z0-9-]", "", deglue_num_token(pair[1]))):
                explicit_surface_tenants.add(norm_explicit)
            if (any(sep in pair[1] for sep in "-/&") or pair not in tenants) and pair not in unparsed_tenants:
                unparsed_tenants.append(pair)
        rem = _blank_recognized_tenants(rem, known_tenants, is_placeholder_unit=is_placeholder_unit)
        residue_tokens.extend(_RESIDUE_TOKEN_RE.findall(rem.lower()))
        _append_residue_digit_tenants(rem, unparsed_tenants)
    return tuple(residue_tokens), tuple(unparsed_tenants), len(explicit_surface_tenants) > 1


def _raw_tail_after_street_core(raw_street: str, street_core: str) -> str:
    if not raw_street or not street_core:
        return ""
    for idx in range(1, len(raw_street) + 1):
        if raw_street[idx - 1].isspace() or (idx < len(raw_street) and raw_street[idx].isalnum()):
            continue
        if fold_address_text(raw_street[:idx]).strip() == street_core:
            return _lstrip_tail_sep(raw_street[idx:])
    return ""


def _has_raw_unicode_dash_range(
    first_line: str,
    second_line: str,
    folded_l1: str,
    folded_l2: str,
    street_text: str,
) -> bool:
    if not any(ch in first_line or ch in second_line for ch in _UNICODE_DASH_CHARS):
        return False
    street_core = re.sub(r"[\s,]+$", "", street_text.strip())
    is_swapped = bool(
        street_core
        and folded_l2
        and folded_l2.startswith(street_core)
        and (len(folded_l2) == len(street_core) or not folded_l2[len(street_core)].isalnum())
        and not folded_l1.startswith(street_core)
    )
    raw_street, raw_unit_line = (
        (second_line.strip(), first_line.strip()) if is_swapped else (first_line.strip(), second_line.strip())
    )
    raw_surfaces: list[str] = []
    if raw_unit_line:
        raw_surfaces.append(raw_unit_line)
    raw_tail_core = _raw_tail_after_street_core(raw_street, street_core)
    raw_tail_regex = _unit_surface_tail(raw_street)
    raw_tail = raw_tail_core if len(raw_tail_core) >= len(raw_tail_regex) else raw_tail_regex
    if raw_tail:
        raw_surfaces.append(raw_tail)
    return any(_has_range_span(text) for text in raw_surfaces)


@lru_cache(maxsize=65536)
def parse_unit_signature(first_line: str, second_line: str) -> UnitSignature:
    """Parse canonical units plus closed-world floors, wings, containers, and unconsumed residue."""
    decision = _premise_unit_decision(first_line, second_line)
    raw_unit = decision.unit or ""
    containers, tenants, floors, wings, other_parts, has_pmb = _classify_unit_parts(raw_unit)
    folded_l1 = fold_address_text(first_line).strip()
    folded_l2 = fold_address_text(second_line).strip()
    surfaces = _resolve_unit_surfaces(folded_l1, folded_l2, decision.street_text)
    has_pmb = has_pmb or any(_MAILBOX_TOKEN_RE.search(text) for text, _ in surfaces)
    is_placeholder_unit, hygiene_penalty = _compute_hygiene_flags(first_line, second_line)
    residue, unparsed_tenants, has_multi_explicit_tenants = _scan_unit_surfaces(
        surfaces, containers, tenants, floors, wings, is_placeholder_unit=is_placeholder_unit
    )
    has_unicode_dash_range = _has_raw_unicode_dash_range(
        first_line, second_line, folded_l1, folded_l2, decision.street_text
    )
    return UnitSignature(
        raw_unit=raw_unit,
        containers=tuple(containers),
        tenants=tuple(tenants),
        floors=tuple(floors),
        wings=tuple(wings),
        has_pmb=has_pmb,
        other_parts=tuple(other_parts),
        has_compound_sep=any(_COMPOUND_UNIT_SEP_RE.search(text) for text, _ in surfaces),
        has_unparsed_multi_unit=(
            has_multi_explicit_tenants or has_unicode_dash_range or _has_unparsed_multi_unit_in_surfaces(surfaces)
        ),
        is_placeholder_unit=is_placeholder_unit,
        hygiene_penalty=hygiene_penalty,
        residue=residue,
        unparsed_tenants=unparsed_tenants,
    )


def merge_sig_qualifiers(base_sig: UnitSignature, extra_sigs: Sequence[UnitSignature]) -> UnitSignature:
    """Fold exact-key deduped spelling qualifiers, mailbox evidence, and conflicting unit residues."""
    if not extra_sigs:
        return base_sig
    floors, wings = list(base_sig.floors), list(base_sig.wings)
    unparsed_tenants = list(base_sig.unparsed_tenants)
    has_pmb, has_compound = base_sig.has_pmb, base_sig.has_compound_sep
    has_unparsed = base_sig.has_unparsed_multi_unit
    distinct_residues = {base_sig.residue}
    has_conflicting_residue = base_sig.has_conflicting_residue
    for extra in extra_sigs:
        floors.extend(val for val in extra.floors if val not in floors)
        wings.extend(val for val in extra.wings if val not in wings)
        unparsed_tenants.extend(pair for pair in extra.unparsed_tenants if pair not in unparsed_tenants)
        has_pmb, has_compound = has_pmb or extra.has_pmb, has_compound or extra.has_compound_sep
        has_unparsed = has_unparsed or extra.has_unparsed_multi_unit
        distinct_residues.add(extra.residue)
        has_conflicting_residue = has_conflicting_residue or extra.has_conflicting_residue
    has_conflicting_residue = has_conflicting_residue or len(distinct_residues) > 1
    non_empty_residues = [toks for toks in distinct_residues if toks]
    merged_residue = base_sig.residue or (min(non_empty_residues) if non_empty_residues else ())
    merged = UnitSignature(
        raw_unit=base_sig.raw_unit,
        containers=base_sig.containers,
        tenants=base_sig.tenants,
        floors=tuple(floors),
        wings=tuple(wings),
        has_pmb=has_pmb,
        other_parts=base_sig.other_parts,
        has_compound_sep=has_compound,
        has_unparsed_multi_unit=has_unparsed,
        is_placeholder_unit=base_sig.is_placeholder_unit,
        hygiene_penalty=base_sig.hygiene_penalty,
        residue=merged_residue,
        has_conflicting_residue=has_conflicting_residue,
        unparsed_tenants=tuple(unparsed_tenants),
    )
    return base_sig if merged == base_sig else merged


def add_sig_observed_tenants(sig: UnitSignature, observed_tenants: set[str]) -> None:
    """Collect normalized tenant and shorthand tokens observed on a non-mailbox signature."""
    if sig.has_pmb:
        return
    ckey = norm_containers(sig)
    for _, raw_tval in (*sig.tenants, *sig.unparsed_tenants):
        tval = norm_tenant_value(raw_tval)
        if not tval or tval in PLACEHOLDER_UNIT_VALUES:
            continue
        observed_tenants.add(tval)
        if hyphen_cand := candidate_hyphen_join(raw_tval, False):
            observed_tenants.update(hyphen_cand)
        if pair_cand := candidate_container_pair(tval, False):
            observed_tenants.update(pair_cand)
        for _, c_val in ckey:
            if len(c_val) == 1 and c_val.isalpha() and tval[0].isdigit():
                observed_tenants.add(f"{c_val}{tval}")
            if c_val:
                observed_tenants.add(f"{c_val}-{tval}")
    for _, raw_cval in sig.containers:
        if "-" in raw_cval and (pair_cand := candidate_container_pair(raw_cval, False)):
            observed_tenants.update(pair_cand)


def has_overlapping_container(
    ckey: tuple[tuple[str, str], ...],
    src_container: tuple[str, str],
) -> bool:
    """Return True when a container tuple equals or shorthand-overlaps src_container."""
    if not ckey:
        return True
    src_prefix, src_val = src_container
    dash_prefix = f"{src_val}-"
    is_single_letter = len(src_val) == 1 and src_val.isalpha()
    return any(
        entry == src_container
        or (
            entry[0] == src_prefix
            and (
                entry[1].startswith(dash_prefix)
                or (is_single_letter and len(entry[1]) > 1 and entry[1][0] == src_val and entry[1][1].isdigit())
            )
        )
        for entry in ckey
    )


def is_bare_unit_signature(address_key: str, site_key: str, sig: UnitSignature) -> bool:
    """Return True only when an address row has canonical bare key equality and zero unit parts or residue."""
    return (
        address_key == site_key
        and not sig.raw_unit
        and not sig.containers
        and not sig.floors
        and not sig.wings
        and not sig.other_parts
        and not sig.has_pmb
        and not sig.has_compound_sep
        and not sig.has_unparsed_multi_unit
        and not sig.residue
        and not sig.has_conflicting_residue
    )


def has_concrete_unit_parts(sig: UnitSignature) -> bool:
    """Return True when a signature retains concrete non-placeholder tenant or container identity."""
    return any(norm_tenant_value(val) not in PLACEHOLDER_UNIT_VALUES for _, val in sig.tenants) or any(
        norm_container_value(val) not in PLACEHOLDER_UNIT_VALUES for _, val in sig.containers
    )


def unit_completeness_tier(is_bare: bool, sig: UnitSignature) -> int:
    """Rank structured unit specificity for deterministic winner selection."""
    if sig.is_placeholder_unit:
        return 0
    if is_bare:
        return 1
    if sig.containers and sig.tenants:
        return 4
    if sig.tenants:
        return 3
    return 2


def resolve_positive_container_pairs(
    container_sets_by_pair: dict[tuple[str, str], set[tuple[tuple[str, str], ...]]],
    all_container_sets_by_pair: dict[tuple[str, str], set[tuple[tuple[str, str], ...]]],
    *,
    allow_container_pair_rewrites: bool,
) -> dict[tuple[str, str], tuple[tuple[str, str], ...]]:
    """Return unique (container, tenant) pairs eligible for container-pair shorthand rewrites."""
    if not allow_container_pair_rewrites:
        return {}
    return {
        pair: next(iter(ckeys))
        for pair, ckeys in container_sets_by_pair.items()
        if len(ckeys) == 1 and len(all_container_sets_by_pair.get(pair, ())) == 1
    }


def has_qualifier_conflict(first_values: set[str], second_values: set[str]) -> bool:
    """Return True when two qualifier sets both exist and disagree."""
    return bool(first_values and second_values and first_values != second_values)


def has_variant_container_conflict(
    first_containers: set[tuple[tuple[str, str], ...]],
    second_containers: set[tuple[tuple[str, str], ...]],
) -> bool:
    """Return True when two variant container sets both exist and do not agree on one container."""
    if not first_containers or not second_containers:
        return False
    return first_containers != second_containers or len(first_containers) > 1


def has_pass2_container_conflict(
    target_base_container: tuple[tuple[str, str], ...],
    target_containers: set[tuple[tuple[str, str], ...]],
    src_containers: set[tuple[tuple[str, str], ...]],
) -> bool:
    """Return True when a Pass-2 subsumed source carries a container unsupported by or conflicting with target."""
    if not src_containers:
        return False
    if not target_base_container:
        return True
    return has_variant_container_conflict(target_containers, src_containers)


def has_hidden_extra_unit_variant(
    variant_sigs: Sequence[UnitSignature],
    *,
    is_bare: bool,
) -> bool:
    """Return True when a filtered address key carries hidden non-bare or distinct-qualifier variants."""
    if len(variant_sigs) <= 1:
        return False
    if is_bare:
        return any(
            variant_sig.containers
            or variant_sig.tenants
            or variant_sig.floors
            or variant_sig.wings
            or variant_sig.other_parts
            or variant_sig.has_pmb
            for variant_sig in variant_sigs[1:]
        )
    orig_sig = variant_sigs[0]
    orig_scope = (norm_containers(orig_sig), orig_sig.floors, orig_sig.wings)
    return any(
        (norm_containers(variant_sig), variant_sig.floors, variant_sig.wings) != orig_scope
        for variant_sig in variant_sigs[1:]
    )


def has_internal_container_conflict(variant_sigs: Sequence[UnitSignature]) -> bool:
    """Return True when one address key's own deduped variants carry distinct containers."""
    if len(variant_sigs) <= 1:
        return False
    distinct_containers = {norm_containers(variant_sig) for variant_sig in variant_sigs if variant_sig.containers}
    return len(distinct_containers) > 1


def has_extra_variant_container_conflict(
    first_sig: UnitSignature,
    first_variants: Sequence[UnitSignature],
    second_sig: UnitSignature,
    second_variants: Sequence[UnitSignature],
) -> bool:
    """Return True when extra deduped variants on either row carry conflicting containers."""
    first_base = norm_containers(first_sig)
    second_base = norm_containers(second_sig)
    first_extra_containers = {
        container_key
        for variant_sig in first_variants[1:]
        if variant_sig.containers and (container_key := norm_containers(variant_sig)) != first_base
    }
    second_extra_containers = {
        container_key
        for variant_sig in second_variants[1:]
        if variant_sig.containers and (container_key := norm_containers(variant_sig)) != second_base
    }
    if not first_extra_containers and not second_extra_containers:
        return False
    first_all_containers = {norm_containers(variant_sig) for variant_sig in first_variants if variant_sig.containers}
    second_all_containers = {norm_containers(variant_sig) for variant_sig in second_variants if variant_sig.containers}
    return (
        len(first_all_containers) > 1
        or len(second_all_containers) > 1
        or has_variant_container_conflict(first_extra_containers, second_all_containers)
        or has_variant_container_conflict(first_all_containers, second_extra_containers)
    )


def compute_site_residue_flags(sig_groups: Sequence[Sequence[UnitSignature]]) -> tuple[bool, bool, bool]:
    """Compute site-wide qualifier residue, container residue, and multi-unit flags across variant signatures."""
    has_qualifier = False
    has_container = False
    has_multi_unit = False
    for variant_sigs in sig_groups:
        for variant_sig in variant_sigs:
            if variant_sig.has_pmb:
                continue
            is_multi = is_ambiguous_range_or_compound(variant_sig)
            has_multi_unit = has_multi_unit or is_multi
            has_qualifier = (
                has_qualifier
                or has_qualifier_residue(variant_sig)
                or (bool(variant_sig.floors or variant_sig.wings) and is_multi)
            )
            has_container = has_container or has_container_residue(variant_sig)
            if has_qualifier and has_container and has_multi_unit:
                return True, True, True
    return has_qualifier, has_container, has_multi_unit


def collect_observed_sig_tenants(sig_groups: Sequence[Sequence[UnitSignature]]) -> frozenset[str]:
    """Collect all normalized observed tenant identifiers across variant signatures when a range exists."""
    if not any("-" in val for sigs in sig_groups for sig in sigs for _, val in (*sig.tenants, *sig.unparsed_tenants)):
        return frozenset()
    observed_tenants: set[str] = set()
    for variant_sigs in sig_groups:
        for sig in variant_sigs:
            add_sig_observed_tenants(sig, observed_tenants)
    return frozenset(observed_tenants)
