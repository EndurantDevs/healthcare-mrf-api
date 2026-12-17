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

CURRENT_ADDRESS_CANON_RULESET_VERSION = 9
ASCII_UPPER_CHARS = "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
ASCII_LOWER_CHARS = "abcdefghijklmnopqrstuvwxyz"
UNICODE_SPACE_CHARS = (
    "\u00a0\u202f\u2009\u200a\u2007\u2006\u2005\u2004\u2003\u2002\u2001\u2000\u2008\u1680\u205f\u3000\u2028\u2029\u0085"
)
DIACRITIC_FROM_CHARS_V8 = "ÀÁÂÃÄÅÇÈÉÊËÌÍÎÏÑÒÓÔÕÖÙÚÛÜÝàáâãäåçèéêëìíîïñòóôõöùúûüýÿ\u2013\u2014\u2212\u2018\u2019"
DIACRITIC_TO_CHARS_V8 = "aaaaaaceeeeiiiinooooouuuuyaaaaaaceeeeiiiinooooouuuuyy---''"
DIACRITIC_FROM_CHARS = (
    "ÀÁÂÃÄÅÇÈÉÊËÌÍÎÏÑÒÓÔÕÖÙÚÛÜÝàáâãäåçèéêëìíîïñòóôõöùúûüýÿ"
    "\u2010\u2011\u2012\u2013\u2014\u2015\u2212\ufe58\ufe63\uff0d\u2018\u2019"
)
DIACRITIC_TO_CHARS = "aaaaaaceeeeiiiinooooouuuuyaaaaaaceeeeiiiinooooouuuuyy----------''"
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
    "twr": 1,
    "pav": 1,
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
    "pmb": 6,
}
SORTED_UNIT_RANK_PREFIXES = tuple(sorted(UNIT_RANK_BY_PREFIX_MAP, key=lambda prefix: (-len(prefix), prefix)))
TENANT_UNIT_PREFIXES = frozenset({"ste", "unit", "apt", "rm"})
CONTAINER_UNIT_PREFIXES = frozenset({"bldg", "twr", "pav"})
MAILBOX_UNIT_PREFIXES = frozenset({"pmb"})
KEPT_STREET_UNIT_PREFIXES = TENANT_UNIT_PREFIXES | CONTAINER_UNIT_PREFIXES | MAILBOX_UNIT_PREFIXES

V7_SINGLE_LETTER_UNIT_PREFIXES = frozenset(
    {"apt", "ste", "unit", "bldg", "twr", "pav", "rm", "ofc", "lot", "spc", "wing"}
)
V7_SPACED_UNIT_SUFFIX_PREFIXES = frozenset({"ste", "apt", "unit", "ofc", "rm", "bldg", "twr", "pav"})
V7_DIR_WORD_UNIT_PREFIXES = frozenset({"ste", "apt", "unit", "bldg", "twr", "pav", "fl", "rm", "ofc", "wing"})
V7_ROUTE_DESIGNATOR_TOKENS = frozenset({"interstate", "us", "sr", "sh", "cr", "fm", "rm", "ih", "i"})
V7_NAMED_ROUTE_DESIGNATOR_TOKENS = frozenset({"interstate", "us", "sr", "sh", "cr", "fm", "rm", "ih"})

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
FLOOR_LIST_SEP_PATTERN = r"\s*(?:,\s*(?:&|\band\b)|[,/&-]|\band\b)\s*"
FLOOR_LIST_V7_PATTERN = rf"(?:{FLOOR_VALUE_V7_PATTERN})(?:{FLOOR_LIST_SEP_PATTERN}(?:{FLOOR_VALUE_V7_PATTERN})){{0,4}}"
FLOOR_LIST_SEP_RE = re.compile(FLOOR_LIST_SEP_PATTERN, re.IGNORECASE)
WING_VALUE_V7_PATTERN = (
    r"(?:northeast|northwest|southeast|southwest|north|south|east|west|ne|nw|se|sw|[0-9]{1,3}[a-z]?|[a-z])"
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
    rf"^\s*\(?\s*({FLOOR_LIST_V7_PATTERN})\s+(?:floors|floor|flr|fl)\.?\s*\)?[\s.,;:-]*$",
    re.IGNORECASE,
)
FLOOR_TAIL_V7_RE = re.compile(
    rf"(^|[\s,(/-])({FLOOR_LIST_V7_PATTERN})\s+(?:floors|floor|flr|fl)\.?\s*\)?[\s.,;:-]*$",
    re.IGNORECASE,
)
FLOOR_PREFIX_V7_RE = re.compile(
    rf"^\s*\(?\s*(?:floors|floor|flr|fl)\.?(?:\s*[-:/#]\s*|\s+)({FLOOR_LIST_V7_PATTERN})\s*\)?[\s.,;:-]*$",
    re.IGNORECASE,
)
FLOOR_PREFIX_TAIL_V7_RE = re.compile(
    rf"(^|[\s,(/-])(?:floors|floor|flr|fl)\.?(?:\s*[-:/#]\s*|\s+)({FLOOR_LIST_V7_PATTERN})\s*\)?[\s.,;:-]*$",
    re.IGNORECASE,
)
WING_V7_RE = re.compile(
    rf"^\s*\(?\s*({WING_VALUE_V7_PATTERN})\s+wing\.?\s*\)?[\s.,;:-]*$",
    re.IGNORECASE,
)
WING_TAIL_V7_RE = re.compile(
    rf"(^|[\s,(/-])({WING_VALUE_V7_PATTERN})\s+wing\.?\s*\)?[\s.,;:-]*$",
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
    """Canonicalize PO Box labels, absorb '#NNN', and unify multi-word mail-stop tags."""
    normalized = re.sub(r"\bpost\s+office\s+b[\s./,:;_-]*o[\s./,:;_-]*x(?:(?=[0-9])|\b\.?)", " pobox ", folded_text)
    normalized = re.sub(r"\bp\s*\.?\s*o\s*\.?\s*b[\s./,:;_-]*o[\s./,:;_-]*x(?:(?=[0-9])|\b\.?)", " pobox ", normalized)
    normalized = re.sub(r"\bp\s*\.\s*o\s*\.\s*b\.?\b\.?", " pobox ", normalized)
    normalized = re.sub(r"\bpob\b\.?", " pobox ", normalized)
    normalized = re.sub(r"\bpobox\.?\s*(?:no\.?\s*)?#\s*([0-9a-z]+)", r"pobox \1", normalized)
    normalized = re.sub(
        r"\bmail\s+stop\b\.?(?=\s*[-:/#]?\s*(?:(?:no|num|number)\.?\s*)?(?:#\s*)?[a-z]?-?[0-9])",
        " mailstop ",
        normalized,
    )
    normalized = re.sub(r"\bm\s*/\s*s\b\.?(?=\s*[-:/#]?\s*[a-z]?-?[0-9])", " mailstop ", normalized)
    return re.sub(r"#\s*ms\b\.?(?=\s*[-:/#]?\s*[a-z]?-?[0-9])", " mailstop ", normalized)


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


def floor_list_norm_v7(raw_value: str | None) -> str:
    """Normalize a single floor value or explicit floor list/range (rejecting space-only splits)."""
    folded = fold_address_text(raw_value).strip()
    if not folded:
        return ""
    parts = FLOOR_LIST_SEP_RE.split(folded)
    if not parts or len(parts) > 5:
        return ""
    norms: list[str] = []
    for part in parts:
        norm = floor_value_norm_v7(part)
        if not norm:
            return ""
        norms.append(norm)
    return "-".join(norms)


def wing_value_norm_v7(raw_value: str | None) -> str:
    """Normalize a suffix-order wing qualifier (e.g. 'East Wing' -> 'winge', 'D Wing' -> 'wingd')."""
    trimmed = re.sub(r"^[^a-z0-9]+|[^a-z0-9]+$", "", fold_address_text(raw_value))
    if not trimmed or re.search(r"[^a-z0-9]", trimmed):
        return ""
    if trimmed in DIRECTION_WORD_TO_LETTER_MAP:
        return f"wing{DIRECTION_WORD_TO_LETTER_MAP[trimmed]}"
    if re.fullmatch(r"[a-z]", trimmed):
        return f"wing{trimmed}"
    if re.fullmatch(r"[0-9]{1,3}[a-z]?", trimmed):
        return f"wing{strip_unit_leading_zeros(trimmed)}"
    return ""


def can_peel_guarded_tail_v7(prefix_text: str, *, allow_after_floor: bool = False) -> bool:
    """Guard ambiguous tail forms ('MS 15' highway vs mail stop; '100 East Wing' street vs wing)."""
    folded_prefix = fold_address_text(prefix_text)
    rem_tokens = re.findall(r"[a-z0-9]+", folded_prefix)
    if not rem_tokens:
        return True
    if folded_prefix.rstrip().endswith((",", "#")):
        return True
    if has_street_type_v7(rem_tokens):
        return True
    if not re.fullmatch(r"[0-9]+[a-z]?", rem_tokens[0]):
        return True
    return bool(allow_after_floor and rem_tokens[-1] in {"floor", "floors", "flr", "fl"})


def can_peel_rm_tail_v9(prefix_text: str) -> bool:
    """Guard Texas Ranch-to-Market highways ('100 RM 620', '100 N RM 2222') from Room peeling."""
    folded_prefix = fold_address_text(prefix_text)
    rem_tokens = re.findall(r"[a-z0-9]+", folded_prefix)
    if not rem_tokens or folded_prefix.rstrip().endswith((",", "#")):
        return True
    if not re.fullmatch(r"[0-9]+[a-z]?", rem_tokens[0]):
        return True
    idx = 1
    if rem_tokens[0].isdigit() and idx < len(rem_tokens) and re.fullmatch(r"[a-z]", rem_tokens[idx]):
        idx += 1
    while idx < len(rem_tokens) and rem_tokens[idx] in PUB28_DIRECTIONAL_MAP:
        idx += 1
    return idx < len(rem_tokens)


def is_pmb_unit_norm(unit_text: str | None) -> bool:
    """Return True when a canonical V9 unit_norm carries an explicit Private Mailbox (PMB) tag."""
    if not unit_text:
        return False
    return any(part.startswith("pmb") for part in unit_text.split("~"))


_STREET_TOKEN_SPAN_RE = re.compile(r"[a-z0-9]+")
_COMPOUND_SINGLE_DASH_SEP_RE = re.compile(r"^\s*-\s*$")
_COMPOUND_PUNCT_ANY_RE = re.compile(r"[&/+-]")
_COMPOUND_SPACE_SEP_RE = re.compile(r"^\s+$")
_ROUTE_ALNUM_TOK_RE = re.compile(r"^[0-9]+[a-z]?$")
_ROUTE_ALPHA_NUM_TOK_RE = re.compile(r"^[a-z]+[0-9]+[a-z]?$")


def _compound_numeric_sep_v9(sep: str, last_non_digit: str) -> str | None:
    """Classify the separator between joinable numeric street tokens."""
    if _COMPOUND_SINGLE_DASH_SEP_RE.fullmatch(sep):
        return "-"
    if _COMPOUND_PUNCT_ANY_RE.search(sep):
        return "/"
    if last_non_digit in PUB28_UNIT_DESIGNATOR_MAP:
        return None
    if _COMPOUND_SPACE_SEP_RE.fullmatch(sep):
        return "_"
    return "," if sep else None


def street_tokens_v9(street_text: str) -> list[str]:
    """Tokenize street text while preserving matcher-relevant separators between numeric tokens."""
    folded = fold_address_text(street_text)
    tokens: list[str] = []
    last_non_digit = ""
    prev_raw_tok = ""
    prev_end = 0
    raw_idx = 0
    for match in _STREET_TOKEN_SPAN_RE.finditer(folded):
        tok = match.group(0)
        sep = folded[prev_end : match.start()]
        is_route_num = bool(_ROUTE_ALNUM_TOK_RE.fullmatch(tok))
        is_alpha_route_num = not is_route_num and bool(_ROUTE_ALPHA_NUM_TOK_RE.fullmatch(tok))
        prev_is_route_num = bool(_ROUTE_ALNUM_TOK_RE.fullmatch(prev_raw_tok))
        prev_is_alpha_route_num = not prev_is_route_num and bool(_ROUTE_ALPHA_NUM_TOK_RE.fullmatch(prev_raw_tok))
        can_join = is_route_num and (
            (raw_idx >= 3 and (prev_is_route_num or prev_is_alpha_route_num))
            or (raw_idx == 2 and prev_is_alpha_route_num)
        )
        join_sep = _compound_numeric_sep_v9(sep, last_non_digit) if can_join else None
        if join_sep is not None:
            tokens[-1] = f"{tokens[-1]}{join_sep}{tok}"
        else:
            tokens.append(tok)
            if not is_route_num and not is_alpha_route_num:
                last_non_digit = tok
        prev_raw_tok = tok
        prev_end = match.end()
        raw_idx += 1
    return expand_street_tokens_v7(tokens)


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


def _output_unit_prefix(prefix: str) -> str:
    """Normalize valued Office designators to Suite so Office 200 unifies with Suite 200."""
    return "ste" if prefix == "ofc" else prefix


def _normalize_single_unit_part(prefix: str, token_text: str) -> str:
    cleaned = _normalize_compound_unit_core(prefix, token_text)
    if not cleaned:
        return ""
    is_allowed_letter = prefix in V7_SINGLE_LETTER_UNIT_PREFIXES and len(cleaned) == 1 and cleaned.isalpha()
    if not is_allowed_letter and cleaned in PUB28_INVALID_UNIT_VALUES:
        return ""
    return f"{_output_unit_prefix(prefix)}{cleaned}"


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
    return f"{_output_unit_prefix(prefix)}{cleaned}"


def normalize_unit_value_v7(raw_prefix: str | None, raw_value: str | None) -> tuple[str, bool]:
    """Parse one unit designator and value into ``(canonical_unit, has_value)``."""
    prefix = _unit_prefix_v7(raw_prefix)
    if not prefix:
        return "", False
    folded = fold_address_text(raw_value).strip()
    if not folded:
        return (prefix, False) if prefix in PUB28_UNIT_NO_RANGE else ("", False)
    if prefix == "fl":
        floor_norm = floor_list_norm_v7(folded)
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


_ROUTE_HASH_SEP = r"[ \t\n\r\x0b\x0c_-]"
_ROUTE_HASH_CANON_RE = re.compile(
    rf"(^|[^a-z0-9])("
    rf"(?:farm|ranch)(?:{_ROUTE_HASH_SEP}+to)?{_ROUTE_HASH_SEP}+market(?:{_ROUTE_HASH_SEP}+(?:rd|road|hwy|highway))?"
    rf"|(?:(?:county|state|market|ranch|fm|rm|rr){_ROUTE_HASH_SEP}+"
    rf"|(?:co|st)(?:\.{_ROUTE_HASH_SEP}*|{_ROUTE_HASH_SEP}+))(?:rd|road|hwy|highway|route|rte|rt)"
    rf"|(?:(?:us|u(?:\.{_ROUTE_HASH_SEP}*|{_ROUTE_HASH_SEP}+)s\.?"
    rf"|interstate|sr|sh|cr|fm|rm|ih|rr){_ROUTE_HASH_SEP}+)?(?:hwy|highway|route|rte|rt)"
    rf"|u(?:\.{_ROUTE_HASH_SEP}*|{_ROUTE_HASH_SEP}+)s"
    rf"|us|sr|sh|cr|fm|rm|ih|interstate|i|rr"
    rf")\.?{_ROUTE_HASH_SEP}*$"
)
_ROUTE_HASH_COMPOUND_TOKENS = frozenset(
    {
        "us",
        "state",
        "st",
        "sr",
        "sh",
        "county",
        "co",
        "cr",
        "interstate",
        "ih",
        "i",
        "route",
        "rte",
        "rt",
        "hwy",
        "highway",
        "road",
        "rd",
        "farm",
        "ranch",
        "to",
        "market",
        "fm",
        "rm",
        "rr",
    }
)
_COMPACT_ROUTE_NUM_TOK_RE = re.compile(r"^(?:us|ih|sr|sh|cr|fm|rm|rr|hwy|rte|rt|i)?[0-9]+[a-z]?$")
_COMPACT_PREFIXED_ROUTE_NUM_TOK_RE = re.compile(r"^(?:us|ih|sr|sh|cr|fm|rm|rr|hwy|rte|rt|i)[0-9]+[a-z]?$")


def _is_compound_route_slash_prefix(before: str) -> bool:
    """Return True when ``before`` is a numbered route ending in ``/`` or ``&`` (e.g. ``100 US 27/``, ``100 US183/``)."""
    if not before.rstrip(" \t\n\r\x0b\x0c").endswith(("/", "&")):
        return False
    tokens = re.findall(r"[a-z0-9]+", before)
    if len(tokens) < 2 or not re.fullmatch(r"[0-9]+[a-z]?", tokens[0]):
        return False
    is_house_suffix = (
        tokens[0].isdigit()
        and re.fullmatch(r"[a-z]", tokens[1]) is not None
        and not (tokens[1] == "i" and len(tokens) >= 3 and re.fullmatch(r"[0-9]+[a-z]?", tokens[2]) is not None)
        and not (tokens[1] == "u" and len(tokens) >= 3 and tokens[2] == "s")
    )
    tail = tokens[2 if is_house_suffix else 1 :]
    if not tail or not any(any(ch.isdigit() for ch in tok) for tok in tail):
        return False
    has_us_pair = any(tail[i] == "u" and tail[i + 1] == "s" for i in range(len(tail) - 1))
    if not has_us_pair and not any(
        tok in _ROUTE_HASH_COMPOUND_TOKENS or bool(_COMPACT_PREFIXED_ROUTE_NUM_TOK_RE.fullmatch(tok)) for tok in tail
    ):
        return False
    return all(
        tok in PUB28_DIRECTIONAL_MAP
        or tok in _ROUTE_HASH_COMPOUND_TOKENS
        or (tok == "u" and i + 1 < len(tail) and tail[i + 1] == "s")
        or bool(_COMPACT_ROUTE_NUM_TOK_RE.fullmatch(tok))
        for i, tok in enumerate(tail)
    )


def can_peel_rm_prefix_v9(prefix_text: str) -> bool:
    """Return True when ``prefix_text`` before ``RM`` is not a bare house/directional or compound-route slash."""
    folded = fold_address_text(prefix_text)
    return can_peel_rm_tail_v9(folded) and not _is_compound_route_slash_prefix(folded)


def _is_guarded_route_hash_prefix(prefix_text: str) -> bool:
    """Return True when ``prefix_text`` ends in a numbered-route designator before ``#``."""
    folded = fold_address_text(prefix_text)
    route_match = _ROUTE_HASH_CANON_RE.search(folded)
    if route_match is None:
        return False
    before = folded[: route_match.end(1)]
    return not can_peel_rm_tail_v9(before) or _is_compound_route_slash_prefix(before)


def is_guarded_route_matcher_prefix(prefix_text: str) -> bool:
    """Return True when ``prefix_text`` ends in a guarded route designator or incomplete compound route."""
    stripped = fold_address_text(prefix_text).rstrip(" \t\n\r\x0b\x0c,#")
    return _is_compound_route_slash_prefix(stripped) or _is_guarded_route_hash_prefix(stripped)


def _find_glued_hash_tail(street_text: str) -> tuple[str, int, bool] | None:
    """Locate a trailing glued ``#unit`` outside PO Box strings while guarding route ``#number`` prefixes."""
    if "pobox" in street_text:
        return None
    hash_pos = 0
    while hash_pos < len(street_text):
        glued_hash = GLUED_HASH_TAIL_RE.search(street_text, hash_pos)
        if not glued_hash:
            break
        if _is_guarded_route_hash_prefix(street_text[: glued_hash.start(2)]):
            hash_pos = glued_hash.start(2) + 1
            continue
        unit, has_value = normalize_unit_value_v7("#", glued_hash.group(3))
        if unit:
            return unit, glued_hash.start(2), has_value
        hash_pos = glued_hash.start(2) + 1
    return None


def tail_unit_v7(street_text: str) -> tuple[str, int, bool] | None:
    """Locate one trailing floor, wing, standard unit, or glued ``#unit`` at the end of ``street_text``."""
    floor_pos = 0
    while floor_pos < len(street_text):
        floor_match = FLOOR_TAIL_V7_RE.search(street_text, floor_pos)
        if not floor_match:
            break
        floor_norm = floor_list_norm_v7(floor_match.group(2))
        if floor_norm:
            return f"fl{floor_norm}", floor_match.start(), True
        floor_pos = floor_match.start() + 1
    floor_pfx_pos = 0
    while floor_pfx_pos < len(street_text):
        floor_pfx_match = FLOOR_PREFIX_TAIL_V7_RE.search(street_text, floor_pfx_pos)
        if not floor_pfx_match:
            break
        floor_norm = floor_list_norm_v7(floor_pfx_match.group(2))
        if floor_norm:
            return f"fl{floor_norm}", floor_pfx_match.start(), True
        floor_pfx_pos = floor_pfx_match.start() + 1
    wing_pos = 0
    while wing_pos < len(street_text):
        wing_match = WING_TAIL_V7_RE.search(street_text, wing_pos)
        if not wing_match:
            break
        wing_norm = wing_value_norm_v7(wing_match.group(2))
        if wing_norm and can_peel_guarded_tail_v7(street_text[: wing_match.start()], allow_after_floor=True):
            return wing_norm, wing_match.start(), True
        wing_pos = wing_match.start() + 1
    unit_pos = 0
    while unit_pos < len(street_text):
        unit_match = UNIT_TAIL_V7_RE.search(street_text, unit_pos)
        if not unit_match:
            break
        raw_pfx = (unit_match.group(2) or unit_match.group(4) or "").strip().lower()
        if raw_pfx == "ms" and not can_peel_guarded_tail_v7(street_text[: unit_match.start()]):
            unit_pos = unit_match.start() + 1
            continue
        if raw_pfx == "rm":
            rm_end = unit_match.start() + (1 if street_text[unit_match.start()] == "/" else 0)
            if not can_peel_rm_prefix_v9(street_text[:rm_end]):
                unit_pos = unit_match.start() + 1
                continue
        if raw_pfx == "#" and _is_guarded_route_hash_prefix(street_text[: unit_match.start()]):
            unit_pos = unit_match.start() + 1
            continue
        unit, has_value = parse_unit_regex_match(unit_match, has_lead_group=True)
        if unit:
            return unit, unit_match.start(), has_value
        unit_pos = unit_match.start() + 1
    return _find_glued_hash_tail(street_text)


def unit_prefix_kind_v8(unit_text: str) -> str:
    """Return the canonical prefix code for one normalized unit token."""
    for prefix in SORTED_UNIT_RANK_PREFIXES:
        if unit_text.startswith(prefix):
            return prefix
    return ""


def _unit_part_sort_key(unit_text: str) -> tuple[int, str, str]:
    """Rank a normalized unit part from outer container to inner suite."""
    prefix = unit_prefix_kind_v8(unit_text)
    if prefix:
        return (UNIT_RANK_BY_PREFIX_MAP[prefix], prefix, unit_text)
    return (9, "", unit_text)


def combine_unit_parts_v7(units: list[str], *, has_street: bool = True) -> str:
    """Keep tenant, container, and PMB units on street addresses using unambiguous '~' separators."""
    unique_units = list(dict.fromkeys(unit for unit in units if unit))
    if not has_street:
        kept_units = unique_units
    else:
        kept_units = [unit for unit in unique_units if unit_prefix_kind_v8(unit) in KEPT_STREET_UNIT_PREFIXES]
    if len(kept_units) <= 1:
        return kept_units[0] if kept_units else ""
    kept_units.sort(key=_unit_part_sort_key)
    return "~".join(kept_units)


def peel_additional_units_v7(street_text: str, collected_units: list[str]) -> str:
    """Iteratively peel trailing secondary units and guarded positional markers from ``street_text``."""
    current = street_text
    for _ in range(6):
        tail = tail_unit_v7(current)
        if not tail:
            break
        unit_extra, cut_at, has_value = tail
        remainder = current[:cut_at]
        remainder_tokens = re.findall(r"[a-z0-9]+", remainder)
        if len(remainder_tokens) < 2:
            break
        if not (re.match(r"^[0-9]+[a-z]?$", remainder_tokens[0]) or remainder_tokens[0] == "pobox"):
            break
        if not has_value and not (has_named_street_type_v7(remainder_tokens) or remainder.rstrip().endswith(",")):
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
