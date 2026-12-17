# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Building-identity V4 key normalization and site-compatibility signatures."""

from __future__ import annotations

import hashlib
import re
from collections.abc import Iterable

BUILDING_IDENTITY_VERSION = 4

DIRECTIONAL_TOKENS: tuple[str, ...] = (
    "N",
    "S",
    "E",
    "W",
    "NE",
    "NW",
    "SE",
    "SW",
    "NORTH",
    "SOUTH",
    "EAST",
    "WEST",
    "NORTHEAST",
    "NORTHWEST",
    "SOUTHEAST",
    "SOUTHWEST",
)
_DIRECTIONAL_SET = frozenset(DIRECTIONAL_TOKENS)
ROUTE_CONTINUATION_TOKENS: tuple[str, ...] = (
    *DIRECTIONAL_TOKENS,
    "CO",
    "COUNTY",
    "CR",
    "FARM",
    "FM",
    "HIGHWAY",
    "HWY",
    "I",
    "IH",
    "INTERSTATE",
    "MARKET",
    "RANCH",
    "RD",
    "RM",
    "ROAD",
    "ROUTE",
    "RR",
    "RT",
    "RTE",
    "SH",
    "SR",
    "ST",
    "STATE",
    "TO",
    "U",
    "US",
)
_ROUTE_CONTINUATION_SET = frozenset(ROUTE_CONTINUATION_TOKENS)

SUITE_STOP_TOKENS: tuple[str, ...] = (
    "STE",
    "SUITE",
    "APT",
    "APARTMENT",
    "UNIT",
    "BLDG",
    "BUILDING",
    "FL",
    "FLOOR",
    "RM",
    "ROOM",
    "PMB",
    "DEPT",
    "DEPARTMENT",
    "OFC",
    "OFFICE",
    "STOP",
    "BOX",
    "PO",
    "POBOX",
    "NO",
    "NUM",
    "NUMBER",
    "LOT",
    "SPC",
    "SPACE",
    "TRLR",
    "TRAILER",
    "BSMT",
    "BASEMENT",
    "LBBY",
    "LOBBY",
    "LOWR",
    "LOWER",
    "PH",
    "PENTHOUSE",
    "REAR",
    "SIDE",
    "UPPR",
    "UPPER",
    "HNGR",
    "HANGAR",
    "KEY",
    "PIER",
    "SLIP",
    "WING",
    "TOWER",
    "TWR",
    "ANNEX",
    "PAVILION",
    "PAV",
)
_SUITE_STOP_SET = frozenset(SUITE_STOP_TOKENS)

NON_STREET_LEAD_TOKENS: tuple[str, ...] = (
    "STE",
    "SUITE",
    "APT",
    "APARTMENT",
    "UNIT",
    "BOX",
    "PO",
    "POBOX",
)
_NON_STREET_LEAD_SET = frozenset(NON_STREET_LEAD_TOKENS)

PURE_ROAD_SUFFIX_TOKENS: tuple[str, ...] = (
    "ST",
    "STREET",
    "AVE",
    "AVENUE",
    "RD",
    "ROAD",
    "BLVD",
    "BOULEVARD",
    "DR",
    "DRIVE",
    "LN",
    "LANE",
    "CT",
    "COURT",
    "PL",
    "PLACE",
    "PKWY",
    "PARKWAY",
    "PKY",
    "HWY",
    "HIGHWAY",
    "WAY",
    "CIR",
    "CIRCLE",
    "TER",
    "TERRACE",
    "TRL",
    "TRAIL",
    "SQ",
    "SQUARE",
    "LOOP",
    "EXPY",
    "EXPRESSWAY",
    "FWY",
    "FREEWAY",
    "PIKE",
    "PLZ",
    "PLAZA",
    "ALY",
    "ALLEY",
    "TPKE",
    "TURNPIKE",
    "BYP",
    "BYPASS",
    "CSWY",
    "CAUSEWAY",
)
_PURE_ROAD_SUFFIX_SET = frozenset(PURE_ROAD_SUFFIX_TOKENS)
_PARTNER_EXCLUDED_SET = _SUITE_STOP_SET | _PURE_ROAD_SUFFIX_SET | _DIRECTIONAL_SET
_TWO_WORD_PREFIX_SET = frozenset(("SAINT", "ST", "MOUNT", "MT", "FORT", "FT"))
_ROUTE_WORDS = frozenset(("HIGHWAY", "HWY", "ROUTE", "RTE", "RT"))
_STATE_ROUTE_WORDS = frozenset(("ROUTE", "RTE", "RT", "ROAD", "RD", "HIGHWAY", "HWY"))
_COUNTY_ROUTE_WORDS = frozenset(("ROAD", "RD", "ROUTE", "RTE", "RT", "HIGHWAY", "HWY"))
_FM_ROUTE_WORDS = frozenset(("RD", "ROAD", "HWY", "HIGHWAY"))

PRIMARY_CANON_MAP: tuple[tuple[str, str], ...] = (
    ("FIRST", "1ST"),
    ("SECOND", "2ND"),
    ("THIRD", "3RD"),
    ("FOURTH", "4TH"),
    ("FIFTH", "5TH"),
    ("SIXTH", "6TH"),
    ("SEVENTH", "7TH"),
    ("EIGHTH", "8TH"),
    ("NINTH", "9TH"),
    ("TENTH", "10TH"),
    ("ONE", "1"),
    ("TWO", "2"),
    ("THREE", "3"),
    ("FOUR", "4"),
    ("FIVE", "5"),
    ("SIX", "6"),
    ("SEVEN", "7"),
    ("EIGHT", "8"),
    ("NINE", "9"),
    ("TEN", "10"),
    ("ELEVEN", "11"),
    ("TWELVE", "12"),
    ("THIRTEEN", "13"),
    ("FOURTEEN", "14"),
    ("FIFTEEN", "15"),
    ("SIXTEEN", "16"),
    ("SAINT", "ST"),
    ("MOUNT", "MT"),
    ("FORT", "FT"),
    ("HIGHWAY", "HWY"),
    ("PARKWAY", "PKWY"),
    ("PKY", "PKWY"),
    ("FREEWAY", "FWY"),
    ("EXPRESSWAY", "EXPY"),
    ("BOULEVARD", "BLVD"),
    ("AVENUE", "AVE"),
    ("ROAD", "RD"),
    ("DRIVE", "DR"),
    ("STREET", "ST"),
    ("ROUTE", "RT"),
    ("RTE", "RT"),
    ("CENTER", "CTR"),
    ("CENTERS", "CTRS"),
    ("TURNPIKE", "TPKE"),
    ("CIRCLE", "CIR"),
    ("COURT", "CT"),
    ("LANE", "LN"),
    ("PLACE", "PL"),
    ("TERRACE", "TER"),
    ("TRAIL", "TRL"),
    ("SQUARE", "SQ"),
    ("PLAZA", "PLZ"),
    ("POINT", "PT"),
    ("CREEK", "CRK"),
    ("RIDGE", "RDG"),
    ("VALLEY", "VLY"),
    ("SPRING", "SPG"),
    ("SPRINGS", "SPGS"),
    ("HILL", "HL"),
    ("HILLS", "HLS"),
    ("LAKE", "LK"),
    ("LAKES", "LKS"),
    ("MOUNTAIN", "MTN"),
    ("FOREST", "FRST"),
    ("GROVE", "GRV"),
    ("GARDEN", "GDN"),
    ("GARDENS", "GDNS"),
    ("MEADOW", "MDW"),
    ("MEADOWS", "MDWS"),
    ("STATION", "STA"),
    ("VILLAGE", "VLG"),
    ("HARBOR", "HBR"),
    ("ISLAND", "IS"),
    ("MANOR", "MNR"),
    ("ESTATE", "EST"),
    ("ESTATES", "ESTS"),
    ("LANDING", "LNDG"),
    ("CROSSING", "XING"),
    ("NORTH", "N"),
    ("SOUTH", "S"),
    ("EAST", "E"),
    ("WEST", "W"),
    ("NORTHEAST", "NE"),
    ("NORTHWEST", "NW"),
    ("SOUTHEAST", "SE"),
    ("SOUTHWEST", "SW"),
)
_PRIMARY_CANON_DICT = dict(PRIMARY_CANON_MAP)

_NON_ALNUM_RE = re.compile(r"[^A-Z0-9]+")
_NON_ALNUM_OR_USCORE_RE = re.compile(r"[^A-Z0-9_]+")
_LEADING_NON_ALNUM_RE = re.compile(r"^[^A-Z0-9]+")
_FIRST_ALNUM_RE = re.compile(r"^[A-Z0-9]+")
_SPACED_ROUTE_PREFIX = r"(?:U\s+S|US|STATE|ST|SR|SH|COUNTY|CO|CR|INTERSTATE|IH|I|ROUTE|RTE|RT|HWY|HIGHWAY|ROAD|RD|FARM|RANCH|TO|MARKET|FM|RM|RR)"
_COMPACT_ROUTE_PREFIX = r"(?:US|IH|SR|SH|CR|FM|RM|RR|HWY|RTE|RT|I)"
_REPEAT_ROUTE_SEP = r"(?:\.?\s*#\s*|\.?\s+|\.?\s*-\s*|\.)"
_REPEAT_ROUTE_PREFIX = (
    rf"(?:(?:{_SPACED_ROUTE_PREFIX}{_REPEAT_ROUTE_SEP}){{1,4}}{_COMPACT_ROUTE_PREFIX}?|{_COMPACT_ROUTE_PREFIX}?)"
)
_COMPOUND_ROUTE_JOIN_RE = re.compile(rf"([0-9]+[A-Z]?)\s*[/&-]\s*{_REPEAT_ROUTE_PREFIX}([0-9]+[A-Z]?)(?![A-Z0-9])")
_UNICODE_SPACE_CHARS = (
    "\u00a0\u202f\u2009\u200a\u2007\u2006\u2005\u2004\u2003\u2002\u2001\u2000\u2008\u1680\u205f\u3000\u2028\u2029\u0085"
)
_DASH_FOLD_TABLE = str.maketrans(
    {
        **{ch: "-" for ch in "\u2010\u2011\u2012\u2013\u2014\u2015\u2212\ufe58\ufe63\uff0d"},
        **{ch: " " for ch in _UNICODE_SPACE_CHARS},
        "\t": " ",
        "\n": " ",
        "\r": " ",
        "\x0b": " ",
        "\x0c": " ",
    }
)
_DIGITS_ONLY_RE = re.compile(r"[^0-9]+")
_HYPHEN_QUEENS_RE = re.compile(r"^([0-9]+)\s*-\s*([0-9]+)([A-Z])?(?:[^A-Z0-9-]|$)")
_HYPHEN_QUEENS_PREFIX_RE = re.compile(r"^[0-9]+\s*-\s*[0-9]+[A-Z]?")
_HYPHEN_LETTER_RE = re.compile(r"^([0-9]+)-([A-Z])(?:[^A-Z0-9-]|$)")
_HYPHEN_LETTER_PREFIX_RE = re.compile(r"^[0-9]+-[A-Z]")
_DIGITS_HOUSE_RE = re.compile(r"^[0-9]+$")
_ALNUM_HOUSE_RE = re.compile(r"^([0-9]+)([A-Z])$")
_GRID_HOUSE_RE = re.compile(r"^[NSEW][0-9]+([NSEW][0-9]+)?$")
_ASCII_LETTER_START_RE = re.compile(r"^[A-Z]")
_ROUTE_NUM_RE = re.compile(r"^([0-9]+)([A-Z])?$")
_COUNTY_LETTERS_RE = re.compile(r"^[A-Z]{1,2}$")
_ROUTE_HASH_PREFIX_RE = re.compile(
    r"(^|[^A-Z0-9])("
    r"(?:(?:COUNTY|STATE|MARKET|RANCH|FM|RM|RR)[\s_-]+|(?:CO|ST)(?:\.[\s_-]*|[\s_-]+))(?:RD|ROAD)"
    r"|(?:FARM|RANCH)(?:[\s_-]+TO)?[\s_-]+MARKET"
    r"|U[\s_-]+S"
    r"|ROUTE|RTE|RT|HWY|HIGHWAY|US|SR|SH|CR|FM|RM|IH|INTERSTATE|I|RR"
    r")\.?[\s_-]*#"
)
_DOTTED_ROUTE_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = tuple(
    (re.compile(rf"(^|[^A-Z0-9]){p1}\.\s*{p2}(\.(?![A-Z](?![A-Z]))|(?![A-Z0-9.]))"), rf"\g<1>{p1}{p2} ")
    for p1, p2 in (
        ("U", "S"),
        ("S", "R"),
        ("C", "R"),
        ("F", "M"),
        ("S", "H"),
        ("R", "M"),
        ("I", "H"),
        ("N", "E"),
        ("N", "W"),
        ("S", "E"),
        ("S", "W"),
    )
)

BUILDING_KEY_HOUSE_PATTERN = r"^([0-9]+(-[0-9]+)?|[NSEW][0-9]+([NSEW][0-9]+)?)[|][^|]+[|][0-9]{5}$"


def _strip_zeros(digits: str) -> str:
    return digits.lstrip("0") or "0"


def _canon_route_num(token: str) -> str | None:
    if "_" not in token:
        matched = _ROUTE_NUM_RE.fullmatch(token)
        if matched is None:
            return None
        return _strip_zeros(matched.group(1)) + (matched.group(2) or "")
    parts = token.split("_")
    canon_parts: list[str] = []
    for part in parts:
        matched = _ROUTE_NUM_RE.fullmatch(part)
        if matched is None:
            return None
        canon_parts.append(_strip_zeros(matched.group(1)) + (matched.group(2) or ""))
    return "_".join(canon_parts)


def _tokenize_street_tail(raw_tail: str) -> list[str]:
    if not raw_tail:
        return []
    if "/" not in raw_tail and "&" not in raw_tail and "-" not in raw_tail:
        return _NON_ALNUM_RE.sub(" ", raw_tail).strip().split()
    working = raw_tail.replace("_", " ")
    working = _COMPOUND_ROUTE_JOIN_RE.sub(r"\1_\2", working)
    working = _COMPOUND_ROUTE_JOIN_RE.sub(r"\1_\2", working)
    return _NON_ALNUM_OR_USCORE_RE.sub(" ", working).strip().split()


def _canon_county_id(token: str) -> str | None:
    num = _canon_route_num(token)
    if num is not None:
        return num
    if _COUNTY_LETTERS_RE.fullmatch(token) and token not in _PARTNER_EXCLUDED_SET:
        return token
    return None


def _is_prefix_partner(token: str) -> bool:
    return bool(_ASCII_LETTER_START_RE.match(token)) and token not in _PARTNER_EXCLUDED_SET


def _clean_first_line(first_line: str) -> str:
    cleaned = first_line.upper().translate(_DASH_FOLD_TABLE).replace("'", "").replace("\u2019", "").strip()
    if "." in cleaned:
        for pattern, replacement in _DOTTED_ROUTE_PATTERNS:
            cleaned = pattern.sub(replacement, cleaned)
    if "#" in cleaned and _ROUTE_HASH_PREFIX_RE.search(cleaned) is None:
        cleaned = re.sub(r"\s*#.*$", "", cleaned).strip()
    return cleaned


def _parse_house_and_rest(cleaned: str) -> tuple[str, str, list[str]] | None:
    queens = _HYPHEN_QUEENS_RE.match(cleaned)
    if queens is not None:
        house = f"{_strip_zeros(queens.group(1))}-{_strip_zeros(queens.group(2))}"
        house_suffix = queens.group(3) or ""
        tail = _HYPHEN_QUEENS_PREFIX_RE.sub("", cleaned, count=1)
        return house, house_suffix, _tokenize_street_tail(tail)
    letter_hyph = _HYPHEN_LETTER_RE.match(cleaned)
    if letter_hyph is not None:
        house = _strip_zeros(letter_hyph.group(1))
        house_suffix = letter_hyph.group(2)
        tail = _HYPHEN_LETTER_PREFIX_RE.sub("", cleaned, count=1)
        return house, house_suffix, _tokenize_street_tail(tail)
    trimmed = _LEADING_NON_ALNUM_RE.sub("", cleaned)
    first_match = _FIRST_ALNUM_RE.match(trimmed)
    if first_match is None:
        return None
    first = first_match.group(0)
    tail = trimmed[first_match.end() :]
    if _DIGITS_HOUSE_RE.fullmatch(first):
        return _strip_zeros(first), "", _tokenize_street_tail(tail)
    if (alnum := _ALNUM_HOUSE_RE.fullmatch(first)) is not None:
        return _strip_zeros(alnum.group(1)), alnum.group(2), _tokenize_street_tail(tail)
    if _GRID_HOUSE_RE.fullmatch(first):
        return first, "", _tokenize_street_tail(tail)
    return None


def _strip_leading_directionals(tokens: list[str]) -> tuple[str, list[str]]:
    dirs: list[str] = []
    total = len(tokens)
    idx = 0
    while idx < total and tokens[idx] in _DIRECTIONAL_SET:
        nxt = tokens[idx + 1] if idx + 1 < total else None
        nxt2 = tokens[idx + 2] if idx + 2 < total else None
        nxt3 = tokens[idx + 3] if idx + 3 < total else None
        is_st_prefix = nxt == "ST" and nxt2 is not None and _is_prefix_partner(nxt2)
        is_st_route = (
            nxt == "ST" and nxt2 in _STATE_ROUTE_WORDS and nxt3 is not None and _canon_route_num(nxt3) is not None
        )
        is_hwy_route = nxt in ("HWY", "HIGHWAY") and nxt2 is not None and _canon_route_num(nxt2) is not None
        if nxt is None or (nxt in _PURE_ROAD_SUFFIX_SET and not is_st_prefix and not is_st_route and not is_hwy_route):
            break
        dirs.append(_PRIMARY_CANON_DICT.get(tokens[idx], tokens[idx]))
        idx += 1
    if len(dirs) >= 2 and dirs[0] in ("N", "S") and dirs[1] in ("E", "W"):
        pre_dir = f"{dirs[0]}{dirs[1]}"
    elif dirs:
        pre_dir = dirs[0]
    else:
        pre_dir = ""
    return pre_dir, tokens[idx:]


def _match_compact_route(token: str) -> str | None:
    compact_prefixes = (
        ("US", "US_"),
        ("IH", "I_"),
        ("SR", "SR_"),
        ("SH", "SR_"),
        ("CR", "CR_"),
        ("FM", "FM_"),
        ("RM", "RM_"),
        ("RR", "RR_"),
        ("HWY", "HWY_"),
        ("RTE", "RT_"),
        ("RT", "RT_"),
        ("I", "I_"),
    )
    for prefix, out_prefix in compact_prefixes:
        if token.startswith(prefix) and len(token) > len(prefix):
            num = _canon_route_num(token[len(prefix) :])
            if num is not None:
                return f"{out_prefix}{num}"
    return None


def _match_multi_word_route(tail: list[str]) -> tuple[str, int] | None:
    t0 = tail[0]
    t1 = tail[1] if len(tail) > 1 else ""
    t2 = tail[2] if len(tail) > 2 else ""
    t3 = tail[3] if len(tail) > 3 else ""
    t4 = tail[4] if len(tail) > 4 else ""
    if t0 == "U" and t1 == "S":
        if t2 in _ROUTE_WORDS and (num := _canon_route_num(t3)) is not None:
            return f"US_{num}", 4
        if (num := _canon_route_num(t2)) is not None:
            return f"US_{num}", 3
    if t0 == "US":
        if t1 in _ROUTE_WORDS and (num := _canon_route_num(t2)) is not None:
            return f"US_{num}", 3
        if (num := _canon_route_num(t1)) is not None:
            return f"US_{num}", 2
    if t0 in ("INTERSTATE", "IH", "I"):
        if t1 in _ROUTE_WORDS and (num := _canon_route_num(t2)) is not None:
            return f"I_{num}", 3
        if (num := _canon_route_num(t1)) is not None:
            return f"I_{num}", 2
    if t0 in ("STATE", "ST") and t1 in _STATE_ROUTE_WORDS and (num := _canon_route_num(t2)) is not None:
        return f"SR_{num}", 3
    if t0 in ("SR", "SH") and (num := _canon_route_num(t1)) is not None:
        return f"SR_{num}", 2
    if t0 in ("COUNTY", "CO") and t1 in _COUNTY_ROUTE_WORDS and (cid := _canon_county_id(t2)) is not None:
        return f"CR_{cid}", 3
    if t0 == "CR" and (cid := _canon_county_id(t1)) is not None:
        return f"CR_{cid}", 2
    for word, code in (("FARM", "FM"), ("RANCH", "RM")):
        if t0 == word and t1 == "TO" and t2 == "MARKET":
            if t3 in _FM_ROUTE_WORDS and (num := _canon_route_num(t4)) is not None:
                return f"{code}_{num}", 5
            if (num := _canon_route_num(t3)) is not None:
                return f"{code}_{num}", 4
        if t0 == word and t1 == "MARKET":
            if t2 in _FM_ROUTE_WORDS and (num := _canon_route_num(t3)) is not None:
                return f"{code}_{num}", 4
            if (num := _canon_route_num(t2)) is not None:
                return f"{code}_{num}", 3
        if t0 == code:
            if t1 in _FM_ROUTE_WORDS and (num := _canon_route_num(t2)) is not None:
                return f"{code}_{num}", 3
            if (num := _canon_route_num(t1)) is not None:
                return f"{code}_{num}", 2
    if t0 == "RANCH" and t1 in ("ROAD", "RD") and (num := _canon_route_num(t2)) is not None:
        return f"RR_{num}", 3
    if t0 == "RR":
        if t1 in ("ROAD", "RD") and (num := _canon_route_num(t2)) is not None:
            return f"RR_{num}", 3
        if (num := _canon_route_num(t1)) is not None:
            return f"RR_{num}", 2
    if t0 in ("HIGHWAY", "HWY") and (num := _canon_route_num(t1)) is not None:
        return f"HWY_{num}", 2
    if t0 in ("ROUTE", "RTE", "RT") and (num := _canon_route_num(t1)) is not None:
        return f"RT_{num}", 2
    return None


def _match_numbered_route(tail: list[str]) -> tuple[str, int] | None:
    if not tail:
        return None
    multi = _match_multi_word_route(tail)
    if multi is not None:
        return multi
    compact = _match_compact_route(tail[0])
    return (compact, 1) if compact is not None else None


def _post_dir_at(tokens: list[str], idx: int) -> str:
    if idx >= len(tokens) or tokens[idx] not in _DIRECTIONAL_SET:
        return ""
    first = _PRIMARY_CANON_DICT.get(tokens[idx], tokens[idx])
    if idx + 1 < len(tokens) and tokens[idx + 1] in _DIRECTIONAL_SET:
        second = _PRIMARY_CANON_DICT.get(tokens[idx + 1], tokens[idx + 1])
        if first in ("N", "S") and second in ("E", "W"):
            return f"{first}{second}"
    return first


def _extract_street_parts(tail: list[str]) -> tuple[str, str, str, str, bool] | None:
    if not tail or tail[0] in _NON_STREET_LEAD_SET:
        return None
    route = _match_numbered_route(tail)
    if route is not None:
        route_tok, consumed = route
        return route_tok, route_tok, "", _post_dir_at(tail, consumed), True

    first = tail[0]
    second = tail[1] if len(tail) > 1 else None
    if first in _TWO_WORD_PREFIX_SET and second is not None and _is_prefix_partner(second):
        primary = f"{_PRIMARY_CANON_DICT.get(first, first)}_{second}"
    else:
        primary = _PRIMARY_CANON_DICT.get(first, first)

    span_end = len(tail)
    for idx in range(1, len(tail)):
        if tail[idx] in _SUITE_STOP_SET:
            span_end = idx
            break
    span = tail[:span_end]

    last_suffix_idx = -1
    for idx in range(1, len(span)):
        if span[idx] in _PURE_ROAD_SUFFIX_SET:
            last_suffix_idx = idx
    if last_suffix_idx >= 1:
        core_tokens = span[:last_suffix_idx]
        street_suffix = _PRIMARY_CANON_DICT.get(span[last_suffix_idx], span[last_suffix_idx])
        post_dir = _post_dir_at(span, last_suffix_idx + 1)
    elif len(span) >= 3 and span[-2] in _DIRECTIONAL_SET and span[-1] in _DIRECTIONAL_SET:
        first_d = _PRIMARY_CANON_DICT.get(span[-2], span[-2])
        second_d = _PRIMARY_CANON_DICT.get(span[-1], span[-1])
        if first_d in ("N", "S") and second_d in ("E", "W"):
            core_tokens = span[:-2]
            street_suffix = ""
            post_dir = f"{first_d}{second_d}"
        else:
            core_tokens = span[:-1]
            street_suffix = ""
            post_dir = second_d
    elif len(span) >= 2 and span[-1] in _DIRECTIONAL_SET:
        core_tokens = span[:-1]
        street_suffix = ""
        post_dir = _PRIMARY_CANON_DICT.get(span[-1], span[-1])
    else:
        core_tokens = span
        street_suffix = ""
        post_dir = ""
    street_core = "_".join(_PRIMARY_CANON_DICT.get(tok, tok) for tok in core_tokens)[:96]
    return primary, street_core, street_suffix, post_dir, False


_ROUTE_TAIL_CONTINUATION_SET = frozenset(_ROUTE_CONTINUATION_SET - _DIRECTIONAL_SET)


def _parse_single_line_building(candidate_line: str, zip5: str) -> tuple[str, str, bool, bool] | None:
    """Return ``(building_key, compat_sig, is_route, can_continue_route)`` or None when unparseable."""
    cleaned = _clean_first_line(candidate_line)
    parsed = _parse_house_and_rest(cleaned)
    if parsed is None:
        return None
    house, house_suffix, rest = parsed
    rest_all_dirs = all(tok in _ROUTE_CONTINUATION_SET for tok in rest)
    pre_dir, tail = _strip_leading_directionals(rest)
    street_parts = _extract_street_parts(tail)
    if street_parts is None:
        return ("", "", False, rest_all_dirs) if rest_all_dirs else None
    primary, street_core, street_suffix, post_dir, is_route = street_parts
    can_continue = rest_all_dirs or (
        is_route and (cleaned.endswith(("/", "&")) or (bool(rest) and rest[-1] in _ROUTE_TAIL_CONTINUATION_SET))
    )
    norm_pre, norm_post = _normalize_single_direction(pre_dir, post_dir)
    bldg_key = f"{house}|{primary}|{zip5}"[:128]
    compat_sig = f"{house_suffix}|{norm_pre}|{norm_post}|{street_core[:96]}|{street_suffix}"
    return bldg_key, compat_sig, is_route, can_continue


def normalize_building_key_and_compat(
    first_line: str | None,
    postal_code: str | None,
    fallback_key: str | None = None,
    *,
    second_line: str | None = None,
) -> tuple[str | None, str]:
    """Return ``(building_key, compat_sig)`` for V4 building identity and site splitting."""
    digits = _DIGITS_ONLY_RE.sub("", postal_code or "")
    zip5 = digits[:5] if len(digits) >= 5 else ""
    if zip5:
        l1_parsed = _parse_single_line_building(first_line, zip5) if first_line else None
        l2_stripped = second_line.strip() if second_line else ""
        if l1_parsed is not None and l2_stripped and (l1_parsed[3] or (l1_parsed[2] and l2_stripped[0] in ("/", "&"))):
            combined = _parse_single_line_building(f"{first_line} {second_line}", zip5)
            if combined is not None and combined[2] and combined[0]:
                return combined[0], combined[1]
        if l1_parsed is not None and l1_parsed[0]:
            return l1_parsed[0], l1_parsed[1]
        if second_line:
            l2_parsed = _parse_single_line_building(second_line, zip5)
            if l2_parsed is not None and l2_parsed[0]:
                return l2_parsed[0], l2_parsed[1]
    fallback = (fallback_key or "").strip().lower()
    return (f"uuid:{fallback}"[:128] if fallback else None), ""


def normalize_building_key(
    first_line: str | None,
    postal_code: str | None,
    fallback_key: str | None = None,
) -> str | None:
    """Consolidate inline suites, apostrophes, routes, and street variants onto one V4 key."""
    bldg_key, _compat_sig = normalize_building_key_and_compat(first_line, postal_code, fallback_key)
    return bldg_key


def alias_normalize_compat_sig(compat_sig: str, legacy_key: str, canonical_key: str) -> str:
    """Align a leading aliased street-core token with its confirmed clinician-scoped alias."""
    if not compat_sig or not canonical_key or canonical_key == legacy_key:
        return compat_sig
    legacy_parts = legacy_key.split("|")
    canon_parts = canonical_key.split("|")
    if len(legacy_parts) < 2 or len(canon_parts) < 2:
        return compat_sig
    leg_primary, can_primary = legacy_parts[1], canon_parts[1]
    if not leg_primary or not can_primary:
        return compat_sig
    fields = compat_sig.split("|")
    if len(fields) != 5:
        return compat_sig
    core = fields[3]
    if core == leg_primary:
        fields[3] = can_primary[:96]
    elif core.startswith(f"{leg_primary}_"):
        fields[3] = (can_primary + core[len(leg_primary) :])[:96]
    return "|".join(fields)


def _normalize_single_direction(pre_dir: str, post_dir: str) -> tuple[str, str]:
    if not pre_dir and post_dir:
        return post_dir, ""
    if pre_dir and post_dir == pre_dir:
        return pre_dir, ""
    return pre_dir, post_dir


def _canonicalize_sig_direction(compat_sig: str) -> str:
    if not compat_sig:
        return ""
    hs, pre, post, core, sfx = _split_compat_sig(compat_sig)
    norm_pre, norm_post = _normalize_single_direction(pre, post)
    if norm_pre == pre and norm_post == post:
        return compat_sig
    return f"{hs}|{norm_pre}|{norm_post}|{core}|{sfx}"


def _split_compat_sig(compat_sig: str) -> tuple[str, str, str, str, str]:
    parts = compat_sig.split("|")
    if len(parts) != 5:
        return ("", "", "", "", "")
    return (parts[0], parts[1], parts[2], parts[3], parts[4])


def is_compat_signature_match(left_sig: str, right_sig: str) -> bool:
    """Return True when two 5-field site signatures have no explicit contradiction."""
    l_hs, l_pre, l_post, l_core, l_sfx = _split_compat_sig(left_sig)
    r_hs, r_pre, r_post, r_core, r_sfx = _split_compat_sig(right_sig)
    if l_hs and r_hs and l_hs != r_hs:
        return False
    if l_pre and r_pre and l_pre != r_pre:
        return False
    if l_post and r_post and l_post != r_post:
        return False
    if l_pre and not l_post and not r_pre and r_post and l_pre != r_post:
        return False
    if r_pre and not r_post and not l_pre and l_post and r_pre != l_post:
        return False
    if l_core and r_core and l_core != r_core:
        return False
    return not (l_sfx and r_sfx and l_sfx != r_sfx)


def is_compat_subsuming(broad_sig: str, narrow_sig: str) -> bool:
    """Return True when ``broad_sig`` is compatible with and at least as specific as ``narrow_sig``."""
    if not is_compat_signature_match(broad_sig, narrow_sig):
        return False
    b_parts = _split_compat_sig(broad_sig)
    n_parts = _split_compat_sig(narrow_sig)
    return all(
        not narrow_val or broad_val == narrow_val for broad_val, narrow_val in zip(b_parts, n_parts, strict=True)
    )


def has_compat_conflict(compat_sigs: Iterable[str]) -> bool:
    """O(N) fast-path check for whether a base-building group requires site splitting."""
    non_empty_slots: list[str] = ["", "", "", "", ""]
    pre_only = ""
    post_only = ""
    for sig in compat_sigs:
        if not sig:
            continue
        parts = _split_compat_sig(sig)
        if parts[1] and not parts[2]:
            if not pre_only:
                pre_only = parts[1]
            elif pre_only != parts[1]:
                return True
        if not parts[1] and parts[2]:
            if not post_only:
                post_only = parts[2]
            elif post_only != parts[2]:
                return True
        for idx, part in enumerate(parts):
            if not part:
                continue
            seen = non_empty_slots[idx]
            if not seen:
                non_empty_slots[idx] = part
            elif seen != part:
                return True
    return bool(pre_only and post_only and pre_only != post_only)


def resolve_site_signatures(compat_sigs: Iterable[str]) -> dict[str, str]:
    """Deterministically resolve conflicting site signatures via maximal-anchor matching."""
    raw_unique = sorted({sig for sig in compat_sigs if sig})
    if len(raw_unique) < 2:
        return {}
    canon_by_raw = {sig: _canonicalize_sig_direction(sig) for sig in raw_unique}
    unique_sigs = sorted(set(canon_by_raw.values()))
    if len(unique_sigs) < 2 or not has_compat_conflict(unique_sigs):
        return {}
    maximal_sigs = [
        sig for sig in unique_sigs if not any(other != sig and is_compat_subsuming(other, sig) for other in unique_sigs)
    ]
    maximal_set = set(maximal_sigs)
    resolved_by_canon: dict[str, str] = {}
    for sig in unique_sigs:
        if sig in maximal_set:
            resolved_by_canon[sig] = sig
            continue
        compatible_anchors = [anchor for anchor in maximal_sigs if is_compat_signature_match(anchor, sig)]
        resolved_by_canon[sig] = compatible_anchors[0] if len(compatible_anchors) == 1 else sig
    return {raw: resolved_by_canon[canon] for raw, canon in canon_by_raw.items()}


def site_key_for_resolved_sig(base_building_key: str, resolved_sig: str) -> str:
    """Return bounded <=128-char split site key matching Rust and PostgreSQL."""
    digest12 = hashlib.sha256(resolved_sig.encode("utf-8")).hexdigest()[:12]
    return f"{base_building_key[:112]}#s:{digest12}"


def building_key_sql(
    first_line_expr: str,
    postal_code_expr: str,
    fallback_uuid_expr: str = "NULL::text",
    *,
    second_line_expr: str | None = None,
    lateral_joins: list[str] | None = None,
) -> str:
    """Build the V4 scalar building key, sharing intermediate joins when provided."""
    from process import address_corroboration_building_key_sql as sql_builder

    return sql_builder.building_key_sql(
        first_line_expr,
        postal_code_expr,
        fallback_uuid_expr,
        second_line_expr=second_line_expr,
        lateral_joins=lateral_joins,
    )


def building_key_and_compat_sql(
    first_line_expr: str,
    postal_code_expr: str,
    fallback_uuid_expr: str = "NULL::text",
    *,
    second_line_expr: str | None = None,
    lateral_joins: list[str] | None = None,
    alias_prefix: str = "bkv4",
) -> tuple[str, str]:
    """Return ``(building_key_expr, compat_sig_expr)`` sharing one SQL normalization pass."""
    from process import address_corroboration_building_key_sql as sql_builder

    return sql_builder.building_key_and_compat_sql(
        first_line_expr,
        postal_code_expr,
        fallback_uuid_expr,
        second_line_expr=second_line_expr,
        lateral_joins=lateral_joins,
        alias_prefix=alias_prefix,
    )


def alias_compat_sig_sql(compat_sig_expr: str, legacy_key_expr: str, canonical_key_expr: str) -> str:
    """Rewrite a leading aliased street-core token when clinician-scoped office aliasing fires."""
    from process import address_corroboration_building_key_sql as sql_builder

    return sql_builder.alias_compat_sig_sql(compat_sig_expr, legacy_key_expr, canonical_key_expr)


def compat_compatible_sql(left_alias: str, right_alias: str) -> str:
    """Return a SQL boolean predicate testing symmetric site-signature compatibility."""
    from process import address_corroboration_building_key_sql as sql_builder

    return sql_builder.compat_compatible_sql(left_alias, right_alias)


def compat_subsumes_sql(broad_alias: str, narrow_alias: str) -> str:
    """Return a SQL boolean predicate testing whether ``broad_alias`` subsumes ``narrow_alias``."""
    from process import address_corroboration_building_key_sql as sql_builder

    return sql_builder.compat_subsumes_sql(broad_alias, narrow_alias)


def site_key_for_resolved_sig_sql(base_key_expr: str, resolved_sig_expr: str) -> str:
    """Build the deterministic bounded <=128-char split site key matching Python and Rust."""
    from process import address_corroboration_building_key_sql as sql_builder

    return sql_builder.site_key_for_resolved_sig_sql(base_key_expr, resolved_sig_expr)


__all__ = [
    "BUILDING_IDENTITY_VERSION",
    "BUILDING_KEY_HOUSE_PATTERN",
    "DIRECTIONAL_TOKENS",
    "NON_STREET_LEAD_TOKENS",
    "PRIMARY_CANON_MAP",
    "PURE_ROAD_SUFFIX_TOKENS",
    "SUITE_STOP_TOKENS",
    "alias_compat_sig_sql",
    "alias_normalize_compat_sig",
    "building_key_and_compat_sql",
    "building_key_sql",
    "compat_compatible_sql",
    "compat_subsumes_sql",
    "has_compat_conflict",
    "is_compat_signature_match",
    "is_compat_subsuming",
    "normalize_building_key",
    "normalize_building_key_and_compat",
    "resolve_site_signatures",
    "site_key_for_resolved_sig",
    "site_key_for_resolved_sig_sql",
]
