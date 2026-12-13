# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Building-identity V3 key normalization shared across Python, Rust, and SQL."""

from __future__ import annotations

import re

BUILDING_IDENTITY_VERSION = 3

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
_PARTNER_EXCLUDED_TOKENS: tuple[str, ...] = tuple(
    sorted(set(SUITE_STOP_TOKENS) | set(PURE_ROAD_SUFFIX_TOKENS) | set(DIRECTIONAL_TOKENS))
)
_PARTNER_EXCLUDED_SET = frozenset(_PARTNER_EXCLUDED_TOKENS)
_TWO_WORD_PREFIX_SET = frozenset(("SAINT", "ST", "MOUNT", "MT", "FORT", "FT"))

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
_DIGITS_ONLY_RE = re.compile(r"[^0-9]+")
_HYPHEN_HOUSE_RE = re.compile(r"^([0-9]+)\s*-\s*([0-9]+)[A-Z]?(?:[^A-Z0-9-]|$)")
_HYPHEN_PREFIX_RE = re.compile(r"^[0-9]+\s*-\s*[0-9]+[A-Z]?")
_DIGITS_HOUSE_RE = re.compile(r"^[0-9]+$")
_ALNUM_HOUSE_RE = re.compile(r"^([0-9]+)[A-Z]$")
_GRID_HOUSE_RE = re.compile(r"^[NSEW][0-9]+([NSEW][0-9]+)?$")
_ASCII_LETTER_START_RE = re.compile(r"^[A-Z]")

BUILDING_KEY_HOUSE_PATTERN = r"^([0-9]+(-[0-9]+)?|[NSEW][0-9]+([NSEW][0-9]+)?)[|][^|]+[|][0-9]{5}$"


def _strip_zeros(digits: str) -> str:
    return digits.lstrip("0") or "0"


def _is_prefix_partner(token: str) -> bool:
    return bool(_ASCII_LETTER_START_RE.match(token)) and token not in _PARTNER_EXCLUDED_SET


def _parse_house_and_rest(trimmed: str) -> tuple[str, list[str]] | None:
    hyph = _HYPHEN_HOUSE_RE.match(trimmed)
    if hyph is not None:
        house = f"{_strip_zeros(hyph.group(1))}-{_strip_zeros(hyph.group(2))}"
        tail = _HYPHEN_PREFIX_RE.sub("", trimmed, count=1)
        return house, _NON_ALNUM_RE.sub(" ", tail).strip().split()
    tokens = _NON_ALNUM_RE.sub(" ", trimmed).strip().split()
    if not tokens:
        return None
    first = tokens[0]
    if _DIGITS_HOUSE_RE.fullmatch(first):
        house = _strip_zeros(first)
    elif (alnum := _ALNUM_HOUSE_RE.fullmatch(first)) is not None:
        house = _strip_zeros(alnum.group(1))
    elif _GRID_HOUSE_RE.fullmatch(first):
        house = first
    else:
        return None
    return house, tokens[1:]


def _extract_primary_street(tokens: list[str]) -> str | None:
    total = len(tokens)
    for idx, tok in enumerate(tokens):
        nxt = tokens[idx + 1] if idx + 1 < total else None
        nxt2 = tokens[idx + 2] if idx + 2 < total else None
        if tok in _DIRECTIONAL_SET:
            is_st_prefix = nxt == "ST" and nxt2 is not None and _is_prefix_partner(nxt2)
            if nxt is None or (nxt in _PURE_ROAD_SUFFIX_SET and not is_st_prefix):
                return _PRIMARY_CANON_DICT.get(tok, tok)
            continue
        if tok in _NON_STREET_LEAD_SET:
            return None
        if tok in _TWO_WORD_PREFIX_SET and nxt is not None and _is_prefix_partner(nxt):
            return f"{_PRIMARY_CANON_DICT.get(tok, tok)}_{nxt}"
        return _PRIMARY_CANON_DICT.get(tok, tok)
    return None


def normalize_building_key(
    first_line: str | None,
    postal_code: str | None,
    fallback_key: str | None = None,
) -> str | None:
    """Consolidate inline suites, apostrophes, and street variants onto one V3 building key."""
    digits = _DIGITS_ONLY_RE.sub("", postal_code or "")
    zip5 = digits[:5] if len(digits) >= 5 else ""
    if zip5 and first_line:
        trimmed = first_line.upper().replace("'", "").replace("\u2019", "").strip()
        parsed = _parse_house_and_rest(trimmed)
        if parsed is not None:
            house, rest = parsed
            primary = _extract_primary_street(rest)
            if primary:
                return f"{house}|{primary}|{zip5}"[:128]
    fb = (fallback_key or "").strip().lower()
    return f"uuid:{fb}"[:128] if fb else None


_PURE_ROAD_SUFFIX_NO_ST: tuple[str, ...] = tuple(tok for tok in PURE_ROAD_SUFFIX_TOKENS if tok != "ST")


def _canonical_token_case_sql(tok_expr: str) -> str:
    when_clauses = " ".join(f"WHEN '{src}' THEN '{dst}'" for src, dst in PRIMARY_CANON_MAP)
    return f"CASE {tok_expr} {when_clauses} ELSE {tok_expr} END"


def _project(joins: list[str] | None, **columns: str) -> tuple[str, ...]:
    """Reuse intermediate results in alias queries and keep scalar callers inline."""
    if joins is None:
        return tuple(columns.values())
    alias = f"key_step_{len(joins)}"
    projection = ", ".join(f"{value} AS key_{name}" for name, value in columns.items())
    # OFFSET 0 prevents the planner from inlining repeated regular expressions.
    joins.append(f"CROSS JOIN LATERAL (SELECT {projection} OFFSET 0) AS {alias}")
    return tuple(f"{alias}.key_{name}" for name in columns)


def _primary_street_sql(rest_line: str, lateral_joins: list[str] | None) -> str:
    """Extract the primary street name, preserving directional and two-word names."""
    dir_pat = "|".join(DIRECTIONAL_TOKENS)
    suffix_no_st_pat = "|".join(_PURE_ROAD_SUFFIX_NO_ST)
    excl_pat = "|".join(_PARTNER_EXCLUDED_TOKENS)
    non_street_pat = "|".join(NON_STREET_LEAD_TOKENS)
    # Strip leading directional prefixes unless the directional is the street name itself
    # (sole token, followed by a non-ST road suffix, or followed by ST not starting a Saint name).
    # Avoid non-capturing (?:...) and POSIX [:space:] so SQLAlchemy text() never sees :tokens.
    strip_dir_re = f"^(({dir_pat}) (?!(({suffix_no_st_pat})( |$)|ST($| ([0-9]|({excl_pat})( |$))))))+"
    tail_no_dir = f"BTRIM(regexp_replace({rest_line}, '{strip_dir_re}', ''))"
    (tail_no_dir,) = _project(lateral_joins, street=tail_no_dir)
    tok1 = f"split_part({tail_no_dir}, ' ', 1)"
    tok2 = f"split_part({tail_no_dir}, ' ', 2)"
    tok1, tok2 = _project(lateral_joins, token=tok1, partner=tok2)
    canon_tok1 = _canonical_token_case_sql(tok1)
    return (
        f"(CASE WHEN {tok1} = '' OR {tok1} ~ '^({non_street_pat})$' THEN '' "
        f"WHEN {tok1} IN ('SAINT', 'ST', 'MOUNT', 'MT', 'FORT', 'FT') "
        f"AND {tok2} ~ '^[A-Z]' AND NOT ({tok2} ~ '^({excl_pat})$') "
        f"THEN ({canon_tok1}) || '_' || {tok2} "
        f"ELSE ({canon_tok1}) END)"
    )


def building_key_sql(
    first_line_expr: str,
    postal_code_expr: str,
    fallback_uuid_expr: str = "NULL::text",
    *,
    lateral_joins: list[str] | None = None,
) -> str:
    """Build the scalar key, sharing intermediate expressions when given a list of joins."""
    raw_line = f"BTRIM(REPLACE(REPLACE(UPPER(COALESCE(({first_line_expr})::text, '')), '''', ''), CHR(8217), ''))"
    zip_digits = f"regexp_replace(COALESCE(({postal_code_expr})::text, ''), '[^0-9]+', '', 'g')"
    raw_line, zip_digits = _project(lateral_joins, line=raw_line, digits=zip_digits)
    zip5 = f"CASE WHEN length({zip_digits}) >= 5 THEN left({zip_digits}, 5) ELSE '' END"
    hyph_pat = r"^([0-9]+)\s*-\s*([0-9]+)[A-Z]?([^A-Z0-9-]|$)"
    hyph_strip = r"^[0-9]+\s*-\s*[0-9]+[A-Z]?"
    alnum_line = f"BTRIM(regexp_replace({raw_line}, '[^A-Z0-9]+', ' ', 'g'))"
    alnum_line, zip5 = _project(lateral_joins, alnum=alnum_line, zip5=zip5)
    t0 = f"split_part({alnum_line}, ' ', 1)"
    (t0,) = _project(lateral_joins, first_token=t0)
    house = (
        f"(CASE WHEN {raw_line} ~ '{hyph_pat}' THEN "
        f"COALESCE(NULLIF(LTRIM((regexp_match({raw_line}, '{hyph_pat}'))[1], '0'), ''), '0') || '-' || "
        f"COALESCE(NULLIF(LTRIM((regexp_match({raw_line}, '{hyph_pat}'))[2], '0'), ''), '0') "
        f"WHEN {t0} ~ '^[0-9]+$' THEN COALESCE(NULLIF(LTRIM({t0}, '0'), ''), '0') "
        f"WHEN {t0} ~ '^[0-9]+[A-Z]$' THEN COALESCE(NULLIF(LTRIM(LEFT({t0}, length({t0}) - 1), '0'), ''), '0') "
        f"WHEN {t0} ~ '^[NSEW][0-9]+([NSEW][0-9]+)?$' THEN {t0} "
        "ELSE '' END)"
    )
    rest_line = (
        f"(CASE WHEN {raw_line} ~ '{hyph_pat}' THEN "
        f"BTRIM(regexp_replace(regexp_replace({raw_line}, '{hyph_strip}', ''), '[^A-Z0-9]+', ' ', 'g')) "
        f"ELSE BTRIM(substr({alnum_line}, length({t0}) + 1)) END)"
    )
    house, rest_line = _project(lateral_joins, house=house, rest=rest_line)
    primary = _primary_street_sql(rest_line, lateral_joins)
    (primary,) = _project(lateral_joins, primary=primary)
    fallback_text = f"NULLIF(BTRIM(LOWER(COALESCE(({fallback_uuid_expr})::text, ''))), '')"
    return (
        f"(CASE WHEN {zip5} <> '' AND {house} <> '' AND {primary} <> '' "
        f"THEN LEFT({house} || '|' || {primary} || '|' || {zip5}, 128) "
        f"WHEN {fallback_text} IS NOT NULL THEN LEFT('uuid:' || {fallback_text}, 128) "
        "ELSE NULL::text END)::varchar(128)"
    )
