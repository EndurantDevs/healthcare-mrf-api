# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Canonical address identity helpers.

PostgreSQL functions are the set-based identity producer for live staging
tables. This Python implementation is also production code for migration and
large-batch materialization paths; frozen corpus parity tests and runtime stamp
guards keep it byte-identical to the SQL functions.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import re
import tempfile
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Awaitable, Callable, Mapping

from sqlalchemy import text

from db.models import db
from process.ext import address_alias_sql, address_archive_native
from process.ext.address_canon_v7 import (
    CURRENT_ADDRESS_CANON_RULESET_VERSION,
    DIRECTION_WORD_TO_LETTER_MAP,
    FLOOR_PREFIX_V7_RE,
    FLOOR_TAIL_V7_RE,
    FLOOR_V7_RE,
    FLOOR_VALUE_V7_PATTERN,
    ORDINAL_TYPO_V7_RE,
    ORDINAL_WORD_MAP,
    PMB_TAIL_V7_RE,
    UNIT_TAIL_V7_RE,
    UNIT_V7_RE,
    V7_DIR_WORD_UNIT_PREFIXES,
    V7_SINGLE_LETTER_UNIT_PREFIXES,
    V7_SPACED_UNIT_SUFFIX_PREFIXES,
    WING_V7_RE,
    _is_guarded_route_hash_prefix,
    can_peel_guarded_tail_v7,
    can_peel_rm_prefix_v9,
    can_peel_rm_tail_v9,
    combine_unit_parts_v7,
    expand_street_tokens_v7,
    floor_list_norm_v7,
    floor_value_norm_v7,
    fold_address_text,
    has_named_street_type_v7,
    has_street_type_v7,
    is_pmb_unit_norm,
    normalize_po_box_text,
    parse_unit_regex_match,
    peel_additional_units_v7,
    street_tokens_v9,
    strip_unit_leading_zeros,
    tail_unit_v7,
    wing_value_norm_v7,
)
from process.ext.address_format import (
    ADDRESS_FORMAT_FUNCTION,
    ADDRESS_FORMAT_SOURCE,
    ADDRESS_FORMAT_VERSION,
)
from process.ext.address_pub28 import (
    PUB28_DIRECTIONAL_MAP,
    PUB28_INVALID_UNIT_VALUES,
    PUB28_STATE_MAP,
    PUB28_STREET_SUFFIX_MAP,
    PUB28_UNIT_DESIGNATOR_MAP,
    PUB28_UNIT_NO_RANGE,
)
from process.live_progress import enqueue_live_progress
from process.ptg_parts.rust_scanner import _ptg2_rust_scanner_binary

logger = logging.getLogger(__name__)

ADDRESS_CANON_RUST_MATERIALIZE_ENV = "HLTHPRT_ADDRESS_CANON_RUST_MATERIALIZE"
ADDRESS_ZIP_RESTORE_ENABLED_ENV = "HLTHPRT_ADDRESS_CANON_ZIP_RESTORE_ENABLED"
ADDRESS_ZIP_RESTORE_CONCURRENCY_ENV = "HLTHPRT_ADDRESS_CANON_ZIP_RESTORE_CONCURRENCY"
ADDRESS_ZIP_RESTORE_REQUIRED_ENV = "HLTHPRT_ADDRESS_CANON_ZIP_RESTORE_REQUIRED"
ADDRESS_ZIP_RESTORE_SHARDS_ENV = "HLTHPRT_ADDRESS_CANON_ZIP_RESTORE_SHARDS"
CURRENT_ADDRESS_IDENTITY_VERSION = 2
CURRENT_ADDRESS_IDENTITY_PREFIX = f"v{CURRENT_ADDRESS_IDENTITY_VERSION}"
_RUST_CANON_VERSION_CACHE: dict[str, bool] = {}
_LATITUDE_COLUMN_CANDIDATES = ("lat", "latitude")
_LONGITUDE_COLUMN_CANDIDATES = ("long", "lng", "longitude")
EXPLICIT_SINGLE_LETTER_UNIT_PREFIXES = V7_SINGLE_LETTER_UNIT_PREFIXES
SPACED_UNIT_SUFFIX_PREFIXES = V7_SPACED_UNIT_SUFFIX_PREFIXES


UNIT_DESIGNATOR_PATTERN = "|".join(
    re.escape(value) for value in sorted(PUB28_UNIT_DESIGNATOR_MAP, key=len, reverse=True)
)
UNIT_RE = UNIT_V7_RE
UNIT_TAIL_RE = UNIT_TAIL_V7_RE
NUMERIC_ORDINAL_RE = re.compile(r"^0*([1-9][0-9]*)(?:st|nd|rd|th)$")
ORDINAL_H_TYPO_RE = ORDINAL_TYPO_V7_RE
CARDINAL_WORD_MAP = {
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
INLINE_UNIT_EXCLUDED_MAPPED_SUFFIXES = frozenset(
    {"byp", "expy", "fwy", "hwy", "loop", "rte", "skwy", "spur", "tpke", "trwy"}
)
INLINE_UNIT_ROUTE_PREFIX_TOKENS = frozenset(
    {
        "alt",
        "bia",
        "bus",
        "business",
        "cnty",
        "co",
        "country",
        "county",
        "cr",
        "farm",
        "fire",
        "fm",
        "forest",
        "frontage",
        "fs",
        "hc",
        "highway",
        "hwy",
        "indian",
        "interstate",
        "market",
        "military",
        "national",
        "old",
        "parish",
        "pr",
        "private",
        "pvt",
        "ranch",
        "range",
        "rm",
        "route",
        "rr",
        "rt",
        "rte",
        "rural",
        "service",
        "sh",
        "sr",
        "st",
        "state",
        "svc",
        "township",
        "twp",
        "us",
    }
)
INLINE_UNIT_COMPASS_LETTERS = frozenset({"n", "s", "e", "w"})
INLINE_UNIT_ALNUM_RE = re.compile(r"^(?:[0-9]{1,5}[a-z]?|[a-z][0-9]{1,5}[a-z]?)$")
INLINE_UNIT_DIGITS_RE = re.compile(r"^[0-9]{1,5}$")
INLINE_UNIT_HOUSE_RE = re.compile(r"^[0-9]+[a-z]?$")
LINE2_FLOOR_WORDS = frozenset({"floor", "floors", "fl", "flr"})
LINE2_MAIL_BOX_WORDS = frozenset({"box", "pmb", "pobox"})
FLOOR_VALUE_PATTERN = FLOOR_VALUE_V7_PATTERN
FLOOR_RE = FLOOR_V7_RE
FLOOR_TAIL_RE = FLOOR_TAIL_V7_RE
STREET_SUFFIX_TOKENS = frozenset(PUB28_STREET_SUFFIX_MAP)
DIRECTIONAL_TOKENS = frozenset(PUB28_DIRECTIONAL_MAP)


@dataclass(frozen=True)
class ResolveStats:
    staged: int
    distinct_keys: int
    inserted: int
    provenance_updates: int
    null_key_rows: int
    eligible_key_rows: int = 0
    eligible_null_key_rows: int = 0
    reason_buckets: dict[str, int] = field(default_factory=dict)
    gate_violations: tuple[str, ...] = ()
    gate_sample_rows: list[dict[str, Any]] = field(default_factory=list)
    elapsed_seconds: float = 0.0


@dataclass(frozen=True)
class ArchiveV2MigrationStats:
    legacy_rows: int
    keyable_rows: int
    non_keyable_rows: int
    upserted_rows: int
    inserted_rows: int
    updated_rows: int
    checksum_map_rows: int
    checksum_collision_rows: int
    checksum_collision_checksums: int
    represented_missing_keys: int
    legacy_geocoded_keys: int
    geocoded_missing_keys: int
    runtime_seconds: float
    dry_run: bool = False
    sample_rows: list[dict[str, Any]] = field(default_factory=list)


@dataclass(frozen=True)
class ArchiveSwapStats:
    current_table: str
    archive_table: str
    backup_table: str
    legacy_rows_before: int
    legacy_rows_after: int
    legacy_checksum_min: int | None
    legacy_checksum_max: int | None
    legacy_checksum_sum: str | None
    archive_rows_before: int
    current_rows_after: int
    checksum_map_rows: int
    checksum_collision_rows: int
    missing_map_targets: int
    swapped: bool
    runtime_seconds: float
    dry_run: bool = False


@dataclass(frozen=True)
class _UnitDecision:
    unit: str
    street_text: str


@dataclass(frozen=True)
class NumericGridParts:
    """Strict structural fields for one numeric-grid street."""

    house_number: str
    pre_direction: str
    grid_number: str
    post_direction: str


def _unit_prefix(value: str | None) -> str | None:
    raw = (value or "").strip().lower()
    if raw == "#":
        return "ste"
    cleaned = re.sub(r"[^a-z0-9]", "", raw)
    return PUB28_UNIT_DESIGNATOR_MAP.get(cleaned)


def _is_valid_unit_value(value: str | None, prefix: str | None = None) -> bool:
    cleaned = re.sub(r"[^a-z0-9]", "", (value or "").lower())
    if cleaned and prefix in EXPLICIT_SINGLE_LETTER_UNIT_PREFIXES and re.match(r"^[a-z]$", cleaned):
        return True
    return bool(cleaned and cleaned not in PUB28_INVALID_UNIT_VALUES)


def _unit_from_match(
    match: re.Match[str],
    prefix_group: int,
    value_group: int,
    suffix_group: int | None = None,
) -> str:
    prefix = _unit_prefix(match.group(prefix_group))
    unit_value = match.group(value_group) or ""
    suffix = match.group(suffix_group) if suffix_group is not None else ""
    if not prefix:
        return ""
    if suffix and prefix not in SPACED_UNIT_SUFFIX_PREFIXES:
        return ""
    cleaned = re.sub(r"[^a-z0-9]", "", f"{unit_value}{suffix or ''}".lower())
    if cleaned:
        if not _is_valid_unit_value(cleaned, prefix):
            return ""
        return f"{prefix}{cleaned}"
    if prefix in PUB28_UNIT_NO_RANGE:
        return prefix
    return ""


def _floor_value_norm(value: str | None) -> str:
    return floor_value_norm_v7(value)


def _floor_from_match(match: re.Match[str], value_group: int) -> str:
    value = floor_list_norm_v7(match.group(value_group))
    return f"fl{value}" if value else ""


def _tail_unit(street_text: str) -> tuple[str, int] | None:
    tail = tail_unit_v7(street_text)
    return (tail[0], tail[1]) if tail else None


def _strip_duplicate_tail_unit(street_text: str, unit: str) -> str:
    if not unit:
        return street_text
    tail = tail_unit_v7(street_text)
    if tail and tail[0] == unit:
        return street_text[: tail[1]]
    return street_text


def _finalize_unit_decision(street_text: str, initial_unit: str) -> _UnitDecision:
    collected_units = [initial_unit]
    trimmed_street = peel_additional_units_v7(street_text, collected_units)
    has_street = bool(re.search(r"[a-z0-9]", trimmed_street))
    return _UnitDecision(
        unit=combine_unit_parts_v7(collected_units, has_street=has_street),
        street_text=trimmed_street,
    )


def _repeated_line2_suffix_decision(l1: str, l2: str) -> _UnitDecision | None:
    l1_clean = re.sub(r"\s+", " ", l1.strip())
    l2_clean = re.sub(r"\s+", " ", l2.strip())
    if not l1_clean or not l2_clean:
        return None
    if l1_clean != l2_clean and not l1_clean.endswith(f" {l2_clean}"):
        return None
    tail = tail_unit_v7(f" {l2_clean} ")
    if not tail:
        return None
    unit = tail[0]
    street_text = _strip_duplicate_tail_unit(f" {l1_clean} ", unit)
    return _finalize_unit_decision(street_text, unit)


def _find_inline_unit_suffix_index(tokens: list[str]) -> int | None:
    """Locate the rightmost non-route street suffix index that can precede an inline unit."""
    for idx in range(len(tokens) - 1, 1, -1):
        mapped = PUB28_STREET_SUFFIX_MAP.get(tokens[idx])
        if mapped is None:
            continue
        if mapped in INLINE_UNIT_EXCLUDED_MAPPED_SUFFIXES:
            is_named_tpke_or_byp = (
                mapped in {"tpke", "byp"}
                and idx >= 2
                and tokens[idx - 1] not in INLINE_UNIT_ROUTE_PREFIX_TOKENS
                and tokens[idx - 1] not in DIRECTIONAL_TOKENS
            )
            if not is_named_tpke_or_byp:
                continue
        return idx
    return None


def _inline_trailing_unit_value(tail: list[str]) -> str:
    """Extract a validated unlabelled inline unit value from 1 or 2 trailing tokens."""
    if len(tail) == 1:
        t0 = tail[0]
        if NUMERIC_ORDINAL_RE.match(t0) or re.match(r"^0*[1-9][0-9]*h$", t0):
            return ""
        if len(t0) == 1 and t0.isascii() and t0.isalpha():
            return "" if t0 in INLINE_UNIT_COMPASS_LETTERS else t0
        return t0 if INLINE_UNIT_ALNUM_RE.match(t0) else ""
    t0, t1 = tail
    if INLINE_UNIT_DIGITS_RE.match(t0) and len(t1) == 1 and t1.isascii() and t1.isalpha():
        return f"{t0}{t1}"
    if (
        len(t0) == 1
        and t0.isascii()
        and t0.isalpha()
        and t0 not in INLINE_UNIT_COMPASS_LETTERS
        and INLINE_UNIT_DIGITS_RE.match(t1)
    ):
        return f"{t0}{t1}"
    return ""


def _inline_trailing_unit_decision(joined: str, *, preserve_compounds: bool = False) -> _UnitDecision | None:
    """Split unlabelled trailing inline unit tokens after a non-route street suffix."""
    tokens = street_tokens_v9(joined) if preserve_compounds else re.findall(r"[a-z0-9]+", joined)
    if len(tokens) < 4 or not INLINE_UNIT_HOUSE_RE.match(tokens[0]):
        return None
    if (
        len(tokens) == 5
        and re.fullmatch(r"[0-9]+", tokens[0])
        and tokens[1] in DIRECTIONAL_TOKENS
        and re.fullmatch(r"[0-9]+|0*[1-9][0-9]*(?:st|nd|rd|th)", tokens[2])
        and tokens[3] in DIRECTIONAL_TOKENS
        and INLINE_UNIT_ALNUM_RE.match(tokens[4])
        and not NUMERIC_ORDINAL_RE.match(tokens[4])
    ):
        return _UnitDecision(unit=tokens[4], street_text=f" {' '.join(tokens[:4])} ")
    suffix_idx = _find_inline_unit_suffix_index(tokens)
    if suffix_idx is None or tokens[suffix_idx - 1] in INLINE_UNIT_ROUTE_PREFIX_TOKENS:
        return None
    tail_start = suffix_idx + 1
    if tail_start >= len(tokens):
        return None
    if tokens[tail_start] in DIRECTIONAL_TOKENS and tail_start + 1 < len(tokens):
        tail_start += 1
    tail = tokens[tail_start:]
    if not tail or len(tail) > 2:
        return None
    if any(tok in PUB28_UNIT_DESIGNATOR_MAP or tok in STREET_SUFFIX_TOKENS for tok in tail):
        return None
    unit = _inline_trailing_unit_value(tail)
    return _UnitDecision(unit=unit, street_text=f" {' '.join(tokens[:tail_start])} ") if unit else None


def _has_street_suffix(tokens: list[str]) -> bool:
    return has_street_type_v7(tokens)


def _has_named_street_type(tokens: list[str]) -> bool:
    """Find a street type after the street name (``MAIN ST``) or before a number (``HIGHWAY 6``)."""
    return has_named_street_type_v7(tokens)


def _is_swapped_street_line(line1_tokens: list[str], line2_tokens: list[str]) -> bool:
    """Tell whether line 1 is only a name and line 2 is the street address."""
    if not line1_tokens or INLINE_UNIT_HOUSE_RE.match(line1_tokens[0]) or line1_tokens[0] in CARDINAL_WORD_MAP:
        return False
    if len(line2_tokens) < 3 or not INLINE_UNIT_HOUSE_RE.match(line2_tokens[0]):
        return False
    return _has_street_suffix(line2_tokens)


def _unit_phrase_at(token: str, following: str, value: str) -> list[str]:
    """Return the unit phrase that starts at ``token``, or an empty list."""
    prefix = _unit_prefix(token)
    if following in LINE2_FLOOR_WORDS and floor_value_norm_v7(token):
        return [token, "floor"]
    if prefix == "fl" and floor_value_norm_v7(following):
        return [following, "floor"]
    if following == "wing" and wing_value_norm_v7(token):
        return ["wing", wing_value_norm_v7(token)[4:]]
    is_single_letter = prefix in EXPLICIT_SINGLE_LETTER_UNIT_PREFIXES and re.fullmatch(r"[a-z]", following)
    is_dir_word = (
        prefix in V7_DIR_WORD_UNIT_PREFIXES and following in DIRECTION_WORD_TO_LETTER_MAP and len(following) > 1
    )
    if prefix and (re.search(r"[0-9]", value) or is_single_letter or is_dir_word):
        resolved_value = DIRECTION_WORD_TO_LETTER_MAP[following] if is_dir_word else value
        return [prefix, resolved_value]
    return []


def _is_floor_start(tokens: list[str]) -> bool:
    """Find a floor value before a floor word (``2 FLOOR``)."""
    return len(tokens) > 1 and tokens[1].lstrip("-") in LINE2_FLOOR_WORDS and bool(floor_value_norm_v7(tokens[0]))


def _is_unit_line(line: str) -> bool:
    floor = FLOOR_RE.match(line) or FLOOR_PREFIX_V7_RE.match(line)
    if floor and _floor_from_match(floor, 1):
        return True
    wing = WING_V7_RE.match(line)
    if wing and wing_value_norm_v7(wing.group(1)):
        return True
    unit_match = UNIT_RE.match(line)
    if not unit_match:
        return False
    return bool(parse_unit_regex_match(unit_match, has_lead_group=False)[0])


def _line2_unit_tokens(l2: str) -> list[str]:
    """Split line 2 into words; a leading hyphen marks a word joined to the one before (``200-AB``)."""
    tokens = re.findall(r"#|(?<=[a-z0-9])-[a-z0-9]+|[a-z0-9]+", l2)
    labels = [_unit_prefix(token.lstrip("-")) or token.lstrip("-") in LINE2_MAIL_BOX_WORDS for token in tokens]
    return [token for at, token in enumerate(tokens) if token != "#" or not at or not labels[at - 1]]


def _line2_unit_phrases(tokens: list[str]) -> tuple[list[str], list[str], str] | None:
    """Split line 2 into unit phrases, other words and a leading bare unit value."""
    kept_tokens: list[str] = []
    dropped_tokens: list[str] = []
    bare = ""
    index = 0
    while index < len(tokens):
        token = tokens[index].lstrip("-")
        following = tokens[index + 1].lstrip("-") if index + 1 < len(tokens) else ""
        base_end = index + 2
        if _unit_prefix(token) and following in {"no", "num", "number"} and index + 2 < len(tokens):
            value_idx = index + 2
            if tokens[value_idx] == "#" and value_idx + 1 < len(tokens):
                value_idx += 1
            following = tokens[value_idx].lstrip("-")
            base_end = value_idx + 1
        value_end = base_end
        while value_end < len(tokens) and tokens[value_end].startswith("-"):
            value_end += 1
        phrase_tokens = _unit_phrase_at(token, following, following + "".join(tokens[base_end:value_end]))
        if phrase_tokens:
            kept_tokens += phrase_tokens
            is_unit_value = phrase_tokens[1] != "floor"
            index = value_end if is_unit_value else base_end
            extra = tokens[index : index + 2] if is_unit_value else []
            if (
                extra
                and not _is_floor_start(extra)
                and (
                    re.fullmatch(r"[a-z]", extra[0])
                    or (re.fullmatch(r"[a-z]", phrase_tokens[1]) and re.fullmatch(r"[0-9]{1,5}[a-z]?", extra[0]))
                )
            ):
                kept_tokens[-1] += f"-{extra[0]}"
                index += 1
            continue
        if index == 0 and INLINE_UNIT_ALNUM_RE.match(token):
            bare = token
        elif token in LINE2_MAIL_BOX_WORDS and re.fullmatch(r"[0-9]+", following):
            dropped_tokens.append(token)
            index += 1
        elif re.search(r"[0-9]", token) or (_unit_prefix(token) and re.fullmatch(r"[a-z]", following)):
            return None
        else:
            dropped_tokens.append(token)
        index += 1
    return kept_tokens, dropped_tokens, bare


def _line2_units_only(l1: str, l2: str, line1_tokens: list[str]) -> str | None:
    """Reduce an annotated line 2 to its unit phrases; None keeps line 2 as written."""
    if len(line1_tokens) < 2 or not INLINE_UNIT_HOUSE_RE.match(line1_tokens[0]):
        return None
    if not _has_street_suffix(line1_tokens):
        return None
    if _inline_trailing_unit_decision(f" {l1} {l2} ") is not None:
        return None
    hash_pos = l2.find("#")
    while hash_pos != -1:
        if _is_guarded_route_hash_prefix(f"{l1} {l2[:hash_pos]}"):
            return None
        hash_pos = l2.find("#", hash_pos + 1)
    phrases = _line2_unit_phrases(_line2_unit_tokens(l2))
    if phrases is None:
        return None
    kept_tokens, dropped_tokens, bare = phrases
    if not dropped_tokens or all(len(token) == 1 for token in dropped_tokens):
        return None
    if all(token in STREET_SUFFIX_TOKENS | DIRECTIONAL_TOKENS for token in dropped_tokens):
        return None
    type_at = -2 if dropped_tokens[-1] in DIRECTIONAL_TOKENS else -1
    if dropped_tokens[type_at] in STREET_SUFFIX_TOKENS and not _has_named_street_type(line1_tokens):
        return None
    if bare:
        if kept_tokens or _inline_trailing_unit_decision(f" {l1} {bare} ") is None:
            return None
        return bare
    return " ".join(kept_tokens)


def _line_pair(l1: str, l2: str) -> tuple[str, str]:
    """Remove names and duplicate lines from a two-line address before unit and street parsing."""
    line2_tokens = re.findall(r"[a-z0-9]+", l2)
    if not line2_tokens or _is_unit_line(l2):
        return l1, l2
    line1_tokens = re.findall(r"[a-z0-9]+", l1)
    if line1_tokens and line1_tokens == line2_tokens:
        return l1, ""
    l1_clean = re.sub(r"\s+", " ", l1.strip())
    l2_clean = re.sub(r"\s+", " ", l2.strip())
    if l1_clean.endswith(f" {l2_clean}"):
        if len(line2_tokens) == 1 and line2_tokens[0] in DIRECTIONAL_TOKENS:
            return l1, ""
        return l1, l2
    if _is_swapped_street_line(line1_tokens, line2_tokens):
        return l2, (l1 if _is_unit_line(l1) else "")
    units_only = _line2_units_only(l1, l2, line1_tokens)
    return (l1, l2) if units_only is None else (l1, units_only)


def _unit_decision(line1: str | None, line2: str | None) -> _UnitDecision:
    folded_l1, folded_l2 = fold_address_text(line1), fold_address_text(line2)
    norm_l1, norm_l2 = normalize_po_box_text(folded_l1), normalize_po_box_text(folded_l2)
    l1, l2 = _line_pair(norm_l1, norm_l2)
    line2_floor = FLOOR_RE.match(l2) or FLOOR_PREFIX_V7_RE.match(l2)
    if line2_floor:
        unit = _floor_from_match(line2_floor, 1)
        if unit:
            return _finalize_unit_decision(_strip_duplicate_tail_unit(f" {l1} ", unit), unit)
    line2_wing = WING_V7_RE.match(l2)
    if line2_wing:
        unit = wing_value_norm_v7(line2_wing.group(1))
        if unit:
            return _finalize_unit_decision(_strip_duplicate_tail_unit(f" {l1} ", unit), unit)
    is_bare_pobox_hash = bool(
        l1 and l2.lstrip().startswith("#") and re.fullmatch(r"pobox(?:\s*\.?\s*no\.?)?", l1.strip())
    )
    is_split_mail_stop = bool(
        l1
        and re.search(r"\bmail\.?$", l1.strip())
        and re.match(r"stop\b\.?\s*[-:/#]?\s*(?:(?:no|num|number)\.?\s*)?(?:#\s*)?[a-z]?-?[0-9]", l2.lstrip())
    )
    line2_match = None if (is_bare_pobox_hash or is_split_mail_stop) else UNIT_RE.match(l2)
    if line2_match:
        raw_pfx = (line2_match.group(1) or line2_match.group(3) or "").strip().lower()
        if (
            not (raw_pfx == "ms" and not can_peel_guarded_tail_v7(f" {l1} "))
            and not (raw_pfx == "rm" and not can_peel_rm_prefix_v9(f" {l1} "))
            and not (raw_pfx == "#" and _is_guarded_route_hash_prefix(f" {l1} "))
        ):
            unit, _ = parse_unit_regex_match(line2_match, has_lead_group=False)
            if unit:
                return _finalize_unit_decision(_strip_duplicate_tail_unit(f" {l1} ", unit), unit)
            return _UnitDecision(unit="", street_text=f" {l1} {l2} ")
    repeated_suffix = _repeated_bare_line2_unit_decision(l1, l2) or _repeated_line2_suffix_decision(l1, l2)
    if repeated_suffix:
        return repeated_suffix
    if l1 and l2:
        joined_src = f"{folded_l1} {folded_l2}" if (l1 == norm_l1 and l2 == norm_l2) else f"{l1} {l2}"
        joined = f" {normalize_po_box_text(joined_src)} "
    else:
        joined = f" {l1} {l2} "
    tail = tail_unit_v7(joined)
    if tail and (tail[2] or not l2.strip()):
        return _finalize_unit_decision(joined[: tail[1]] + " ", tail[0])
    return _UnitDecision(unit="", street_text=joined)


def _premise_unit_decision(line1: str | None, line2: str | None) -> _UnitDecision:
    decision = _unit_decision(line1, line2)
    if not decision.unit:
        inline = _inline_trailing_unit_decision(decision.street_text, preserve_compounds=True)
        if inline is not None:
            return inline
    return decision


def _street_token_norm(value: str) -> str:
    lowered = value.lower()
    if re.fullmatch(r"[a-z]*[0-9]+[a-z]?(?:[-/_,][0-9]+[a-z]?)+", lowered):
        return lowered
    token = re.sub(r"[^a-z0-9]", "", lowered)
    if not token:
        return ""
    ordinal = NUMERIC_ORDINAL_RE.match(token)
    if ordinal:
        return ordinal.group(1)
    if token == "saint":
        return "st"
    mapped = PUB28_DIRECTIONAL_MAP.get(token) or PUB28_STREET_SUFFIX_MAP.get(token) or token
    return PUB28_DIRECTIONAL_MAP.get(mapped) or PUB28_STREET_SUFFIX_MAP.get(mapped) or mapped


def _is_street_suffix_token(value: str | None) -> bool:
    token = re.sub(r"[^a-z0-9]", "", (value or "").lower())
    return token in STREET_SUFFIX_TOKENS


def _is_directional_street_token(value: str | None) -> bool:
    token = re.sub(r"[^a-z0-9]", "", (value or "").lower())
    return token in DIRECTIONAL_TOKENS


def _street_token_norm_context(token: str, index: int, tokens: list[str]) -> str:
    lowered = token.lower()
    if re.fullmatch(r"[a-z]*[0-9]+[a-z]?(?:[-/_,][0-9]+[a-z]?)+", lowered):
        return lowered
    cleaned = re.sub(r"[^a-z0-9]", "", lowered)
    if not cleaned:
        return ""
    next_token = tokens[index + 1] if index + 1 < len(tokens) else ""
    next_cleaned = re.sub(r"[^a-z0-9]", "", next_token.lower())
    if next_cleaned == "mile":
        if cleaned in CARDINAL_WORD_MAP:
            return CARDINAL_WORD_MAP[cleaned]
        if cleaned in ORDINAL_WORD_MAP:
            return ORDINAL_WORD_MAP[cleaned]
    if _is_street_suffix_token(next_token):
        if cleaned in ORDINAL_WORD_MAP:
            return ORDINAL_WORD_MAP[cleaned]
        ordinal_typo = ORDINAL_H_TYPO_RE.match(cleaned)
        if ordinal_typo:
            return ordinal_typo.group(1)
    return _street_token_norm(cleaned)


def _street_raw_text(line1: str | None, line2: str | None) -> str:
    return normalize_po_box_text(_unit_decision(line1, line2).street_text)


def _street_tokens(line1: str | None, line2: str | None) -> list[str]:
    return street_tokens_v9(_street_raw_text(line1, line2))


def _normalized_street_tokens(tokens: list[str]) -> list[str]:
    return [_street_token_norm_context(token, index, tokens) for index, token in enumerate(tokens)]


def _edge_direction_index(tokens: list[str]) -> int | None:
    if tokens and _is_directional_street_token(tokens[0]):
        return 0
    if (
        len(tokens) >= 2
        and re.match(r"^[0-9]+[a-z]?$", re.sub(r"[^a-z0-9]", "", tokens[0].lower()))
        and _is_directional_street_token(tokens[1])
    ):
        return 1
    if tokens and _is_directional_street_token(tokens[-1]):
        return len(tokens) - 1
    return None


def city_norm(value: str | None) -> str | None:
    """Normalize a city value for canonical address identity matching."""
    cleaned = re.sub(r"[^a-z0-9]", "", fold_address_text(value))
    return cleaned or None


def state_code(value: str | None) -> str | None:
    """Resolve a state name or abbreviation to its USPS code."""
    cleaned = re.sub(r"[^A-Za-z]", "", value or "").upper()
    if not cleaned:
        return None
    return PUB28_STATE_MAP.get(cleaned)


def zip5_norm(value: str | None) -> str | None:
    """Normalize a postal code to a five-digit US ZIP when possible."""
    digits = re.sub(r"[^0-9]", "", value or "")
    if len(digits) >= 5:
        return digits[:5]
    if len(digits) in {3, 4}:
        return digits.zfill(5)
    return None


def country_code(value: str | None) -> str:
    """Normalize common United States country labels to US."""
    cleaned = re.sub(r"[^A-Za-z]", "", value or "").upper()
    if not cleaned or cleaned in {"US", "USA", "UNITEDSTATES", "UNITEDSTATESOFAMERICA"}:
        return "US"
    return cleaned


def _clamp_text(value: str | None, limit: int) -> str | None:
    if value is None:
        return None
    return value[:limit]


def unit_norm(line1: str | None, line2: str | None) -> str:
    """Return the canonical unit component selected from two address lines."""
    return _unit_decision(line1, line2).unit


def street_norm(line1: str | None, line2: str | None) -> str | None:
    """Normalize the street component selected from two address lines."""
    tokens = _street_tokens(line1, line2)
    cleaned = "".join(_normalized_street_tokens(tokens))
    return cleaned or None


def street_suffix_token(line1: str | None, line2: str | None) -> str | None:
    """Return the canonical terminal street suffix when one is present."""
    tokens = _street_tokens(line1, line2)
    if len(tokens) < 2 or not _is_street_suffix_token(tokens[-1]):
        return None
    return _street_token_norm(tokens[-1])


def street_suffixless_norm(line1: str | None, line2: str | None) -> str | None:
    """Normalize a street after removing a recognized terminal suffix."""
    tokens = _street_tokens(line1, line2)
    stop = len(tokens)
    if len(tokens) >= 2 and _is_street_suffix_token(tokens[-1]):
        stop -= 1
    cleaned = "".join(_street_token_norm_context(token, index, tokens) for index, token in enumerate(tokens[:stop]))
    return cleaned or None


def street_direction_token(line1: str | None, line2: str | None) -> str | None:
    """Return a canonical directional token at a street edge."""
    tokens = _street_tokens(line1, line2)
    direction_index = _edge_direction_index(tokens)
    if direction_index is None:
        return None
    return _street_token_norm(tokens[direction_index])


def street_directionless_norm(line1: str | None, line2: str | None) -> str | None:
    """Normalize a street after removing its recognized edge direction."""
    tokens = _street_tokens(line1, line2)
    direction_index = _edge_direction_index(tokens)
    retained_tokens = [token for index, token in enumerate(tokens) if index != direction_index]
    cleaned = "".join(
        _street_token_norm_context(token, index, retained_tokens) for index, token in enumerate(retained_tokens)
    )
    return cleaned or None


def street_completion_norm(line1: str | None, line2: str | None) -> str | None:
    """Normalize a street for conservative suffix and direction completion."""
    tokens = _street_tokens(line1, line2)
    direction_index = _edge_direction_index(tokens)
    drop_indexes = {direction_index} if direction_index is not None else set()
    retained_indexes = [index for index in range(len(tokens)) if index not in drop_indexes]
    if len(retained_indexes) >= 2 and _is_street_suffix_token(tokens[retained_indexes[-1]]):
        drop_indexes.add(retained_indexes[-1])
    normalized = _normalized_street_tokens(tokens)
    cleaned = "".join(token for index, token in enumerate(normalized) if index not in drop_indexes)
    return cleaned or None


def numeric_grid_parts_v1(
    line1: str | None,
    line2: str | None,
) -> NumericGridParts | None:
    """Parse a strict numeric-grid street without changing canonical identity."""
    raw_street = _street_raw_text(line1, line2)
    if re.search(r"[0-9]\s*[^a-zA-Z0-9\s]\s*[0-9]", raw_street):
        return None
    tokens = _street_tokens(line1, line2)
    if not 2 <= len(tokens) <= 4 or not re.fullmatch(r"[0-9]+", tokens[0]):
        return None
    token_index = 1
    pre_direction = ""
    if token_index < len(tokens) and _is_directional_street_token(tokens[token_index]):
        pre_direction = _street_token_norm(tokens[token_index])
        token_index += 1
    if token_index >= len(tokens) or not re.fullmatch(
        r"[0-9]+(?:st|nd|rd|th)?",
        tokens[token_index],
    ):
        return None
    grid_number = _street_token_norm(tokens[token_index])
    if not re.fullmatch(r"[0-9]+", grid_number):
        return None
    token_index += 1
    post_direction = ""
    if token_index < len(tokens) and _is_directional_street_token(tokens[token_index]):
        post_direction = _street_token_norm(tokens[token_index])
        token_index += 1
    if token_index != len(tokens):
        return None
    return NumericGridParts(
        house_number=tokens[0],
        pre_direction=pre_direction,
        grid_number=grid_number,
        post_direction=post_direction,
    )


def identity_key_v1(
    first_line: str | None,
    second_line: str | None,
    city: str | None,
    state: str | None,
    zip_code: str | None,
    country: str | None = "US",
) -> str | None:
    """Build the versioned canonical address identity string."""
    street = street_norm(first_line, second_line)
    unit = unit_norm(first_line, second_line)
    city_value = city_norm(city)
    state_value = state_code(state)
    zip_value = zip5_norm(zip_code)
    country_value = country_code(country)
    if country_value != "US" or not state_value or not zip_value:
        return None
    if street:
        precision = "street"
        identity_city = ""
    elif city_value:
        precision = "city_zip"
        identity_city = city_value
    else:
        return None
    return "|".join(
        [
            CURRENT_ADDRESS_IDENTITY_PREFIX,
            street or "",
            unit,
            identity_city,
            state_value,
            zip_value,
            country_value,
            precision,
        ]
    )


def premise_street_norm(line1: str | None, line2: str | None) -> str | None:
    """Normalize street text for unit-independent premise keys, stripping unlabelled inline units."""
    raw = normalize_po_box_text(_premise_unit_decision(line1, line2).street_text)
    tokens = street_tokens_v9(raw)
    joined = "".join(_normalized_street_tokens(tokens))
    return joined or None


def premise_identity_key_v1(
    first_line: str | None,
    second_line: str | None,
    city: str | None,
    state: str | None,
    zip_code: str | None,
    country: str | None = "US",
) -> str | None:
    """Build a unit-independent canonical premise identity string."""
    street = premise_street_norm(first_line, second_line)
    state_value = state_code(state)
    zip_value = zip5_norm(zip_code)
    country_value = country_code(country)
    if country_value != "US" or not street or not state_value or not zip_value:
        return None
    return "|".join(
        [
            CURRENT_ADDRESS_IDENTITY_PREFIX,
            street,
            "",
            "",
            state_value,
            zip_value,
            country_value,
            "street",
        ]
    )


def key_from_identity(identity: str | None) -> uuid.UUID | None:
    """Derive the stable UUID key for a canonical identity string."""
    if identity is None:
        return None
    return uuid.UUID(bytes=hashlib.sha256(identity.encode("utf-8")).digest()[:16])


def address_key_v1(
    first_line: str | None,
    second_line: str | None,
    city: str | None,
    state: str | None,
    zip_code: str | None,
    country: str | None = "US",
) -> uuid.UUID | None:
    """Derive the stable canonical key for one normalized address."""
    return key_from_identity(identity_key_v1(first_line, second_line, city, state, zip_code, country))


def is_source_enabled(source_name: str) -> bool:
    """Report whether canonicalization is enabled for a named source."""
    raw = os.getenv("HLTHPRT_ADDRESS_CANON_SOURCES", "").strip()
    if not raw:
        return False
    enabled_sources = {part.strip().lower() for part in raw.split(",") if part.strip()}
    return "all" in enabled_sources or source_name.lower() in enabled_sources


source_enabled = is_source_enabled


def archive_table_name() -> str:
    """Return the configured canonical address archive table name."""
    value = os.getenv("HLTHPRT_ADDRESS_ARCHIVE_TABLE", "address_archive_v2").strip()
    return value or "address_archive_v2"


def _schema_name() -> str:
    return os.getenv("HLTHPRT_DB_SCHEMA") or "mrf"


def _quote_ident(value: str) -> str:
    if not re.match(r"^[A-Za-z_][A-Za-z0-9_]*$", value or ""):
        raise ValueError(f"Unsafe SQL identifier: {value!r}")
    return f'"{value}"'


def _qtable(schema: str, table: str) -> str:
    return f"{_quote_ident(schema)}.{_quote_ident(table)}"


def _setting_value(value: str) -> str:
    if not re.match(r"^[A-Za-z0-9_. -]+$", value or ""):
        raise ValueError(f"Unsafe PostgreSQL setting value: {value!r}")
    return value.replace("'", "''")


def _is_env_enabled(name: str, default: bool = False) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def pub28_source_sha256() -> str:
    """Hash the USPS Publication 28 rules bundled with the importer."""
    return hashlib.sha256(Path(__file__).with_name("address_pub28.py").read_bytes()).hexdigest()


def current_canon_version() -> dict[str, Any]:
    """Describe the active address identity and normalization ruleset."""
    return {
        "identity_version": CURRENT_ADDRESS_IDENTITY_VERSION,
        "identity_prefix": CURRENT_ADDRESS_IDENTITY_PREFIX,
        "ruleset_version": CURRENT_ADDRESS_CANON_RULESET_VERSION,
        "pub28_sha256": pub28_source_sha256(),
    }


def _archive_lock_key(schema: str, table: str, purpose: str) -> str:
    return f"address_archive:{schema}:{table}:{purpose}"


def _expr(fields: Mapping[str, str], key: str, fallback: str = "NULL") -> str:
    return fields.get(key) or fallback


def _address_sql(schema: str, fields: Mapping[str, str]) -> tuple[str, str, str, str, str, str]:
    first = _expr(fields, "first_line")
    second = _expr(fields, "second_line")
    city = _expr(fields, "city")
    state = _expr(fields, "state")
    zip_code = _expr(fields, "zip")
    country = _expr(fields, "country", "'US'")
    return first, second, city, state, zip_code, country


def _key_from_identity_sql(schema: str, identity_expr: str) -> str:
    return f"{_quote_ident(schema)}.addr_key_from_identity_v1({identity_expr})"


def _simple_column_name(value: str | None) -> str | None:
    raw = (value or "").strip()
    if raw.upper() in {"NULL", "TRUE", "FALSE"}:
        return None
    return raw if re.match(r"^[A-Za-z_][A-Za-z0-9_]*$", raw) else None


def _positive_env_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    value = int(raw) if raw not in (None, "") else default
    if value <= 0:
        raise ValueError(f"{name} must be a positive integer")
    return value


KEYED_COPY_COLUMNS = (
    "rn",
    "source_ctid",
    "staged_address_key",
    "address_key",
    "computed_address_key",
    "identity_key",
    "premise_key",
    "line1_norm",
    "unit_norm",
    "city_norm",
    "state_code",
    "zip5",
    "zip4",
    "country_code",
    "first_line",
    "second_line",
    "city_name",
    "state_name",
    "postal_code",
)


def _keyed_temp_table_ddl(keyed_table: str) -> str:
    return f"""
        CREATE TEMP TABLE {keyed_table} (
            rn bigint,
            source_ctid text,
            staged_address_key uuid,
            address_key uuid,
            computed_address_key uuid,
            identity_key text,
            premise_key uuid,
            line1_norm text,
            unit_norm text,
            city_norm text,
            state_code text,
            zip5 text,
            zip4 text,
            country_code text,
            first_line text,
            second_line text,
            city_name text,
            state_name text,
            postal_code text
        ) ON COMMIT DROP;
    """


_KEYED_RAW_COPY_SQL = """
    WITH raw AS (
        SELECT
            row_number() OVER (ORDER BY ctid) AS rn,
            ctid::text AS source_ctid,
            address_key AS staged_address_key,
            NULLIF(trim(COALESCE({first}, '')), '') AS first_line,
            NULLIF(trim(COALESCE({second}, '')), '') AS second_line,
            NULLIF(trim(COALESCE({city}, '')), '') AS city_name,
            NULLIF(trim(COALESCE({state}, '')), '') AS state_name,
            NULLIF(trim(COALESCE({zip_code}, '')), '') AS postal_code,
            {country} AS raw_country_code
        FROM {staging}
    ),
    ranked_stamped AS (
        SELECT
            raw.*,
            row_number() OVER (
                PARTITION BY staged_address_key
                ORDER BY
                    first_line IS NULL,
                    length(COALESCE(first_line, '')) DESC,
                    second_line IS NULL,
                    length(COALESCE(second_line, '')) DESC,
                    city_name IS NULL,
                    length(COALESCE(city_name, '')) DESC,
                    COALESCE(first_line, ''),
                    COALESCE(second_line, ''),
                    COALESCE(city_name, ''),
                    COALESCE(state_name, ''),
                    COALESCE(postal_code, ''),
                    rn
            ) AS key_rank
        FROM raw
        WHERE staged_address_key IS NOT NULL
    ),
    raw_to_normalize AS (
        SELECT
            rn,
            source_ctid,
            staged_address_key,
            first_line,
            second_line,
            city_name,
            state_name,
            postal_code,
            raw_country_code
        FROM ranked_stamped
        WHERE key_rank = 1
        UNION ALL
        SELECT
            rn,
            source_ctid,
            staged_address_key,
            first_line,
            second_line,
            city_name,
            state_name,
            postal_code,
            raw_country_code
        FROM raw
        WHERE staged_address_key IS NULL
    )
    SELECT
        rn,
        source_ctid,
        staged_address_key,
        first_line,
        second_line,
        city_name,
        state_name,
        postal_code,
        raw_country_code
    FROM raw_to_normalize
"""


def _keyed_raw_copy_sql(
    *,
    staging: str,
    first: str,
    second: str,
    city: str,
    state: str,
    zip_code: str,
    country: str,
) -> str:
    """Build SQL that copies normalized staging rows into keyed scratch data."""
    return _KEYED_RAW_COPY_SQL.format(
        staging=staging,
        first=first,
        second=second,
        city=city,
        state=state,
        zip_code=zip_code,
        country=country,
    )


def _is_canon_version_match(payload: Mapping[str, Any]) -> bool:
    expected = current_canon_version()
    return (
        int(payload.get("identity_version") or 0) == expected["identity_version"]
        and str(payload.get("identity_prefix") or "") == expected["identity_prefix"]
        and int(payload.get("ruleset_version") or 0) == expected["ruleset_version"]
        and str(payload.get("pub28_sha256") or "") == expected["pub28_sha256"]
    )


_canon_version_matches = _is_canon_version_match


async def _rust_canon_version(binary: Path) -> dict[str, Any]:
    process = await asyncio.create_subprocess_exec(
        str(binary),
        "--canon-version",
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    stdout, stderr = await process.communicate()
    if process.returncode != 0:
        stderr_text = stderr.decode("utf-8", errors="replace")[-1000:]
        stdout_text = stdout.decode("utf-8", errors="replace")[-1000:]
        raise RuntimeError(
            f"Rust address canonicalizer version check failed with exit code {process.returncode}: "
            f"{stderr_text or stdout_text}"
        )
    return json.loads(stdout.decode("utf-8"))


async def _is_rust_canon_version_current(binary: Path) -> bool:
    cache_key = str(binary.resolve())
    cached = _RUST_CANON_VERSION_CACHE.get(cache_key)
    if cached is not None:
        return cached
    try:
        payload = await _rust_canon_version(binary)
    except Exception as exc:
        logger.warning("Rust address canonicalizer version check failed; falling back to SQL: %s", exc)
        _RUST_CANON_VERSION_CACHE[cache_key] = False
        return False
    is_version_current = _is_canon_version_match(payload)
    if not is_version_current:
        logger.warning(
            "Rust address canonicalizer version mismatch; falling back to SQL (rust=%s python=%s)",
            payload,
            current_canon_version(),
        )
    _RUST_CANON_VERSION_CACHE[cache_key] = is_version_current
    return is_version_current


_rust_canon_version_is_current = _is_rust_canon_version_current


async def _run_rust_address_canonicalizer(
    input_path: Path,
    output_path: Path,
    *,
    binary: Path | None = None,
) -> None:
    binary = binary or _ptg2_rust_scanner_binary()
    if binary is None:
        raise FileNotFoundError("ptg2_scanner binary was not found")
    process = await asyncio.create_subprocess_exec(
        str(binary),
        "--address-canonicalize-copy",
        str(input_path),
        str(output_path),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    stdout, stderr = await process.communicate()
    if process.returncode != 0:
        stderr_text = stderr.decode("utf-8", errors="replace")[-2000:]
        stdout_text = stdout.decode("utf-8", errors="replace")[-1000:]
        raise RuntimeError(
            f"Rust address canonicalizer failed with exit code {process.returncode}: {stderr_text or stdout_text}"
        )


async def _has_rust_materialized_keys(
    session: Any,
    *,
    keyed_table: str,
    keyed_table_name: str,
    raw_copy_sql: str,
) -> bool:
    if not _is_env_enabled(ADDRESS_CANON_RUST_MATERIALIZE_ENV, default=True):
        return False
    binary = _ptg2_rust_scanner_binary()
    if binary is None:
        logger.warning(
            "%s is enabled but ptg2_scanner was not found; falling back to SQL address materialization",
            ADDRESS_CANON_RUST_MATERIALIZE_ENV,
        )
        return False
    if not await _is_rust_canon_version_current(binary):
        return False

    connection = await session.connection()
    raw_connection = await connection.get_raw_connection()
    driver_connection = getattr(raw_connection, "driver_connection", raw_connection)
    copy_from_query = getattr(driver_connection, "copy_from_query", None)
    copy_to_table = getattr(driver_connection, "copy_to_table", None)
    if copy_from_query is None or copy_to_table is None:
        logger.warning(
            "%s is enabled but the active database driver lacks COPY support; "
            "falling back to SQL address materialization",
            ADDRESS_CANON_RUST_MATERIALIZE_ENV,
        )
        return False

    with tempfile.TemporaryDirectory(prefix="address-canon-rust-") as tmpdir:
        input_path = Path(tmpdir) / "raw.copy"
        output_path = Path(tmpdir) / "keyed.copy"
        with input_path.open("wb") as copy_output:
            await copy_from_query(
                raw_copy_sql,
                output=copy_output,
                format="text",
                delimiter="\t",
                null="\\N",
            )
        await _run_rust_address_canonicalizer(input_path, output_path, binary=binary)
        await session.execute(text(_keyed_temp_table_ddl(keyed_table)))
        with output_path.open("rb") as copy_input:
            await copy_to_table(
                keyed_table_name,
                source=copy_input,
                columns=KEYED_COPY_COLUMNS,
                format="text",
                delimiter="\t",
                null="\\N",
            )
    return True


_try_materialize_keyed_with_rust = _has_rust_materialized_keys


def _emit_progress(**payload: Any) -> None:
    try:
        enqueue_live_progress(source="address-canonical", **payload)
    except Exception:
        return


def _keyable_null_address_key_exists_sql(
    *,
    schema: str,
    table: str,
    first: str,
    second: str,
    city: str,
    state: str,
    zip_code: str,
    country: str,
) -> str:
    return f"""
        SELECT EXISTS (
            SELECT 1
              FROM {_qtable(schema, table)}
             WHERE address_key IS NULL
               AND {_quote_ident(schema)}.addr_key_v1(
                    {first}, {second}, {city}, {state}, {zip_code}, {country}
               ) IS NOT NULL
             LIMIT 1
        );
    """


def _resolve_gate_violations(
    *,
    staged: int,
    distinct_keys: int,
    inserted: int,
    eligible_null_key_rows: int,
) -> tuple[str, ...]:
    violations: list[str] = []
    if eligible_null_key_rows:
        violations.append("eligible_rows_missing_address_key")
    if distinct_keys > staged:
        violations.append("distinct_keys_exceed_staged_rows")
    if inserted > distinct_keys:
        violations.append("inserted_rows_exceed_distinct_keys")
    return tuple(violations)


async def _prepare_address_key_stamp(
    staging_table: str,
    field_map: Mapping[str, str],
    *,
    schema: str | None,
    shards: int,
    cancel_check: Callable[[], Awaitable[None]] | None,
    update_existing: bool,
    honor_env_override: bool,
) -> tuple[str, int, int]:
    schema = schema or _schema_name()
    override_shards = os.getenv("HLTHPRT_ADDRESS_CANON_STAMP_SHARDS")
    if honor_env_override and override_shards:
        shards = int(override_shards)
        if shards <= 0:
            raise ValueError("HLTHPRT_ADDRESS_CANON_STAMP_SHARDS must be a positive integer")
    shards = max(int(shards or 1), 1)
    stamp_concurrency = int(os.getenv("HLTHPRT_ADDRESS_CANON_STAMP_CONCURRENCY", "1"))
    if stamp_concurrency <= 0:
        raise ValueError("HLTHPRT_ADDRESS_CANON_STAMP_CONCURRENCY must be a positive integer")
    db_pool_max = int(os.getenv("HLTHPRT_DB_POOL_MAX_SIZE", "5"))
    if db_pool_max <= 0:
        raise ValueError("HLTHPRT_DB_POOL_MAX_SIZE must be a positive integer")
    stamp_concurrency = min(stamp_concurrency, shards, db_pool_max)
    await restore_missing_zip_from_tiger_zcta(
        staging_table,
        field_map,
        schema=schema,
        shards=shards,
        cancel_check=cancel_check,
        only_null_address_key=True,
    )
    return schema, shards, stamp_concurrency


async def _stamp_address_key_shard(
    shard: int,
    *,
    schema: str,
    staging_table: str,
    field_map: Mapping[str, str],
    shards: int,
    update_existing: bool,
    cancel_check: Callable[[], Awaitable[None]] | None = None,
) -> int:
    from process.ext.address_batch_stamp import stamp_address_key_shard

    native_rowcount = await stamp_address_key_shard(
        db,
        shard,
        schema=schema,
        staging_table=staging_table,
        field_map=field_map,
        shards=shards,
        update_existing=update_existing,
        cancel_check=cancel_check,
    )
    if native_rowcount is not None:
        return native_rowcount
    first, second, city, state, zip_code, country = _address_sql(schema, field_map)
    source_filters = []
    if not update_existing:
        source_filters.append("address_key IS NULL")
    if shards > 1:
        source_filters.append("mod(abs(hashtext(ctid::text)::bigint), :shards) = :shard")
    source_filter = f"WHERE {' AND '.join(source_filters)}" if source_filters else ""
    update_filter = (
        "target.address_key IS DISTINCT FROM stamped.computed_address_key"
        if update_existing
        else "target.address_key IS NULL AND stamped.computed_address_key IS NOT NULL"
    )
    return await db.status(
        f"""
        WITH stamped AS (
            SELECT ctid,
                   {_quote_ident(schema)}.addr_key_v1(
                        {first}, {second}, {city}, {state}, {zip_code}, {country}
                   ) AS computed_address_key
              FROM {_qtable(schema, staging_table)}
             {source_filter}
        )
        UPDATE {_qtable(schema, staging_table)} AS target
           SET address_key = stamped.computed_address_key
          FROM stamped
         WHERE target.ctid = stamped.ctid
           AND {update_filter};
        """,
        shards=shards,
        shard=shard,
    )


async def _has_stamp_address_key_work(
    schema: str,
    staging_table: str,
    field_map: Mapping[str, str],
    shards: int,
) -> bool:
    first, second, city, state, zip_code, country = _address_sql(schema, field_map)
    has_keyable_null_address_key = bool(
        await db.scalar(
            _keyable_null_address_key_exists_sql(
                schema=schema,
                table=staging_table,
                first=first,
                second=second,
                city=city,
                state=state,
                zip_code=zip_code,
                country=country,
            )
        )
    )
    if has_keyable_null_address_key:
        return True
    _emit_progress(
        phase="address key stamping",
        unit="shard",
        total=shards,
        done=shards,
        pct=100,
        message="no keyable address rows need stamping",
    )
    return False


async def _record_stamp_progress(
    progress_lock: asyncio.Lock,
    progress_by_metric: dict[str, int],
    rowcount: Any,
    shards: int,
) -> None:
    async with progress_lock:
        progress_by_metric["updated"] += int(rowcount or 0)
        progress_by_metric["completed"] += 1
        _emit_progress(
            phase="address key stamping",
            unit="shard",
            total=shards,
            done=progress_by_metric["completed"],
            pct=(progress_by_metric["completed"] / shards) * 100.0,
            message="stamping canonical address keys",
        )


async def _run_address_shards(operation, shard_count, **kwargs):
    """Keep transaction work on its owner while independent sessions fan out."""
    if hasattr(db, "_transaction_binding") and db._transaction_binding() is not None:
        for shard in range(shard_count):
            await operation(shard, **kwargs)
    else:
        await asyncio.gather(*(operation(shard, **kwargs) for shard in range(shard_count)))


async def stamp_address_keys(
    staging_table: str,
    field_map: Mapping[str, str],
    *,
    schema: str | None = None,
    shards: int = 8,
    cancel_check: Callable[[], Awaitable[None]] | None = None,
    update_existing: bool = True,
    honor_env_override: bool = True,
) -> int:
    """Stamp canonical address keys onto a staging table in bounded shards."""
    schema, shards, stamp_concurrency = await _prepare_address_key_stamp(
        staging_table,
        field_map,
        schema=schema,
        shards=shards,
        cancel_check=cancel_check,
        update_existing=update_existing,
        honor_env_override=honor_env_override,
    )
    progress_by_metric = {"completed": 0, "updated": 0}
    semaphore = asyncio.Semaphore(stamp_concurrency)
    progress_lock = asyncio.Lock()
    _emit_progress(
        phase="address key stamping",
        unit="shard",
        total=shards,
        done=0,
        pct=0,
        message="stamping canonical address keys",
    )
    if not update_existing:
        if not await _has_stamp_address_key_work(
            schema,
            staging_table,
            field_map,
            shards,
        ):
            return 0

    async def _stamp_shard(shard: int) -> None:
        async with semaphore:
            if cancel_check:
                await cancel_check()
            rowcount = await _stamp_address_key_shard(
                shard,
                schema=schema,
                staging_table=staging_table,
                field_map=field_map,
                shards=shards,
                update_existing=update_existing,
                cancel_check=cancel_check,
            )
            await _record_stamp_progress(progress_lock, progress_by_metric, rowcount, shards)
            await asyncio.sleep(0)

    await _run_address_shards(_stamp_shard, shards)
    return progress_by_metric["updated"]


def _child_address_propagation_settings(
    schema: str | None,
    shards: int,
) -> tuple[str, int, int]:
    schema = schema or _schema_name()
    override_shards = os.getenv("HLTHPRT_ADDRESS_CANON_STAMP_SHARDS")
    if override_shards:
        shards = int(override_shards)
        if shards <= 0:
            raise ValueError("HLTHPRT_ADDRESS_CANON_STAMP_SHARDS must be a positive integer")
    shards = max(int(shards or 1), 1)
    stamp_concurrency = int(os.getenv("HLTHPRT_ADDRESS_CANON_STAMP_CONCURRENCY", "1"))
    if stamp_concurrency <= 0:
        raise ValueError("HLTHPRT_ADDRESS_CANON_STAMP_CONCURRENCY must be a positive integer")
    return schema, shards, min(stamp_concurrency, shards)


def _emit_child_address_propagation_start(shards: int) -> None:
    _emit_progress(
        phase="address key propagation",
        unit="shard",
        total=shards,
        done=0,
        pct=0,
        message="propagating canonical address keys",
    )


async def _has_child_address_key_to_propagate(
    child: str,
    parent: str,
    same_address: str,
) -> bool:
    return bool(
        await db.scalar(
            f"""
            SELECT EXISTS (
                SELECT 1
                  FROM {child} AS child
                  JOIN {parent} AS parent
                    ON child.npi = parent.npi
                   AND child.type = parent.type
                   AND child.checksum = parent.checksum
                 WHERE child.address_key IS NULL
                   AND parent.address_key IS NOT NULL
                   AND ({same_address})
                 LIMIT 1
            );
            """
        )
    )


async def _create_child_address_key_pending(
    session: Any,
    child: str,
    parent: str,
    shards: int,
    shard: int,
) -> str:
    pending_table = _quote_ident("address_key_propagation_pending")
    same_address = """
                   child.first_line IS NOT DISTINCT FROM parent.first_line
               AND child.second_line IS NOT DISTINCT FROM parent.second_line
               AND child.city_name IS NOT DISTINCT FROM parent.city_name
               AND child.state_name IS NOT DISTINCT FROM parent.state_name
               AND child.postal_code IS NOT DISTINCT FROM parent.postal_code
               AND COALESCE(NULLIF(child.country_code, ''), 'US')
                   IS NOT DISTINCT FROM COALESCE(NULLIF(parent.country_code, ''), 'US')
    """
    shard_filter = ""
    if shards > 1:
        shard_filter = "AND mod(abs(hashtext(child.ctid::text)::bigint), :shards) = :shard"
    parameter_map = {"shards": shards, "shard": shard}
    await session.execute(text(f"DROP TABLE IF EXISTS pg_temp.{pending_table};"))
    await session.execute(
        text(
            f"""
            CREATE TEMP TABLE {pending_table} ON COMMIT DROP AS
            SELECT child.ctid AS child_ctid,
                   NULL::uuid AS address_key,
                   TRUE AS clear_key
              FROM {child} AS child
              JOIN {parent} AS parent
                ON child.npi = parent.npi
               AND child.type = parent.type
               AND child.checksum = parent.checksum
             WHERE child.address_key IS NOT NULL
               AND NOT ({same_address})
             {shard_filter}
            UNION ALL
            SELECT child.ctid AS child_ctid,
                   parent.address_key AS address_key,
                   FALSE AS clear_key
              FROM {child} AS child
              JOIN {parent} AS parent
                ON child.npi = parent.npi
               AND child.type = parent.type
               AND child.checksum = parent.checksum
             WHERE parent.address_key IS NOT NULL
               AND (
                    child.address_key IS NULL
                    OR child.address_key IS DISTINCT FROM parent.address_key
               )
               AND {same_address}
             {shard_filter};
            """
        ),
        parameter_map,
    )
    return pending_table


async def _apply_child_address_key_pending(
    session: Any,
    child: str,
    pending_table: str,
) -> tuple[Any, Any]:
    cleared = (
        await session.execute(
            text(
                f"""
                WITH cleared AS (
                    UPDATE {child} AS child
                       SET address_key = NULL
                      FROM {pending_table} AS pending
                     WHERE pending.clear_key
                       AND child.ctid = pending.child_ctid
                    RETURNING 1
                )
                SELECT count(*) FROM cleared;
                """
            )
        )
    ).scalar()
    propagated = (
        await session.execute(
            text(
                f"""
                WITH propagated AS (
                    UPDATE {child} AS child
                       SET address_key = pending.address_key
                      FROM {pending_table} AS pending
                     WHERE NOT pending.clear_key
                       AND pending.address_key IS NOT NULL
                       AND child.ctid = pending.child_ctid
                    RETURNING 1
                )
                SELECT count(*) FROM propagated;
                """
            )
        )
    ).scalar()
    return cleared, propagated


async def _propagate_child_address_key_shard(
    shard: int,
    *,
    child: str,
    parent: str,
    shards: int,
    cancel_check: Callable[[], Awaitable[None]] | None,
    semaphore: asyncio.Semaphore,
    progress_lock: asyncio.Lock,
    progress_by_metric: dict[str, int],
) -> None:
    """Propagate parent keys for one deterministic child-row shard."""
    async with semaphore:
        if cancel_check:
            await cancel_check()
        async with db.transaction() as session:
            pending_table = await _create_child_address_key_pending(
                session,
                child,
                parent,
                shards,
                shard,
            )
            await session.execute(text(f"CREATE INDEX ON {pending_table} (child_ctid);"))
            cleared, propagated = await _apply_child_address_key_pending(
                session,
                child,
                pending_table,
            )
        async with progress_lock:
            progress_by_metric["updated"] += int(cleared or 0) + int(propagated or 0)
            progress_by_metric["completed"] += 1
            _emit_progress(
                phase="address key propagation",
                unit="shard",
                total=shards,
                done=progress_by_metric["completed"],
                pct=(progress_by_metric["completed"] / shards) * 100.0,
                message="propagating canonical address keys",
            )
        await asyncio.sleep(0)


async def propagate_child_address_keys(
    child_table: str,
    parent_table: str,
    *,
    schema: str | None = None,
    shards: int = 8,
    cancel_check: Callable[[], Awaitable[None]] | None = None,
    skip_when_child_fully_keyed: bool = False,
) -> int:
    """Copy address keys from an aggregate address table to child evidence rows."""
    schema, shards, stamp_concurrency = _child_address_propagation_settings(schema, shards)
    progress_by_metric = {"completed": 0, "updated": 0}
    semaphore = asyncio.Semaphore(stamp_concurrency)
    progress_lock = asyncio.Lock()
    same_address = """
                   child.first_line IS NOT DISTINCT FROM parent.first_line
               AND child.second_line IS NOT DISTINCT FROM parent.second_line
               AND child.city_name IS NOT DISTINCT FROM parent.city_name
               AND child.state_name IS NOT DISTINCT FROM parent.state_name
               AND child.postal_code IS NOT DISTINCT FROM parent.postal_code
               AND COALESCE(NULLIF(child.country_code, ''), 'US')
                   IS NOT DISTINCT FROM COALESCE(NULLIF(parent.country_code, ''), 'US')
    """
    _emit_child_address_propagation_start(shards)
    child = _qtable(schema, child_table)
    parent = _qtable(schema, parent_table)
    if skip_when_child_fully_keyed:
        has_child_key_to_propagate = await _has_child_address_key_to_propagate(
            child,
            parent,
            same_address,
        )
        if not has_child_key_to_propagate:
            _emit_progress(
                phase="address key propagation",
                unit="shard",
                total=shards,
                done=shards,
                pct=100,
                message="no child canonical address keys need propagation",
            )
            return 0

    await _run_address_shards(
        _propagate_child_address_key_shard,
        shards,
        child=child,
        parent=parent,
        shards=shards,
        cancel_check=cancel_check,
        semaphore=semaphore,
        progress_lock=progress_lock,
        progress_by_metric=progress_by_metric,
    )
    return progress_by_metric["updated"]


async def _has_session_table(session: Any, schema: str, table: str) -> bool:
    value = (
        await session.execute(
            text("SELECT to_regclass(:table_name);"),
            {"table_name": f"{schema}.{table}"},
        )
    ).scalar()
    return bool(value)


async def _has_session_table_column(session: Any, schema: str, table: str, column: str) -> bool:
    return bool(
        (
            await session.execute(
                text(
                    """
                    SELECT EXISTS (
                        SELECT 1
                          FROM information_schema.columns
                         WHERE table_schema = :schema
                           AND table_name = :table
                           AND column_name = :column
                    );
                    """
                ),
                {"schema": schema, "table": table, "column": column},
            )
        ).scalar()
    )


async def _first_existing_column_in_session(
    session: Any,
    schema: str,
    table: str,
    candidates: tuple[str, ...],
) -> str | None:
    for column in candidates:
        if await _has_session_table_column(session, schema, table, column):
            return column
    return None


async def _has_zip_restore_dependencies(session: Any, schema: str) -> bool:
    tiger_zcta = await _has_session_table(session, "tiger", "zcta5")
    geo_zip_lookup = await _has_session_table(session, schema, "geo_zip_lookup")
    return tiger_zcta and geo_zip_lookup


def _zip_restore_match_ctes_sql(
    qschema: str,
    qtable: str,
    qlat: str,
    qlon: str,
    state_expr: str,
    country_expr: str,
    source_where: str,
) -> str:
    """Build the source, normalization, and match CTEs for ZIP restoration."""
    return f"""source_rows AS MATERIALIZED (
            SELECT
                s.ctid AS source_ctid,
                {state_expr} AS raw_state,
                {country_expr} AS raw_country,
                s.{qlat}::double precision AS latitude,
                s.{qlon}::double precision AS longitude
              FROM {qtable} AS s
             WHERE {source_where}
        ),
        normalized AS MATERIALIZED (
            SELECT
                source_ctid,
                {qschema}.addr_state_code_v1(raw_state) AS state_code,
                {qschema}.addr_country_code_v1(raw_country) AS country_code,
                latitude,
                longitude
              FROM source_rows
        ),
        matches AS (
            SELECT
                normalized.source_ctid,
                z.zcta5ce AS zip5
              FROM normalized
              JOIN tiger.zcta5 AS z
                ON public.ST_Covers(
                    z.the_geom,
                    public.ST_SetSRID(public.ST_Point(normalized.longitude, normalized.latitude), 4269)
                )
              JOIN {qschema}.geo_zip_lookup AS zip_lookup
                ON zip_lookup.zip_code = z.zcta5ce
               AND zip_lookup.state = normalized.state_code
             WHERE normalized.country_code = 'US'
               AND normalized.state_code IS NOT NULL
        ),
"""


def _zip_restore_sql(
    *,
    schema: str,
    staging_table: str,
    restore_by_field: Mapping[str, str],
    shards: int,
    has_address_key: bool,
    only_null_address_key: bool,
) -> str:
    """Build the state-checked coordinate-to-ZIP restoration statement."""
    qschema = _quote_ident(schema)
    qtable = _qtable(schema, staging_table)
    qzip = _quote_ident(restore_by_field["zip_column"])
    qlat = _quote_ident(restore_by_field["latitude_column"])
    qlon = _quote_ident(restore_by_field["longitude_column"])
    source_filters = [
        f"NULLIF(trim(COALESCE(s.{qzip}::text, '')), '') IS NULL",
        f"s.{qlat} IS NOT NULL",
        f"s.{qlon} IS NOT NULL",
        f"s.{qlat}::double precision BETWEEN -90 AND 90",
        f"s.{qlon}::double precision BETWEEN -180 AND 180",
    ]
    if has_address_key and only_null_address_key:
        source_filters.append("s.address_key IS NULL")
    if shards > 1:
        source_filters.append("mod(abs(hashtext(s.ctid::text)::bigint), :shards) = :shard")
    source_where = "\n              AND ".join(source_filters)
    target_filters = [f"NULLIF(trim(COALESCE(target.{qzip}::text, '')), '') IS NULL"]
    if has_address_key and only_null_address_key:
        target_filters.append("target.address_key IS NULL")
    target_where = "\n                   AND ".join(target_filters)
    match_ctes_sql = _zip_restore_match_ctes_sql(
        qschema,
        qtable,
        qlat,
        qlon,
        restore_by_field["state_expr"],
        restore_by_field["country_expr"],
        source_where,
    )
    return f"""
        WITH {match_ctes_sql}
        unique_matches AS (
            SELECT source_ctid, min(zip5) AS zip5
              FROM matches
             GROUP BY source_ctid
            HAVING count(DISTINCT zip5) = 1
        )
        UPDATE {qtable} AS target
           SET {qzip} = unique_matches.zip5
          FROM unique_matches
         WHERE target.ctid = unique_matches.source_ctid
           AND {target_where};
    """


async def _has_usable_zip_restore_dependencies(
    session: Any,
    schema: str,
    staging_table: str,
) -> bool:
    if await _has_zip_restore_dependencies(session, schema):
        return True
    message = "TIGER ZCTA or geo_zip_lookup is unavailable for address ZIP restore"
    if _is_env_enabled(ADDRESS_ZIP_RESTORE_REQUIRED_ENV, default=False):
        raise RuntimeError(message)
    logger.info("%s; skipping %s.%s", message, schema, staging_table)
    return False


async def _prepare_zip_restore(
    staging_table: str,
    field_map: Mapping[str, str],
    *,
    schema: str | None,
    shards: int,
    concurrency: int | None,
) -> tuple[str, str, int, int, str, str, bool] | None:
    """Validate ZIP restore inputs and return their runtime fields."""
    if not _is_env_enabled(ADDRESS_ZIP_RESTORE_ENABLED_ENV, default=True):
        return None
    if not hasattr(db, "transaction"):
        return None
    schema = schema or _schema_name()
    zip_column = _simple_column_name(field_map.get("zip"))
    if zip_column is None:
        return None
    env_shards = os.getenv(ADDRESS_ZIP_RESTORE_SHARDS_ENV)
    if env_shards not in (None, ""):
        shards = int(env_shards)
    shards = int(shards or 1)
    if shards <= 0:
        raise ValueError(f"{ADDRESS_ZIP_RESTORE_SHARDS_ENV} must be a positive integer")
    shards = max(shards, 1)
    if concurrency is None:
        concurrency = _positive_env_int(ADDRESS_ZIP_RESTORE_CONCURRENCY_ENV, min(shards, 4))
    concurrency = min(max(int(concurrency or 1), 1), shards)

    async with db.transaction() as session:
        if not await _has_session_table(session, schema, staging_table):
            return None
        if not await _has_session_table_column(session, schema, staging_table, zip_column):
            return None
        latitude_column = await _first_existing_column_in_session(
            session,
            schema,
            staging_table,
            _LATITUDE_COLUMN_CANDIDATES,
        )
        longitude_column = await _first_existing_column_in_session(
            session,
            schema,
            staging_table,
            _LONGITUDE_COLUMN_CANDIDATES,
        )
        if latitude_column is None or longitude_column is None:
            return None
        has_address_key = await _has_session_table_column(session, schema, staging_table, "address_key")
        if not await _has_usable_zip_restore_dependencies(session, schema, staging_table):
            return None
    return (
        schema,
        zip_column,
        shards,
        concurrency,
        latitude_column,
        longitude_column,
        has_address_key,
    )


async def _restore_missing_zip_shard(
    shard: int,
    *,
    schema: str,
    staging_table: str,
    restore_by_field: Mapping[str, str],
    shards: int,
    has_address_key: bool,
    only_null_address_key: bool,
) -> Any:
    return await db.status(
        _zip_restore_sql(
            schema=schema,
            staging_table=staging_table,
            restore_by_field=restore_by_field,
            shards=shards,
            has_address_key=has_address_key,
            only_null_address_key=only_null_address_key,
        ),
        shards=shards,
        shard=shard,
    )


async def _record_zip_restore_progress(
    progress_lock: asyncio.Lock,
    progress_by_metric: dict[str, int],
    rowcount: Any,
    shards: int,
) -> None:
    async with progress_lock:
        progress_by_metric["restored"] += int(rowcount or 0)
        progress_by_metric["completed"] += 1
        _emit_progress(
            phase="address ZIP restore",
            unit="shard",
            total=shards,
            done=progress_by_metric["completed"],
            pct=(progress_by_metric["completed"] / shards) * 100.0,
            message="restoring missing source ZIPs from coordinates",
        )


def _emit_zip_restore_start(shards: int) -> None:
    _emit_progress(
        phase="address ZIP restore",
        unit="shard",
        total=shards,
        done=0,
        pct=0,
        message="restoring missing source ZIPs from coordinates",
    )


async def _restore_zip_shards(
    staging_table: str,
    field_map: Mapping[str, str],
    prepared: tuple[str, str, int, int, str, str, bool],
    *,
    cancel_check: Callable[[], Awaitable[None]] | None,
    only_null_address_key: bool,
) -> int:
    """Restore ZIPs across bounded shards and report progress."""
    (
        schema,
        zip_column,
        shards,
        concurrency,
        latitude_column,
        longitude_column,
        has_address_key,
    ) = prepared
    _emit_zip_restore_start(shards)
    state_expr = _expr(field_map, "state")
    country_expr = _expr(field_map, "country", "'US'")
    semaphore = asyncio.Semaphore(concurrency)
    progress_lock = asyncio.Lock()
    progress_by_metric = {"completed": 0, "restored": 0}

    async def _restore_shard(shard: int) -> None:
        async with semaphore:
            if cancel_check:
                await cancel_check()
            rowcount = await _restore_missing_zip_shard(
                shard,
                schema=schema,
                staging_table=staging_table,
                restore_by_field={
                    "zip_column": zip_column,
                    "latitude_column": latitude_column,
                    "longitude_column": longitude_column,
                    "state_expr": state_expr,
                    "country_expr": country_expr,
                },
                shards=shards,
                has_address_key=has_address_key,
                only_null_address_key=only_null_address_key,
            )
            await _record_zip_restore_progress(
                progress_lock,
                progress_by_metric,
                rowcount,
                shards,
            )
            await asyncio.sleep(0)

    await _run_address_shards(_restore_shard, shards)
    restored = progress_by_metric["restored"]
    logger.info("Restored %d missing ZIPs for %s.%s from coordinates.", restored, schema, staging_table)
    return restored


async def restore_missing_zip_from_tiger_zcta(
    staging_table: str,
    field_map: Mapping[str, str],
    *,
    schema: str | None = None,
    shards: int = 8,
    concurrency: int | None = None,
    cancel_check: Callable[[], Awaitable[None]] | None = None,
    only_null_address_key: bool = True,
) -> int:
    """Restore blank source ZIPs from safe, unique point-in-ZCTA matches.

    This intentionally mutates only the incoming staging table before canonical
    keys are computed. Existing keyed rows are left alone when address_key is
    present, avoiding silent archive identity rewrites.
    """

    prepared = await _prepare_zip_restore(
        staging_table,
        field_map,
        schema=schema,
        shards=shards,
        concurrency=concurrency,
    )
    if prepared is None:
        return 0
    return await _restore_zip_shards(
        staging_table,
        field_map,
        prepared,
        cancel_check=cancel_check,
        only_null_address_key=only_null_address_key,
    )


async def _select_canonical_archive_table(schema: str, requested: str) -> str:
    async with db.transaction() as session:
        if await _has_session_table(session, schema, requested) and await _has_session_table_column(
            session, schema, requested, "address_key"
        ):
            return requested
    return requested


async def _validated_active_alias_state(session: Any, schema: str) -> Any:
    """Lock alias promotion and return a supported singleton state row."""
    await session.execute(text(address_alias_sql.alias_advisory_xact_lock_sql()))
    state = (await session.execute(text(address_alias_sql.active_alias_generation_sql(schema=schema)))).first()
    if state is None:
        raise RuntimeError("Address alias singleton state is missing")
    if int(state.schema_version) != address_alias_sql.ADDRESS_ALIAS_SCHEMA_VERSION:
        raise RuntimeError(f"Unsupported address alias schema version: {state.schema_version}")
    if int(state.active_ruleset_version) != address_alias_sql.ADDRESS_ALIAS_RULESET_VERSION:
        raise RuntimeError(f"Unsupported address alias ruleset: {state.active_ruleset_version}")
    return state


async def _existing_address_alias_counts(session: Any) -> tuple[int, int]:
    """Return ``(matched_distinct_keys, revalidated_distinct_keys)`` in the temp table."""
    row = (
        await session.execute(
            text(
                "SELECT count(DISTINCT source_address_key)::bigint, "
                "count(DISTINCT source_address_key) FILTER (WHERE is_raw_revalidated)::bigint "
                "FROM address_existing_aliases;"
            )
        )
    ).first()
    if row is None:
        return 0, 0
    return int(row[0] or 0), int(row[1] or 0)


async def _has_evidence_match_function(session: Any, schema: str) -> bool:
    """Return True when the evidence-alias SQL matcher function exists in ``schema``."""
    fn_sig = f'"{schema}".{address_alias_sql.EVIDENCE_MATCH_FN_SIGNATURE}'
    return bool(
        (await session.execute(text("SELECT to_regprocedure(:fn_sig) IS NOT NULL;"), {"fn_sig": fn_sig})).scalar()
    )


async def _apply_persisted_address_aliases(
    session: Any,
    *,
    schema: str,
    keyed_table: str,
    archive: str,
) -> dict[str, int]:
    """Project already-approved aliases into the transient effective key set."""
    state = await _validated_active_alias_state(session, schema)
    has_evidence_match_fn = await _has_evidence_match_function(session, schema)
    await session.execute(text("DROP TABLE IF EXISTS pg_temp.address_existing_aliases;"))
    await session.execute(
        text(
            address_alias_sql.existing_address_aliases_sql(
                schema=schema,
                keyed_table=keyed_table,
                archive=archive,
                has_evidence_match_fn=has_evidence_match_fn,
            )
        )
    )
    matched_count, applied_count = await _existing_address_alias_counts(session)
    if not matched_count:
        return {"persisted_aliases_applied": 0, "address_alias_generation": int(state.generation)}

    violation = (
        await session.execute(text(address_alias_sql.existing_address_alias_violation_sql(schema=schema)))
    ).first()
    if violation:
        raise RuntimeError(
            "Persisted address alias integrity violation: "
            f"kind={violation.violation_kind} source={violation.source_address_key} target={violation.target_address_key}"
        )
    if applied_count:
        await session.execute(text(address_alias_sql.update_existing_alias_keyed_rows_sql(keyed_table=keyed_table)))
    return {"persisted_aliases_applied": applied_count, "address_alias_generation": int(state.generation)}


async def _snapshot_strict_source_observations(
    session: Any,
    *,
    keyed_table: str,
    staging_table: str,
    strict_source_predicate: str | None,
) -> None:
    """Freeze explicitly attested keys before completion or alias projection.

    A missing predicate intentionally records no strict observations. Several
    import paths restore ZIP codes from coordinates before resolution, so the
    resolver cannot infer raw-source lineage from the post-restore row alone.
    Callers must provide a predicate backed by source lineage, or rely on the
    exact-key offline provenance backfill.
    """
    strict_filter = "AND FALSE"
    if strict_source_predicate is not None:
        strict_filter = f"""
              AND EXISTS (
                    SELECT 1
                    FROM {staging_table} AS strict_source
                    WHERE strict_source.address_key = computed.computed_address_key
                      AND ({strict_source_predicate})
              )
        """
    await session.execute(text("DROP TABLE IF EXISTS pg_temp.address_strict_source_observations;"))
    await session.execute(
        text(
            f"""
            CREATE TEMP TABLE address_strict_source_observations ON COMMIT DROP AS
            SELECT DISTINCT
                computed_address_key AS address_key,
                identity_key
            FROM {keyed_table} AS computed
            WHERE computed.computed_address_key IS NOT NULL
              AND computed.identity_key IS NOT NULL
              {strict_filter};
            """
        )
    )
    await session.execute(
        text(
            """
            CREATE UNIQUE INDEX ON address_strict_source_observations (
                address_key,
                identity_key
            );
            """
        )
    )


async def resolve_into_archive(
    staging_table: str,
    field_map: Mapping[str, str],
    *,
    source_bit: int,
    priority: int,
    schema: str | None = None,
    archive_table: str | None = None,
    work_mem: str = "256MB",
    timeout: str = "10min",
    gate_sample_limit: int = 20,
    strict_source_predicate: str | None = None,
    cancel_check: Callable[[], Awaitable[None]] | None = None,
    source_capture: Callable[..., Awaitable[None]] | None = None,
    zip_restore_complete: bool = False,
) -> ResolveStats:
    """Resolve staging addresses into the canonical archive and return gates."""
    started = time.monotonic()
    schema = schema or _schema_name()
    archive_table = await _select_canonical_archive_table(schema, archive_table or archive_table_name())
    if not zip_restore_complete:
        await restore_missing_zip_from_tiger_zcta(
            staging_table,
            field_map,
            schema=schema,
            cancel_check=cancel_check,
            only_null_address_key=True,
        )
    first, second, city, state, zip_code, country = _address_sql(schema, field_map)
    staging = _qtable(schema, staging_table)
    archive = _qtable(schema, archive_table)
    qschema = _quote_ident(schema)
    formatted_renderer = f"{qschema}.{ADDRESS_FORMAT_FUNCTION}"
    keyed_table_name = "address_archive_resolve_keyed"
    keyed_table = _quote_ident("address_archive_resolve_keyed")
    keyed_temp_table = f"pg_temp.{keyed_table}"
    address_key_expr = _key_from_identity_sql(schema, "identity_key")
    premise_key_expr = _key_from_identity_sql(schema, "premise_identity_key")
    keyed_raw_copy_sql = _keyed_raw_copy_sql(
        staging=staging,
        first=first,
        second=second,
        city=city,
        state=state,
        zip_code=zip_code,
        country=country,
    )
    keyed_materialize_sql = f"""
        CREATE TEMP TABLE {keyed_table} ON COMMIT DROP AS
        WITH raw AS (
            SELECT
                row_number() OVER (ORDER BY ctid) AS rn,
                ctid::text AS source_ctid,
                address_key AS staged_address_key,
                NULLIF(trim(COALESCE({first}, '')), '') AS first_line,
                NULLIF(trim(COALESCE({second}, '')), '') AS second_line,
                NULLIF(trim(COALESCE({city}, '')), '') AS city_name,
                NULLIF(trim(COALESCE({state}, '')), '') AS state_name,
                NULLIF(trim(COALESCE({zip_code}, '')), '') AS postal_code,
                {country} AS raw_country_code
            FROM {staging}
        ),
        ranked_stamped AS (
            SELECT
                raw.*,
                row_number() OVER (
                    PARTITION BY staged_address_key
                    ORDER BY
                        first_line IS NULL,
                        length(COALESCE(first_line, '')) DESC,
                        second_line IS NULL,
                        length(COALESCE(second_line, '')) DESC,
                        city_name IS NULL,
                        length(COALESCE(city_name, '')) DESC,
                        COALESCE(first_line, ''),
                        COALESCE(second_line, ''),
                        COALESCE(city_name, ''),
                        COALESCE(state_name, ''),
                        COALESCE(postal_code, ''),
                        rn
                ) AS key_rank
            FROM raw
            WHERE staged_address_key IS NOT NULL
        ),
        raw_to_normalize AS (
            SELECT
                rn,
                source_ctid,
                staged_address_key,
                first_line,
                second_line,
                city_name,
                state_name,
                postal_code,
                raw_country_code
            FROM ranked_stamped
            WHERE key_rank = 1
            UNION ALL
            SELECT
                rn,
                source_ctid,
                staged_address_key,
                first_line,
                second_line,
                city_name,
                state_name,
                postal_code,
                raw_country_code
            FROM raw
            WHERE staged_address_key IS NULL
        ),
        normalized AS (
            SELECT
                rn,
                source_ctid,
                staged_address_key,
                {qschema}.addr_identity_key_v1(
                    first_line, second_line, city_name, state_name, postal_code, raw_country_code
                ) AS identity_key,
                {qschema}.addr_premise_identity_key_v1(
                    first_line, second_line, city_name, state_name, postal_code, raw_country_code
                ) AS premise_identity_key,
                {qschema}.addr_street_norm_v1(first_line, second_line) AS line1_norm,
                {qschema}.addr_unit_norm_v1(first_line, second_line) AS unit_norm,
                {qschema}.addr_city_norm_v1(city_name) AS city_norm,
                LEFT({qschema}.addr_state_code_v1(state_name), 32) AS state_code,
                {qschema}.addr_zip5_norm_v1(postal_code) AS zip5,
                NULLIF(substr(regexp_replace(COALESCE(postal_code, ''), '[^0-9]', '', 'g'), 6, 4), '') AS zip4,
                {qschema}.addr_country_code_v1(raw_country_code) AS country_code,
                first_line,
                second_line,
                city_name,
                state_name,
                postal_code
            FROM raw_to_normalize
        ),
        computed AS (
            SELECT
                *,
                {address_key_expr} AS computed_address_key,
                {premise_key_expr} AS premise_key
            FROM normalized
        )
        SELECT
            rn,
            source_ctid,
            staged_address_key,
            COALESCE(staged_address_key, computed_address_key) AS address_key,
            computed_address_key,
            identity_key,
            premise_key,
            line1_norm,
            unit_norm,
            city_norm,
            state_code,
            zip5,
            zip4,
            country_code,
            first_line,
            second_line,
            city_name,
            state_name,
            postal_code
        FROM computed;
    """
    valid_source = f"""
        SELECT *
        FROM {keyed_table}
        WHERE address_key IS NOT NULL AND identity_key IS NOT NULL
    """
    dedup_cte = f"""
        SELECT DISTINCT ON (address_key) *
        FROM ({valid_source}) keyed
        ORDER BY
            address_key,
            first_line IS NULL,
            length(COALESCE(first_line, '')) DESC,
            second_line IS NULL,
            length(COALESCE(second_line, '')) DESC,
            city_name IS NULL,
            length(COALESCE(city_name, '')) DESC,
            COALESCE(first_line, ''),
            COALESCE(second_line, ''),
            COALESCE(city_name, ''),
            COALESCE(state_name, ''),
            COALESCE(postal_code, ''),
            identity_key
    """
    reason_sql = f"""
        WITH unit_conflict_premises AS (
            SELECT premise_key
            FROM {keyed_table}
            WHERE premise_key IS NOT NULL AND COALESCE(unit_norm, '') <> ''
            GROUP BY premise_key
            HAVING count(DISTINCT unit_norm) > 1
        )
        SELECT jsonb_build_object(
            'missing_zip', count(*) FILTER (WHERE country_code = 'US' AND zip5 IS NULL),
            'missing_state', count(*) FILTER (WHERE country_code = 'US' AND state_code IS NULL),
            'missing_street', count(*) FILTER (
                WHERE country_code = 'US'
                  AND line1_norm IS NULL
                  AND city_norm IS NOT NULL
                  AND state_code IS NOT NULL
                  AND zip5 IS NOT NULL
            ),
            'unsupported_country', count(*) FILTER (WHERE country_code <> 'US'),
            'ambiguous_unit', count(*) FILTER (
                WHERE second_line IS NOT NULL
                  AND COALESCE(unit_norm, '') = ''
                  AND line1_norm IS NOT NULL
            ),
            'unit_conflicts', (SELECT count(*) FROM unit_conflict_premises)
        )
        FROM {keyed_table};
    """
    coverage_sql = f"""
        WITH raw AS (
            SELECT
                address_key,
                NULLIF(trim(COALESCE({first}, '')), '') AS first_line,
                NULLIF(trim(COALESCE({second}, '')), '') AS second_line,
                NULLIF(trim(COALESCE({state}, '')), '') AS state_name,
                NULLIF(trim(COALESCE({zip_code}, '')), '') AS postal_code,
                {country} AS raw_country_code
            FROM {staging}
        ),
        eligible AS (
            SELECT address_key
            FROM raw
            WHERE address_key IS NOT NULL
            UNION ALL
            SELECT address_key
            FROM raw
            WHERE address_key IS NULL
              AND {qschema}.addr_street_norm_v1(first_line, second_line) IS NOT NULL
              AND {qschema}.addr_state_code_v1(state_name) IS NOT NULL
              AND {qschema}.addr_zip5_norm_v1(postal_code) IS NOT NULL
              AND {qschema}.addr_country_code_v1(raw_country_code) = 'US'
        )
        SELECT jsonb_build_object(
            'eligible_key_rows', count(*),
            'eligible_null_key_rows', count(*) FILTER (WHERE address_key IS NULL)
        )
        FROM eligible;
    """

    async with db.transaction() as session:
        _emit_progress(
            phase="address archive resolve",
            unit="phase",
            total=5,
            done=0,
            pct=0,
            message="resolving canonical addresses",
        )
        await session.execute(
            text("SELECT pg_advisory_xact_lock(hashtext(:lock_key));"),
            {"lock_key": _archive_lock_key(schema, archive_table, "resolve")},
        )
        await session.execute(text(f"SET LOCAL work_mem = '{_setting_value(work_mem)}';"))
        await session.execute(text(f"SET LOCAL statement_timeout = '{_setting_value(timeout)}';"))

        if cancel_check:
            await cancel_check()

        await session.execute(text(f"DROP TABLE IF EXISTS {keyed_temp_table};"))
        rust_materialized = await _has_rust_materialized_keys(
            session,
            keyed_table=keyed_table,
            keyed_table_name=keyed_table_name,
            raw_copy_sql=keyed_raw_copy_sql,
        )
        if not rust_materialized:
            await session.execute(text(keyed_materialize_sql))
        staged = int((await session.execute(text(f"SELECT count(*) FROM {staging};"))).scalar() or 0)
        keyed_rows = int((await session.execute(text(f"SELECT count(*) FROM {keyed_table};"))).scalar() or 0)
        mismatch = (
            await session.execute(
                text(f"""
                SELECT rn, staged_address_key, computed_address_key, identity_key
                  FROM {keyed_table}
                 WHERE staged_address_key IS NOT NULL
                   AND staged_address_key IS DISTINCT FROM computed_address_key
                 ORDER BY rn
                 LIMIT 1;
            """)
            )
        ).first()
        if mismatch:
            _emit_progress(
                status="failed",
                phase="address archive resolve",
                unit="row",
                total=staged,
                done=0,
                pct=0,
                message="stamped canonical address key mismatch",
            )
            raise RuntimeError(
                "Stamped canonical address key does not match identity_key: "
                f"rn={mismatch.rn} "
                f"stamped={mismatch.staged_address_key} expected={mismatch.computed_address_key} "
                f"identity={mismatch.identity_key!r}"
            )
        if source_capture is not None:
            await source_capture(session, schema=schema, dedup_sql=dedup_cte)
        await _snapshot_strict_source_observations(
            session,
            keyed_table=keyed_table,
            staging_table=staging,
            strict_source_predicate=strict_source_predicate,
        )
        raw_coverage = (
            (
                await session.execute(
                    text(address_archive_native.coverage_from_keyed_sql(staging=staging, keyed_table=keyed_table))
                )
            ).scalar()
            or {}
            if rust_materialized
            else None
        )
        alias_stats_by_kind = await _apply_persisted_address_aliases(
            session,
            schema=schema,
            keyed_table=keyed_table,
            archive=archive,
        )
        _emit_progress(
            phase="address archive resolve",
            unit="row",
            total=staged,
            done=staged,
            pct=20,
            message="materialized deduplicated canonical address keys",
            keyed_rows=keyed_rows,
            persisted_aliases=int(alias_stats_by_kind.get("persisted_aliases_applied") or 0),
        )
        await session.execute(text(f"CREATE INDEX ON {keyed_table} (address_key) WHERE address_key IS NOT NULL;"))
        await session.execute(text(f"CREATE INDEX ON {keyed_table} (premise_key) WHERE premise_key IS NOT NULL;"))
        await session.execute(text(f"ANALYZE {keyed_table};"))

        null_key_rows = int(
            (await session.execute(text(f"SELECT count(*) FROM {keyed_table} WHERE address_key IS NULL;"))).scalar()
            or 0
        )
        if raw_coverage is None:
            raw_coverage = (await session.execute(text(coverage_sql))).scalar() or {}
        coverage_map = json.loads(raw_coverage) if isinstance(raw_coverage, str) else dict(raw_coverage)
        eligible_key_rows = int(coverage_map.get("eligible_key_rows") or 0)
        eligible_null_key_rows = int(coverage_map.get("eligible_null_key_rows") or 0)
        _emit_progress(
            phase="address archive resolve",
            unit="phase",
            total=5,
            done=1,
            pct=20,
            message="counted staged canonical addresses",
        )
        raw_reason_buckets = (await session.execute(text(reason_sql))).scalar() or {}
        reason_buckets_by_reason = (
            json.loads(raw_reason_buckets) if isinstance(raw_reason_buckets, str) else dict(raw_reason_buckets)
        )
        reason_buckets_by_reason = {
            str(key): int(metric_value or 0) for key, metric_value in reason_buckets_by_reason.items()
        }
        reason_buckets_by_reason.update(
            {str(key): int(metric_value or 0) for key, metric_value in alias_stats_by_kind.items()}
        )
        reason_buckets_by_reason.update(
            {
                "canonical_materializer_rust": int(rust_materialized),
                "canonical_materializer_sql": int(not rust_materialized),
                "canonical_materialized_key_rows": keyed_rows,
            }
        )
        dedup_table = await address_archive_native.materialize_dedup_table(session, dedup_cte)
        distinct_keys = int((await session.execute(text(f"SELECT count(*) FROM {dedup_table};"))).scalar() or 0)
        _emit_progress(
            phase="address archive resolve",
            unit="phase",
            total=5,
            done=2,
            pct=40,
            message="classified canonical address keys",
        )

        batch_collision = (
            await session.execute(
                text(f"""
                SELECT address_key,
                       min(identity_key) AS first_identity_key,
                       max(identity_key) AS second_identity_key,
                       count(DISTINCT identity_key) AS identity_count
                  FROM {keyed_table}
                 WHERE address_key IS NOT NULL AND identity_key IS NOT NULL
                 GROUP BY address_key
                HAVING count(DISTINCT identity_key) > 1
                 LIMIT 1;
            """)
            )
        ).first()
        if batch_collision:
            _emit_progress(
                status="failed",
                phase="address archive resolve",
                unit="phase",
                total=5,
                done=3,
                pct=60,
                message="canonical address key collision",
            )
            raise RuntimeError(
                "Canonical address key collision: "
                f"address_key={batch_collision.address_key} "
                f"incoming={batch_collision.first_identity_key!r} "
                f"existing={batch_collision.second_identity_key!r}"
            )

        collision = (
            await session.execute(
                text(f"""
                SELECT s.address_key, s.identity_key, c.identity_key AS existing_identity_key
                FROM (
                    SELECT DISTINCT address_key, identity_key
                    FROM {keyed_table}
                    WHERE address_key IS NOT NULL AND identity_key IS NOT NULL
                ) s
                JOIN {archive} c USING (address_key)
                WHERE c.identity_key IS DISTINCT FROM s.identity_key
                LIMIT 1;
            """)
            )
        ).first()
        if collision:
            _emit_progress(
                status="failed",
                phase="address archive resolve",
                unit="phase",
                total=5,
                done=3,
                pct=60,
                message="canonical address key collision",
            )
            raise RuntimeError(
                "Canonical address key collision: "
                f"address_key={collision.address_key} "
                f"incoming={collision.identity_key!r} existing={collision.existing_identity_key!r}"
            )
        _emit_progress(
            phase="address archive resolve",
            unit="phase",
            total=5,
            done=3,
            pct=60,
            message="checked canonical address collisions",
        )

        if cancel_check:
            await cancel_check()

        formatted_table = (
            await address_archive_native.prepare_formatted_archive_table(
                session,
                archive=archive,
                dedup_table=dedup_table,
                source_bit=source_bit,
                priority=priority,
                cancel_check=cancel_check,
            )
            if rust_materialized
            else None
        )
        insert_fmt_join, insert_fmt_expr = address_archive_native.insert_archive_formatted_expr(
            formatted_table, formatted_renderer
        )
        update_fmt_join, update_fmt_expr = address_archive_native.update_archive_formatted_expr(
            formatted_table, formatted_renderer
        )
        inserted = int(
            (
                await session.execute(
                    text(f"""
                WITH inserted AS (
                    INSERT INTO {archive} AS target (
                        address_key, identity_key, identity_version, precision, premise_key,
                        line1_norm, unit_norm, city_norm, state_code, zip5, zip4,
                        country_code, first_line, second_line, city_name, state_name,
                        postal_code, formatted_address, formatted_address_version,
                        formatted_address_source, source_bits, strict_source_bits,
                        display_priority
                    )
                    SELECT
                        d.address_key, d.identity_key, {CURRENT_ADDRESS_IDENTITY_VERSION},
                        CASE WHEN split_part(d.identity_key, '|', 8) = 'city_zip'
                             THEN 'city_zip' ELSE 'street' END,
                        d.premise_key, d.line1_norm, COALESCE(d.unit_norm, ''),
                        d.city_norm, d.state_code, d.zip5, d.zip4, d.country_code,
                        d.first_line, d.second_line, d.city_name, d.state_name, d.postal_code,
                        {insert_fmt_expr},
                        :formatted_address_version, :formatted_address_source, :source_bit,
                        CASE WHEN strict.address_key IS NOT NULL THEN :source_bit ELSE 0 END,
                        :priority
                    FROM {dedup_table} AS d
                    {insert_fmt_join}
                    LEFT JOIN address_strict_source_observations AS strict
                      ON strict.address_key = d.address_key AND strict.identity_key = d.identity_key
                    WHERE NOT EXISTS (
                        SELECT 1 FROM {archive} AS existing WHERE existing.address_key = d.address_key
                    )
                    ON CONFLICT (address_key) DO NOTHING
                    RETURNING 1
                )
                SELECT count(*) FROM inserted;
            """),
                    {
                        "source_bit": source_bit,
                        "priority": priority,
                        "formatted_address_version": ADDRESS_FORMAT_VERSION,
                        "formatted_address_source": ADDRESS_FORMAT_SOURCE,
                    },
                )
            ).scalar()
            or 0
        )
        _emit_progress(
            phase="address archive resolve",
            unit="phase",
            total=5,
            done=4,
            pct=80,
            message="inserted new canonical addresses",
        )

        if cancel_check:
            await cancel_check()

        provenance_updates = int(
            (
                await session.execute(
                    text(f"""
                WITH updated AS (
                    UPDATE {archive} c
                       SET source_bits = c.source_bits | :source_bit,
                           last_seen_at = now(),
                           display_priority = CASE WHEN :priority < c.display_priority THEN :priority ELSE c.display_priority END,
                           first_line = CASE WHEN :priority < c.display_priority THEN d.first_line ELSE c.first_line END,
                           second_line = CASE WHEN :priority < c.display_priority THEN d.second_line ELSE c.second_line END,
                           city_name = CASE WHEN :priority < c.display_priority THEN d.city_name ELSE c.city_name END,
                           state_name = CASE WHEN :priority < c.display_priority THEN d.state_name ELSE c.state_name END,
                           postal_code = CASE WHEN :priority < c.display_priority THEN d.postal_code ELSE c.postal_code END,
                           formatted_address = {update_fmt_expr},
                           formatted_address_version = :formatted_address_version,
                           formatted_address_source = :formatted_address_source
                      FROM {dedup_table} AS d
                      {update_fmt_join}
                     WHERE c.address_key = d.address_key
                       AND (c.source_bits & :source_bit = 0 OR :priority < c.display_priority)
                    RETURNING 1
                )
                SELECT count(*) FROM updated;
            """),
                    {
                        "source_bit": source_bit,
                        "priority": priority,
                        "formatted_address_version": ADDRESS_FORMAT_VERSION,
                        "formatted_address_source": ADDRESS_FORMAT_SOURCE,
                    },
                )
            ).scalar()
            or 0
        )
        strict_source_updates = int(
            (
                await session.execute(
                    text(
                        f"""
                        WITH updated AS (
                            UPDATE {archive} AS archived
                               SET source_bits = archived.source_bits | :source_bit,
                                   strict_source_bits =
                                       archived.strict_source_bits | :source_bit,
                                   last_seen_at = now()
                              FROM address_strict_source_observations AS strict
                             WHERE archived.address_key = strict.address_key
                               AND archived.identity_key = strict.identity_key
                               AND (
                                    (archived.source_bits & :source_bit) = 0
                                    OR (archived.strict_source_bits & :source_bit) = 0
                               )
                            RETURNING 1
                        )
                        SELECT count(*) FROM updated;
                        """
                    ),
                    {"source_bit": source_bit},
                )
            ).scalar()
            or 0
        )
        alias_stats_by_kind["strict_source_updates"] = strict_source_updates
        reason_buckets_by_reason["strict_source_updates"] = strict_source_updates
        gate_sample_limit = max(0, min(int(gate_sample_limit or 0), 100))
        if gate_sample_limit:
            sample_rows_result = await session.execute(
                text(f"""
                SELECT
                    address_key::text AS address_key,
                    source_bits,
                    precision,
                    first_line,
                    second_line,
                    city_name,
                    state_name,
                    postal_code,
                    line1_norm,
                    unit_norm,
                    zip5,
                    last_seen_at::text AS last_seen_at
                FROM {archive}
                WHERE (source_bits & :source_bit) <> 0
                  AND source_bits <> :source_bit
                ORDER BY last_seen_at DESC, address_key
                LIMIT :limit;
            """),
                {"source_bit": source_bit, "limit": gate_sample_limit},
            )
            gate_sample_rows = [dict(archive_row._mapping) for archive_row in sample_rows_result]
        else:
            gate_sample_rows = []
        gate_violations = _resolve_gate_violations(
            staged=staged,
            distinct_keys=distinct_keys,
            inserted=inserted,
            eligible_null_key_rows=eligible_null_key_rows,
        )
        if gate_violations:
            _emit_progress(
                status="warning",
                phase="address gate validation",
                unit="gate",
                total=len(gate_violations),
                done=0,
                pct=0,
                message="canonical address gate warnings",
                sample_count=len(gate_sample_rows),
                violations=list(gate_violations),
            )
        else:
            _emit_progress(
                phase="address gate validation",
                unit="gate",
                total=1,
                done=1,
                pct=100,
                message="canonical address gate passed",
                sample_count=len(gate_sample_rows),
            )
        _emit_progress(
            phase="address archive resolve",
            unit="phase",
            total=5,
            done=5,
            pct=100,
            message="canonical address archive resolved",
        )

    return ResolveStats(
        staged=staged,
        distinct_keys=distinct_keys,
        inserted=inserted,
        provenance_updates=provenance_updates,
        null_key_rows=null_key_rows,
        eligible_key_rows=eligible_key_rows,
        eligible_null_key_rows=eligible_null_key_rows,
        reason_buckets=reason_buckets_by_reason,
        gate_violations=gate_violations,
        gate_sample_rows=gate_sample_rows,
        elapsed_seconds=round(time.monotonic() - started, 3),
    )


async def migrate_legacy_archive_to_v2(
    *,
    schema: str | None = None,
    legacy_table: str = "address_archive",
    archive_table: str | None = None,
    work_mem: str = "512MB",
    timeout: str = "30min",
    dry_run: bool = False,
    sample_limit: int = 20,
    cancel_check: Callable[[], Awaitable[None]] | None = None,
) -> ArchiveV2MigrationStats:
    """Copy legacy checksum archive rows into the canonical v2 archive.

    The migration is deliberately set-based and idempotent. Checksum bridge rows
    are rebuilt from the legacy source in one transaction so checksum fan-out can
    never leak into `address_checksum_map`.
    """
    started = time.monotonic()
    schema = schema or _schema_name()
    archive_table = archive_table or archive_table_name()
    qschema = _quote_ident(schema)
    formatted_renderer = f"{qschema}.{ADDRESS_FORMAT_FUNCTION}"
    geo_source_type = f"{qschema}.{_quote_ident('address_archive_geo_source')}"
    legacy = _qtable(schema, legacy_table)
    archive = _qtable(schema, archive_table)
    checksum_map = _qtable(schema, "address_checksum_map")
    checksum_collision = _qtable(schema, "address_checksum_collision")
    sample_limit = max(0, min(int(sample_limit or 0), 100))
    keyed_table = _quote_ident("address_archive_v2_keyed")
    keyed_temp_table = f"pg_temp.{keyed_table}"
    raw_table = _quote_ident("address_archive_v2_raw")
    raw_temp_table = f"pg_temp.{raw_table}"
    valid_source = f"""
        SELECT *
        FROM {keyed_table}
        WHERE address_key IS NOT NULL AND identity_key IS NOT NULL
    """
    ranked_cte = f"""
        SELECT *
        FROM (
            SELECT
                valid.*,
                row_number() OVER (
                    PARTITION BY address_key
                    ORDER BY
                        (place_id IS NOT NULL) DESC,
                        date_added DESC NULLS LAST,
                        checksum
                ) AS rn
            FROM ({valid_source}) valid
        ) ranked
        WHERE rn = 1
    """

    async with db.transaction() as session:
        await session.execute(
            text("SELECT pg_advisory_xact_lock(hashtext(:lock_key));"),
            {"lock_key": _archive_lock_key(schema, archive_table, "migrate")},
        )
        await session.execute(text(f"SET LOCAL work_mem = '{_setting_value(work_mem)}';"))
        await session.execute(text(f"SET LOCAL statement_timeout = '{_setting_value(timeout)}';"))

        if cancel_check:
            await cancel_check()

        await session.execute(text(f"DROP TABLE IF EXISTS {keyed_temp_table};"))
        await session.execute(text(f"DROP TABLE IF EXISTS {raw_temp_table};"))
        await session.execute(
            text(f"""
            CREATE TEMP TABLE {raw_table} ON COMMIT DROP AS
            SELECT
                row_number() OVER (ORDER BY checksum, ctid) AS rn,
                checksum,
                first_line,
                second_line,
                city_name,
                state_name,
                postal_code,
                country_code,
                telephone_number,
                fax_number,
                formatted_address,
                lat,
                long,
                date_added,
                place_id
            FROM {legacy};
        """)
        )
        await session.execute(text(f"CREATE INDEX ON {raw_table} (rn);"))
        await session.execute(
            text(f"""
            CREATE TEMP TABLE {keyed_table} (
                checksum bigint,
                address_key uuid,
                identity_key text,
                premise_key uuid,
                line1_norm text,
                unit_norm text,
                city_norm text,
                state_code text,
                zip5 text,
                zip4 text,
                country_code text,
                first_line text,
                second_line text,
                city_name text,
                state_name text,
                postal_code text,
                telephone_number text,
                fax_number text,
                formatted_address text,
                lat numeric,
                long numeric,
                place_id text,
                geo_source text,
                date_added date
            ) ON COMMIT DROP;
        """)
        )
        legacy_rows = int((await session.execute(text(f"SELECT count(*) FROM {raw_table};"))).scalar() or 0)
        batch_size = int(os.getenv("HLTHPRT_ADDRESS_ARCHIVE_MIGRATE_BATCH_ROWS", "25000") or 25000)
        batch_size = max(1000, min(batch_size, 100000))
        last_rn = 0
        materialized = 0
        insert_sql = text(f"""
            INSERT INTO {keyed_table} (
                checksum, address_key, identity_key, premise_key, line1_norm,
                unit_norm, city_norm, state_code, zip5, zip4, country_code,
                first_line, second_line, city_name, state_name, postal_code,
                telephone_number, fax_number, formatted_address, lat, long,
                place_id, geo_source, date_added
            )
            VALUES (
                :checksum, :address_key, :identity_key, :premise_key, :line1_norm,
                :unit_norm, :city_norm, :state_code, :zip5, :zip4, :country_code,
                :first_line, :second_line, :city_name, :state_name, :postal_code,
                :telephone_number, :fax_number, :formatted_address, :lat, :long,
                :place_id, :geo_source, :date_added
            );
        """)
        while True:
            if cancel_check:
                await cancel_check()
            raw_rows = (
                await session.execute(
                    text(f"""
                    SELECT *
                    FROM {raw_table}
                    WHERE rn > :last_rn
                    ORDER BY rn
                    LIMIT :limit;
                """),
                    {"last_rn": last_rn, "limit": batch_size},
                )
            ).all()
            if not raw_rows:
                break
            from process.ext import address_fast

            migration_mappings = [archive_row._mapping for archive_row in raw_rows]
            canonical_entries = await asyncio.to_thread(
                address_fast.canonicalize_batch,
                [
                    (
                        mapping.get("first_line"),
                        mapping.get("second_line"),
                        mapping.get("city_name"),
                        mapping.get("state_name"),
                        mapping.get("postal_code"),
                        mapping.get("country_code") or "US",
                    )
                    for mapping in migration_mappings
                ],
            )
            keyed_rows: list[dict[str, Any]] = []
            for migration_payload, canonical in zip(migration_mappings, canonical_entries, strict=True):
                first_line = migration_payload.get("first_line")
                second_line = migration_payload.get("second_line")
                city_name = migration_payload.get("city_name")
                state_name = migration_payload.get("state_name")
                postal_code = migration_payload.get("postal_code")
                keyed_rows.append(
                    {
                        "checksum": migration_payload.get("checksum"),
                        "address_key": canonical["address_key"],
                        "identity_key": canonical["identity_key"],
                        "premise_key": canonical["premise_key"],
                        "line1_norm": canonical["line1_norm"],
                        "unit_norm": canonical["unit_norm"],
                        "city_norm": canonical["city_norm"],
                        "state_code": _clamp_text(canonical["state_code"], 32),
                        "zip5": canonical["zip5"],
                        "zip4": canonical["zip4"],
                        "country_code": canonical["country_code"],
                        "first_line": str(first_line).strip()
                        if first_line is not None and str(first_line).strip()
                        else None,
                        "second_line": str(second_line).strip()
                        if second_line is not None and str(second_line).strip()
                        else None,
                        "city_name": str(city_name).strip()
                        if city_name is not None and str(city_name).strip()
                        else None,
                        "state_name": str(state_name).strip()
                        if state_name is not None and str(state_name).strip()
                        else None,
                        "postal_code": str(postal_code).strip()
                        if postal_code is not None and str(postal_code).strip()
                        else None,
                        "telephone_number": str(migration_payload.get("telephone_number")).strip()
                        if migration_payload.get("telephone_number") is not None
                        and str(migration_payload.get("telephone_number")).strip()
                        else None,
                        "fax_number": str(migration_payload.get("fax_number")).strip()
                        if migration_payload.get("fax_number") is not None
                        and str(migration_payload.get("fax_number")).strip()
                        else None,
                        "formatted_address": str(migration_payload.get("formatted_address")).strip()
                        if migration_payload.get("formatted_address") is not None
                        and str(migration_payload.get("formatted_address")).strip()
                        else None,
                        "lat": migration_payload.get("lat"),
                        "long": migration_payload.get("long"),
                        "place_id": str(migration_payload.get("place_id")).strip()
                        if migration_payload.get("place_id") is not None
                        and str(migration_payload.get("place_id")).strip()
                        else None,
                        "geo_source": "google"
                        if migration_payload.get("place_id") is not None
                        and str(migration_payload.get("place_id")).strip()
                        else None,
                        "date_added": migration_payload.get("date_added"),
                    }
                )
            await session.execute(insert_sql, keyed_rows)
            last_rn = int(raw_rows[-1]._mapping["rn"])
            materialized += len(raw_rows)
            _emit_progress(
                phase="address archive v2 migration",
                unit="row",
                total=legacy_rows,
                done=materialized,
                pct=(materialized / legacy_rows) * 25.0 if legacy_rows else 25,
                message="materialized legacy archive keys",
            )
        await session.execute(text(f"ANALYZE {keyed_table};"))

        keyable_rows = int((await session.execute(text(f"SELECT count(*) FROM ({valid_source}) valid;"))).scalar() or 0)
        non_keyable_rows = legacy_rows - keyable_rows
        legacy_geocoded_keys = int(
            (
                await session.execute(
                    text(f"""
                SELECT count(DISTINCT address_key)
                FROM ({valid_source}) valid
                WHERE lat IS NOT NULL AND long IS NOT NULL;
            """)
                )
            ).scalar()
            or 0
        )
        _emit_progress(
            phase="address archive v2 migration",
            unit="phase",
            total=4,
            done=1,
            pct=25,
            message="classified legacy archive rows",
        )

        upserted_rows = inserted_rows = updated_rows = 0
        checksum_map_rows = checksum_collision_rows = checksum_collision_checksums = 0
        if not dry_run:
            if cancel_check:
                await cancel_check()
            upsert_result = await session.execute(
                text(f"""
                WITH ranked AS ({ranked_cte}),
                upserted AS (
                    INSERT INTO {archive} AS target (
                        address_key, identity_key, identity_version, precision, premise_key,
                        line1_norm, unit_norm, city_norm, state_code, zip5, zip4,
                        country_code, first_line, second_line, city_name, state_name,
                        postal_code, telephone_number, fax_number, formatted_address,
                        formatted_address_version, formatted_address_source,
                        lat, long, place_id, geo_source, geocode_source, geocode_quality,
                        geocoded_at, source_bits, strict_source_bits,
                        display_priority, date_added
                    )
                    SELECT
                        address_key,
                        identity_key,
                        {CURRENT_ADDRESS_IDENTITY_VERSION},
                        CASE WHEN split_part(identity_key, '|', 8) = 'city_zip'
                             THEN 'city_zip' ELSE 'street' END,
                        premise_key,
                        line1_norm,
                        COALESCE(unit_norm, ''),
                        city_norm,
                        state_code,
                        zip5,
                        zip4,
                        country_code,
                        first_line,
                        second_line,
                        city_name,
                        state_name,
                        postal_code,
                        telephone_number,
                        fax_number,
                        {formatted_renderer}(
                            first_line,
                            second_line,
                            city_name,
                            state_name,
                            postal_code,
                            country_code
                        ),
                        :formatted_address_version,
                        :formatted_address_source,
                        lat,
                        long,
                        place_id,
                        NULLIF(geo_source, '')::{geo_source_type},
                        CASE WHEN lat IS NOT NULL AND long IS NOT NULL THEN 'archive_backfill' ELSE NULL END,
                        CASE WHEN lat IS NOT NULL AND long IS NOT NULL THEN 'legacy_archive' ELSE NULL END,
                        CASE WHEN lat IS NOT NULL AND long IS NOT NULL THEN now() ELSE NULL END,
                        1,
                        1,
                        0,
                        date_added
                    FROM ranked
                    ON CONFLICT (address_key) DO UPDATE SET
                        source_bits = target.source_bits | 1,
                        strict_source_bits = target.strict_source_bits | 1,
                        last_seen_at = now(),
                        display_priority = LEAST(target.display_priority, 0),
                        first_line = CASE
                            WHEN (target.place_id IS NULL AND EXCLUDED.place_id IS NOT NULL)
                              OR (
                                  (target.place_id IS NULL) = (EXCLUDED.place_id IS NULL)
                                  AND COALESCE(EXCLUDED.date_added, DATE '0001-01-01') > COALESCE(target.date_added, DATE '0001-01-01')
                              )
                            THEN EXCLUDED.first_line ELSE COALESCE(target.first_line, EXCLUDED.first_line) END,
                        second_line = CASE
                            WHEN (target.place_id IS NULL AND EXCLUDED.place_id IS NOT NULL)
                              OR (
                                  (target.place_id IS NULL) = (EXCLUDED.place_id IS NULL)
                                  AND COALESCE(EXCLUDED.date_added, DATE '0001-01-01') > COALESCE(target.date_added, DATE '0001-01-01')
                              )
                            THEN EXCLUDED.second_line ELSE COALESCE(target.second_line, EXCLUDED.second_line) END,
                        city_name = CASE
                            WHEN (target.place_id IS NULL AND EXCLUDED.place_id IS NOT NULL)
                              OR (
                                  (target.place_id IS NULL) = (EXCLUDED.place_id IS NULL)
                                  AND COALESCE(EXCLUDED.date_added, DATE '0001-01-01') > COALESCE(target.date_added, DATE '0001-01-01')
                              )
                            THEN EXCLUDED.city_name ELSE COALESCE(target.city_name, EXCLUDED.city_name) END,
                        state_name = CASE
                            WHEN (target.place_id IS NULL AND EXCLUDED.place_id IS NOT NULL)
                              OR (
                                  (target.place_id IS NULL) = (EXCLUDED.place_id IS NULL)
                                  AND COALESCE(EXCLUDED.date_added, DATE '0001-01-01') > COALESCE(target.date_added, DATE '0001-01-01')
                              )
                            THEN EXCLUDED.state_name ELSE COALESCE(target.state_name, EXCLUDED.state_name) END,
                        postal_code = CASE
                            WHEN (target.place_id IS NULL AND EXCLUDED.place_id IS NOT NULL)
                              OR (
                                  (target.place_id IS NULL) = (EXCLUDED.place_id IS NULL)
                                  AND COALESCE(EXCLUDED.date_added, DATE '0001-01-01') > COALESCE(target.date_added, DATE '0001-01-01')
                              )
                            THEN EXCLUDED.postal_code ELSE COALESCE(target.postal_code, EXCLUDED.postal_code) END,
                        telephone_number = COALESCE(target.telephone_number, EXCLUDED.telephone_number),
                        fax_number = COALESCE(target.fax_number, EXCLUDED.fax_number),
                        formatted_address = CASE
                            WHEN (target.place_id IS NULL AND EXCLUDED.place_id IS NOT NULL)
                              OR (
                                  (target.place_id IS NULL) = (EXCLUDED.place_id IS NULL)
                                  AND COALESCE(EXCLUDED.date_added, DATE '0001-01-01') > COALESCE(target.date_added, DATE '0001-01-01')
                              )
                            THEN EXCLUDED.formatted_address ELSE COALESCE(target.formatted_address, EXCLUDED.formatted_address) END,
                        lat = CASE
                            WHEN (target.place_id IS NULL AND EXCLUDED.place_id IS NOT NULL)
                              OR (
                                  (target.place_id IS NULL) = (EXCLUDED.place_id IS NULL)
                                  AND COALESCE(EXCLUDED.date_added, DATE '0001-01-01') > COALESCE(target.date_added, DATE '0001-01-01')
                              )
                            THEN EXCLUDED.lat ELSE COALESCE(target.lat, EXCLUDED.lat) END,
                        long = CASE
                            WHEN (target.place_id IS NULL AND EXCLUDED.place_id IS NOT NULL)
                              OR (
                                  (target.place_id IS NULL) = (EXCLUDED.place_id IS NULL)
                                  AND COALESCE(EXCLUDED.date_added, DATE '0001-01-01') > COALESCE(target.date_added, DATE '0001-01-01')
                              )
                            THEN EXCLUDED.long ELSE COALESCE(target.long, EXCLUDED.long) END,
                        place_id = CASE
                            WHEN (target.place_id IS NULL AND EXCLUDED.place_id IS NOT NULL)
                              OR (
                                  (target.place_id IS NULL) = (EXCLUDED.place_id IS NULL)
                                  AND COALESCE(EXCLUDED.date_added, DATE '0001-01-01') > COALESCE(target.date_added, DATE '0001-01-01')
                              )
                            THEN EXCLUDED.place_id ELSE COALESCE(target.place_id, EXCLUDED.place_id) END,
                        geo_source = CASE
                            WHEN (target.place_id IS NULL AND EXCLUDED.place_id IS NOT NULL)
                              OR (
                                  (target.place_id IS NULL) = (EXCLUDED.place_id IS NULL)
                                  AND COALESCE(EXCLUDED.date_added, DATE '0001-01-01') > COALESCE(target.date_added, DATE '0001-01-01')
                              )
                            THEN EXCLUDED.geo_source ELSE COALESCE(target.geo_source, EXCLUDED.geo_source) END,
                        geocode_source = COALESCE(target.geocode_source, EXCLUDED.geocode_source),
                        geocode_quality = COALESCE(target.geocode_quality, EXCLUDED.geocode_quality),
                        geocoded_at = COALESCE(target.geocoded_at, EXCLUDED.geocoded_at),
                        date_added = NULLIF(GREATEST(COALESCE(target.date_added, DATE '0001-01-01'), COALESCE(EXCLUDED.date_added, DATE '0001-01-01')), DATE '0001-01-01')
                    RETURNING (xmax = 0) AS inserted
                )
                SELECT
                    count(*)::bigint AS upserted_rows,
                    count(*) FILTER (WHERE inserted)::bigint AS inserted_rows,
                    count(*) FILTER (WHERE NOT inserted)::bigint AS updated_rows
                FROM upserted;
            """),
                {
                    "formatted_address_version": ADDRESS_FORMAT_VERSION,
                    "formatted_address_source": ADDRESS_FORMAT_SOURCE,
                },
            )
            upsert_row = upsert_result.first()
            if upsert_row:
                upserted_rows = int(upsert_row.upserted_rows or 0)
                inserted_rows = int(upsert_row.inserted_rows or 0)
                updated_rows = int(upsert_row.updated_rows or 0)
            await session.execute(
                text(
                    f"""
                    WITH ranked AS ({ranked_cte})
                    UPDATE {archive} AS target
                       SET formatted_address = {formatted_renderer}(
                               target.first_line,
                               target.second_line,
                               target.city_name,
                               target.state_name,
                               target.postal_code,
                               target.country_code
                           ),
                           formatted_address_version = :formatted_address_version,
                           formatted_address_source = :formatted_address_source
                      FROM ranked
                     WHERE target.address_key = ranked.address_key
                       AND ROW(
                               target.formatted_address,
                               target.formatted_address_version,
                               target.formatted_address_source
                           ) IS DISTINCT FROM ROW(
                               {formatted_renderer}(
                                   target.first_line,
                                   target.second_line,
                                   target.city_name,
                                   target.state_name,
                                   target.postal_code,
                                   target.country_code
                               ),
                               :formatted_address_version,
                               :formatted_address_source
                           );
                    """
                ),
                {
                    "formatted_address_version": ADDRESS_FORMAT_VERSION,
                    "formatted_address_source": ADDRESS_FORMAT_SOURCE,
                },
            )
            _emit_progress(
                phase="address archive v2 migration",
                unit="phase",
                total=4,
                done=2,
                pct=50,
                message="copied legacy archive rows",
            )

            if cancel_check:
                await cancel_check()
            await session.execute(text(f"TRUNCATE TABLE {checksum_map}, {checksum_collision};"))
            await session.execute(
                text(f"""
                WITH valid AS ({valid_source}),
                counted AS (
                    SELECT checksum, count(DISTINCT address_key) AS address_keys
                    FROM valid
                    WHERE checksum IS NOT NULL
                    GROUP BY checksum
                )
                INSERT INTO {checksum_map} (checksum, address_key)
                SELECT DISTINCT valid.checksum, valid.address_key
                FROM valid
                JOIN counted USING (checksum)
                WHERE counted.address_keys = 1;
            """)
            )
            await session.execute(
                text(f"""
                WITH valid AS ({valid_source}),
                counted AS (
                    SELECT checksum, count(DISTINCT address_key) AS address_keys
                    FROM valid
                    WHERE checksum IS NOT NULL
                    GROUP BY checksum
                )
                INSERT INTO {checksum_collision} (checksum, address_key)
                SELECT DISTINCT valid.checksum, valid.address_key
                FROM valid
                JOIN counted USING (checksum)
                WHERE counted.address_keys > 1;
            """)
            )
            _emit_progress(
                phase="address archive v2 migration",
                unit="phase",
                total=4,
                done=3,
                pct=75,
                message="rebuilt checksum bridge",
            )

        represented_missing_keys = int(
            (
                await session.execute(
                    text(f"""
                WITH legacy_keys AS (
                    SELECT DISTINCT address_key FROM ({valid_source}) valid
                )
                SELECT count(*) FROM legacy_keys
                WHERE NOT EXISTS (
                    SELECT 1 FROM {archive} v2 WHERE v2.address_key = legacy_keys.address_key
                );
            """)
                )
            ).scalar()
            or 0
        )
        geocoded_missing_keys = int(
            (
                await session.execute(
                    text(f"""
                WITH legacy_keys AS (
                    SELECT DISTINCT address_key
                    FROM ({valid_source}) valid
                    WHERE lat IS NOT NULL AND long IS NOT NULL
                )
                SELECT count(*) FROM legacy_keys
                WHERE NOT EXISTS (
                    SELECT 1
                    FROM {archive} v2
                    WHERE v2.address_key = legacy_keys.address_key
                      AND v2.lat IS NOT NULL
                      AND v2.long IS NOT NULL
                );
            """)
                )
            ).scalar()
            or 0
        )
        checksum_map_rows = int((await session.execute(text(f"SELECT count(*) FROM {checksum_map};"))).scalar() or 0)
        checksum_collision_rows = int(
            (await session.execute(text(f"SELECT count(*) FROM {checksum_collision};"))).scalar() or 0
        )
        checksum_collision_checksums = int(
            (await session.execute(text(f"SELECT count(DISTINCT checksum) FROM {checksum_collision};"))).scalar() or 0
        )

        if sample_limit:
            sample_result = await session.execute(
                text(f"""
                SELECT
                    address_key::text AS address_key,
                    source_bits,
                    first_line,
                    second_line,
                    city_name,
                    state_name,
                    postal_code,
                    formatted_address,
                    lat,
                    long,
                    place_id,
                    date_added::text AS date_added
                FROM {archive}
                WHERE source_bits & 1 <> 0
                ORDER BY (place_id IS NOT NULL) DESC, date_added DESC NULLS LAST, address_key
                LIMIT :limit;
            """),
                {"limit": sample_limit},
            )
            sample_rows = [dict(archive_row._mapping) for archive_row in sample_result]
        else:
            sample_rows = []

        _emit_progress(
            phase="address archive v2 migration",
            unit="phase",
            total=4,
            done=4,
            pct=100,
            message="verified legacy archive migration",
        )

    return ArchiveV2MigrationStats(
        legacy_rows=legacy_rows,
        keyable_rows=keyable_rows,
        non_keyable_rows=non_keyable_rows,
        upserted_rows=upserted_rows,
        inserted_rows=inserted_rows,
        updated_rows=updated_rows,
        checksum_map_rows=checksum_map_rows,
        checksum_collision_rows=checksum_collision_rows,
        checksum_collision_checksums=checksum_collision_checksums,
        represented_missing_keys=represented_missing_keys,
        legacy_geocoded_keys=legacy_geocoded_keys,
        geocoded_missing_keys=geocoded_missing_keys,
        runtime_seconds=round(time.monotonic() - started, 3),
        dry_run=dry_run,
        sample_rows=sample_rows,
    )


@dataclass(frozen=True)
class ArchiveSwapOptions:
    schema: str | None = None
    current_table: str = "address_archive"
    archive_table: str = "address_archive_v2"
    backup_table: str = "address_archive_legacy"
    checksum_map_table: str = "address_checksum_map"
    checksum_collision_table: str = "address_checksum_collision"
    allow_replace_backup: bool = False
    dry_run: bool = False
    timeout: str = "5min"


@dataclass(frozen=True)
class _ArchiveSwapTables:
    schema: str
    current: str
    archive: str
    backup: str
    checksum_map: str
    checksum_collision: str


@dataclass(frozen=True)
class _ArchiveSwapPreflight:
    legacy_fingerprint: dict[str, Any]
    legacy_rows: int
    archive_rows: int
    checksum_map_rows: int
    checksum_collision_rows: int
    missing_map_targets: int
    backup_exists: bool


def _archive_swap_options(
    options: ArchiveSwapOptions | None,
    option_overrides: dict[str, Any],
) -> ArchiveSwapOptions:
    if options is not None and option_overrides:
        raise TypeError("archive swap options and keyword overrides are mutually exclusive")
    return options or ArchiveSwapOptions(**option_overrides)


def _archive_swap_tables(options: ArchiveSwapOptions) -> _ArchiveSwapTables:
    schema = options.schema or _schema_name()
    return _ArchiveSwapTables(
        schema=schema,
        current=_qtable(schema, options.current_table),
        archive=_qtable(schema, options.archive_table),
        backup=_qtable(schema, options.backup_table),
        checksum_map=_qtable(schema, options.checksum_map_table),
        checksum_collision=_qtable(schema, options.checksum_collision_table),
    )


async def _has_archive_swap_backup(
    session: Any,
    options: ArchiveSwapOptions,
    tables: _ArchiveSwapTables,
) -> bool:
    required_table_list = (
        options.current_table,
        options.archive_table,
        options.checksum_map_table,
        options.checksum_collision_table,
    )
    for table_name in required_table_list:
        if not await _has_session_table(session, tables.schema, table_name):
            raise RuntimeError(f"required table is missing: {tables.schema}.{table_name}")
    if await _has_session_table_column(session, tables.schema, options.current_table, "address_key"):
        raise RuntimeError(f"{tables.schema}.{options.current_table} already appears to be canonical")
    if not await _has_session_table_column(session, tables.schema, options.current_table, "checksum"):
        raise RuntimeError(f"{tables.schema}.{options.current_table} is not the legacy checksum archive")
    if not await _has_session_table_column(session, tables.schema, options.archive_table, "address_key"):
        raise RuntimeError(f"{tables.schema}.{options.archive_table} is not the canonical archive")
    backup_exists = await _has_session_table(
        session,
        tables.schema,
        options.backup_table,
    )
    if backup_exists and not options.allow_replace_backup:
        raise RuntimeError(f"backup table already exists: {tables.schema}.{options.backup_table}")
    return backup_exists


async def _archive_swap_preflight(
    session: Any,
    options: ArchiveSwapOptions,
    tables: _ArchiveSwapTables,
) -> _ArchiveSwapPreflight:
    backup_exists = await _has_archive_swap_backup(
        session,
        options,
        tables,
    )
    legacy_fingerprint = await _legacy_archive_fingerprint(session, tables.current)
    archive_rows = int((await session.execute(text(f"SELECT count(*) FROM {tables.archive};"))).scalar() or 0)
    checksum_map_rows = int((await session.execute(text(f"SELECT count(*) FROM {tables.checksum_map};"))).scalar() or 0)
    checksum_collision_rows = int(
        (await session.execute(text(f"SELECT count(*) FROM {tables.checksum_collision};"))).scalar() or 0
    )
    missing_map_targets = int(
        (
            await session.execute(
                text(
                    f"""
                    SELECT count(*)
                      FROM {tables.checksum_map} m
                      LEFT JOIN {tables.archive} a ON a.address_key = m.address_key
                     WHERE a.address_key IS NULL;
                    """
                )
            )
        ).scalar()
        or 0
    )
    preflight = _ArchiveSwapPreflight(
        legacy_fingerprint=legacy_fingerprint,
        legacy_rows=int(legacy_fingerprint["rows"] or 0),
        archive_rows=archive_rows,
        checksum_map_rows=checksum_map_rows,
        checksum_collision_rows=checksum_collision_rows,
        missing_map_targets=missing_map_targets,
        backup_exists=backup_exists,
    )
    _require_archive_swap_preflight(options, tables, preflight)
    return preflight


def _require_archive_swap_preflight(
    options: ArchiveSwapOptions,
    tables: _ArchiveSwapTables,
    preflight: _ArchiveSwapPreflight,
) -> None:
    if preflight.legacy_rows <= 0:
        raise RuntimeError(f"{tables.schema}.{options.current_table} is empty")
    if preflight.archive_rows <= 0:
        raise RuntimeError(f"{tables.schema}.{options.archive_table} is empty")
    if preflight.checksum_map_rows <= 0:
        raise RuntimeError(f"{tables.schema}.{options.checksum_map_table} is empty")
    if preflight.missing_map_targets:
        raise RuntimeError(f"checksum bridge has {preflight.missing_map_targets} missing canonical target(s)")


async def _is_archive_swap_applied(
    session: Any,
    options: ArchiveSwapOptions,
    tables: _ArchiveSwapTables,
    preflight: _ArchiveSwapPreflight,
) -> bool:
    if options.dry_run:
        return False
    if preflight.backup_exists and options.allow_replace_backup:
        await session.execute(text(f"DROP TABLE {tables.backup};"))
    await session.execute(text(f"ALTER TABLE {tables.current} RENAME TO {_quote_ident(options.backup_table)};"))
    await session.execute(text(f"ALTER TABLE {tables.archive} RENAME TO {_quote_ident(options.current_table)};"))
    return True


async def _verify_archive_swap(
    session: Any,
    tables: _ArchiveSwapTables,
    preflight: _ArchiveSwapPreflight,
    is_swapped: bool,
) -> tuple[int, int]:
    legacy_table = tables.backup if is_swapped else tables.current
    current_table = tables.current if is_swapped else tables.archive
    after_fingerprint = await _legacy_archive_fingerprint(session, legacy_table)
    current_rows = int((await session.execute(text(f"SELECT count(*) FROM {current_table};"))).scalar() or 0)
    if dict(after_fingerprint) != dict(preflight.legacy_fingerprint):
        raise RuntimeError("legacy archive fingerprint changed during swap")
    if current_rows != preflight.archive_rows:
        raise RuntimeError("canonical archive row count changed during swap")
    return int(after_fingerprint["rows"] or 0), current_rows


async def swap_archive_v2_to_current(
    options: ArchiveSwapOptions | None = None,
    **option_overrides: Any,
) -> ArchiveSwapStats:
    """Atomically rename canonical v2 archive into the current archive name."""
    started = time.monotonic()
    options = _archive_swap_options(options, option_overrides)
    tables = _archive_swap_tables(options)

    async with db.transaction() as session:
        await session.execute(
            text("SELECT pg_advisory_xact_lock(hashtext(:lock_key));"),
            {
                "lock_key": _archive_lock_key(
                    tables.schema,
                    f"{options.archive_table}->{options.current_table}",
                    "swap",
                )
            },
        )
        timeout = _setting_value(options.timeout)
        await session.execute(text(f"SET LOCAL statement_timeout = '{timeout}';"))
        preflight = await _archive_swap_preflight(session, options, tables)
        is_swapped = await _is_archive_swap_applied(
            session,
            options,
            tables,
            preflight,
        )
        legacy_rows_after, current_rows_after = await _verify_archive_swap(
            session,
            tables,
            preflight,
            is_swapped,
        )

    return ArchiveSwapStats(
        current_table=options.current_table,
        archive_table=options.archive_table,
        backup_table=options.backup_table,
        legacy_rows_before=preflight.legacy_rows,
        legacy_rows_after=legacy_rows_after,
        legacy_checksum_min=preflight.legacy_fingerprint["checksum_min"],
        legacy_checksum_max=preflight.legacy_fingerprint["checksum_max"],
        legacy_checksum_sum=(
            str(preflight.legacy_fingerprint["checksum_sum"])
            if preflight.legacy_fingerprint["checksum_sum"] is not None
            else None
        ),
        archive_rows_before=preflight.archive_rows,
        current_rows_after=current_rows_after,
        checksum_map_rows=preflight.checksum_map_rows,
        checksum_collision_rows=preflight.checksum_collision_rows,
        missing_map_targets=preflight.missing_map_targets,
        swapped=is_swapped,
        runtime_seconds=round(time.monotonic() - started, 3),
        dry_run=options.dry_run,
    )


async def _legacy_archive_fingerprint(session: Any, table: str) -> dict[str, Any]:
    row = (
        await session.execute(
            text(
                f"""
                SELECT
                    count(*)::bigint AS rows,
                    min(checksum)::bigint AS checksum_min,
                    max(checksum)::bigint AS checksum_max,
                    sum(checksum::numeric) AS checksum_sum
                FROM {table};
                """
            )
        )
    ).first()
    return (
        dict(row._mapping)
        if row is not None
        else {
            "rows": 0,
            "checksum_min": None,
            "checksum_max": None,
            "checksum_sum": None,
        }
    )


def _repeated_bare_line2_unit_decision(l1: str, l2: str) -> _UnitDecision | None:
    l1_clean = re.sub(r"\s+", " ", l1.strip())
    l2_clean = re.sub(r"\s+", " ", l2.strip())
    if not l1_clean or not l2_clean or not (l1_clean.endswith(f" {l2_clean}") or l1_clean.endswith(f"#{l2_clean}")):
        return None
    bare_value = re.sub(r"[^a-z0-9]", "", fold_address_text(l2_clean))
    if not bare_value:
        return None
    street_text = f" {l1_clean} "
    tail = tail_unit_v7(street_text)
    if not tail:
        return None
    unit = tail[0]
    normalized_bare = strip_unit_leading_zeros(bare_value)
    if not any(
        unit in {f"{prefix}{bare_value}", f"{prefix}{normalized_bare}"} for prefix in PUB28_UNIT_DESIGNATOR_MAP.values()
    ):
        return None
    return _finalize_unit_decision(_strip_duplicate_tail_unit(street_text, unit), unit)
