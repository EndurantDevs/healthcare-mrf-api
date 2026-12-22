# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Shared Socrata paginated CSV acquisition, read-only NPPES capture, and NPI binding."""

from __future__ import annotations

import asyncio
import csv
import hashlib
import io
import logging
import re
from collections import defaultdict
from collections.abc import Awaitable, Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlencode

import aiohttp
import asyncpg

from db.models import db
from process.kentucky_profile_acquisition import _reject_symlinks
from process.massachusetts_profile_acquisition import encoded_json, write_new_json
from process.provider_directory_profile import is_valid_npi

logger = logging.getLogger(__name__)

_HEADERS = {"User-Agent": "Mozilla/5.0 (compatible; HealthPortaPublicProfileImporter/1.0)"}
_TRANSIENT_HTTP_STATUSES = frozenset({408, 429})
_PAGE_FETCH_MAX_ATTEMPTS = 3
_GENERATIONAL_SUFFIXES = frozenset({"jr", "sr", "ii", "iii", "iv", "v"})
_FIRST_NAME_GENERATIONAL_SUFFIXES = frozenset({"jr", "sr", "ii", "iii", "iv"})
_ALLOWED_SUFFIXES = frozenset({"", "md", "do", "phd", "mph", "pa", "pac", "np"} | _GENERATIONAL_SUFFIXES)
_AMBIGUOUS_DEGREE_TOKENS = frozenset({"do", "ms", "pa", "np"})
_UNAMBIGUOUS_DEGREE_TOKENS = frozenset({"md", "mbbs", "mbbch", "phd", "mph", "mba", "pac"})
_STATE_CODE_RE = re.compile(r"[A-Z]{2}")
_SCHEMA_NAME_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_HTML_DOCUMENT_PREFIXES = (b"<!doctype", b"<html", b"<head", b"<body")
_NAME_COMMA_TOKEN_RE = re.compile(r"(,)|([^\s,]+)")
_STREAM_CHUNK_BYTES = 65_536

MAX_SNAPSHOT_BYTES = 256 * 1024 * 1024
MAX_REGISTRY_ROWS = 1_500_000
MAX_ROW_BYTES = 64 * 1024
REGISTRY_COLUMN_NAMES = (
    "npi",
    "taxonomy_occurrence_checksum",
    "license_number",
    "license_state",
    "taxonomy",
    "primary_taxonomy_switch",
    "joined_npi",
    "entity_type_code",
    "first_name",
    "middle_name",
    "last_name",
    "suffix",
    "joined_taxonomy_code",
    "taxonomy_grouping",
)
REGISTRY_COLUMNS = frozenset(REGISTRY_COLUMN_NAMES)
_CAPTURE_QUERY_TEMPLATE = """SELECT t.npi, t.checksum AS taxonomy_occurrence_checksum,
       t.provider_license_number AS license_number,
       t.provider_license_number_state_code AS license_state,
       t.healthcare_provider_taxonomy_code AS taxonomy,
       t.healthcare_provider_primary_taxonomy_switch AS primary_taxonomy_switch,
       n.npi AS joined_npi, n.entity_type_code,
       n.provider_first_name AS first_name, n.provider_middle_name AS middle_name,
       n.provider_last_name AS last_name, n.provider_name_suffix_text AS suffix,
       u.code AS joined_taxonomy_code, u.grouping AS taxonomy_grouping
  FROM "{schema}".npi_taxonomy t
  LEFT JOIN "{schema}".npi n ON n.npi = t.npi
  LEFT JOIN "{schema}".nucc_taxonomy u ON u.code = t.healthcare_provider_taxonomy_code
 WHERE t.provider_license_number_state_code = '{state_code}'
 ORDER BY t.npi, t.checksum"""


class _TransientSocrataFetchError(RuntimeError):
    """Signal a retryable HTTP failure during Socrata roster pagination."""


@dataclass(frozen=True)
class SocrataRosterConfig:
    """Static source definition for one state licensing board Socrata roster."""

    source_key: str
    schema_version: str
    jurisdiction: str
    agency: str
    error_prefix: str
    dataset_url: str
    where_clause: str
    order_by: str
    required_columns: frozenset[str] = frozenset()
    page_size: int = 50_000
    max_rows: int = 500_000
    max_total_bytes: int = 256 * 1024 * 1024


def _is_transient_http_status(status: int) -> bool:
    return status in _TRANSIENT_HTTP_STATUSES or status >= 500


def socrata_page_url(config: SocrataRosterConfig, *, offset: int) -> str:
    """Build one deterministic paginated Socrata SoQL CSV query URL."""
    params_by_name: dict[str, str] = {
        "$order": config.order_by,
        "$limit": str(config.page_size),
        "$offset": str(offset),
    }
    if config.where_clause:
        params_by_name["$where"] = config.where_clause
    return f"{config.dataset_url}?{urlencode(params_by_name)}"


async def read_bounded_response_bytes(response: Any, *, max_bytes: int, error_prefix: str) -> bytes:
    """Stream HTTP response chunks while enforcing max_bytes before buffering."""
    if max_bytes <= 0:
        raise RuntimeError(f"{error_prefix}_size_invalid")
    content = getattr(response, "content", None)
    if content is not None and hasattr(content, "iter_chunked"):
        buffer = bytearray()
        async for chunk in content.iter_chunked(_STREAM_CHUNK_BYTES):
            buffer.extend(chunk)
            if len(buffer) > max_bytes:
                raise RuntimeError(f"{error_prefix}_size_invalid")
        return bytes(buffer)
    raw_bytes = await response.read()
    if len(raw_bytes) > max_bytes:
        raise RuntimeError(f"{error_prefix}_size_invalid")
    return raw_bytes


def is_html_document_bytes(raw_bytes: bytes) -> bool:
    """Return true when response bytes contain an HTML prologue after optional BOM or comments."""
    trimmed = raw_bytes.removeprefix(b"\xef\xbb\xbf").lstrip()[:512].lower()
    return trimmed.startswith(_HTML_DOCUMENT_PREFIXES) or b"<html" in trimmed or b"<!doctype" in trimmed


async def _fetch_page_bytes(
    session: aiohttp.ClientSession,
    url: str,
    error_prefix: str,
    *,
    max_bytes: int = MAX_SNAPSHOT_BYTES,
) -> bytes:
    for attempt in range(1, _PAGE_FETCH_MAX_ATTEMPTS + 1):
        try:
            async with session.get(url) as response:
                if response.status == 200:
                    return await read_bounded_response_bytes(response, max_bytes=max_bytes, error_prefix=error_prefix)
                if _is_transient_http_status(response.status):
                    raise _TransientSocrataFetchError(f"{error_prefix}_http_{response.status}")
                raise RuntimeError(f"{error_prefix}_http_failure:{response.status}")
        except aiohttp.ClientError, TimeoutError, _TransientSocrataFetchError:
            if attempt >= _PAGE_FETCH_MAX_ATTEMPTS:
                raise
            await asyncio.sleep(0.5 * attempt)
    raise RuntimeError(f"{error_prefix}_page_fetch_exhausted")


def _decode_csv_page(
    raw_bytes: bytes,
    *,
    error_prefix: str,
    expected_fieldnames: tuple[str, ...] | None = None,
    required_columns: frozenset[str] = frozenset(),
) -> tuple[list[dict[str, str]], tuple[str, ...]]:
    if not raw_bytes:
        raise RuntimeError(f"{error_prefix}_csv_header_missing")
    if is_html_document_bytes(raw_bytes):
        raise ValueError(f"{error_prefix}_unrecognized_document")
    reader = csv.DictReader(io.StringIO(raw_bytes.decode("utf-8-sig")))
    if not reader.fieldnames:
        raise RuntimeError(f"{error_prefix}_csv_header_missing")
    fieldnames = tuple(reader.fieldnames)
    if required_columns and not required_columns <= set(fieldnames):
        raise RuntimeError(f"{error_prefix}_csv_header_invalid")
    if expected_fieldnames is not None and fieldnames != expected_fieldnames:
        raise RuntimeError(f"{error_prefix}_csv_header_invalid")
    return [dict(csv_row) for csv_row in reader], fieldnames


def _persist_socrata_roster_meta(
    directory: Path,
    config: SocrataRosterConfig,
    *,
    run_id: str,
    artifact_id: str,
    page_hashes: list[str],
    row_count: int,
    total_bytes: int,
) -> dict[str, Any]:
    evidence_by_field = {
        "run_id": run_id,
        "artifact_id": artifact_id,
        "source_url": socrata_page_url(config, offset=0),
        "downloaded_at": datetime.now(timezone.utc).isoformat(),
        "content_sha256": hashlib.sha256(encoded_json(page_hashes)).hexdigest(),
        "page_count": len(page_hashes),
        "page_hashes": page_hashes,
    }
    write_new_json(
        directory / "roster_meta.json",
        {"evidence": evidence_by_field, "input_row_count": row_count, "total_bytes": total_bytes},
    )
    return evidence_by_field


async def acquire_socrata_csv_pages(
    directory: Path,
    config: SocrataRosterConfig,
    *,
    run_id: str,
    artifact_id: str,
    checkpoint: Callable[[], Awaitable[None]] | None = None,
) -> tuple[list[dict[str, str]], dict[str, Any]]:
    """Download, retain, and decode all deterministic Socrata CSV pages for a state roster."""
    _reject_symlinks(directory)
    timeout = aiohttp.ClientTimeout(total=180, connect=30, sock_read=60)
    all_rows: list[dict[str, str]] = []
    page_hashes: list[str] = []
    expected_fieldnames: tuple[str, ...] | None = None
    total_bytes = 0
    offset = 0
    page_index = 0
    async with aiohttp.ClientSession(timeout=timeout, headers=_HEADERS) as session:
        while True:
            if checkpoint is not None:
                await checkpoint()
            url = socrata_page_url(config, offset=offset)
            raw_bytes = await _fetch_page_bytes(
                session,
                url,
                config.error_prefix,
                max_bytes=config.max_total_bytes - total_bytes,
            )
            total_bytes += len(raw_bytes)
            if total_bytes > config.max_total_bytes:
                raise RuntimeError(f"{config.error_prefix}_size_invalid")
            page_path = directory / f"roster_page_{page_index:04d}.csv"
            _reject_symlinks(page_path)
            page_path.write_bytes(raw_bytes)
            page_hashes.append(hashlib.sha256(raw_bytes).hexdigest())
            page_rows, expected_fieldnames = _decode_csv_page(
                raw_bytes,
                error_prefix=config.error_prefix,
                expected_fieldnames=expected_fieldnames,
                required_columns=config.required_columns,
            )
            all_rows.extend(page_rows)
            if len(all_rows) > config.max_rows:
                raise RuntimeError(f"{config.error_prefix}_row_limit_exceeded")
            if len(page_rows) < config.page_size:
                break
            offset += config.page_size
            page_index += 1
    if not all_rows:
        raise RuntimeError(f"{config.error_prefix}_empty_roster")
    evidence_by_field = _persist_socrata_roster_meta(
        directory,
        config,
        run_id=run_id,
        artifact_id=artifact_id,
        page_hashes=page_hashes,
        row_count=len(all_rows),
        total_bytes=total_bytes,
    )
    return all_rows, evidence_by_field


def state_npi_capture_query(state_code: str, source_schema: str = "mrf") -> str:
    """Return the read-only schema-qualified NPPES capture query for one state code."""
    if not isinstance(state_code, str) or not _STATE_CODE_RE.fullmatch(state_code):
        raise ValueError("socrata_registry_state_invalid")
    if not isinstance(source_schema, str) or not _SCHEMA_NAME_RE.fullmatch(source_schema):
        raise ValueError("socrata_registry_schema_invalid")
    return _CAPTURE_QUERY_TEMPLATE.format(schema=source_schema, state_code=state_code)


def _validate_registry_row(
    candidate_by_field: dict[str, Any],
    *,
    state_code: str,
    previous: tuple[int, int] | None,
) -> tuple[tuple[int, int], bytes]:
    if (
        not isinstance(candidate_by_field, dict)
        or set(candidate_by_field) != REGISTRY_COLUMNS
        or candidate_by_field["license_state"] != state_code
        or (
            candidate_by_field["license_number"] is not None
            and not isinstance(candidate_by_field["license_number"], str)
        )
        or type(candidate_by_field["npi"]) is not int
        or type(candidate_by_field["taxonomy_occurrence_checksum"]) is not int
    ):
        raise ValueError("socrata_registry_row_invalid")
    occurrence = candidate_by_field["npi"], candidate_by_field["taxonomy_occurrence_checksum"]
    if previous is not None and previous > occurrence:
        raise ValueError("socrata_registry_row_order_changed")
    content = encoded_json(candidate_by_field)
    if len(content) > MAX_ROW_BYTES:
        raise ValueError("socrata_registry_row_too_large")
    return occurrence, content


async def _open_readonly_connection() -> asyncpg.Connection:
    if db.engine is None:
        await db.connect()
    assert db.engine is not None
    return await asyncpg.connect(
        dsn=db.engine.url.set(drivername="postgresql").render_as_string(hide_password=False),
        timeout=10,
        server_settings={"statement_timeout": "180000", "lock_timeout": "5000"},
    )


async def _stream_state_registry_rows(
    connection: asyncpg.Connection,
    query: str,
    *,
    state_code: str,
    expected_count: int,
    progress: Callable[[int, int], Awaitable[None]],
) -> tuple[list[dict[str, Any]], int, str]:
    digest = hashlib.sha256(b"[")
    registry_rows: list[dict[str, Any]] = []
    row_bytes = 2
    previous: tuple[int, int] | None = None
    async for source_row in connection.cursor(query, prefetch=1000):
        candidate_by_field = dict(source_row)
        previous, content = _validate_registry_row(candidate_by_field, state_code=state_code, previous=previous)
        piece = (b", " if registry_rows else b"") + content
        row_bytes += len(piece)
        if len(registry_rows) >= MAX_REGISTRY_ROWS or row_bytes > MAX_SNAPSHOT_BYTES - 1024 * 1024:
            raise ValueError("socrata_registry_snapshot_too_large")
        digest.update(piece)
        registry_rows.append(candidate_by_field)
        if len(registry_rows) % 2000 == 0:
            await progress(len(registry_rows), expected_count)
    digest.update(b"]")
    if len(registry_rows) != expected_count:
        raise ValueError("socrata_registry_count_changed")
    await progress(len(registry_rows), expected_count)
    return registry_rows, row_bytes, digest.hexdigest()


async def capture_state_npi_snapshot(
    state_code: str,
    source_schema: str,
    progress: Callable[[int, int], Awaitable[None]],
) -> dict[str, Any]:
    """Capture all NPPES license occurrences for one state in a single read-only snapshot."""
    query = state_npi_capture_query(state_code, source_schema)
    await progress(0, 0)
    connection = None
    try:
        async with asyncio.timeout(240):
            connection = await _open_readonly_connection()
            async with connection.transaction(isolation="repeatable_read", readonly=True):
                expected_count = await connection.fetchval("SELECT count(*) FROM (" + query + ") AS occurrences")
                if type(expected_count) is not int or not (0 <= expected_count <= MAX_REGISTRY_ROWS):
                    raise ValueError("socrata_registry_count_invalid")
                registry_rows, row_bytes, rows_sha256 = await _stream_state_registry_rows(
                    connection, query, state_code=state_code, expected_count=expected_count, progress=progress
                )
    finally:
        if connection is not None:
            try:
                await connection.close(timeout=10)
            finally:
                if not connection.is_closed():
                    connection.terminate()
    snapshot_by_field = {
        "schema_version": f"{state_code.lower()}-nppes-retained-snapshot/v1",
        "coverage_scope": f"all_current_literal_{state_code.lower()}_license_occurrences",
        "source_schema": source_schema,
        "source_state": state_code,
        "query_sha256": hashlib.sha256(query.encode()).hexdigest(),
        "columns": list(REGISTRY_COLUMN_NAMES),
        "expected_source_row_count": expected_count,
        "row_count": len(registry_rows),
        "registry_rows_bytes": row_bytes,
        "registry_rows_sha256": rows_sha256,
        "registry_rows": registry_rows,
        "all_rows_received": True,
        "status": "passed",
    }
    if len(encoded_json(snapshot_by_field)) > MAX_SNAPSHOT_BYTES:
        raise ValueError("socrata_registry_snapshot_too_large")
    return snapshot_by_field


def index_candidates_by_license(
    snapshot: Mapping[str, Any],
    normalize_license_fn: Callable[[Any], str | None],
) -> dict[str, list[dict[str, Any]]]:
    """Index state NPPES registry occurrences by canonical normalized license number."""
    candidates_by_license: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for registry_row in snapshot["registry_rows"]:
        normalized = normalize_license_fn(registry_row.get("license_number"))
        if normalized:
            candidates_by_license[normalized].append(registry_row)
    return candidates_by_license


_NAME_SPLIT_RE = re.compile(r"[\s-]+")
_ISO_PREFIX_RE = re.compile(r"([0-9]{4}-[0-9]{2}-[0-9]{2})")
_MDY_DATE_RE = re.compile(r"([0-9]{1,2})/([0-9]{1,2})/([0-9]{4})")


def clean_roster_text(raw_value: Any) -> str:
    """Collapse internal whitespace and coerce missing values to an empty string."""
    return " ".join(str(raw_value or "").split())


def _tokenize_with_commas(raw_text: str) -> list[tuple[str, bool]]:
    tokens: list[tuple[str, bool]] = []
    has_preceding_comma = False
    for matched in _NAME_COMMA_TOKEN_RE.finditer(raw_text):
        if matched.group(1):
            has_preceding_comma = True
            continue
        token = matched.group(2)
        if token.strip(".,"):
            tokens.append((token, has_preceding_comma))
            has_preceding_comma = False
    return tokens


def _is_strippable_degree(raw_token: str, *, has_preceding_comma: bool) -> bool:
    canonical = raw_token.replace(".", "").casefold()
    if canonical in _UNAMBIGUOUS_DEGREE_TOKENS:
        return True
    if canonical in _AMBIGUOUS_DEGREE_TOKENS:
        return has_preceding_comma or "." in raw_token
    return False


def split_name_and_suffix(
    raw_text: Any,
    *,
    existing_suffix: str = "",
    is_first_name: bool = False,
) -> tuple[str, str]:
    """Strip trailing degree and generational suffixes without mangling initials or compound surnames."""
    tokens = _tokenize_with_commas(clean_roster_text(raw_text))
    allowed_generational = _FIRST_NAME_GENERATIONAL_SUFFIXES if is_first_name else _GENERATIONAL_SUFFIXES
    normalized_suffix = clean_roster_text(existing_suffix).strip(".,").upper()
    if normalized_suffix.casefold() not in _GENERATIONAL_SUFFIXES:
        normalized_suffix = ""
    while len(tokens) > 1:
        raw_token, has_preceding_comma = tokens[-1]
        if not is_first_name and _is_strippable_degree(raw_token, has_preceding_comma=has_preceding_comma):
            tokens.pop()
            continue
        canonical = raw_token.strip(".,").casefold()
        if canonical in allowed_generational:
            popped = tokens.pop()[0].strip(".,").upper()
            if not normalized_suffix:
                normalized_suffix = popped
            continue
        break
    return " ".join(raw_token.strip(".,") for raw_token, _ in tokens), normalized_suffix


def parse_iso_or_mdy_date(raw_value: Any) -> str | None:
    """Parse an ISO-8601 prefix or MM/DD/YYYY date string into YYYY-MM-DD."""
    text_value = clean_roster_text(raw_value)
    if not text_value:
        return None
    iso_match = _ISO_PREFIX_RE.match(text_value)
    if iso_match:
        iso_date = iso_match.group(1)
        try:
            return datetime.strptime(iso_date, "%Y-%m-%d").strftime("%Y-%m-%d")
        except ValueError:
            return None
    mdy_match = _MDY_DATE_RE.fullmatch(text_value)
    if mdy_match:
        month, day, year = int(mdy_match.group(1)), int(mdy_match.group(2)), int(mdy_match.group(3))
        try:
            return datetime(year, month, day).strftime("%Y-%m-%d")
        except ValueError:
            return None
    return None


def _norm_name(text_value: str) -> str:
    return " ".join(text_value.split()).casefold()


def _split_name_words(text_value: str) -> list[str]:
    cleaned = _NAME_SPLIT_RE.split(str(text_value or "").replace(",", " ").casefold())
    return [part.strip(".,") for part in cleaned if part.strip(".,")]


def _name_tokens(first: str, middle: str) -> list[str]:
    return [tok.strip(".,") for tok in f"{first} {middle}".casefold().split() if tok.strip(".,")]


def _is_token_compatible(left: str, right: str) -> bool:
    if left == right:
        return True
    if len(left) == 1 and right.startswith(left):
        return True
    return len(right) == 1 and left.startswith(right)


def _is_suffix_compatible(roster_identity: Mapping[str, Any], candidate: Mapping[str, Any]) -> bool:
    reg_suffix = _norm_name(str(candidate.get("suffix") or "")).strip(".")
    if reg_suffix not in _ALLOWED_SUFFIXES:
        return False
    roster_suffix = _norm_name(str(roster_identity.get("suffix") or "")).strip(".")
    if roster_suffix in _GENERATIONAL_SUFFIXES and reg_suffix in _GENERATIONAL_SUFFIXES:
        return roster_suffix == reg_suffix
    return True


def _has_valid_candidate_envelope(candidate: Mapping[str, Any]) -> bool:
    return (
        set(candidate) == REGISTRY_COLUMNS
        and type(candidate.get("npi")) is int
        and is_valid_npi(candidate["npi"])
        and type(candidate.get("joined_npi")) is int
        and candidate["joined_npi"] == candidate["npi"]
        and type(candidate.get("taxonomy_occurrence_checksum")) is int
        and type(candidate.get("entity_type_code")) is int
        and candidate["entity_type_code"] == 1
        and isinstance(candidate.get("taxonomy"), str)
        and bool(candidate["taxonomy"].strip())
        and candidate.get("joined_taxonomy_code") == candidate["taxonomy"]
    )


def _match_full_name_suffix(remaining_tokens: list[str], last_tokens: list[str]) -> list[str] | None:
    if len(remaining_tokens) >= len(last_tokens) and remaining_tokens[-len(last_tokens) :] == last_tokens:
        return remaining_tokens[: -len(last_tokens)]
    if len(last_tokens) > 1 and remaining_tokens and remaining_tokens[-1] == "".join(last_tokens):
        return remaining_tokens[:-1]
    if len(last_tokens) == 1:
        target_last = last_tokens[0]
        for start_index in range(len(remaining_tokens)):
            if "".join(remaining_tokens[start_index:]) == target_last:
                return remaining_tokens[:start_index]
    return None


def _is_full_name_candidate_match(
    full_name_tokens: list[str],
    reg_first: str,
    reg_middle: str,
    reg_last: str,
) -> bool:
    first_tokens = _split_name_words(reg_first)
    last_tokens = _split_name_words(reg_last)
    if not full_name_tokens or not first_tokens or not last_tokens:
        return False
    if full_name_tokens[0] != first_tokens[0]:
        return False
    roster_middle = _match_full_name_suffix(full_name_tokens[1:], last_tokens)
    if roster_middle is None:
        return False
    reg_middle_tokens = first_tokens[1:] + _split_name_words(reg_middle)
    if not roster_middle or not reg_middle_tokens:
        return True
    return all(_is_token_compatible(left, right) for left, right in zip(roster_middle, reg_middle_tokens, strict=False))


def _is_matching_candidate(roster_identity: Mapping[str, Any], candidate: Mapping[str, Any]) -> bool:
    if not _has_valid_candidate_envelope(candidate) or not _is_suffix_compatible(roster_identity, candidate):
        return False
    reg_first = candidate.get("first_name")
    reg_last = candidate.get("last_name")
    reg_middle = candidate.get("middle_name") or ""
    if not isinstance(reg_first, str) or not isinstance(reg_last, str) or not isinstance(reg_middle, str):
        return False
    raw_full_tokens = roster_identity.get("full_name_tokens")
    if isinstance(raw_full_tokens, (list, tuple)):
        normalized_tokens = [tok for tok in (_norm_name(str(item)).strip(".,") for item in raw_full_tokens) if tok]
        return _is_full_name_candidate_match(normalized_tokens, reg_first, reg_middle, reg_last)
    if _norm_name(str(roster_identity.get("last_name") or "")) != _norm_name(reg_last):
        return False
    roster_tokens = _name_tokens(str(roster_identity.get("first_name") or ""), str(roster_identity.get("middle") or ""))
    reg_tokens = _name_tokens(reg_first, reg_middle)
    if not roster_tokens or not reg_tokens or roster_tokens[0] != reg_tokens[0]:
        return False
    roster_mid, reg_mid = roster_tokens[1:], reg_tokens[1:]
    if not roster_mid or not reg_mid:
        return True
    return all(_is_token_compatible(left, right) for left, right in zip(roster_mid, reg_mid, strict=False))


def _is_source_name_incomplete(roster_identity: Mapping[str, Any]) -> bool:
    raw_full_tokens = roster_identity.get("full_name_tokens")
    if isinstance(raw_full_tokens, (list, tuple)):
        if len(raw_full_tokens) < 2:
            return True
        first_has_word = any(len(part) > 1 for part in re.findall(r"[^\W\d_]+", str(raw_full_tokens[0] or "")))
        tail_has_word = any(
            len(part) > 1 for token in raw_full_tokens[1:] for part in re.findall(r"[^\W\d_]+", str(token or ""))
        )
        return not (first_has_word and tail_has_word)
    return any(
        not any(len(part) > 1 for part in re.findall(r"[^\W\d_]+", str(roster_identity.get(field) or "")))
        for field in ("first_name", "last_name")
    )


def decide_socrata_npi_binding(
    roster_identity: Mapping[str, Any],
    license_number: str,
    candidates: Iterable[dict[str, Any]],
    *,
    state_code: str,
    normalize_license_fn: Callable[[Any], str | None],
    allowed_groupings: frozenset[str],
    snapshot_sha256: str,
    method_name: str | None = None,
) -> dict[str, Any]:
    """Deterministically bind one state board license and legal name against state NPPES rows."""
    candidate_list = list(candidates)
    exact_indexes = [
        idx
        for idx, cand in enumerate(candidate_list)
        if cand.get("license_state") == state_code
        and normalize_license_fn(cand.get("license_number")) == license_number
        and cand.get("entity_type_code") == 1
        and cand.get("taxonomy_grouping") in allowed_groupings
    ]
    exact_candidates = [candidate_list[idx] for idx in exact_indexes]
    decision_by_field = {
        "method": method_name or f"exact_{state_code.lower()}_license_name_components",
        "status": "unmatched",
        "npi": None,
        "snapshot_sha256": snapshot_sha256,
        "exact_candidate_indexes": exact_indexes,
        "reason": f"no_exact_{state_code.lower()}_license_candidates",
    }
    if not exact_candidates:
        return decision_by_field
    if _is_source_name_incomplete(roster_identity):
        return {**decision_by_field, "status": "identity_conflict", "reason": "source_name_incomplete"}
    if not all(_is_matching_candidate(roster_identity, cand) for cand in exact_candidates):
        return {**decision_by_field, "status": "identity_conflict", "reason": "registry_identity_conflict"}
    npis = {cand["npi"] for cand in exact_candidates}
    if len(npis) != 1:
        return {**decision_by_field, "status": "ambiguous", "reason": "multiple_matching_npis"}
    return {
        **decision_by_field,
        "status": "deterministic",
        "npi": next(iter(npis)),
        "reason": "unique_exact_license_name",
    }


def build_socrata_artifact_payload(
    *,
    config: SocrataRosterConfig,
    run_id: str,
    source_manifest: Mapping[str, Any],
    roster_evidence: Mapping[str, Any],
    metrics: Mapping[str, Any],
) -> dict[str, Any]:
    """Build the ProviderProfileArtifact row for one Socrata state profile import run."""
    bundle_by_field = {
        "schema_version": source_manifest.get("schema_version") or config.schema_version,
        "run_id": run_id,
        "source_manifest": dict(source_manifest),
        "roster_evidence": dict(roster_evidence),
        "acquisition": dict(metrics),
    }
    encoded = encoded_json(bundle_by_field)
    return {
        "artifact_id": hashlib.sha256(encoded_json([run_id, config.source_key])).hexdigest(),
        "run_id": run_id,
        "source_key": config.source_key,
        "file_name": "manifest.json",
        "source_url": str(roster_evidence["source_url"]),
        "category": "profile",
        "content_sha256": hashlib.sha256(encoded).hexdigest(),
        "content_bytes": len(encoded),
        "header": None,
        "downloaded_at": datetime.now(timezone.utc).replace(tzinfo=None),
        "metadata_json": bundle_by_field,
    }
