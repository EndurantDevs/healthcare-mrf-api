# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Catalog discovery, bounded streaming acquisition, SQLite staging, and facts for CMS Order and Referring."""

from __future__ import annotations

import asyncio
import copy
import csv
import hashlib
import itertools
import json
import os
import sqlite3
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Protocol
from urllib.parse import urlparse

import aiohttp

from process.kentucky_profile_acquisition import _reject_symlinks
from process.massachusetts_profile_acquisition import write_new_json
from process.massachusetts_profile_rows import _hash
from process.provider_directory_projection_fhir_values import is_valid_npi

IMPORTER = "cms-order-referring"
SOURCE_KEY = "cms-order-referring"
SOURCE_KIND = "cms_order_referring"
SCHEMA_VERSION = "cms-order-referring/v1"
JURISDICTION = "US"
AGENCY = "Centers for Medicare & Medicaid Services"
CATALOG_URL = "https://data.cms.gov/data.json"
COVERAGE_SCOPE = "nationwide_medicare_ffs_order_and_referring_eligibility"
CATEGORIES = ("prescribing_authorizations",)
FACT_TYPE = "cms_order_and_referring_eligibility"
ERROR_PREFIX = "cms_order_referring"

MAX_CATALOG_BYTES = 64 * 1024 * 1024
MAX_CSV_BYTES = 256 * 1024 * 1024
MAX_CSV_ROWS = 5_000_000
CHECKPOINT_INTERVAL_BYTES = 4 * 1024 * 1024
CHECKPOINT_INTERVAL_SECONDS = 2.0
_STREAM_CHUNK_BYTES = 65_536
_SQLITE_CACHE_KIB = 16_384
_SQLITE_INSERT_BATCH = 10_000
_FETCH_MAX_ATTEMPTS = 3
_TRANSIENT_HTTP_STATUSES = frozenset({408, 429})
_HTTP_HEADERS = {"User-Agent": "HealthPorta-CMSOrderReferring/1.0"}
_LANDING_PATH_MARKER = "/order-and-referring"
_REQUIRED_BASE_COLUMNS = frozenset({"NPI", "LAST_NAME", "FIRST_NAME", "PARTB", "DME", "HHA", "PMD"})
_HOSPICE_COLUMN_ALIASES = ("HOSPICE", "HOS")
_PROGRAM_COLUMNS: tuple[tuple[str, str, str], ...] = (
    ("PARTB", "medicare_part_b", "Part B"),
    ("DME", "durable_medical_equipment", "DME"),
    ("HHA", "home_health_agency", "HHA"),
    ("PMD", "power_mobility_devices", "PMD"),
    ("HOSPICE", "hospice", "Hospice"),
)


class _TransientCmsFetchError(RuntimeError):
    """Signal a retryable HTTP failure while reading CMS catalog or CSV distributions."""


class _ChunkedContentStream(Protocol):
    def iter_chunked(self, n: int, /) -> AsyncIterator[bytes]:
        """Yield raw response chunks up to the requested byte size."""


class _ChunkedStreamResponse(Protocol):
    @property
    def content(self) -> _ChunkedContentStream:
        """Return the asynchronous chunk reader for an HTTP response body."""


@dataclass(frozen=True)
class ResolvedOrderReferringDataset:
    """Resolved live CMS data.json metadata for the latest Order and Referring CSV release."""

    dataset_id: str
    title: str
    modified: str | None
    temporal_start: str | None
    temporal_end: str | None
    download_url: str


@dataclass(frozen=True)
class StagedOrderReferringCohort:
    """Disk-backed staged cohort summary for streaming nationwide CMS Order and Referring rows."""

    stage_db_path: Path
    unique_npi_count: int
    input_row_count: int
    invalid_npi_rows: int
    duplicate_npi_rows: int
    cohort_sha256: str


def _clean_text(raw_value: Any) -> str:
    if raw_value is None:
        return ""
    return " ".join(str(raw_value).strip().split())


def _is_transient_http_status(status: int) -> bool:
    return status in _TRANSIENT_HTTP_STATUSES or status >= 500


def _validate_download_url(url: str) -> str:
    cleaned = str(url or "").strip()
    parsed = urlparse(cleaned)
    if parsed.scheme != "https" or not parsed.netloc:
        raise ValueError(f"{ERROR_PREFIX}_download_url_invalid")
    return cleaned


def _landing_page_text(dataset: Mapping[str, Any]) -> str:
    landing = dataset.get("landingPage")
    if isinstance(landing, Mapping):
        return str(landing.get("accessURL") or landing.get("@id") or "").strip().lower()
    return str(landing or "").strip().lower()


def _csv_distribution_rank(distribution: Mapping[str, Any]) -> tuple[int, int]:
    url_lower = str(distribution.get("downloadURL") or "").strip().lower()
    title_lower = str(distribution.get("title") or "").strip().lower()
    is_dictionary = "dictionary" in url_lower or "dictionary" in title_lower
    is_order_referring = "orderreferring" in url_lower or "order and referring" in title_lower
    return (0 if is_dictionary else 1, 1 if is_order_referring else 0)


def _select_csv_distribution(dataset: Mapping[str, Any]) -> Mapping[str, Any] | None:
    csv_distributions: list[Mapping[str, Any]] = []
    for distribution in dataset.get("distribution") or ():
        if not isinstance(distribution, Mapping):
            continue
        url = str(distribution.get("downloadURL") or "").strip()
        if not url:
            continue
        media_type = str(distribution.get("mediaType") or "").strip().lower()
        fmt = str(distribution.get("format") or "").strip().lower()
        if url.lower().endswith(".csv") or media_type == "text/csv" or fmt == "csv":
            csv_distributions.append(distribution)
    if not csv_distributions:
        return None
    return max(csv_distributions, key=_csv_distribution_rank)


def _temporal_bounds(distribution: Mapping[str, Any]) -> tuple[str | None, str | None]:
    temporal_entries = distribution.get("temporal")
    if isinstance(temporal_entries, list) and temporal_entries:
        first_period = temporal_entries[0]
        if isinstance(first_period, Mapping):
            start = _clean_text(first_period.get("startDate")) or None
            end = _clean_text(first_period.get("endDate")) or None
            return start, end
    return None, None


def resolve_order_referring_catalog_entry(catalog: Mapping[str, Any]) -> ResolvedOrderReferringDataset:
    """Select the newest CMS Order and Referring CSV distribution from data.cms.gov/data.json."""
    datasets = catalog.get("dataset")
    if not isinstance(datasets, list):
        raise ValueError(f"{ERROR_PREFIX}_catalog_invalid")
    candidates: list[tuple[tuple[str, str, str], ResolvedOrderReferringDataset]] = []
    for dataset in datasets:
        if not isinstance(dataset, Mapping):
            continue
        title = _clean_text(dataset.get("title"))
        landing = _landing_page_text(dataset)
        if not title.casefold().startswith("order and referring") and _LANDING_PATH_MARKER not in landing:
            continue
        distribution = _select_csv_distribution(dataset)
        if distribution is None:
            continue
        download_url = _validate_download_url(str(distribution.get("downloadURL") or ""))
        modified = _clean_text(distribution.get("modified") or dataset.get("modified")) or None
        temporal_start, temporal_end = _temporal_bounds(distribution)
        dataset_id = _clean_text(dataset.get("identifier")) or download_url
        resolved = ResolvedOrderReferringDataset(
            dataset_id=dataset_id,
            title=title or "Order and Referring",
            modified=modified,
            temporal_start=temporal_start,
            temporal_end=temporal_end,
            download_url=download_url,
        )
        candidates.append(((modified or "", title, download_url), resolved))
    if not candidates:
        raise ValueError(f"{ERROR_PREFIX}_catalog_dataset_missing")
    candidates.sort(key=lambda pair: pair[0])
    return candidates[-1][1]


async def _stream_bounded_bytes(response: _ChunkedStreamResponse, *, max_bytes: int) -> bytes:
    chunks: list[bytes] = []
    total_bytes = 0
    async for chunk in response.content.iter_chunked(_STREAM_CHUNK_BYTES):
        total_bytes += len(chunk)
        if total_bytes > max_bytes:
            raise RuntimeError(f"{ERROR_PREFIX}_size_limit_exceeded")
        chunks.append(chunk)
    return b"".join(chunks)


async def _stream_bounded_to_file(
    response: _ChunkedStreamResponse,
    destination: Path,
    *,
    max_bytes: int,
    checkpoint: Callable[[], Awaitable[None]] | None = None,
    checkpoint_bytes: int = CHECKPOINT_INTERVAL_BYTES,
    checkpoint_seconds: float = CHECKPOINT_INTERVAL_SECONDS,
) -> tuple[str, int]:
    _reject_symlinks(destination)
    digest = hashlib.sha256()
    total_bytes = 0
    bytes_since_checkpoint = 0
    last_checkpoint = time.monotonic()
    with destination.open("wb") as output_handle:
        async for chunk in response.content.iter_chunked(_STREAM_CHUNK_BYTES):
            total_bytes += len(chunk)
            if total_bytes > max_bytes:
                raise RuntimeError(f"{ERROR_PREFIX}_size_limit_exceeded")
            digest.update(chunk)
            output_handle.write(chunk)
            bytes_since_checkpoint += len(chunk)
            is_checkpoint_due = checkpoint is not None and (
                bytes_since_checkpoint >= checkpoint_bytes or (time.monotonic() - last_checkpoint) >= checkpoint_seconds
            )
            if is_checkpoint_due and checkpoint is not None:
                await checkpoint()
                bytes_since_checkpoint = 0
                last_checkpoint = time.monotonic()
    if total_bytes <= 0:
        raise RuntimeError(f"{ERROR_PREFIX}_csv_empty")
    return digest.hexdigest(), total_bytes


def _decode_catalog_bytes(raw_bytes: bytes) -> dict[str, Any]:
    decoded = json.loads(raw_bytes.decode("utf-8"))
    if not isinstance(decoded, dict):
        raise ValueError(f"{ERROR_PREFIX}_catalog_invalid")
    return decoded


async def _fetch_catalog_once(
    session: aiohttp.ClientSession,
    catalog_url: str,
    *,
    max_bytes: int,
) -> dict[str, Any]:
    async with session.get(catalog_url) as response:
        if response.status == 200:
            raw_bytes = await _stream_bounded_bytes(response, max_bytes=max_bytes)
            return _decode_catalog_bytes(raw_bytes)
        if _is_transient_http_status(response.status):
            raise _TransientCmsFetchError(f"{ERROR_PREFIX}_catalog_http_{response.status}")
        raise RuntimeError(f"{ERROR_PREFIX}_catalog_http_failure:{response.status}")


async def _fetch_catalog_json(
    session: aiohttp.ClientSession,
    catalog_url: str,
    *,
    max_bytes: int,
) -> dict[str, Any]:
    for attempt in range(1, _FETCH_MAX_ATTEMPTS + 1):
        try:
            return await _fetch_catalog_once(session, catalog_url, max_bytes=max_bytes)
        except aiohttp.ClientError, TimeoutError, _TransientCmsFetchError:
            if attempt >= _FETCH_MAX_ATTEMPTS:
                raise
            await asyncio.sleep(0.5 * attempt)
    raise RuntimeError(f"{ERROR_PREFIX}_catalog_fetch_exhausted")


async def _download_csv_file(
    session: aiohttp.ClientSession,
    download_url: str,
    destination: Path,
    *,
    max_bytes: int,
    checkpoint: Callable[[], Awaitable[None]] | None = None,
) -> tuple[str, int]:
    for attempt in range(1, _FETCH_MAX_ATTEMPTS + 1):
        try:
            if checkpoint is not None:
                await checkpoint()
            async with session.get(download_url) as response:
                if response.status == 200:
                    return await _stream_bounded_to_file(
                        response,
                        destination,
                        max_bytes=max_bytes,
                        checkpoint=checkpoint,
                    )
                if _is_transient_http_status(response.status):
                    raise _TransientCmsFetchError(f"{ERROR_PREFIX}_csv_http_{response.status}")
                raise RuntimeError(f"{ERROR_PREFIX}_csv_http_failure:{response.status}")
        except aiohttp.ClientError, TimeoutError, _TransientCmsFetchError:
            destination.unlink(missing_ok=True)
            if attempt >= _FETCH_MAX_ATTEMPTS:
                raise
            await asyncio.sleep(0.5 * attempt)
    raise RuntimeError(f"{ERROR_PREFIX}_csv_fetch_exhausted")


async def acquire_order_referring_csv(
    directory: Path,
    *,
    run_id: str,
    artifact_id: str,
    checkpoint: Callable[[], Awaitable[None]] | None = None,
    max_catalog_bytes: int = MAX_CATALOG_BYTES,
    max_csv_bytes: int = MAX_CSV_BYTES,
) -> tuple[Path, dict[str, Any]]:
    """Resolve and stream the latest CMS Order and Referring CSV to disk under strict byte bounds."""
    _reject_symlinks(directory)
    override_csv_url = os.environ.get("HLTHPRT_CMS_ORDER_REFERRING_CSV_URL", "").strip()
    catalog_url = os.environ.get("HLTHPRT_CMS_ORDER_REFERRING_CATALOG_URL", CATALOG_URL).strip() or CATALOG_URL
    timeout = aiohttp.ClientTimeout(total=300, connect=30, sock_read=60)
    csv_path = directory / "order_referring.csv"
    async with aiohttp.ClientSession(timeout=timeout, headers=_HTTP_HEADERS) as session:
        if override_csv_url:
            resolved = ResolvedOrderReferringDataset(
                dataset_id=override_csv_url,
                title="Order and Referring",
                modified=None,
                temporal_start=None,
                temporal_end=None,
                download_url=_validate_download_url(override_csv_url),
            )
        else:
            if checkpoint is not None:
                await checkpoint()
            catalog = await _fetch_catalog_json(session, catalog_url, max_bytes=max_catalog_bytes)
            resolved = resolve_order_referring_catalog_entry(catalog)
        content_sha256, content_bytes = await _download_csv_file(
            session,
            resolved.download_url,
            csv_path,
            max_bytes=max_csv_bytes,
            checkpoint=checkpoint,
        )
    downloaded_at = datetime.now(timezone.utc).isoformat()
    evidence_by_field = {
        "run_id": run_id,
        "artifact_id": artifact_id,
        "source_url": resolved.download_url,
        "catalog_url": catalog_url,
        "dataset_id": resolved.dataset_id,
        "dataset_title": resolved.title,
        "catalog_modified": resolved.modified,
        "temporal_start": resolved.temporal_start,
        "temporal_end": resolved.temporal_end,
        "downloaded_at": downloaded_at,
        "content_sha256": content_sha256,
        "content_bytes": content_bytes,
    }
    write_new_json(directory / "download_meta.json", evidence_by_field)
    return csv_path, evidence_by_field


def parse_cms_eligibility_flag(raw_value: Any) -> bool | None:
    """Parse CMS Y/N flag strictly without fabricating booleans for blank or unexpected tokens."""
    cleaned = _clean_text(raw_value).upper()
    if cleaned == "Y":
        return True
    if cleaned == "N":
        return False
    return None


def _raw_program_flag(csv_row: Mapping[str, Any], csv_col: str) -> Any:
    if csv_col == "HOSPICE":
        for alias in _HOSPICE_COLUMN_ALIASES:
            if alias in csv_row:
                return csv_row.get(alias)
        return None
    return csv_row.get(csv_col)


def _row_flags_by_program(csv_row: Mapping[str, Any]) -> dict[str, bool | None]:
    return {
        field_key: parse_cms_eligibility_flag(_raw_program_flag(csv_row, csv_col))
        for csv_col, field_key, _ in _PROGRAM_COLUMNS
    }


def _pack_flags(flags_by_program: Mapping[str, bool | None]) -> int:
    packed = 0
    for shift_index, (_, field_key, _) in enumerate(_PROGRAM_COLUMNS):
        flag_val = flags_by_program[field_key]
        code = 2 if flag_val is True else (1 if flag_val is False else 0)
        packed |= code << (shift_index * 2)
    return packed


def _unpack_flags(packed: int) -> dict[str, bool | None]:
    flags_by_program: dict[str, bool | None] = {}
    for shift_index, (_, field_key, _) in enumerate(_PROGRAM_COLUMNS):
        code = (packed >> (shift_index * 2)) & 0b11
        flags_by_program[field_key] = True if code == 2 else (False if code == 1 else None)
    return flags_by_program


def _has_duplicate_flag_conflict(
    existing_flags_by_program: dict[str, bool | None],
    incoming_flags_by_program: Mapping[str, bool | None],
) -> bool:
    has_conflict = False
    for _, field_key, _ in _PROGRAM_COLUMNS:
        existing_val = existing_flags_by_program[field_key]
        incoming_val = incoming_flags_by_program[field_key]
        if existing_val is not None and incoming_val is not None and existing_val != incoming_val:
            has_conflict = True
        if existing_val is True or incoming_val is True:
            existing_flags_by_program[field_key] = True
        elif existing_val is False or incoming_val is False:
            existing_flags_by_program[field_key] = False
        else:
            existing_flags_by_program[field_key] = None
    return has_conflict


def _trimmed_csv_row(raw_row: Mapping[str, Any]) -> dict[str, str]:
    return {str(col).strip(): _clean_text(val) for col, val in raw_row.items() if col is not None}


def _validate_csv_headers(fieldnames: Sequence[str] | None) -> None:
    if not fieldnames:
        raise RuntimeError(f"{ERROR_PREFIX}_csv_header_missing")
    normalized_headers = {str(header).strip() for header in fieldnames if header is not None}
    has_hospice_column = any(alias in normalized_headers for alias in _HOSPICE_COLUMN_ALIASES)
    if not (_REQUIRED_BASE_COLUMNS <= normalized_headers and has_hospice_column):
        raise RuntimeError(f"{ERROR_PREFIX}_csv_header_invalid")


def _open_stage_sqlite(stage_db_path: Path) -> sqlite3.Connection:
    _reject_symlinks(stage_db_path)
    conn = sqlite3.connect(stage_db_path)
    conn.execute("PRAGMA journal_mode = OFF")
    conn.execute("PRAGMA synchronous = OFF")
    conn.execute("PRAGMA temp_store = FILE")
    conn.execute(f"PRAGMA cache_size = -{_SQLITE_CACHE_KIB}")
    return conn


def _flush_raw_sqlite_batch(conn: sqlite3.Connection, pending_rows: list[tuple[int, int, int, str]]) -> None:
    if not pending_rows:
        return
    conn.executemany(
        "INSERT INTO raw_rows (npi, row_number, flags_packed, raw_json) VALUES (?, ?, ?, ?)",
        pending_rows,
    )
    conn.commit()
    pending_rows.clear()


def _ingest_csv_into_sqlite(
    conn: sqlite3.Connection,
    csv_path: Path,
    *,
    max_rows: int,
) -> tuple[int, int]:
    conn.execute(
        "CREATE TABLE raw_rows ("
        "npi INTEGER NOT NULL, "
        "row_number INTEGER NOT NULL, "
        "flags_packed INTEGER NOT NULL, "
        "raw_json TEXT NOT NULL)"
    )
    input_row_count = 0
    invalid_npi_rows = 0
    pending_rows: list[tuple[int, int, int, str]] = []
    with csv_path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        _validate_csv_headers(reader.fieldnames)
        for row_number, raw_row in enumerate(reader, start=1):
            input_row_count += 1
            if input_row_count > max_rows:
                raise RuntimeError(f"{ERROR_PREFIX}_row_limit_exceeded")
            cleaned_row = _trimmed_csv_row(raw_row)
            raw_npi = cleaned_row.get("NPI", "")
            if not is_valid_npi(raw_npi):
                invalid_npi_rows += 1
                continue
            packed_flags = _pack_flags(_row_flags_by_program(cleaned_row))
            pending_rows.append(
                (int(raw_npi), row_number, packed_flags, json.dumps(cleaned_row, separators=(",", ":")))
            )
            if len(pending_rows) >= _SQLITE_INSERT_BATCH:
                _flush_raw_sqlite_batch(conn, pending_rows)
    _flush_raw_sqlite_batch(conn, pending_rows)
    return input_row_count, invalid_npi_rows


def _flush_merged_sqlite_batch(conn: sqlite3.Connection, pending_entries: list[tuple[int, int, int, str, str]]) -> None:
    if not pending_entries:
        return
    conn.executemany(
        "INSERT INTO cohort_entries (seq, npi, flags_packed, quality_flags_json, rows_json) VALUES (?, ?, ?, ?, ?)",
        pending_entries,
    )
    conn.commit()
    pending_entries.clear()


def _collapse_npi_group(
    npi_int: int,
    grouped_rows: Sequence[tuple[int, int, int, str]],
) -> tuple[int, list[str], list[dict[str, Any]], str]:
    flags_by_program = _unpack_flags(grouped_rows[0][2])
    quality_flags: list[str] = []
    occurrences: list[dict[str, Any]] = [
        {"row_number": grouped_rows[0][1], "raw_fields": json.loads(grouped_rows[0][3])}
    ]
    for _, row_number, packed_flags, raw_json in grouped_rows[1:]:
        incoming_flags_by_program = _unpack_flags(packed_flags)
        has_conflict = _has_duplicate_flag_conflict(flags_by_program, incoming_flags_by_program)
        flag_name = "duplicate_npi_flag_conflict" if has_conflict else "duplicate_npi_rows"
        if flag_name not in quality_flags:
            quality_flags.append(flag_name)
        occurrences.append({"row_number": row_number, "raw_fields": json.loads(raw_json)})
    sorted_flags = sorted(quality_flags)
    row_sha256 = _hash([npi_int, flags_by_program, occurrences])
    return _pack_flags(flags_by_program), sorted_flags, occurrences, row_sha256


def _build_merged_sqlite_table(conn: sqlite3.Connection) -> tuple[int, int, str]:
    conn.execute(
        "CREATE TABLE cohort_entries ("
        "seq INTEGER PRIMARY KEY, "
        "npi INTEGER NOT NULL, "
        "flags_packed INTEGER NOT NULL, "
        "quality_flags_json TEXT NOT NULL, "
        "rows_json TEXT NOT NULL)"
    )
    cursor = conn.execute("SELECT npi, row_number, flags_packed, raw_json FROM raw_rows ORDER BY npi, row_number")
    unique_count = 0
    duplicate_count = 0
    cohort_digest = hashlib.sha256()
    pending_entries: list[tuple[int, int, int, str, str]] = []
    for npi_int, group_iter in itertools.groupby(cursor, key=lambda raw_tuple: raw_tuple[0]):
        grouped_rows = list(group_iter)
        unique_count += 1
        duplicate_count += len(grouped_rows) - 1
        packed_flags, sorted_flags, occurrences, row_sha256 = _collapse_npi_group(npi_int, grouped_rows)
        cohort_digest.update(row_sha256.encode("ascii"))
        pending_entries.append(
            (
                unique_count,
                npi_int,
                packed_flags,
                json.dumps(sorted_flags, separators=(",", ":")),
                json.dumps(occurrences, separators=(",", ":")),
            )
        )
        if len(pending_entries) >= _SQLITE_INSERT_BATCH:
            _flush_merged_sqlite_batch(conn, pending_entries)
    _flush_merged_sqlite_batch(conn, pending_entries)
    conn.execute("DROP TABLE raw_rows")
    conn.commit()
    return unique_count, duplicate_count, cohort_digest.hexdigest()


def stage_order_referring_csv(
    csv_path: Path,
    stage_db_path: Path,
    *,
    max_rows: int = MAX_CSV_ROWS,
) -> StagedOrderReferringCohort:
    """Stream, Luhn-validate, sort, and deduplicate CMS Order and Referring rows in bounded disk-backed SQLite."""
    if stage_db_path.exists():
        stage_db_path.unlink()
    conn = _open_stage_sqlite(stage_db_path)
    try:
        input_row_count, invalid_npi_rows = _ingest_csv_into_sqlite(conn, csv_path, max_rows=max_rows)
        unique_count, duplicate_count, cohort_sha256 = _build_merged_sqlite_table(conn)
    except BaseException:
        conn.close()
        stage_db_path.unlink(missing_ok=True)
        raise
    conn.close()
    if unique_count == 0:
        stage_db_path.unlink(missing_ok=True)
        raise RuntimeError(f"{ERROR_PREFIX}_empty_cohort")
    return StagedOrderReferringCohort(
        stage_db_path=stage_db_path,
        unique_npi_count=unique_count,
        input_row_count=input_row_count,
        invalid_npi_rows=invalid_npi_rows,
        duplicate_npi_rows=duplicate_count,
        cohort_sha256=cohort_sha256,
    )


def iter_staged_cohort_batches(
    stage_db_path: Path,
    *,
    batch_size: int = 5_000,
    limit: int | None = None,
) -> Iterator[list[dict[str, Any]]]:
    """Yield bounded batches of merged NPI entries sequentially from the staged SQLite cohort."""
    conn = _open_stage_sqlite(stage_db_path)
    try:
        if limit is not None:
            cursor = conn.execute(
                "SELECT npi, flags_packed, quality_flags_json, rows_json "
                "FROM cohort_entries WHERE seq <= ? ORDER BY seq",
                (limit,),
            )
        else:
            cursor = conn.execute(
                "SELECT npi, flags_packed, quality_flags_json, rows_json FROM cohort_entries ORDER BY seq"
            )
        while True:
            fetched_rows = cursor.fetchmany(batch_size)
            if not fetched_rows:
                break
            yield [
                {
                    "npi": npi_int,
                    "flags_by_program": _unpack_flags(packed_flags),
                    "quality_flags": json.loads(quality_flags_json),
                    "rows": json.loads(rows_json),
                }
                for npi_int, packed_flags, quality_flags_json, rows_json in fetched_rows
            ]
    finally:
        conn.close()


def _eligibility_display(flags_by_program: Mapping[str, bool | None]) -> tuple[str, list[str]]:
    eligible_programs = [label for _, field_key, label in _PROGRAM_COLUMNS if flags_by_program.get(field_key) is True]
    if eligible_programs:
        return f"Medicare order & referring eligible: {', '.join(eligible_programs)}", eligible_programs
    return (
        "Medicare order & referring record present (no active Part B, DME, HHA, PMD, or Hospice flags)",
        eligible_programs,
    )


def _eligibility_value_by_field(
    flags_by_program: Mapping[str, bool | None],
    eligible_programs: list[str],
    evidence_by_field: Mapping[str, Any],
) -> dict[str, Any]:
    value_by_field: dict[str, Any] = {field_key: flags_by_program[field_key] for _, field_key, _ in _PROGRAM_COLUMNS}
    value_by_field["eligible_programs"] = eligible_programs
    for meta_key, source_field in (
        ("dataset_modified", "catalog_modified"),
        ("temporal_start", "temporal_start"),
        ("temporal_end", "temporal_end"),
    ):
        meta_val = evidence_by_field.get(source_field)
        if meta_val:
            value_by_field[meta_key] = meta_val
    return value_by_field


def _build_order_source_record(
    provider_entry: Mapping[str, Any],
    *,
    record_id: str,
    record_key: str,
    eligible_programs: list[str],
    evidence_by_field: Mapping[str, Any],
    row_number: int,
) -> dict[str, Any]:
    npi_int = int(provider_entry["npi"])
    npi_text = str(npi_int)
    return {
        "record_id": record_id,
        "run_id": str(evidence_by_field["run_id"]),
        "artifact_id": str(evidence_by_field["artifact_id"]),
        "source_key": SOURCE_KEY,
        "source_record_key": record_key,
        "profession_code": None,
        "license_id": npi_text,
        "license_number": npi_text,
        "raw_payload": {"rows": copy.deepcopy(provider_entry["rows"])},
        "normalized_payload": {
            "schema_version": SCHEMA_VERSION,
            "visibility": "public",
            "npi": npi_int,
            "flags": dict(provider_entry["flags_by_program"]),
            "eligible_programs": eligible_programs,
            "quality_flags": list(provider_entry.get("quality_flags") or []),
        },
        "matched_npi": npi_int,
        "match_status": "deterministic",
        "match_evidence": {
            "method": "direct_cms_npi",
            "npi_luhn_verified": True,
            "snapshot_sha256": evidence_by_field["content_sha256"],
            "dataset_id": evidence_by_field.get("dataset_id"),
            "catalog_modified": evidence_by_field.get("catalog_modified"),
        },
        "row_number": row_number,
    }


def _fact_raw_fields_by_column(raw_occurrences: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    if len(raw_occurrences) == 1:
        first_raw = raw_occurrences[0]["raw_fields"]
        return {csv_col: str(_raw_program_flag(first_raw, csv_col) or "") for csv_col, _, _ in _PROGRAM_COLUMNS}
    return {
        "rows": [
            {
                "row_number": occurrence["row_number"],
                **{
                    csv_col: str(_raw_program_flag(occurrence["raw_fields"], csv_col) or "")
                    for csv_col, _, _ in _PROGRAM_COLUMNS
                },
            }
            for occurrence in raw_occurrences
        ]
    }


def _build_order_eligibility_fact(
    provider_entry: Mapping[str, Any],
    *,
    record_id: str,
    record_key: str,
    display_text: str,
    value_by_field: Mapping[str, Any],
    evidence_by_field: Mapping[str, Any],
) -> dict[str, Any]:
    run_id = str(evidence_by_field["run_id"])
    logical_key = _hash([record_key, CATEGORIES[0], FACT_TYPE, value_by_field])
    raw_fields_by_column = _fact_raw_fields_by_column(provider_entry["rows"])
    return {
        "fact_id": _hash([record_id, logical_key]),
        "run_id": run_id,
        "npi": int(provider_entry["npi"]),
        "source_record_id": record_id,
        "logical_fact_key": logical_key,
        "category": CATEGORIES[0],
        "fact_type": FACT_TYPE,
        "display": display_text,
        "value_json": dict(value_by_field),
        "availability": "available",
        "assertion_type": "cms_reported",
        "verification_status": "not_independently_verified",
        "effective_start": evidence_by_field.get("temporal_start"),
        "effective_end": evidence_by_field.get("temporal_end"),
        "sensitive": False,
        "public_default": True,
        "published_at": None,
        "source_json": {
            "run_id": run_id,
            "artifact_id": str(evidence_by_field["artifact_id"]),
            "source_key": SOURCE_KEY,
            "source_kind": SOURCE_KIND,
            "schema_version": SCHEMA_VERSION,
            "agency": AGENCY,
            "jurisdiction": JURISDICTION,
            "source_record_id": record_id,
            "source_url": evidence_by_field["source_url"],
            "dataset_id": evidence_by_field.get("dataset_id"),
            "dataset_title": evidence_by_field.get("dataset_title"),
            "catalog_modified": evidence_by_field.get("catalog_modified"),
            "downloaded_at": evidence_by_field.get("downloaded_at"),
            "content_sha256": evidence_by_field["content_sha256"],
            "raw_fields": raw_fields_by_column,
            "quality_flags": list(provider_entry.get("quality_flags") or []),
        },
    }


def build_order_referring_record_and_fact(
    provider_entry: Mapping[str, Any],
    *,
    evidence_by_field: Mapping[str, Any],
    row_number: int,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Build one retained source record and one consolidated eligibility fact for a valid NPI."""
    record_key = f"{SOURCE_KEY}:{int(provider_entry['npi'])}"
    record_id = _hash([str(evidence_by_field["run_id"]), record_key])
    flags_by_program = dict(provider_entry["flags_by_program"])
    display_text, eligible_programs = _eligibility_display(flags_by_program)
    value_by_field = _eligibility_value_by_field(flags_by_program, eligible_programs, evidence_by_field)
    source_record_by_field = _build_order_source_record(
        provider_entry,
        record_id=record_id,
        record_key=record_key,
        eligible_programs=eligible_programs,
        evidence_by_field=evidence_by_field,
        row_number=row_number,
    )
    fact_by_field = _build_order_eligibility_fact(
        provider_entry,
        record_id=record_id,
        record_key=record_key,
        display_text=display_text,
        value_by_field=value_by_field,
        evidence_by_field=evidence_by_field,
    )
    return source_record_by_field, fact_by_field


def build_order_referring_artifact(
    *,
    run_id: str,
    source_manifest: Mapping[str, Any],
    evidence_by_field: Mapping[str, Any],
    metrics_by_name: Mapping[str, Any],
) -> dict[str, Any]:
    """Build the single retained ProviderProfileArtifact metadata row for one import run."""
    return {
        "artifact_id": str(evidence_by_field["artifact_id"]),
        "run_id": run_id,
        "source_key": SOURCE_KEY,
        "file_name": "order_referring.csv",
        "source_url": str(evidence_by_field["source_url"]),
        "category": "prescribing_authorizations",
        "content_sha256": str(evidence_by_field["content_sha256"]),
        "content_bytes": int(evidence_by_field["content_bytes"]),
        "metadata_json": {
            "schema_version": SCHEMA_VERSION,
            "source_manifest": copy.deepcopy(dict(source_manifest)),
            "download": copy.deepcopy(dict(evidence_by_field)),
            "metrics": copy.deepcopy(dict(metrics_by_name)),
        },
    }
