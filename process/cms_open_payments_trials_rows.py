# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Bounded streaming staging and fact builders for CMS Open Payments Clinical Trials."""

from __future__ import annotations

import csv
import hashlib
import itertools
import json
import re
import sqlite3
import threading
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from process.cms_order_referring_rows import is_valid_npi
from process.control_cancel import ImportCancelledError
from process.kentucky_profile_acquisition import _reject_symlinks
from process.massachusetts_profile import _hash, _now

IMPORTER = "cms-open-payments-trials"
SOURCE_KEY = "cms-open-payments-trials"
SOURCE_KIND = "cms_open_payments_clinical_trials"
SCHEMA_VERSION = "cms-open-payments-trials/v1"
JURISDICTION = "US"
AGENCY = "Centers for Medicare & Medicaid Services / National Library of Medicine"
COVERAGE_SCOPE = "nationwide_cms_open_payments_research_pi_clinical_trials"
ERROR_PREFIX = "cms_open_payments_trials"
CATEGORIES = ("clinical_trials",)
FACT_TYPE = "clinical_trial_investigator"

MAX_TRIALS_PER_PROVIDER = 50
MAX_CONDITIONS_PER_TRIAL = 10
_BASE_PROGRAM_YEAR = 2000
_MAX_PROGRAM_YEAR = 2060
_SQLITE_CACHE_KIB = 16_384
_SQLITE_INSERT_BATCH_SIZE = 10_000
_CANCEL_CHECK_ROW_INTERVAL = 10_000
_MAX_CSV_ROWS_PER_FILE = 15_000_000
_SQLITE_SIDECAR_SUFFIXES = ("", "-wal", "-shm", "-journal")

_NCT_ID_RE = re.compile(r"^NCT[0-9]{8}$")
_ZERO_NCT_ID = "NCT00000000"
_YEAR_PREFIX_RE = re.compile(r"^(19|20)[0-9]{2}")

_PI_NPI_COLUMNS = (
    "Principal_Investigator_1_NPI",
    "Principal_Investigator_2_NPI",
    "Principal_Investigator_3_NPI",
    "Principal_Investigator_4_NPI",
    "Principal_Investigator_5_NPI",
)
_COVERED_RECIPIENT_TYPE_COL = "Covered_Recipient_Type"
_COVERED_RECIPIENT_NPI_COL = "Covered_Recipient_NPI"
_NCT_COLUMN = "ClinicalTrials_Gov_Identifier"
_PROGRAM_YEAR_COLUMN = "Program_Year"
_REQUIRED_CSV_COLUMNS = frozenset(
    {
        *_PI_NPI_COLUMNS,
        _COVERED_RECIPIENT_TYPE_COL,
        _COVERED_RECIPIENT_NPI_COL,
        _NCT_COLUMN,
    }
)
_INDIVIDUAL_RECIPIENT_TYPES = frozenset(
    {
        "covered recipient physician",
        "covered recipient non-physician practitioner",
    }
)

_STATUS_PRIORITY_BY_CODE: dict[str, int] = {
    "RECRUITING": 0,
    "ACTIVE_NOT_RECRUITING": 1,
    "ENROLLING_BY_INVITATION": 2,
    "NOT_YET_RECRUITING": 3,
    "AVAILABLE": 4,
    "COMPLETED": 5,
    "APPROVED_FOR_MARKETING": 6,
    "SUSPENDED": 7,
    "TERMINATED": 8,
    "WITHDRAWN": 9,
    "NO_LONGER_AVAILABLE": 10,
    "TEMPORARILY_NOT_AVAILABLE": 11,
    "WITHHELD": 12,
    "UNKNOWN": 13,
}
_STATUS_LABEL_BY_CODE: dict[str, str] = {
    "RECRUITING": "Recruiting",
    "ACTIVE_NOT_RECRUITING": "Active, not recruiting",
    "ENROLLING_BY_INVITATION": "Enrolling by invitation",
    "NOT_YET_RECRUITING": "Not yet recruiting",
    "AVAILABLE": "Available",
    "COMPLETED": "Completed",
    "APPROVED_FOR_MARKETING": "Approved for marketing",
    "SUSPENDED": "Suspended",
    "TERMINATED": "Terminated",
    "WITHDRAWN": "Withdrawn",
    "NO_LONGER_AVAILABLE": "No longer available",
    "TEMPORARILY_NOT_AVAILABLE": "Temporarily not available",
    "WITHHELD": "Withheld",
    "UNKNOWN": "Unknown status",
}
_PHASE_LABEL_BY_CODE: dict[str, str] = {
    "EARLY_PHASE1": "Early Phase 1",
    "PHASE1": "Phase 1",
    "PHASE2": "Phase 2",
    "PHASE3": "Phase 3",
    "PHASE4": "Phase 4",
}


@dataclass(frozen=True)
class CsvColumnIndices:
    """Column integer offsets for the strict zero-dollar Open Payments field allowlist."""

    pi_npi_indices: tuple[int, ...]
    recipient_type_index: int
    recipient_npi_index: int
    nct_index: int
    program_year_index: int | None


@dataclass(frozen=True)
class CsvStagingStats:
    """Streaming ingest statistics collected across all selected Open Payments CSV files."""

    stage_db_path: Path
    input_row_count: int
    rows_without_valid_nct: int
    rows_without_valid_npi: int
    invalid_npi_tokens: int
    candidate_npi_count: int
    candidate_link_count: int


@dataclass(frozen=True)
class FinalizedTrialsCohort:
    """Finalized verified Type-1 PI cohort metadata ready for batched Postgres persistence."""

    stage_db_path: Path
    cohort_sha256: str
    verified_provider_count: int
    verified_link_count: int
    selected_provider_count: int


def _clean_text(raw_value: object) -> str:
    return str(raw_value or "").strip()


def parse_valid_nct_id(raw_value: object) -> str | None:
    """Validate and normalize a ClinicalTrials.gov identifier matching ^NCT[0-9]{8}$."""
    cleaned = _clean_text(raw_value).upper()
    if not cleaned or cleaned == _ZERO_NCT_ID:
        return None
    if _NCT_ID_RE.fullmatch(cleaned) is None:
        return None
    return cleaned


def _year_mask_bit(program_year: int) -> int:
    if program_year < _BASE_PROGRAM_YEAR or program_year > _MAX_PROGRAM_YEAR:
        raise ValueError(f"{ERROR_PREFIX}_program_year_invalid:{program_year}")
    return 1 << (program_year - _BASE_PROGRAM_YEAR)


def decode_program_years(years_mask: int) -> list[int]:
    """Expand a packed program-year bitmask into sorted integer program years."""
    return [_BASE_PROGRAM_YEAR + bit for bit in range(62) if years_mask & (1 << bit)]


def extract_year_from_date(raw_date: object) -> int:
    """Return the 4-digit leading year from a ClinicalTrials.gov ISO-like date, or 0."""
    match = _YEAR_PREFIX_RE.match(_clean_text(raw_date))
    return int(match.group(0)) if match is not None else 0


def status_priority(overall_status: object) -> int:
    """Return deterministic clinical relevance priority for a trial overallStatus code."""
    normalized = _clean_text(overall_status).upper()
    return _STATUS_PRIORITY_BY_CODE.get(normalized, 14)


def trial_sort_key(
    nct_id: str,
    max_year: int,
    trial_by_field: Mapping[str, Any],
) -> tuple[int, int, int, str]:
    """Build the deterministic sort key ordering active recruiting trials first."""
    return (
        status_priority(trial_by_field.get("overall_status")),
        -max_year,
        -extract_year_from_date(trial_by_field.get("start_date")),
        nct_id,
    )


def format_phase_summary(phases: Sequence[str]) -> str:
    """Format ClinicalTrials.gov phase tokens cleanly, omitting NA."""
    labels: list[str] = []
    for raw_phase in phases:
        code = _clean_text(raw_phase).upper()
        if not code or code == "NA":
            continue
        label = _PHASE_LABEL_BY_CODE.get(code, code.replace("_", " ").title())
        if label not in labels:
            labels.append(label)
    return "/".join(labels)


def format_status_label(overall_status: object) -> str:
    """Format a ClinicalTrials.gov overallStatus code into readable label text."""
    code = _clean_text(overall_status).upper()
    if not code:
        return ""
    return _STATUS_LABEL_BY_CODE.get(code, code.replace("_", " ").capitalize())


def build_trial_display(nct_id: str, trial_by_field: Mapping[str, Any]) -> str:
    """Render concise human-readable display text for one clinical trial investigator fact."""
    title_text = (
        _clean_text(trial_by_field.get("brief_title"))
        or _clean_text(trial_by_field.get("official_title"))
        or "Clinical study"
    )
    phase_text = format_phase_summary(trial_by_field.get("phases") or ())
    status_text = format_status_label(trial_by_field.get("overall_status"))
    suffix_parts = [part for part in (phase_text, status_text) if part]
    if suffix_parts:
        return f"{nct_id} — {title_text} ({', '.join(suffix_parts)})"
    return f"{nct_id} — {title_text}"


def normalize_ctgov_study(raw_study: Mapping[str, Any]) -> dict[str, Any] | None:
    """Extract normalized zero-dollar protocol metadata from one ClinicalTrials.gov v2 study."""
    protocol = raw_study.get("protocolSection")
    if not isinstance(protocol, Mapping):
        return None
    ident = protocol.get("identificationModule")
    if not isinstance(ident, Mapping):
        return None
    nct_id = parse_valid_nct_id(ident.get("nctId"))
    if nct_id is None:
        return None
    status_mod = protocol.get("statusModule")
    status_by_field = status_mod if isinstance(status_mod, Mapping) else {}
    design_mod = protocol.get("designModule")
    design_by_field = design_mod if isinstance(design_mod, Mapping) else {}
    cond_mod = protocol.get("conditionsModule")
    cond_by_field = cond_mod if isinstance(cond_mod, Mapping) else {}
    sponsor_mod = protocol.get("sponsorCollaboratorsModule")
    lead_sponsor_obj = sponsor_mod.get("leadSponsor") if isinstance(sponsor_mod, Mapping) else None
    lead_sponsor = _clean_text(lead_sponsor_obj.get("name")) or None if isinstance(lead_sponsor_obj, Mapping) else None
    raw_phases = design_by_field.get("phases")
    phases = [
        cleaned
        for raw_phase in (raw_phases if isinstance(raw_phases, list) else [])
        if (cleaned := _clean_text(raw_phase).upper()) and cleaned != "NA"
    ]
    raw_conditions = cond_by_field.get("conditions")
    conditions = [
        cleaned
        for raw_condition in (raw_conditions if isinstance(raw_conditions, list) else [])
        if (cleaned := _clean_text(raw_condition))
    ][:MAX_CONDITIONS_PER_TRIAL]
    return {
        "nct_id": nct_id,
        "brief_title": _clean_text(ident.get("briefTitle")) or None,
        "official_title": _clean_text(ident.get("officialTitle")) or None,
        "overall_status": _clean_text(status_by_field.get("overallStatus")).upper() or None,
        "study_type": _clean_text(design_by_field.get("studyType")).upper() or None,
        "phases": phases,
        "conditions": conditions,
        "lead_sponsor": lead_sponsor,
        "start_date": _date_struct_value(status_by_field.get("startDateStruct")),
        "primary_completion_date": _date_struct_value(status_by_field.get("primaryCompletionDateStruct")),
        "completion_date": _date_struct_value(status_by_field.get("completionDateStruct")),
        "last_update_post_date": _date_struct_value(status_by_field.get("lastUpdatePostDateStruct")),
    }


def _date_struct_value(raw_struct: Any) -> str | None:
    if not isinstance(raw_struct, Mapping):
        return None
    return _clean_text(raw_struct.get("date")) or None


def _resolve_csv_indices(header_row: Sequence[str]) -> CsvColumnIndices:
    index_by_name = {_clean_text(col): idx for idx, col in enumerate(header_row) if _clean_text(col)}
    if not _REQUIRED_CSV_COLUMNS <= set(index_by_name):
        raise RuntimeError(f"{ERROR_PREFIX}_csv_header_invalid")
    return CsvColumnIndices(
        pi_npi_indices=tuple(index_by_name[col] for col in _PI_NPI_COLUMNS),
        recipient_type_index=index_by_name[_COVERED_RECIPIENT_TYPE_COL],
        recipient_npi_index=index_by_name[_COVERED_RECIPIENT_NPI_COL],
        nct_index=index_by_name[_NCT_COLUMN],
        program_year_index=index_by_name.get(_PROGRAM_YEAR_COLUMN),
    )


def _cell(row_values: Sequence[str], index: int) -> str:
    return row_values[index].strip() if index < len(row_values) else ""


def extract_row_pi_npis(
    row_values: Sequence[str],
    indices: CsvColumnIndices,
) -> tuple[list[int], int]:
    """Extract deduplicated valid PI NPIs, falling back to individual Covered Recipient only when all 5 PIs are blank."""
    pi_tokens = [_cell(row_values, idx) for idx in indices.pi_npi_indices]
    valid_npis: list[int] = []
    seen_npis: set[int] = set()
    invalid_tokens = 0
    has_any_pi_token = False
    for token in pi_tokens:
        if not token:
            continue
        has_any_pi_token = True
        if is_valid_npi(token):
            npi_int = int(token)
            if npi_int not in seen_npis:
                seen_npis.add(npi_int)
                valid_npis.append(npi_int)
        else:
            invalid_tokens += 1
    if has_any_pi_token:
        return valid_npis, invalid_tokens
    recipient_type = _cell(row_values, indices.recipient_type_index).casefold()
    if recipient_type not in _INDIVIDUAL_RECIPIENT_TYPES:
        return [], invalid_tokens
    recipient_token = _cell(row_values, indices.recipient_npi_index)
    if not recipient_token:
        return [], invalid_tokens
    if is_valid_npi(recipient_token):
        return [int(recipient_token)], invalid_tokens
    return [], invalid_tokens + 1


def _raise_if_cancel_event(cancel_event: threading.Event | None) -> None:
    if cancel_event is not None and cancel_event.is_set():
        raise ImportCancelledError(f"{ERROR_PREFIX}_cancelled")


def cleanup_stage_db(stage_db_path: Path) -> None:
    """Remove transient SQLite staging database and any WAL/SHM/journal sidecar files."""
    for suffix in _SQLITE_SIDECAR_SUFFIXES:
        Path(f"{stage_db_path}{suffix}").unlink(missing_ok=True)


def _open_stage_sqlite(stage_db_path: Path) -> sqlite3.Connection:
    _reject_symlinks(stage_db_path)
    conn = sqlite3.connect(stage_db_path)
    conn.execute("PRAGMA journal_mode = OFF")
    conn.execute("PRAGMA synchronous = OFF")
    conn.execute("PRAGMA temp_store = FILE")
    conn.execute(f"PRAGMA cache_size = -{_SQLITE_CACHE_KIB}")
    return conn


def _flush_link_batch(
    conn: sqlite3.Connection,
    pending_links: list[tuple[int, str, int, int, int, int]],
) -> None:
    if not pending_links:
        return
    conn.executemany(
        """
        INSERT INTO pi_trial_links (npi, nct_id, min_year, max_year, years_mask, cms_row_count)
        VALUES (?, ?, ?, ?, ?, ?)
        ON CONFLICT (npi, nct_id) DO UPDATE SET
            min_year = MIN(pi_trial_links.min_year, excluded.min_year),
            max_year = MAX(pi_trial_links.max_year, excluded.max_year),
            years_mask = pi_trial_links.years_mask | excluded.years_mask,
            cms_row_count = pi_trial_links.cms_row_count + excluded.cms_row_count
        """,
        pending_links,
    )
    conn.commit()
    pending_links.clear()


def _parse_row_year(row_values: Sequence[str], indices: CsvColumnIndices, default_year: int) -> int:
    if indices.program_year_index is None:
        return default_year
    raw_year = _cell(row_values, indices.program_year_index)
    if raw_year.isdigit():
        parsed = int(raw_year)
        if _BASE_PROGRAM_YEAR <= parsed <= _MAX_PROGRAM_YEAR:
            return parsed
    return default_year


def _ingest_one_csv(
    conn: sqlite3.Connection,
    csv_path: Path,
    default_year: int,
    *,
    max_rows: int,
    cancel_event: threading.Event | None = None,
    cancel_check_interval: int = _CANCEL_CHECK_ROW_INTERVAL,
) -> tuple[int, int, int, int]:
    _reject_symlinks(csv_path)
    _raise_if_cancel_event(cancel_event)
    input_rows = 0
    rows_without_valid_nct = 0
    rows_without_valid_npi = 0
    invalid_npi_tokens = 0
    pending_links: list[tuple[int, str, int, int, int, int]] = []
    with csv_path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.reader(handle)
        header_row = next(reader, None)
        if not header_row:
            raise RuntimeError(f"{ERROR_PREFIX}_csv_header_missing")
        indices = _resolve_csv_indices(header_row)
        for row_values in reader:
            input_rows += 1
            if cancel_check_interval > 0 and input_rows % cancel_check_interval == 0:
                _raise_if_cancel_event(cancel_event)
            if input_rows > max_rows:
                raise RuntimeError(f"{ERROR_PREFIX}_row_limit_exceeded")
            nct_id = parse_valid_nct_id(_cell(row_values, indices.nct_index))
            if nct_id is None:
                rows_without_valid_nct += 1
                continue
            row_npis, row_invalid = extract_row_pi_npis(row_values, indices)
            invalid_npi_tokens += row_invalid
            if not row_npis:
                rows_without_valid_npi += 1
                continue
            row_year = _parse_row_year(row_values, indices, default_year)
            year_bit = _year_mask_bit(row_year)
            for npi_int in row_npis:
                pending_links.append((npi_int, nct_id, row_year, row_year, year_bit, 1))
            if len(pending_links) >= _SQLITE_INSERT_BATCH_SIZE:
                _raise_if_cancel_event(cancel_event)
                _flush_link_batch(conn, pending_links)
    _raise_if_cancel_event(cancel_event)
    _flush_link_batch(conn, pending_links)
    return input_rows, rows_without_valid_nct, rows_without_valid_npi, invalid_npi_tokens


def _create_stage_tables(conn: sqlite3.Connection) -> None:
    conn.execute(
        """
        CREATE TABLE pi_trial_links (
            npi INTEGER NOT NULL,
            nct_id TEXT NOT NULL,
            min_year INTEGER NOT NULL,
            max_year INTEGER NOT NULL,
            years_mask INTEGER NOT NULL,
            cms_row_count INTEGER NOT NULL,
            PRIMARY KEY (npi, nct_id)
        )
        """
    )
    conn.execute("CREATE TABLE verified_type1_npis (npi INTEGER PRIMARY KEY)")
    conn.execute("CREATE TABLE verified_trials (nct_id TEXT PRIMARY KEY, metadata_json TEXT NOT NULL)")


def stage_open_payments_csvs(
    csv_inputs: Sequence[tuple[int, Path]],
    stage_db_path: Path,
    *,
    max_rows_per_file: int = _MAX_CSV_ROWS_PER_FILE,
    cancel_event: threading.Event | None = None,
    cancel_check_interval: int = _CANCEL_CHECK_ROW_INTERVAL,
) -> CsvStagingStats:
    """Stream zero-dollar PI-to-NCT links from Open Payments CSV files into disk-backed SQLite."""
    if not csv_inputs:
        raise RuntimeError(f"{ERROR_PREFIX}_csv_inputs_empty")
    _raise_if_cancel_event(cancel_event)
    cleanup_stage_db(stage_db_path)
    conn = _open_stage_sqlite(stage_db_path)
    try:
        _create_stage_tables(conn)
        total_rows = 0
        total_missing_nct = 0
        total_missing_npi = 0
        total_invalid_tokens = 0
        for default_year, csv_path in csv_inputs:
            rows_in, no_nct, no_npi, bad_tokens = _ingest_one_csv(
                conn,
                csv_path,
                default_year,
                max_rows=max_rows_per_file,
                cancel_event=cancel_event,
                cancel_check_interval=cancel_check_interval,
            )
            total_rows += rows_in
            total_missing_nct += no_nct
            total_missing_npi += no_npi
            total_invalid_tokens += bad_tokens
        _raise_if_cancel_event(cancel_event)
        conn.execute("CREATE INDEX idx_pi_trial_links_nct ON pi_trial_links (nct_id)")
        conn.commit()
        candidate_npis = int(conn.execute("SELECT count(DISTINCT npi) FROM pi_trial_links").fetchone()[0])
        candidate_links = int(conn.execute("SELECT count(*) FROM pi_trial_links").fetchone()[0])
        if candidate_npis <= 0:
            raise RuntimeError(f"{ERROR_PREFIX}_cohort_empty")
        return CsvStagingStats(
            stage_db_path=stage_db_path,
            input_row_count=total_rows,
            rows_without_valid_nct=total_missing_nct,
            rows_without_valid_npi=total_missing_npi,
            invalid_npi_tokens=total_invalid_tokens,
            candidate_npi_count=candidate_npis,
            candidate_link_count=candidate_links,
        )
    finally:
        conn.close()


def fetch_candidate_npi_batch(
    stage_db_path: Path,
    *,
    after_npi: int | None = None,
    batch_size: int = 5_000,
) -> list[int]:
    """Return the next keyset-paginated batch of sorted distinct candidate PI NPIs."""
    conn = _open_stage_sqlite(stage_db_path)
    try:
        if after_npi is None:
            cursor = conn.execute(
                "SELECT DISTINCT npi FROM pi_trial_links ORDER BY npi LIMIT ?",
                (batch_size,),
            )
        else:
            cursor = conn.execute(
                "SELECT DISTINCT npi FROM pi_trial_links WHERE npi > ? ORDER BY npi LIMIT ?",
                (after_npi, batch_size),
            )
        return [int(row[0]) for row in cursor.fetchall()]
    finally:
        conn.close()


def iter_candidate_npi_batches(stage_db_path: Path, *, batch_size: int = 5_000) -> Iterator[list[int]]:
    """Yield sorted distinct candidate PI NPIs from SQLite in bounded batches."""
    conn = _open_stage_sqlite(stage_db_path)
    try:
        cursor = conn.execute("SELECT DISTINCT npi FROM pi_trial_links ORDER BY npi")
        while True:
            rows = cursor.fetchmany(batch_size)
            if not rows:
                break
            yield [int(row[0]) for row in rows]
    finally:
        conn.close()


def filter_stage_type1_npis(
    stage_db_path: Path,
    verified_type1_npis: Sequence[int],
    *,
    cancel_event: threading.Event | None = None,
) -> tuple[int, int]:
    """Prune non-Type-1 NPIs from pi_trial_links and return (remaining_npis, excluded_npis)."""
    _raise_if_cancel_event(cancel_event)
    conn = _open_stage_sqlite(stage_db_path)
    try:
        before_npis = int(conn.execute("SELECT count(DISTINCT npi) FROM pi_trial_links").fetchone()[0])
        conn.execute("DELETE FROM verified_type1_npis")
        for offset in range(0, len(verified_type1_npis), _SQLITE_INSERT_BATCH_SIZE):
            _raise_if_cancel_event(cancel_event)
            npi_rows = [(int(npi),) for npi in verified_type1_npis[offset : offset + _SQLITE_INSERT_BATCH_SIZE]]
            conn.executemany("INSERT OR IGNORE INTO verified_type1_npis (npi) VALUES (?)", npi_rows)
        _raise_if_cancel_event(cancel_event)
        conn.execute("DELETE FROM pi_trial_links WHERE npi NOT IN (SELECT npi FROM verified_type1_npis)")
        conn.commit()
        after_npis = int(conn.execute("SELECT count(DISTINCT npi) FROM pi_trial_links").fetchone()[0])
        if after_npis <= 0:
            raise RuntimeError(f"{ERROR_PREFIX}_type1_cohort_empty")
        return after_npis, max(0, before_npis - after_npis)
    finally:
        conn.close()


def select_candidate_nct_ids(stage_db_path: Path, *, preview_provider_cap: int | None = None) -> list[str]:
    """Return sorted distinct NCT IDs requiring ClinicalTrials.gov v2 verification."""
    conn = _open_stage_sqlite(stage_db_path)
    try:
        if preview_provider_cap is not None:
            cursor = conn.execute(
                """
                SELECT DISTINCT l.nct_id
                  FROM pi_trial_links l
                 WHERE l.npi IN (
                     SELECT DISTINCT npi FROM pi_trial_links ORDER BY npi LIMIT ?
                 )
                 ORDER BY l.nct_id
                """,
                (preview_provider_cap,),
            )
        else:
            cursor = conn.execute("SELECT DISTINCT nct_id FROM pi_trial_links ORDER BY nct_id")
        return [str(row[0]) for row in cursor.fetchall()]
    finally:
        conn.close()


def store_verified_trials(
    stage_db_path: Path,
    verified_trials_by_nct: Mapping[str, Mapping[str, Any]],
    *,
    cancel_event: threading.Event | None = None,
) -> tuple[int, int]:
    """Persist ClinicalTrials.gov-verified studies and prune unverified NCT links fail-closed."""
    _raise_if_cancel_event(cancel_event)
    conn = _open_stage_sqlite(stage_db_path)
    try:
        before_links = int(conn.execute("SELECT count(*) FROM pi_trial_links").fetchone()[0])
        conn.execute("DELETE FROM verified_trials")
        study_rows = [
            (nct_id, json.dumps(study_by_field, sort_keys=True, separators=(",", ":")))
            for nct_id, study_by_field in sorted(verified_trials_by_nct.items())
        ]
        for offset in range(0, len(study_rows), _SQLITE_INSERT_BATCH_SIZE):
            _raise_if_cancel_event(cancel_event)
            conn.executemany(
                "INSERT INTO verified_trials (nct_id, metadata_json) VALUES (?, ?)",
                study_rows[offset : offset + _SQLITE_INSERT_BATCH_SIZE],
            )
        _raise_if_cancel_event(cancel_event)
        conn.execute("DELETE FROM pi_trial_links WHERE nct_id NOT IN (SELECT nct_id FROM verified_trials)")
        conn.commit()
        after_links = int(conn.execute("SELECT count(*) FROM pi_trial_links").fetchone()[0])
        if after_links <= 0:
            raise RuntimeError(f"{ERROR_PREFIX}_verified_trials_empty")
        return after_links, max(0, before_links - after_links)
    finally:
        conn.close()


def finalize_staged_cohort(
    stage_db_path: Path,
    *,
    max_providers: int | None = None,
    cancel_event: threading.Event | None = None,
) -> FinalizedTrialsCohort:
    """Compute deterministic cohort hash and verified Type-1 PI counts after CT.gov pruning."""
    _raise_if_cancel_event(cancel_event)
    conn = _open_stage_sqlite(stage_db_path)
    try:
        digest = hashlib.sha256()
        provider_count = 0
        link_count = 0
        last_npi: int | None = None
        cursor = conn.execute("SELECT npi, nct_id, years_mask FROM pi_trial_links ORDER BY npi, nct_id")
        while True:
            _raise_if_cancel_event(cancel_event)
            link_rows = cursor.fetchmany(_SQLITE_INSERT_BATCH_SIZE)
            if not link_rows:
                break
            for npi_val, nct_id, years_mask in link_rows:
                npi_int = int(npi_val)
                if npi_int != last_npi:
                    provider_count += 1
                    last_npi = npi_int
                link_count += 1
                digest.update(f"{npi_int}:{nct_id}:{int(years_mask)}\n".encode("ascii"))
        if provider_count <= 0:
            raise RuntimeError(f"{ERROR_PREFIX}_verified_cohort_empty")
        selected_count = min(max_providers, provider_count) if max_providers is not None else provider_count
        return FinalizedTrialsCohort(
            stage_db_path=stage_db_path,
            cohort_sha256=digest.hexdigest(),
            verified_provider_count=provider_count,
            verified_link_count=link_count,
            selected_provider_count=selected_count,
        )
    finally:
        conn.close()


def _iter_cursor_trial_rows(cursor: sqlite3.Cursor) -> Iterator[tuple[int, dict[str, Any]]]:
    while True:
        joined_rows = cursor.fetchmany(_SQLITE_INSERT_BATCH_SIZE)
        if not joined_rows:
            break
        for npi_val, nct_id, min_year, max_year, years_mask, cms_rows, metadata_json in joined_rows:
            yield (
                int(npi_val),
                {
                    "nct_id": str(nct_id),
                    "min_year": int(min_year),
                    "max_year": int(max_year),
                    "program_years": decode_program_years(int(years_mask)),
                    "cms_row_count": int(cms_rows),
                    "trial": json.loads(metadata_json),
                },
            )


def _iter_joined_trial_rows(conn: sqlite3.Connection) -> Iterator[tuple[int, dict[str, Any]]]:
    cursor = conn.execute(
        """
        SELECT l.npi, l.nct_id, l.min_year, l.max_year, l.years_mask, l.cms_row_count, t.metadata_json
          FROM pi_trial_links l
          JOIN verified_trials t ON t.nct_id = l.nct_id
         ORDER BY l.npi, l.nct_id
        """
    )
    yield from _iter_cursor_trial_rows(cursor)


def fetch_staged_provider_batch(
    stage_db_path: Path,
    *,
    after_npi: int | None = None,
    batch_size: int = 2_000,
) -> list[dict[str, Any]]:
    """Return the next keyset-paginated batch of grouped, top-50-capped provider trial entries."""
    conn = _open_stage_sqlite(stage_db_path)
    try:
        if after_npi is None:
            npi_rows = conn.execute(
                "SELECT DISTINCT npi FROM pi_trial_links ORDER BY npi LIMIT ?",
                (batch_size,),
            ).fetchall()
        else:
            npi_rows = conn.execute(
                "SELECT DISTINCT npi FROM pi_trial_links WHERE npi > ? ORDER BY npi LIMIT ?",
                (after_npi, batch_size),
            ).fetchall()
        if not npi_rows:
            return []
        first_npi = int(npi_rows[0][0])
        last_npi = int(npi_rows[-1][0])
        cursor = conn.execute(
            """
            SELECT l.npi, l.nct_id, l.min_year, l.max_year, l.years_mask, l.cms_row_count, t.metadata_json
              FROM pi_trial_links l
              JOIN verified_trials t ON t.nct_id = l.nct_id
             WHERE l.npi >= ? AND l.npi <= ?
             ORDER BY l.npi, l.nct_id
            """,
            (first_npi, last_npi),
        )
        return [
            _collapse_provider_entry(npi_int, [pair[1] for pair in group_iter])
            for npi_int, group_iter in itertools.groupby(_iter_cursor_trial_rows(cursor), key=lambda pair: pair[0])
        ]
    finally:
        conn.close()


def iter_staged_provider_batches(
    stage_db_path: Path,
    *,
    batch_size: int = 2_000,
    limit: int | None = None,
) -> Iterator[list[dict[str, Any]]]:
    """Stream grouped, sorted, top-50-capped provider trial entries from SQLite."""
    conn = _open_stage_sqlite(stage_db_path)
    try:
        batch_entries: list[dict[str, Any]] = []
        emitted_providers = 0
        for npi_int, group_iter in itertools.groupby(_iter_joined_trial_rows(conn), key=lambda pair: pair[0]):
            provider_trials = [pair[1] for pair in group_iter]
            batch_entries.append(_collapse_provider_entry(npi_int, provider_trials))
            emitted_providers += 1
            if len(batch_entries) >= batch_size:
                yield batch_entries
                batch_entries = []
            if limit is not None and emitted_providers >= limit:
                break
        if batch_entries:
            yield batch_entries
    finally:
        conn.close()


def _collapse_provider_entry(npi_int: int, trials: list[dict[str, Any]]) -> dict[str, Any]:
    ordered_trials = sorted(
        trials,
        key=lambda trial_entry: trial_sort_key(trial_entry["nct_id"], trial_entry["max_year"], trial_entry["trial"]),
    )
    total_verified = len(ordered_trials)
    is_capped = total_verified > MAX_TRIALS_PER_PROVIDER
    emitted_trials = ordered_trials[:MAX_TRIALS_PER_PROVIDER]
    return {
        "npi": npi_int,
        "npi_str": str(npi_int),
        "total_verified_trials": total_verified,
        "is_capped": is_capped,
        "trials": emitted_trials,
    }


def _build_fact_value(nct_id: str, trial_by_field: Mapping[str, Any], program_years: list[int]) -> dict[str, Any]:
    return {
        "nct_id": nct_id,
        "url": f"https://clinicaltrials.gov/study/{nct_id}",
        "investigator_role": "principal_investigator",
        "program_years": program_years,
        "brief_title": trial_by_field.get("brief_title"),
        "overall_status": trial_by_field.get("overall_status"),
        "study_type": trial_by_field.get("study_type"),
        "phases": list(trial_by_field.get("phases") or []),
        "conditions": list(trial_by_field.get("conditions") or [])[:MAX_CONDITIONS_PER_TRIAL],
        "lead_sponsor": trial_by_field.get("lead_sponsor"),
        "start_date": trial_by_field.get("start_date"),
        "primary_completion_date": trial_by_field.get("primary_completion_date"),
        "completion_date": trial_by_field.get("completion_date"),
        "clinicaltrials_verified": True,
    }


def _build_trial_fact(
    provider_entry: Mapping[str, Any],
    trial_item: Mapping[str, Any],
    *,
    run_id: str,
    record_id: str,
    source_record_key: str,
    snapshot_sha256: str,
    published_at: Any,
) -> dict[str, Any]:
    """Build one zero-dollar clinical_trial_investigator ProviderProfileFact row."""
    nct_id = str(trial_item["nct_id"])
    trial_by_field = trial_item["trial"]
    program_years = list(trial_item["program_years"])
    quality_flags = ["provider_trial_list_capped_top_50"] if provider_entry["is_capped"] else []
    logical_fact_key = _hash([source_record_key, CATEGORIES[0], nct_id])
    source_by_field: dict[str, Any] = {
        "source_key": SOURCE_KEY,
        "source_kind": SOURCE_KIND,
        "agency": AGENCY,
        "jurisdiction": JURISDICTION,
        "coverage_scope": COVERAGE_SCOPE,
        "registry_generation": snapshot_sha256,
        "schema_version": SCHEMA_VERSION,
        "run_id": run_id,
        "source_record_id": record_id,
        "nct_id": nct_id,
        "program_years": program_years,
        "cms_row_count": int(trial_item["cms_row_count"]),
        "ctgov_last_update_post_date": trial_by_field.get("last_update_post_date"),
        "quality_flags": quality_flags,
    }
    return {
        "fact_id": _hash([run_id, record_id, logical_fact_key]),
        "run_id": run_id,
        "source_record_id": record_id,
        "npi": int(provider_entry["npi"]),
        "logical_fact_key": logical_fact_key,
        "category": CATEGORIES[0],
        "fact_type": FACT_TYPE,
        "display": build_trial_display(nct_id, trial_by_field),
        "value_json": _build_fact_value(nct_id, trial_by_field, program_years),
        "availability": "available",
        "assertion_type": "cms_reported",
        "verification_status": "source",
        "effective_start": trial_by_field.get("start_date"),
        "effective_end": trial_by_field.get("completion_date") or trial_by_field.get("primary_completion_date"),
        "source_json": source_by_field,
        "sensitive": False,
        "public_default": True,
        "published_at": published_at,
    }


def _build_source_record(
    provider_entry: Mapping[str, Any],
    *,
    run_id: str,
    artifact_id: str,
    record_id: str,
    source_record_key: str,
    snapshot_sha256: str,
) -> dict[str, Any]:
    npi_int = int(provider_entry["npi"])
    npi_str = str(provider_entry["npi_str"])
    trial_link_summaries = [
        {
            "nct_id": trial_entry["nct_id"],
            "program_years": trial_entry["program_years"],
            "cms_row_count": trial_entry["cms_row_count"],
        }
        for trial_entry in provider_entry["trials"]
    ]
    return {
        "record_id": record_id,
        "run_id": run_id,
        "artifact_id": artifact_id,
        "source_key": SOURCE_KEY,
        "source_record_key": source_record_key,
        "license_number": npi_str,
        "raw_payload": {"npi": npi_str, "trial_links": trial_link_summaries},
        "normalized_payload": {
            "schema_version": SCHEMA_VERSION,
            "visibility": "public",
            "npi": npi_int,
            "verified_trial_count": int(provider_entry["total_verified_trials"]),
            "emitted_trial_count": len(provider_entry["trials"]),
            "capped": bool(provider_entry["is_capped"]),
        },
        "matched_npi": npi_int,
        "match_status": "deterministic",
        "match_evidence": {
            "method": "cms_open_payments_npi_type1_and_ctgov_v2",
            "snapshot_sha256": snapshot_sha256,
        },
    }


def build_trial_record_and_facts(
    provider_entry: Mapping[str, Any],
    *,
    evidence_by_field: Mapping[str, Any],
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Build one ProviderProfileSourceRecord and up to 50 clinical_trial_investigator facts for one PI NPI."""
    npi_str = str(provider_entry["npi_str"])
    run_id = str(evidence_by_field["run_id"])
    artifact_id = str(evidence_by_field["artifact_id"])
    snapshot_sha256 = str(evidence_by_field["snapshot_sha256"])
    published_at = evidence_by_field["published_at"]
    source_record_key = f"{SOURCE_KEY}:{npi_str}"
    record_id = _hash([run_id, source_record_key])
    source_record_by_field = _build_source_record(
        provider_entry,
        run_id=run_id,
        artifact_id=artifact_id,
        record_id=record_id,
        source_record_key=source_record_key,
        snapshot_sha256=snapshot_sha256,
    )
    facts = [
        _build_trial_fact(
            provider_entry,
            trial_entry,
            run_id=run_id,
            record_id=record_id,
            source_record_key=source_record_key,
            snapshot_sha256=snapshot_sha256,
            published_at=published_at,
        )
        for trial_entry in provider_entry["trials"]
    ]
    return source_record_by_field, facts


def build_trials_artifact(
    *,
    run_id: str,
    source_manifest: Mapping[str, Any],
    evidence_by_field: Mapping[str, Any],
    metrics_by_name: Mapping[str, Any],
) -> dict[str, Any]:
    """Build the retained ProviderProfileArtifact metadata record for one run."""
    return {
        "artifact_id": str(evidence_by_field["artifact_id"]),
        "run_id": run_id,
        "source_key": SOURCE_KEY,
        "file_name": "manifest.json",
        "source_url": str(evidence_by_field["source_url"]),
        "category": CATEGORIES[0],
        "content_sha256": str(evidence_by_field["snapshot_sha256"]),
        "content_bytes": int(evidence_by_field["total_content_bytes"]),
        "metadata_json": {
            "schema_version": SCHEMA_VERSION,
            "source_key": SOURCE_KEY,
            "source_manifest": dict(source_manifest),
            "datasets": list(evidence_by_field["datasets"]),
            "metrics": dict(metrics_by_name),
            "published_at": _now().isoformat(),
        },
    }
