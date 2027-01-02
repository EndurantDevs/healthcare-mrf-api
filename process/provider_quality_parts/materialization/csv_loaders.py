# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""QPP and SVI CSV row parsing and batched staging loaders."""

from __future__ import annotations

import datetime
import json
import time
from collections.abc import Mapping
from typing import Any

from aiocsv import AsyncDictReader
from aiofiles import open as async_text_open

from process.provider_quality_parts.materialization.compat import (
    facade_logger,
    provider_quality_facade,
)

_QPP_NPI_FIELDS = (
    "npi",
    "clinician_npi",
    "clinician npi",
    "organization_npi",
    "group_practice_npi",
)
_QPP_YEAR_FIELDS = (
    "year",
    "performance_year",
    "performance year",
    "reporting_year",
    "reporting year",
)
_QPP_ORG_PAC_FIELDS = (
    "org_pac_id",
    "org pac id",
    "facility_affiliations_certification_number",
    "group_pac_id",
)
_QPP_SOURCE_TRACK_FIELDS = (
    "source",
    "attribution_type",
    "reporting_source",
    "submission_type",
)
_QPP_SCORE_FIELDS = {
    "quality_score": (
        "quality_score",
        "quality score",
        "quality",
        "quality_percent",
        "quality_category_score",
        "quality category score",
        "quality_performance_category_score",
        "quality performance category score",
    ),
    "cost_score": (
        "cost_score",
        "cost score",
        "cost",
        "cost_percent",
        "cost_category_score",
        "cost category score",
        "cost_performance_category_score",
        "cost performance category score",
    ),
    "final_score": (
        "final_score",
        "final score",
        "final",
        "final_percent",
        "final_mips_score",
        "final mips score",
        "finalscore",
        "final score performance year",
    ),
}


def _extract_qpp_score(csv_row: dict[str, Any], *keys: str) -> float | None:
    """Extract and range-check a 0-100 QPP score value from case-insensitive CSV keys."""
    pq = provider_quality_facade()
    raw_val = pq._pick_first_ci(csv_row, *keys)
    if isinstance(raw_val, str):
        cleaned = raw_val.strip()
        if cleaned.endswith("%"):
            cleaned = cleaned[:-1]
        raw_val = cleaned
    score_val = pq._to_float(raw_val)
    if score_val is not None and (score_val < 0.0 or score_val > 100.0):
        return None
    return score_val


def _normalize_qpp_source_track(raw_source: Any) -> str:
    """Normalize a QPP reporting source string into a canonical attribution track."""
    normalized = str(raw_source or "").strip().lower()
    if not normalized:
        return "unknown"
    if "apm" in normalized:
        return "apm"
    if "individual" in normalized:
        return "individual"
    if "virtual" in normalized:
        return "virtual_group"
    if "subgroup" in normalized:
        return "subgroup"
    if "group" in normalized:
        return "group"
    return "unknown"


def _qpp_entry(
    qpp_csv_fields: dict[str, Any],
    reporting_year: int,
) -> dict[str, Any] | None:
    """Parse one QPP CSV row into a staging dictionary or None when invalid/out-of-year."""
    pq = provider_quality_facade()
    npi = pq._to_npi(pq._pick_first_ci(qpp_csv_fields, *_QPP_NPI_FIELDS))
    if npi is None:
        return None
    year = pq._to_int(pq._pick_first_ci(qpp_csv_fields, *_QPP_YEAR_FIELDS))
    if year is not None and year != reporting_year:
        return None
    raw_org_pac = pq._pick_first_ci(qpp_csv_fields, *_QPP_ORG_PAC_FIELDS)
    org_pac_id = str(raw_org_pac).strip()[:32] if raw_org_pac not in (None, "") else None
    source_track = _normalize_qpp_source_track(pq._pick_first_ci(qpp_csv_fields, *_QPP_SOURCE_TRACK_FIELDS))
    return {
        "npi": npi,
        "year": max(year or reporting_year, 2013),
        "org_pac_id": org_pac_id,
        "source_track": source_track,
        **{
            score_name: _extract_qpp_score(qpp_csv_fields, *source_fields)
            for score_name, source_fields in _QPP_SCORE_FIELDS.items()
        },
        "raw_json_text": json.dumps(
            {str(key): field_val for key, field_val in qpp_csv_fields.items()},
            ensure_ascii=True,
            sort_keys=True,
        ),
        "updated_at": datetime.datetime.now(datetime.UTC).replace(tzinfo=None),
    }


def _qpp_raw_entry_projection(
    qpp_entry: Mapping[str, Any],
    *,
    chunk_id: str | None = None,
) -> dict[str, Any]:
    """Project a parsed QPP entry onto the append-only raw staging table schema."""
    return {
        "npi": qpp_entry["npi"],
        "year": qpp_entry["year"],
        "chunk_id": chunk_id,
        "org_pac_id": qpp_entry.get("org_pac_id"),
        "source_track": qpp_entry.get("source_track"),
        "quality_score": qpp_entry.get("quality_score"),
        "cost_score": qpp_entry.get("cost_score"),
        "final_score": qpp_entry.get("final_score"),
        "source": qpp_entry.get("source") or "cms_qpp_ec_score",
        "raw_json_text": qpp_entry.get("raw_json_text"),
    }


async def _flush_qpp_entries(
    qpp_entries: list[dict[str, Any]],
    qpp_cls: type,
    *,
    is_raw_append: bool = False,
    chunk_id: str | None = None,
) -> None:
    """Flush buffered QPP rows via raw COPY append or deduplicated upsert."""
    if not qpp_entries:
        return
    pq = provider_quality_facade()
    if is_raw_append:
        raw_qpp_entries = [_qpp_raw_entry_projection(entry, chunk_id=chunk_id) for entry in qpp_entries]
        await pq._push_objects_with_retry(raw_qpp_entries, qpp_cls, rewrite=False, use_copy=True)
    else:
        entry_by_identity = {(entry.get("npi"), entry.get("year")): entry for entry in qpp_entries}
        await pq._push_objects_with_retry(list(entry_by_identity.values()), qpp_cls)
    qpp_entries.clear()


def _missing_svi_zcta_example(svi_csv_fields: dict[str, Any]) -> str:
    """Summarize missing-ZCTA fields from one SVI CSV row for ingest diagnostics."""
    zcta_field_by_name = {
        "FIPS": svi_csv_fields.get("FIPS"),
        "LOCATION": svi_csv_fields.get("LOCATION"),
        "ZCTA": svi_csv_fields.get("ZCTA"),
        "ZCTA5": svi_csv_fields.get("ZCTA5"),
        "ZIP": svi_csv_fields.get("ZIP"),
    }
    present_zcta_field_by_name = {
        key: field_value for key, field_value in zcta_field_by_name.items() if field_value not in (None, "")
    }
    if not present_zcta_field_by_name:
        present_zcta_field_by_name = {"keys": list(svi_csv_fields.keys())[:6]}
    return json.dumps(present_zcta_field_by_name, ensure_ascii=True)[:220]


async def _load_qpp_rows(
    path: str,
    qpp_cls: type,
    reporting_year: int,
    test_mode: bool,
    *,
    is_raw_append: bool = False,
    chunk_id: str | None = None,
    test_row_limit: int | None = None,
) -> None:
    """Load normalized QPP provider rows from one source artifact."""
    pq = provider_quality_facade()
    qpp_entries: list[dict[str, Any]] = []
    accepted = 0
    effective_row_limit = test_row_limit if test_row_limit is not None else pq.PROVIDER_QUALITY_TEST_QPP_ROWS
    progress_start = time.monotonic()
    progress_last = progress_start

    async with async_text_open(path, encoding="utf-8-sig", newline="") as handle:
        reader = AsyncDictReader(handle)
        row_number = 0
        async for qpp_csv_fields in reader:
            row_number += 1
            now = time.monotonic()
            if now - progress_last >= pq.ROW_PROGRESS_INTERVAL_SECONDS:
                pq._print_row_progress("qpp_provider", row_number, accepted, progress_start)
                progress_last = now

            qpp_entry = pq._qpp_entry(qpp_csv_fields, reporting_year)
            if qpp_entry is None:
                continue
            qpp_entries.append(qpp_entry)
            accepted += 1
            if len(qpp_entries) >= pq.IMPORT_BATCH_SIZE:
                await _flush_qpp_entries(qpp_entries, qpp_cls, is_raw_append=is_raw_append, chunk_id=chunk_id)

            if test_mode and accepted >= effective_row_limit:
                break

    await _flush_qpp_entries(qpp_entries, qpp_cls, is_raw_append=is_raw_append, chunk_id=chunk_id)
    pq._print_row_progress("qpp_provider", row_number, accepted, progress_start, final=True)


def _svi_entry(
    svi_csv_fields: Mapping[str, Any],
    reporting_year: int,
    *,
    release_year: int | None = None,
) -> dict[str, Any] | None:
    """Parse one CDC SVI CSV row into a staging dictionary or None when ZCTA is missing."""
    pq = provider_quality_facade()
    zcta = pq._normalize_zcta(
        pq._pick_first(
            svi_csv_fields,
            "zcta",
            "ZCTA",
            "ZCTA5",
            "ZIP",
            "zip",
            "FIPS",
            "fips",
            "LOCATION",
            "location",
        )
    )
    if not zcta:
        return None
    csv_vintage_year = pq._to_int(pq._pick_first(svi_csv_fields, "year", "Year"))
    resolved_release_year = release_year if release_year is not None else (csv_vintage_year or pq.SVI_RELEASE_YEAR)
    return {
        "zcta": zcta,
        "year": max(int(reporting_year), 2013),
        "release_year": resolved_release_year,
        "svi_overall": pq._to_svi_float(pq._pick_first(svi_csv_fields, "svi_overall", "RPL_THEMES", "SVI Overall")),
        "svi_socioeconomic": pq._to_svi_float(
            pq._pick_first(svi_csv_fields, "svi_socioeconomic", "RPL_THEME1", "SVI Theme 1")
        ),
        "svi_household": pq._to_svi_float(pq._pick_first(svi_csv_fields, "svi_household", "RPL_THEME2", "SVI Theme 2")),
        "svi_minority": pq._to_svi_float(pq._pick_first(svi_csv_fields, "svi_minority", "RPL_THEME3", "SVI Theme 3")),
        "svi_housing": pq._to_svi_float(pq._pick_first(svi_csv_fields, "svi_housing", "RPL_THEME4", "SVI Theme 4")),
        "updated_at": datetime.datetime.now(datetime.UTC).replace(tzinfo=None),
    }


async def _flush_svi_entries(svi_entries: list[dict[str, Any]], svi_cls: type) -> None:
    """Flush buffered SVI rows deduplicated by (zcta, year)."""
    if not svi_entries:
        return
    pq = provider_quality_facade()
    svi_entry_by_identity = {(svi_entry.get("zcta"), svi_entry.get("year")): svi_entry for svi_entry in svi_entries}
    await pq._push_objects_with_retry(list(svi_entry_by_identity.values()), svi_cls)
    svi_entries.clear()


def _log_svi_ingest_summary(
    path: str,
    reporting_year: int,
    row_number: int,
    accepted: int,
    skipped_missing_zcta: int,
    header_keys: tuple[str, ...],
    missing_zcta_examples: list[str],
) -> None:
    """Emit structured SVI ingest summary logs and warn when zero rows are accepted."""
    logger = facade_logger()
    logger.info(
        "SVI ingest summary: path=%s year=%s parsed=%s accepted=%s skipped_missing_zcta=%s",
        path,
        reporting_year,
        row_number,
        accepted,
        skipped_missing_zcta,
    )
    if accepted == 0:
        logger.warning(
            "SVI ingest accepted=0: path=%s year=%s header_keys=%s missing_zcta_examples=%s",
            path,
            reporting_year,
            ",".join(header_keys[:12]),
            " | ".join(missing_zcta_examples) if missing_zcta_examples else "none",
        )


async def _load_svi_rows(
    path: str,
    svi_cls: type,
    reporting_year: int,
    test_mode: bool,
    *,
    release_year: int | None = None,
    test_row_limit: int | None = None,
) -> None:
    """Load sanitized social-vulnerability rows from one source artifact."""
    pq = provider_quality_facade()
    svi_entries: list[dict[str, Any]] = []
    accepted = 0
    effective_row_limit = test_row_limit if test_row_limit is not None else pq.PROVIDER_QUALITY_TEST_SVI_ROWS
    skipped_missing_zcta = 0
    header_keys: tuple[str, ...] = ()
    missing_zcta_examples: list[str] = []
    progress_start = time.monotonic()
    progress_last = progress_start
    row_number = 0
    async with async_text_open(path, encoding="utf-8-sig", newline="") as handle:
        async for svi_csv_fields in AsyncDictReader(handle):
            row_number += 1
            if row_number == 1:
                header_keys = tuple(str(key) for key in svi_csv_fields.keys())
            if time.monotonic() - progress_last >= pq.ROW_PROGRESS_INTERVAL_SECONDS:
                pq._print_row_progress("svi_zcta", row_number, accepted, progress_start)
                progress_last = time.monotonic()
            svi_entry_by_field = pq._svi_entry(svi_csv_fields, reporting_year, release_year=release_year)
            if svi_entry_by_field is None:
                skipped_missing_zcta += 1
                if len(missing_zcta_examples) < 3:
                    missing_zcta_examples.append(_missing_svi_zcta_example(svi_csv_fields))
                continue
            svi_entries.append(svi_entry_by_field)
            accepted += 1
            if len(svi_entries) >= pq.IMPORT_BATCH_SIZE:
                await _flush_svi_entries(svi_entries, svi_cls)
            if test_mode and accepted >= effective_row_limit:
                break
    await _flush_svi_entries(svi_entries, svi_cls)
    pq._print_row_progress("svi_zcta", row_number, accepted, progress_start, final=True)
    _log_svi_ingest_summary(
        path, reporting_year, row_number, accepted, skipped_missing_zcta, header_keys, missing_zcta_examples
    )
