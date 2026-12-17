# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""CMS Care Compare star ratings, clinical outcomes, and crosswalk importer with monthly freshness check."""

from __future__ import annotations

import asyncio
import datetime as dt
import hashlib
import json
import logging
import os
import tempfile
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import replace
from pathlib import Path
from typing import Any

from arq import create_pool
from sqlalchemy import text

from db.models import (
    CMSCareCompareFacility,
    CMSCareCompareHospitalPriceLink,
    CMSCareCompareMeasure,
    CMSCareCompareNPILink,
    CMSCareCompareSourceState,
    db,
)
from process.cms_care_compare_catalog import (
    CARE_COMPARE_DATASET_SPECS,
    CMS_PROVIDER_DATA_CATALOG_URL,
    ResolvedDatasetSource,
    apply_home_health_hhcahps_row,
    apply_hospital_hcahps_row,
    detect_changed_datasets,
    open_csv_dict_reader,
    parse_asc_quality_row,
    parse_dialysis_row,
    parse_home_health_row,
    parse_hospital_general_row,
    parse_hospital_measure_row,
    parse_nursing_home_row,
    resolve_datasets_from_catalog,
)
from process.cms_care_compare_mapping import (
    materialize_hospital_price_links,
    materialize_npi_links,
)
from process.control_cancel import raise_if_cancelled
from process.control_lifecycle import mark_control_run
from process.ext.utils import ensure_database, make_class, my_init_db, print_time_info, push_objects
from process.redis_config import build_redis_settings
from process.serialization import deserialize_job, serialize_job

logger = logging.getLogger(__name__)

CMS_STAR_RATINGS_QUEUE_NAME = "arq:CMSStarRatings"
CMS_STAR_RATINGS_IMPORTER_ID = "cms-star-ratings"
POSTGRES_IDENTIFIER_MAX_LENGTH = 63
DEFAULT_BATCH_SIZE = 5000
DEFAULT_MIN_FACILITY_ROWS = 1000
DEFAULT_TEST_ROW_LIMIT = 200
_DOWNLOAD_CHUNK_BYTES = 2 * 1024 * 1024
_SWAP_LOCK_TIMEOUT = "500ms"
_SWAP_MAX_ATTEMPTS = 8
_SWAP_RETRY_DELAY_SECONDS = 0.25
_ALLOWED_PRIVILEGES = frozenset({"SELECT", "INSERT", "UPDATE", "DELETE"})

_FAMILY_MODELS = (
    CMSCareCompareSourceState,
    CMSCareCompareFacility,
    CMSCareCompareMeasure,
    CMSCareCompareNPILink,
    CMSCareCompareHospitalPriceLink,
)

_HOSPITAL_MEASURE_DOMAIN_BY_KEY: Mapping[str, str] = {
    "hospital_complications_deaths": "complications_deaths",
    "hospital_unplanned_visits": "unplanned_visits",
    "hospital_timely_effective": "timely_effective",
    "hospital_outpatient_imaging": "outpatient_imaging",
}

_SOURCE_STATE_COPY_COLUMNS = (
    "dataset_key",
    "dataset_id",
    "dataset_title",
    "catalog_modified",
    "download_url",
    "http_etag",
    "http_last_modified",
    "content_sha256",
    "row_count",
    "import_id",
    "checked_at",
    "published_at",
)

_FACILITY_COPY_COLUMNS = (
    "facility_type",
    "medicare_ccn",
    "source_npi",
    "facility_name",
    "address_line1",
    "address_line2",
    "city",
    "state",
    "zip_code",
    "county_name",
    "telephone_number",
    "latitude",
    "longitude",
    "facility_subtype",
    "ownership_type",
    "emergency_services",
    "birthing_friendly",
    "chain_name",
    "certified_beds",
    "overall_star_rating",
    "overall_rating_footnote",
    "patient_experience_star_rating",
    "health_inspection_star_rating",
    "staffing_star_rating",
    "quality_measure_star_rating",
    "long_stay_qm_star_rating",
    "short_stay_qm_star_rating",
    "measures_total",
    "measures_better",
    "measures_same",
    "measures_worse",
    "survey_completed_count",
    "survey_response_rate_pct",
    "survey_start_date",
    "survey_end_date",
    "rating_details",
    "source_dataset_id",
    "source_modified",
    "import_id",
    "updated_at",
)

_MEASURE_COPY_COLUMNS = (
    "facility_type",
    "medicare_ccn",
    "measure_domain",
    "measure_id",
    "measure_name",
    "condition_group",
    "source_condition",
    "compared_to_national",
    "performance_tier",
    "score_numeric",
    "score_text",
    "star_rating",
    "denominator",
    "lower_estimate",
    "higher_estimate",
    "patient_count",
    "patients_returned",
    "footnote",
    "start_date",
    "end_date",
    "reporting_year",
    "source_dataset_id",
    "updated_at",
)


def _validate_schema_name(schema: str) -> str:
    cleaned = (schema or "").strip()
    if not cleaned or not (cleaned[0].isalpha() or cleaned[0] == "_"):
        raise ValueError(f"Invalid schema name: {schema!r}")
    if not all(ch.isalnum() or ch == "_" for ch in cleaned):
        raise ValueError(f"Invalid schema name: {schema!r}")
    return cleaned


def _db_schema() -> str:
    return _validate_schema_name(os.getenv("HLTHPRT_DB_SCHEMA") or os.getenv("DB_SCHEMA") or "mrf")


def _normalize_import_id(raw: str | None) -> str:
    if raw:
        cleaned = "".join(ch for ch in str(raw) if ch.isalnum())
        if cleaned:
            return cleaned[:32]
    return dt.datetime.now(dt.UTC).strftime("%Y%m%d")


def _archived_identifier(name: str, suffix: str = "_old") -> str:
    candidate = f"{name}{suffix}"
    if len(candidate) <= POSTGRES_IDENTIFIER_MAX_LENGTH:
        return candidate
    digest = hashlib.sha1(name.encode("utf-8")).hexdigest()[:8]
    trim_to = max(1, POSTGRES_IDENTIFIER_MAX_LENGTH - len(suffix) - len(digest) - 1)
    return f"{name[:trim_to]}_{digest}{suffix}"


def _stage_index_name(stage_table: str, index_name: str) -> str:
    raw = f"{stage_table}_idx_{index_name}"
    if len(raw) <= POSTGRES_IDENTIFIER_MAX_LENGTH:
        return raw
    digest = hashlib.sha1(raw.encode("utf-8")).hexdigest()[:8]
    trim_to = max(1, POSTGRES_IDENTIFIER_MAX_LENGTH - len(digest) - 1)
    return f"{raw[:trim_to]}_{digest}"


def _live_index_name(live_table: str, index_name: str) -> str:
    raw = f"{live_table}_idx_{index_name}"
    if len(raw) <= POSTGRES_IDENTIFIER_MAX_LENGTH:
        return raw
    digest = hashlib.sha1(raw.encode("utf-8")).hexdigest()[:8]
    trim_to = max(1, POSTGRES_IDENTIFIER_MAX_LENGTH - len(digest) - 1)
    return f"{raw[:trim_to]}_{digest}"


def _is_lock_timeout_error(exc: BaseException) -> bool:
    for candidate in (exc, getattr(exc, "orig", None), getattr(exc, "__cause__", None)):
        if candidate is None:
            continue
        code = getattr(candidate, "pgcode", None) or getattr(candidate, "sqlstate", None)
        if code == "55P03":
            return True
    return "lock timeout" in str(exc).lower()


async def _ensure_schema_exists(db_schema: str) -> None:
    db_schema = _validate_schema_name(db_schema)
    try:
        await db.status(f'CREATE SCHEMA IF NOT EXISTS "{db_schema}";')
    except Exception as exc:
        exists = bool(await db.scalar(f"SELECT to_regnamespace('{db_schema}') IS NOT NULL;"))
        if exists:
            logger.warning("Schema %s already exists but CREATE SCHEMA failed (%s); continuing", db_schema, exc)
            return
        raise


async def _create_stage_tables(import_date: str, db_schema: str) -> dict[type, type]:
    stage_token = f"{import_date[:8]}_{uuid.uuid4().hex[:8]}"
    stage_by_model: dict[type, type] = {}
    for model in _FAMILY_MODELS:
        stage_cls = make_class(model, stage_token)
        stage_by_model[model] = stage_cls
        await db.status(f'DROP TABLE IF EXISTS "{db_schema}"."{stage_cls.__tablename__}";')
        await db.create_table(stage_cls.__table__, checkfirst=True)
    return stage_by_model


async def _drop_stage_tables_best_effort(db_schema: str, stage_by_model: Mapping[type, type] | None) -> None:
    if not stage_by_model:
        return
    for stage_cls in stage_by_model.values():
        try:
            await db.status(f'DROP TABLE IF EXISTS "{db_schema}"."{stage_cls.__tablename__}";')
        except Exception:
            logger.warning("Failed best-effort stage cleanup for %s.%s", db_schema, stage_cls.__tablename__)


async def _create_stage_indexes(stage_by_model: Mapping[type, type], db_schema: str) -> None:
    for stage_cls in stage_by_model.values():
        if getattr(stage_cls, "__my_additional_indexes__", None):
            for index in stage_cls.__my_additional_indexes__:
                index_name = index.get("name", "_".join(index.get("index_elements")))
                using = f"USING {index.get('using')} " if index.get("using") else ""
                where = f" WHERE {index.get('where')}" if index.get("where") else ""
                await db.status(
                    f'CREATE INDEX IF NOT EXISTS "{_stage_index_name(stage_cls.__tablename__, index_name)}" '
                    f'ON "{db_schema}"."{stage_cls.__tablename__}" {using}'
                    f"({', '.join(index.get('index_elements'))}){where};"
                )


def _encode_copy_value(entry: Mapping[str, Any], column_name: str) -> Any:
    raw_value = entry.get(column_name)
    if column_name in {"rating_details", "evidence"} and isinstance(raw_value, (dict, list)):
        return json.dumps(raw_value, sort_keys=True)
    return raw_value


async def _copy_rows_to_stage(
    staged_entries: Sequence[Mapping[str, Any]],
    stage_cls: type,
    columns: Sequence[str],
    db_schema: str,
    batch_size: int = DEFAULT_BATCH_SIZE,
) -> int:
    """Persist rows into an isolated stage table via bounded native COPY (fallback to push_objects)."""
    if not staged_entries:
        return 0
    total = 0
    try:
        async with db.acquire() as connection:
            raw_conn = getattr(connection, "raw_connection", None)
            driver = getattr(raw_conn, "driver_connection", raw_conn)
            copy_fn = getattr(driver, "copy_records_to_table", None)
            if callable(copy_fn):
                for offset in range(0, len(staged_entries), batch_size):
                    batch_slice = staged_entries[offset : offset + batch_size]
                    copy_tuples = [tuple(_encode_copy_value(entry, col) for col in columns) for entry in batch_slice]
                    await copy_fn(
                        stage_cls.__tablename__,
                        schema_name=db_schema,
                        columns=list(columns),
                        records=copy_tuples,
                    )
                    total += len(batch_slice)
                return total
    except Exception as exc:
        if total > 0:
            raise
        logger.debug("Falling back to push_objects for %s (%s)", stage_cls.__tablename__, exc)

    for offset in range(0, len(staged_entries), batch_size):
        batch_dicts = [dict(entry) for entry in staged_entries[offset : offset + batch_size]]
        await push_objects(batch_dicts, stage_cls)
        total += len(batch_dicts)
    return total


async def _load_live_source_state(db_schema: str) -> tuple[dict[str, dict[str, Any]], int]:
    """Return currently published source_state map and live facility count (empty if uninstalled)."""
    state_rel = f"{db_schema}.{CMSCareCompareSourceState.__main_table__}"
    fac_rel = f"{db_schema}.{CMSCareCompareFacility.__main_table__}"
    has_state = bool(await db.scalar(text("SELECT to_regclass(:rel) IS NOT NULL"), rel=state_rel))
    has_fac = bool(await db.scalar(text("SELECT to_regclass(:rel) IS NOT NULL"), rel=fac_rel))
    if not has_state or not has_fac:
        return ({}, 0)
    rows = await db.all(
        text(
            f"SELECT dataset_key, dataset_id, dataset_title, catalog_modified, "
            f"download_url, http_etag, http_last_modified, content_sha256, row_count, import_id "
            f'FROM "{db_schema}"."{CMSCareCompareSourceState.__main_table__}"'
        )
    )
    fac_count = int(
        await db.scalar(text(f'SELECT COUNT(*) FROM "{db_schema}"."{CMSCareCompareFacility.__main_table__}"')) or 0
    )
    state_by_key: dict[str, dict[str, Any]] = {}
    for row in rows:
        mapping = getattr(row, "_mapping", row)
        key = str(mapping["dataset_key"])
        state_by_key[key] = dict(mapping)
    return (state_by_key, fac_count)


async def _probe_head_metadata(client: Any, source: ResolvedDatasetSource) -> ResolvedDatasetSource:
    """Issue a lightweight HEAD probe to capture ETag / Last-Modified without downloading CSV bytes."""
    try:
        async with client.head(source.download_url, allow_redirects=True, timeout=30) as resp:
            if resp.status < 400:
                etag = (resp.headers.get("ETag") or "").strip()[:255] or None
                last_mod = (resp.headers.get("Last-Modified") or "").strip()[:128] or None
                return replace(source, http_etag=etag, http_last_modified=last_mod)
    except Exception as exc:
        logger.debug("HEAD probe failed for %s (%s); continuing with catalog metadata", source.dataset_key, exc)
    return source


async def fetch_resolved_care_compare_sources(
    client: Any,
    *,
    probe_head: bool = True,
) -> dict[str, ResolvedDatasetSource]:
    """Fetch CMS Provider Data catalog JSON and resolve all 11 Care Compare CSV sources."""
    async with client.get(CMS_PROVIDER_DATA_CATALOG_URL, timeout=90) as response:
        response.raise_for_status()
        catalog = await response.json(content_type=None)
    resolved = resolve_datasets_from_catalog(catalog, CARE_COMPARE_DATASET_SPECS)
    if not probe_head:
        return resolved
    probed_items = await asyncio.gather(*(_probe_head_metadata(client, src) for src in resolved.values()))
    return {item.dataset_key: item for item in probed_items}


async def _download_csv_streaming(client: Any, url: str, destination_path: Path) -> str:
    """Stream one CSV URL to disk while computing its SHA-256 hex digest."""
    hasher = hashlib.sha256()
    async with client.get(url, timeout=300) as response:
        response.raise_for_status()
        with destination_path.open("wb") as handle:
            async for chunk in response.content.iter_chunked(_DOWNLOAD_CHUNK_BYTES):
                if not chunk:
                    continue
                handle.write(chunk)
                hasher.update(chunk)
    return hasher.hexdigest()


async def _touch_source_state_checked_at(db_schema: str, now: dt.datetime) -> None:
    await db.status(
        text(f'UPDATE "{db_schema}"."{CMSCareCompareSourceState.__main_table__}" SET checked_at = :now'),
        now=now,
    )


def _iter_csv_limited(csv_path: Path, *, test_mode: bool, test_row_limit: int):
    handle, reader = open_csv_dict_reader(str(csv_path))
    try:
        for idx, csv_entry in enumerate(reader, start=1):
            yield csv_entry
            if test_mode and idx >= test_row_limit:
                break
    finally:
        handle.close()


def _record_measures(
    measures_by_key: dict[tuple[str, str, str, str], dict[str, Any]],
    parsed_measures: Sequence[dict[str, Any]],
) -> None:
    for measure_entry in parsed_measures:
        measure_key = (
            measure_entry["facility_type"],
            measure_entry["medicare_ccn"],
            measure_entry["measure_domain"],
            measure_entry["measure_id"],
        )
        measures_by_key[measure_key] = measure_entry


def _build_hospital_stub(
    csv_entry: Mapping[str, Any],
    *,
    medicare_ccn: str,
    src: ResolvedDatasetSource,
    import_id: str,
    now: dt.datetime,
) -> dict[str, Any] | None:
    name = str(csv_entry.get("Facility Name") or "").strip()[:256]
    if not name:
        return None
    return {
        "facility_type": "hospital",
        "medicare_ccn": medicare_ccn,
        "source_npi": None,
        "facility_name": name,
        "address_line1": str(csv_entry.get("Address") or "").strip()[:256] or None,
        "address_line2": None,
        "city": str(csv_entry.get("City/Town") or csv_entry.get("City") or "").strip()[:128] or None,
        "state": str(csv_entry.get("State") or "").strip().upper()[:2] or None,
        "zip_code": str(csv_entry.get("ZIP Code") or "").strip()[:5] or None,
        "county_name": str(csv_entry.get("County/Parish") or "").strip()[:128] or None,
        "telephone_number": None,
        "latitude": None,
        "longitude": None,
        "facility_subtype": None,
        "ownership_type": None,
        "emergency_services": None,
        "birthing_friendly": None,
        "chain_name": None,
        "certified_beds": None,
        "overall_star_rating": None,
        "overall_rating_footnote": None,
        "patient_experience_star_rating": None,
        "health_inspection_star_rating": None,
        "staffing_star_rating": None,
        "quality_measure_star_rating": None,
        "long_stay_qm_star_rating": None,
        "short_stay_qm_star_rating": None,
        "measures_total": 0,
        "measures_better": 0,
        "measures_same": 0,
        "measures_worse": 0,
        "survey_completed_count": None,
        "survey_response_rate_pct": None,
        "survey_start_date": None,
        "survey_end_date": None,
        "rating_details": {},
        "source_dataset_id": src.dataset_id,
        "source_modified": src.catalog_modified,
        "import_id": import_id,
        "updated_at": now,
    }


def _ingest_facility_datasets(
    downloaded_by_key: Mapping[str, tuple[ResolvedDatasetSource, Path, str]],
    facilities_by_key: dict[tuple[str, str], dict[str, Any]],
    measures_by_key: dict[tuple[str, str, str, str], dict[str, Any]],
    row_counts_by_key: dict[str, int],
    *,
    import_id: str,
    now: dt.datetime,
    test_mode: bool,
    test_row_limit: int,
) -> None:
    single_parsers = (
        ("hospital_general", parse_hospital_general_row),
        ("nursing_home", parse_nursing_home_row),
    )
    for dataset_key, parser_fn in single_parsers:
        if dataset_key not in downloaded_by_key:
            continue
        src, csv_path, _sha = downloaded_by_key[dataset_key]
        for csv_entry in _iter_csv_limited(csv_path, test_mode=test_mode, test_row_limit=test_row_limit):
            parsed = parser_fn(
                csv_entry, dataset_id=src.dataset_id, source_modified=src.catalog_modified, import_id=import_id, now=now
            )
            if parsed is not None:
                facilities_by_key[(parsed["facility_type"], parsed["medicare_ccn"])] = parsed
                row_counts_by_key[dataset_key] += 1

    if "hospital_hcahps" in downloaded_by_key:
        src, csv_path, _sha = downloaded_by_key["hospital_hcahps"]
        for csv_entry in _iter_csv_limited(csv_path, test_mode=test_mode, test_row_limit=test_row_limit):
            measure = apply_hospital_hcahps_row(
                csv_entry,
                facilities_by_key,
                dataset_id=src.dataset_id,
                source_modified=src.catalog_modified,
                import_id=import_id,
                now=now,
            )
            if measure is not None:
                _record_measures(measures_by_key, (measure,))
                row_counts_by_key["hospital_hcahps"] += 1


def _ingest_wide_facility_datasets(
    downloaded_by_key: Mapping[str, tuple[ResolvedDatasetSource, Path, str]],
    facilities_by_key: dict[tuple[str, str], dict[str, Any]],
    measures_by_key: dict[tuple[str, str, str, str], dict[str, Any]],
    row_counts_by_key: dict[str, int],
    *,
    import_id: str,
    now: dt.datetime,
    test_mode: bool,
    test_row_limit: int,
) -> None:
    wide_parsers = (
        ("home_health", parse_home_health_row),
        ("dialysis", parse_dialysis_row),
        ("asc_quality", parse_asc_quality_row),
    )
    for dataset_key, parser_fn in wide_parsers:
        if dataset_key not in downloaded_by_key:
            continue
        src, csv_path, _sha = downloaded_by_key[dataset_key]
        for csv_entry in _iter_csv_limited(csv_path, test_mode=test_mode, test_row_limit=test_row_limit):
            fac_entry, parsed_measures = parser_fn(
                csv_entry, dataset_id=src.dataset_id, source_modified=src.catalog_modified, import_id=import_id, now=now
            )
            if fac_entry is not None:
                facilities_by_key[(fac_entry["facility_type"], fac_entry["medicare_ccn"])] = fac_entry
                row_counts_by_key[dataset_key] += 1
                _record_measures(measures_by_key, parsed_measures)

    if "home_health_hhcahps" in downloaded_by_key:
        src, csv_path, _sha = downloaded_by_key["home_health_hhcahps"]
        for csv_entry in _iter_csv_limited(csv_path, test_mode=test_mode, test_row_limit=test_row_limit):
            parsed_measures = apply_home_health_hhcahps_row(
                csv_entry, facilities_by_key, dataset_id=src.dataset_id, now=now
            )
            if parsed_measures:
                row_counts_by_key["home_health_hhcahps"] += 1
                _record_measures(measures_by_key, parsed_measures)


def _ingest_hospital_outcome_datasets(
    downloaded_by_key: Mapping[str, tuple[ResolvedDatasetSource, Path, str]],
    facilities_by_key: dict[tuple[str, str], dict[str, Any]],
    measures_by_key: dict[tuple[str, str, str, str], dict[str, Any]],
    row_counts_by_key: dict[str, int],
    *,
    import_id: str,
    now: dt.datetime,
    test_mode: bool,
    test_row_limit: int,
) -> None:
    for dataset_key, domain in _HOSPITAL_MEASURE_DOMAIN_BY_KEY.items():
        if dataset_key not in downloaded_by_key:
            continue
        src, csv_path, _sha = downloaded_by_key[dataset_key]
        for csv_entry in _iter_csv_limited(csv_path, test_mode=test_mode, test_row_limit=test_row_limit):
            measure = parse_hospital_measure_row(csv_entry, measure_domain=domain, dataset_id=src.dataset_id, now=now)
            if measure is None:
                continue
            fac_key = ("hospital", measure["medicare_ccn"])
            if fac_key not in facilities_by_key:
                stub = _build_hospital_stub(
                    csv_entry, medicare_ccn=measure["medicare_ccn"], src=src, import_id=import_id, now=now
                )
                if stub is None:
                    continue
                facilities_by_key[fac_key] = stub
            _record_measures(measures_by_key, (measure,))
            row_counts_by_key[dataset_key] += 1


def _rollup_facility_measure_counts(
    facilities_by_key: Mapping[tuple[str, str], dict[str, Any]],
    measures_by_key: Mapping[tuple[str, str, str, str], dict[str, Any]],
) -> None:
    for measure_entry in measures_by_key.values():
        fac_entry = facilities_by_key.get((measure_entry["facility_type"], measure_entry["medicare_ccn"]))
        if fac_entry is None:
            continue
        fac_entry["measures_total"] += 1
        tier = measure_entry["performance_tier"]
        if tier == "better":
            fac_entry["measures_better"] += 1
        elif tier == "same":
            fac_entry["measures_same"] += 1
        elif tier == "worse":
            fac_entry["measures_worse"] += 1


def _ingest_downloaded_datasets(
    downloaded_by_key: Mapping[str, tuple[ResolvedDatasetSource, Path, str]],
    *,
    import_id: str,
    now: dt.datetime,
    test_mode: bool,
    test_row_limit: int,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    """Parse all downloaded Care Compare CSV files into deduplicated facility/measure/state rows."""
    facilities_by_key: dict[tuple[str, str], dict[str, Any]] = {}
    measures_by_key: dict[tuple[str, str, str, str], dict[str, Any]] = {}
    row_counts_by_key: dict[str, int] = {spec.dataset_key: 0 for spec in CARE_COMPARE_DATASET_SPECS}
    kwargs_by_name = {
        "import_id": import_id,
        "now": now,
        "test_mode": test_mode,
        "test_row_limit": test_row_limit,
    }
    _ingest_facility_datasets(
        downloaded_by_key, facilities_by_key, measures_by_key, row_counts_by_key, **kwargs_by_name
    )
    _ingest_wide_facility_datasets(
        downloaded_by_key, facilities_by_key, measures_by_key, row_counts_by_key, **kwargs_by_name
    )
    _ingest_hospital_outcome_datasets(
        downloaded_by_key, facilities_by_key, measures_by_key, row_counts_by_key, **kwargs_by_name
    )
    _rollup_facility_measure_counts(facilities_by_key, measures_by_key)
    source_state_rows = [
        {
            "dataset_key": src.dataset_key,
            "dataset_id": src.dataset_id,
            "dataset_title": src.dataset_title,
            "catalog_modified": src.catalog_modified,
            "download_url": src.download_url,
            "http_etag": src.http_etag,
            "http_last_modified": src.http_last_modified,
            "content_sha256": sha256,
            "row_count": row_counts_by_key.get(dataset_key, 0),
            "import_id": import_id,
            "checked_at": now,
            "published_at": now,
        }
        for dataset_key, (src, _csv_path, sha256) in sorted(downloaded_by_key.items())
    ]
    return (list(facilities_by_key.values()), list(measures_by_key.values()), source_state_rows)


async def _assert_zero_orphan_children(db_schema: str, child_stage: str, fac_stage: str, label: str) -> None:
    orphan_count = int(
        await db.scalar(
            f'SELECT COUNT(*) FROM "{db_schema}"."{child_stage}" AS child '
            f'LEFT JOIN "{db_schema}"."{fac_stage}" AS fac '
            "ON fac.facility_type = child.facility_type AND fac.medicare_ccn = child.medicare_ccn "
            "WHERE fac.medicare_ccn IS NULL;"
        )
        or 0
    )
    if orphan_count:
        raise RuntimeError(f"CMS Care Compare validation failed: {orphan_count} orphan {label} row(s).")


async def _validate_staged_family(
    stage_by_model: Mapping[type, type],
    db_schema: str,
    *,
    test_mode: bool,
) -> dict[str, int]:
    """Run set-based row count and anti-join relationship checks on isolated stage tables."""
    fac_stage = stage_by_model[CMSCareCompareFacility].__tablename__
    meas_stage = stage_by_model[CMSCareCompareMeasure].__tablename__
    npi_stage = stage_by_model[CMSCareCompareNPILink].__tablename__
    hp_stage = stage_by_model[CMSCareCompareHospitalPriceLink].__tablename__
    state_stage = stage_by_model[CMSCareCompareSourceState].__tablename__

    counts_by_table = {
        "source_state_rows": int(await db.scalar(f'SELECT COUNT(*) FROM "{db_schema}"."{state_stage}";') or 0),
        "facility_rows": int(await db.scalar(f'SELECT COUNT(*) FROM "{db_schema}"."{fac_stage}";') or 0),
        "measure_rows": int(await db.scalar(f'SELECT COUNT(*) FROM "{db_schema}"."{meas_stage}";') or 0),
        "npi_link_rows": int(await db.scalar(f'SELECT COUNT(*) FROM "{db_schema}"."{npi_stage}";') or 0),
        "hospital_price_link_rows": int(await db.scalar(f'SELECT COUNT(*) FROM "{db_schema}"."{hp_stage}";') or 0),
    }
    min_facilities = (
        1 if test_mode else int(os.getenv("HLTHPRT_CMS_STAR_RATINGS_MIN_FACILITIES", str(DEFAULT_MIN_FACILITY_ROWS)))
    )
    if counts_by_table["facility_rows"] < min_facilities:
        raise RuntimeError(
            f"CMS Care Compare staged facility count {counts_by_table['facility_rows']} below minimum {min_facilities}."
        )
    if counts_by_table["source_state_rows"] < len(CARE_COMPARE_DATASET_SPECS):
        raise RuntimeError(
            f"CMS Care Compare staged source state count {counts_by_table['source_state_rows']} "
            f"below expected {len(CARE_COMPARE_DATASET_SPECS)}."
        )
    if not test_mode:
        empty_sources = await db.all(
            f'SELECT dataset_key FROM "{db_schema}"."{state_stage}" WHERE COALESCE(row_count, 0) <= 0 ORDER BY dataset_key;'
        )
        if empty_sources:
            empty_keys = [str(getattr(entry, "_mapping", entry)["dataset_key"]) for entry in empty_sources]
            raise RuntimeError(f"CMS Care Compare staged sources parsed zero rows: {', '.join(empty_keys)}.")
    for child_stage, label in ((meas_stage, "measure"), (npi_stage, "NPI link"), (hp_stage, "hospital-price link")):
        await _assert_zero_orphan_children(db_schema, child_stage, fac_stage, label)
    return counts_by_table


async def _mirror_stage_grants(db_schema: str, stage_by_model: Mapping[type, type]) -> None:
    """Mirror live table grants onto staged tables before swap so API reader roles keep SELECT access."""
    for model, stage_cls in stage_by_model.items():
        live_name = model.__main_table__
        stage_name = stage_cls.__tablename__
        has_live = bool(
            await db.scalar(text("SELECT to_regclass(:rel) IS NOT NULL"), rel=f'"{db_schema}"."{live_name}"')
        )
        if not has_live:
            continue
        grant_entries = await db.all(
            text(
                "SELECT grantee, privilege_type, BOOL_OR(is_grantable = 'YES') AS is_grantable "
                "FROM information_schema.role_table_grants "
                "WHERE table_schema = :schema_name AND table_name = :table_name "
                "  AND grantee <> current_user AND grantee <> 'PUBLIC' "
                "GROUP BY grantee, privilege_type"
            ),
            schema_name=db_schema,
            table_name=live_name,
        )
        for grant_entry in grant_entries:
            mapping = getattr(grant_entry, "_mapping", grant_entry)
            priv = str(mapping["privilege_type"]).upper()
            if priv not in _ALLOWED_PRIVILEGES:
                continue
            grantee = str(mapping["grantee"]).replace('"', '""')
            grant_opt = " WITH GRANT OPTION" if bool(mapping["is_grantable"]) else ""
            await db.status(f'GRANT {priv} ON TABLE "{db_schema}"."{stage_name}" TO "{grantee}"{grant_opt};')


async def _swap_single_stage_table(db_schema: str, model: type, stage_cls: type) -> None:
    live_table = model.__main_table__
    stage_table = stage_cls.__tablename__
    old_table = _archived_identifier(live_table)
    await db.status(f'DROP TABLE IF EXISTS "{db_schema}"."{old_table}";')
    await db.status(f'ALTER TABLE IF EXISTS "{db_schema}"."{live_table}" RENAME TO "{old_table}";')
    await db.status(f'ALTER TABLE "{db_schema}"."{stage_table}" RENAME TO "{live_table}";')
    for index in getattr(stage_cls, "__my_additional_indexes__", ()) or ():
        index_suffix = index.get("name", "_".join(index.get("index_elements")))
        live_idx = _live_index_name(live_table, index_suffix)
        old_idx = _archived_identifier(live_idx)
        stage_idx = _stage_index_name(stage_table, index_suffix)
        await db.status(f'DROP INDEX IF EXISTS "{db_schema}"."{old_idx}";')
        await db.status(f'ALTER INDEX IF EXISTS "{db_schema}"."{live_idx}" RENAME TO "{old_idx}";')
        await db.status(f'ALTER INDEX IF EXISTS "{db_schema}"."{stage_idx}" RENAME TO "{live_idx}";')


async def _swap_stage_family_nonblocking(db_schema: str, stage_by_model: Mapping[type, type]) -> None:
    """Atomically swap all 5 staged tables and indexes using short lock_timeout retries."""
    for attempt in range(1, _SWAP_MAX_ATTEMPTS + 1):
        try:
            async with db.transaction():
                await db.status(f"SET LOCAL lock_timeout = '{_SWAP_LOCK_TIMEOUT}';")
                for model, stage_cls in stage_by_model.items():
                    await _swap_single_stage_table(db_schema, model, stage_cls)
            return
        except Exception as exc:
            if not _is_lock_timeout_error(exc) or attempt >= _SWAP_MAX_ATTEMPTS:
                raise
            logger.warning(
                "CMS Care Compare swap lock timeout on attempt %d/%d; retrying shortly",
                attempt,
                _SWAP_MAX_ATTEMPTS,
            )
            await asyncio.sleep(_SWAP_RETRY_DELAY_SECONDS * attempt)


async def _download_and_parse_all_datasets(
    client: Any,
    ctx: dict[str, Any],
    task: Mapping[str, Any],
    resolved_by_key: Mapping[str, ResolvedDatasetSource],
    *,
    import_date: str,
    now: dt.datetime,
    test_mode: bool,
    test_row_limit: int,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    with tempfile.TemporaryDirectory(prefix="cms_care_compare_") as tmpdir:
        downloaded_by_key: dict[str, tuple[ResolvedDatasetSource, Path, str]] = {}
        for spec in CARE_COMPARE_DATASET_SPECS:
            await raise_if_cancelled(ctx, task)
            src = resolved_by_key[spec.dataset_key]
            dest_path = Path(tmpdir) / f"{spec.dataset_key}.csv"
            sha256 = await _download_csv_streaming(client, src.download_url, dest_path)
            downloaded_by_key[spec.dataset_key] = (src, dest_path, sha256)
        return _ingest_downloaded_datasets(
            downloaded_by_key,
            import_id=import_date,
            now=now,
            test_mode=test_mode,
            test_row_limit=test_row_limit,
        )


async def _stage_and_link_family(
    db_schema: str,
    stage_by_model: Mapping[type, type],
    facility_rows: Sequence[Mapping[str, Any]],
    measure_rows: Sequence[Mapping[str, Any]],
    source_state_rows: Sequence[Mapping[str, Any]],
    batch_size: int,
) -> tuple[dict[str, int], dict[str, int]]:
    await _copy_rows_to_stage(
        source_state_rows, stage_by_model[CMSCareCompareSourceState], _SOURCE_STATE_COPY_COLUMNS, db_schema, batch_size
    )
    await _copy_rows_to_stage(
        facility_rows, stage_by_model[CMSCareCompareFacility], _FACILITY_COPY_COLUMNS, db_schema, batch_size
    )
    await _copy_rows_to_stage(
        measure_rows, stage_by_model[CMSCareCompareMeasure], _MEASURE_COPY_COLUMNS, db_schema, batch_size
    )
    npi_stage = stage_by_model[CMSCareCompareNPILink].__tablename__
    fac_stage = stage_by_model[CMSCareCompareFacility].__tablename__
    hp_stage = stage_by_model[CMSCareCompareHospitalPriceLink].__tablename__
    async with db.acquire() as conn:
        npi_link_stats = await materialize_npi_links(conn, db_schema, fac_stage, npi_stage)
        hp_link_stats = await materialize_hospital_price_links(conn, db_schema, fac_stage, npi_stage, hp_stage)
    await _create_stage_indexes(stage_by_model, db_schema)
    return npi_link_stats, hp_link_stats


def _resolve_cms_run_flags(ctx: dict[str, Any], task: Mapping[str, Any]) -> tuple[bool, bool, bool]:
    ctx.setdefault("context", {})
    if "test_mode" in task:
        ctx["context"]["test_mode"] = bool(task.get("test_mode"))
    test_mode = bool(ctx["context"].get("test_mode", False))
    if test_mode and not (os.getenv("HLTHPRT_TEST_DATABASE_SUFFIX") or "").strip():
        raise RuntimeError("HLTHPRT_TEST_DATABASE_SUFFIX must be set for CMS Star Ratings --test runs.")
    force_reimport = bool(
        task.get("force_reimport") or task.get("force") or os.getenv("HLTHPRT_CMS_STAR_RATINGS_FORCE") in {"1", "true"}
    )
    check_only = bool(task.get("check_only", False))
    return test_mode, force_reimport, check_only


async def _record_skipped_unchanged(
    ctx: dict[str, Any],
    db_schema: str,
    stored_by_key: Mapping[str, Any],
    changed_keys: list[str],
    datasets_checked: int,
    now: dt.datetime,
    *,
    check_only: bool,
) -> dict[str, Any]:
    if not check_only and stored_by_key:
        await _touch_source_state_checked_at(db_schema, now)
    ctx["context"]["run"] = ctx["context"].get("run", 0) + 1
    if not ctx["context"].get("staged_ready"):
        ctx["context"]["skipped_unchanged"] = True
    return {
        "skipped_unchanged": True,
        "changed_datasets": changed_keys,
        "datasets_checked": datasets_checked,
    }


def _record_staged_result(
    ctx: dict[str, Any],
    stage_by_model: dict[type, type],
    facility_count: int,
    measure_count: int,
    npi_link_stats: dict[str, int],
    hp_link_stats: dict[str, int],
) -> dict[str, Any]:
    ctx["context"]["run"] = ctx["context"].get("run", 0) + 1
    ctx["context"].update(
        {
            "skipped_unchanged": False,
            "staged_ready": True,
            "stage_by_model": stage_by_model,
            "npi_link_stats": npi_link_stats,
            "hospital_price_link_stats": hp_link_stats,
        }
    )
    return {
        "skipped_unchanged": False,
        "facility_rows": facility_count,
        "measure_rows": measure_count,
        "npi_link_stats": npi_link_stats,
        "hospital_price_link_stats": hp_link_stats,
    }


async def process_cms_star_ratings_data(ctx: dict[str, Any], task: dict[str, Any] | None = None) -> dict[str, Any]:
    """Check CMS Care Compare catalog freshness and stage new data when changed."""
    task = task or {}
    await raise_if_cancelled(ctx, task)
    test_mode, force_reimport, check_only = _resolve_cms_run_flags(ctx, task)
    await ensure_database(test_mode)
    db_schema = _db_schema()
    now = dt.datetime.now(dt.UTC)

    import aiohttp

    stage_by_model: dict[type, type] | None = None
    try:
        async with aiohttp.ClientSession() as client:
            resolved_by_key = await fetch_resolved_care_compare_sources(client, probe_head=True)
            stored_by_key, live_facility_count = await _load_live_source_state(db_schema)
            changed_keys = detect_changed_datasets(resolved_by_key, stored_by_key)
            ctx["context"].update({"changed_datasets": changed_keys, "datasets_checked": len(resolved_by_key)})

            needs_reimport = force_reimport or test_mode or live_facility_count == 0 or bool(changed_keys)
            if check_only or not needs_reimport:
                return await _record_skipped_unchanged(
                    ctx, db_schema, stored_by_key, changed_keys, len(resolved_by_key), now, check_only=check_only
                )

            stage_by_model = await _create_stage_tables(ctx["import_date"], db_schema)
            facility_rows, measure_rows, source_state_rows = await _download_and_parse_all_datasets(
                client,
                ctx,
                task,
                resolved_by_key,
                import_date=ctx["import_date"],
                now=now,
                test_mode=test_mode,
                test_row_limit=int(os.getenv("HLTHPRT_CMS_STAR_RATINGS_TEST_ROWS", str(DEFAULT_TEST_ROW_LIMIT))),
            )

        await raise_if_cancelled(ctx, task)
        batch_size = int(os.getenv("HLTHPRT_CMS_STAR_RATINGS_BATCH_SIZE", str(DEFAULT_BATCH_SIZE)))
        npi_link_stats, hp_link_stats = await _stage_and_link_family(
            db_schema, stage_by_model, facility_rows, measure_rows, source_state_rows, batch_size
        )
    except BaseException:
        await _drop_stage_tables_best_effort(db_schema, stage_by_model)
        raise
    return _record_staged_result(
        ctx, stage_by_model, len(facility_rows), len(measure_rows), npi_link_stats, hp_link_stats
    )


process_data = process_cms_star_ratings_data
process_data.__name__ = "process_data"


async def startup(ctx: dict[str, Any]) -> None:
    """Initialize resources for the CMS Star Ratings / Care Compare worker."""
    await my_init_db(db)
    ctx["context"] = {
        "start": dt.datetime.now(dt.UTC),
        "run": 0,
        "test_mode": False,
        "skipped_unchanged": False,
    }
    await ensure_database(False)
    override_import_id = os.getenv("HLTHPRT_IMPORT_ID_OVERRIDE")
    ctx["import_date"] = _normalize_import_id(override_import_id)
    await _ensure_schema_exists(_db_schema())
    logger.info("CMS Star Ratings startup ready: schema=%s import_date=%s", _db_schema(), ctx["import_date"])


async def publish_cms_star_ratings_generation(ctx: dict[str, Any]) -> None:
    """Validate and atomically publish staged CMS Care Compare tables."""
    context = ctx.get("context") or {}
    run_id = str(context.get("control_run_id") or ctx.get("control_run_id") or "").strip()
    if not context.get("run"):
        logger.info("No CMS Star Ratings jobs ran; skipping shutdown.")
        return

    if context.get("skipped_unchanged") and not context.get("staged_ready"):
        print_time_info(context.get("start"))
        await mark_control_run(
            run_id,
            status="succeeded",
            phase_detail="cms-star-ratings unchanged (skipped reimport)",
            progress_message="unchanged",
            metrics={
                "skipped_unchanged": True,
                "datasets_checked": int(context.get("datasets_checked") or 0),
                "changed_datasets": list(context.get("changed_datasets") or []),
            },
        )
        return

    test_mode = bool(context.get("test_mode"))
    await ensure_database(test_mode)
    db_schema = _db_schema()
    import_date = ctx["import_date"]
    stage_by_model = context.get("stage_by_model") or {
        model: make_class(model, import_date) for model in _FAMILY_MODELS
    }

    counts = await _validate_staged_family(stage_by_model, db_schema, test_mode=test_mode)
    await _mirror_stage_grants(db_schema, stage_by_model)
    await _swap_stage_family_nonblocking(db_schema, stage_by_model)

    logger.info("CMS Star Ratings publish complete: %s", counts)
    print_time_info(context.get("start"))
    await mark_control_run(
        run_id,
        status="succeeded",
        phase_detail="cms-star-ratings published",
        progress_message="succeeded",
        metrics={
            "skipped_unchanged": False,
            **counts,
            "changed_datasets": list(context.get("changed_datasets") or []),
            "npi_link_stats": dict(context.get("npi_link_stats") or {}),
            "hospital_price_link_stats": dict(context.get("hospital_price_link_stats") or {}),
        },
    )


shutdown = publish_cms_star_ratings_generation
shutdown.__name__ = "shutdown"


async def main(
    test_mode: bool = False,
    *,
    force_reimport: bool = False,
    check_only: bool = False,
) -> None:
    """Enqueue one CMS Star Ratings / Care Compare check or import job."""
    redis = await create_pool(
        build_redis_settings(),
        job_serializer=serialize_job,
        job_deserializer=deserialize_job,
    )
    payload = {
        "test_mode": bool(test_mode),
        "force_reimport": bool(force_reimport),
        "check_only": bool(check_only),
    }
    await redis.enqueue_job("process_data", payload, _queue_name=CMS_STAR_RATINGS_QUEUE_NAME)
