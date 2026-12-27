# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""CMS Metastore resolution and streaming CSV chunk loaders for Provider Quality v5.0 datasets."""

from __future__ import annotations

import datetime
import json
import logging
import re
import secrets
import time
from dataclasses import dataclass
from typing import Any, Callable, Mapping

import aiohttp
from aiocsv import AsyncDictReader
from aiofiles import open as async_text_open
from sqlalchemy import BigInteger, Column, Integer, String

from db.connection import db
from db.models import Base
from process.ext.utils import get_http_client
from process.provider_quality_parts.config import (
    EC_PUBLIC_CSV_URL,
    EC_PUBLIC_CSV_URLS_JSON,
    EC_PUBLIC_CSV_YEAR,
    EC_PUBLIC_DATASET_ID,
    FACILITY_AFFIL_CSV_URL,
    FACILITY_AFFIL_DATASET_ID,
    GRP_PUBLIC_CSV_URL,
    GRP_PUBLIC_CSV_URLS_JSON,
    GRP_PUBLIC_CSV_YEAR,
    GRP_PUBLIC_DATASET_ID,
    IMPORT_BATCH_SIZE,
    PROVIDER_QUALITY_TEST_QPP_ROWS,
    QPP_METASTORE_DATASET_URL,
    ROW_PROGRESS_INTERVAL_SECONDS,
    UTILIZATION_CSV_URL,
    UTILIZATION_DATASET_ID,
)
from process.provider_quality_parts.execution_helpers import _print_row_progress, _push_objects_with_retry
from process.provider_quality_parts.normalize import _to_float, _to_int, _to_npi
from process.provider_quality_parts.table_helpers import _index_name_for_table, _is_table_available
from process.provider_quality_parts.v50_catalog import (
    is_expected_admin_lower_is_better,
    normalize_facility_affiliation_type,
    normalize_medicare_ccn,
)

logger = logging.getLogger(__name__)

V50_DATASET_KEYS: frozenset[str] = frozenset(
    {"cms_ec_public", "cms_grp_public", "cms_utilization", "cms_facility_affiliation"}
)


def _strip_csv_row(raw_row: Mapping[str, Any]) -> dict[str, str]:
    """Strip CMS CSV leading/trailing whitespace from both column headers and string values."""
    cleaned_by_header: dict[str, str] = {}
    for key, val in raw_row.items():
        if key is None:
            continue
        k_clean = str(key).strip()
        if not k_clean:
            continue
        cleaned_by_header[k_clean] = val.strip() if isinstance(val, str) else ("" if val is None else str(val).strip())
    return cleaned_by_header


def _provider_quality_facility_affil_raw_table(classes: Mapping[str, type]) -> str:
    affil_model = classes.get("PricingProviderFacilityAffiliation")
    affil_table = str(getattr(affil_model, "__tablename__", "") or "")
    if affil_table.startswith("pricing_provider_facility_affiliation_"):
        return affil_table.replace("pricing_provider_facility_affiliation_", "pricing_facility_affil_raw_", 1)
    return "pricing_facility_affil_raw"


def _facility_affil_raw_stage_model(table_name: str, schema: str) -> type:
    class_name = f"PricingFacilityAffilRawStage_{abs(hash((schema, table_name))) % 1000000}"
    return type(
        class_name,
        (Base,),
        {
            "__tablename__": table_name,
            "__table_args__": {"schema": schema, "extend_existing": True},
            "npi": Column(BigInteger, primary_key=True),
            "year": Column(Integer, primary_key=True),
            "medicare_ccn": Column(String(16), primary_key=True),
            "facility_type": Column(String(32), primary_key=True),
            "chunk_id": Column(String(128)),
        },
    )


async def ensure_facility_affil_raw_table(classes: Mapping[str, type], schema: str) -> str:
    """Create run-scoped append-only staging table for CMS Facility_Affiliation.csv chunks."""
    raw_table = _provider_quality_facility_affil_raw_table(classes)
    await db.status(
        f"""
        CREATE TABLE IF NOT EXISTS {schema}.{raw_table} (
            npi BIGINT NOT NULL,
            year INTEGER NOT NULL,
            medicare_ccn VARCHAR(16) NOT NULL,
            facility_type VARCHAR(32) NOT NULL,
            chunk_id VARCHAR(128)
        );
        """
    )
    chunk_idx = _index_name_for_table(raw_table, f"{raw_table}_chunk_id_idx")
    await db.status(f"CREATE INDEX IF NOT EXISTS {chunk_idx} ON {schema}.{raw_table} (chunk_id);")
    return raw_table


async def _fetch_cms_metastore_dataset(dataset_id: str) -> Mapping[str, Any] | None:
    cleaned_id = str(dataset_id or "").strip()
    if not cleaned_id:
        return None
    url = QPP_METASTORE_DATASET_URL.format(dataset_id=cleaned_id)
    try:
        client = await get_http_client()
        async with client:
            async with client.get(url, timeout=aiohttp.ClientTimeout(total=60)) as response:
                response.raise_for_status()
                payload = await response.json(content_type=None)
    except Exception as exc:
        logger.warning("CMS metastore lookup failed for dataset=%s: %r", cleaned_id, exc)
        return None
    return payload if isinstance(payload, Mapping) else None


def _first_metastore_csv_url(dataset: Mapping[str, Any]) -> str | None:
    distributions = dataset.get("distribution")
    if not isinstance(distributions, list):
        return None
    for dist in distributions:
        if not isinstance(dist, Mapping):
            continue
        url = str(dist.get("downloadURL") or "").strip()
        if not url:
            continue
        media_type = str(dist.get("mediaType") or "").lower()
        if "csv" in media_type or url.lower().endswith(".csv"):
            return url
    return None


@dataclass(frozen=True)
class _CmsFeedSpec:
    dataset_key: str
    dataset_id: str
    override_url: str
    override_urls_json: str
    override_year: str
    require_py_match: bool
    title: str


_URL_YEAR_RE = re.compile(r"(?:^|[^0-9])(20\d{2})(?:[^0-9]|$)")


def _parse_year_url_map(raw_json: str) -> dict[int, str]:
    cleaned = str(raw_json or "").strip()
    if not cleaned:
        return {}
    try:
        parsed = json.loads(cleaned)
    except ValueError as exc:
        raise ValueError(f"Invalid CMS v5.0 per-year URL map JSON: {exc}") from exc
    if not isinstance(parsed, Mapping):
        raise ValueError("CMS v5.0 per-year URL map must be a JSON object mapping year to URL.")
    url_by_year: dict[int, str] = {}
    for raw_yr, raw_url in parsed.items():
        year_val = _to_int(raw_yr)
        url_val = str(raw_url or "").strip()
        if year_val is not None and url_val:
            url_by_year[year_val] = url_val
    return url_by_year


def _detect_override_year(override_year: str, override_url: str) -> int | None:
    explicit = _to_int(override_year)
    if explicit is not None and 2013 <= explicit <= 2100:
        return explicit
    match = _URL_YEAR_RE.search(override_url)
    return int(match.group(1)) if match else None


def _resolve_static_py_override(
    spec: _CmsFeedSpec,
    target_years: list[int],
    *,
    fail_on_source_error: bool,
) -> list[dict[str, Any]]:
    """Validate and bind a static URL override for performance-year-scoped CMS feeds."""
    override_py = _detect_override_year(spec.override_year, spec.override_url)
    if override_py is None:
        msg = (
            f"CMS v5.0 static override URL for {spec.dataset_key} requires an explicit performance year "
            f"(use {{year}} template, *_CSV_URLS_JSON, *_CSV_YEAR, or include YYYY in the URL)."
        )
        if fail_on_source_error:
            raise RuntimeError(msg)
        logger.warning("%s; recording degraded fallback", msg)
        return [
            {
                "url": "",
                "reporting_year": max(target_years),
                "dataset_id": spec.dataset_id,
                "dataset_title": spec.title,
                "resolution": "override_missing_year",
            }
        ]
    if override_py not in target_years:
        logger.info(
            "CMS override dataset=%s reports PY %s outside target years %s; skipping",
            spec.dataset_id,
            override_py,
            target_years,
        )
        return []
    return [
        {
            "url": spec.override_url,
            "reporting_year": override_py,
            "performance_year": override_py,
            "dataset_id": spec.dataset_id,
            "dataset_title": spec.title,
            "resolution": "env_override",
        }
    ]


def _resolve_override_sources(
    spec: _CmsFeedSpec,
    target_years: list[int],
    *,
    fail_on_source_error: bool,
) -> list[dict[str, Any]] | None:
    """Resolve explicit per-year JSON, templated, or static URL overrides before CMS metastore lookup."""
    url_by_year = _parse_year_url_map(spec.override_urls_json)
    if url_by_year:
        return [
            {
                "url": url_by_year[yr],
                "reporting_year": yr,
                "performance_year": yr,
                "dataset_id": spec.dataset_id,
                "dataset_title": spec.title,
                "resolution": "per_year_override",
            }
            for yr in target_years
            if yr in url_by_year
        ]
    if not spec.override_url:
        return None
    if "{year}" in spec.override_url:
        return [
            {
                "url": spec.override_url.format(year=yr),
                "reporting_year": yr,
                "performance_year": yr,
                "dataset_id": spec.dataset_id,
                "dataset_title": spec.title,
                "resolution": "env_override",
            }
            for yr in target_years
        ]
    if not spec.require_py_match:
        return [
            {
                "url": spec.override_url,
                "reporting_year": max(target_years),
                "dataset_id": spec.dataset_id,
                "dataset_title": spec.title,
                "resolution": "env_override",
            }
        ]
    return _resolve_static_py_override(spec, target_years, fail_on_source_error=fail_on_source_error)


def _handle_lookup_failure(
    spec: _CmsFeedSpec,
    latest_year: int,
    reason: str,
    *,
    fail_on_source_error: bool,
) -> list[dict[str, Any]]:
    msg = f"Failed to resolve CMS v5.0 dataset={spec.dataset_id} ({spec.title}): {reason}"
    if fail_on_source_error:
        raise RuntimeError(msg)
    logger.warning("%s; recording degraded source fallback", msg)
    return [
        {
            "url": "",
            "reporting_year": latest_year,
            "dataset_id": spec.dataset_id,
            "dataset_title": spec.title,
            "resolution": "lookup_failed",
        }
    ]


async def _resolve_single_cms_source(
    spec: _CmsFeedSpec,
    target_years: list[int],
    py_extractor: Callable[[Mapping[str, Any]], int | None],
    *,
    fail_on_source_error: bool,
) -> list[dict[str, Any]]:
    if not target_years:
        return []
    override_sources = _resolve_override_sources(spec, target_years, fail_on_source_error=fail_on_source_error)
    if override_sources is not None:
        return override_sources
    latest_year = max(target_years)
    meta = await _fetch_cms_metastore_dataset(spec.dataset_id)
    if meta is None:
        return _handle_lookup_failure(
            spec, latest_year, "CMS metastore lookup failed", fail_on_source_error=fail_on_source_error
        )
    csv_url = _first_metastore_csv_url(meta)
    if not csv_url:
        return _handle_lookup_failure(
            spec, latest_year, "no CSV distribution URL in metastore payload", fail_on_source_error=fail_on_source_error
        )
    detected_py = py_extractor(meta)
    if spec.require_py_match:
        if detected_py is None:
            return _handle_lookup_failure(
                spec,
                latest_year,
                "missing performance year in metastore metadata",
                fail_on_source_error=fail_on_source_error,
            )
        matched_years = [yr for yr in target_years if yr == detected_py]
        if not matched_years:
            logger.info(
                "CMS dataset=%s reports PY %s outside target years %s; skipping",
                spec.dataset_id,
                detected_py,
                target_years,
            )
            return []
        attach_year = matched_years[0]
    else:
        attach_year = latest_year
    return [
        {
            "url": csv_url,
            "reporting_year": attach_year,
            "performance_year": detected_py or attach_year,
            "dataset_id": spec.dataset_id,
            "dataset_title": spec.title,
            "resolution": "cms_metastore",
        }
    ]


def _apply_feed_override(spec: _CmsFeedSpec, override_by_field: Mapping[str, Any] | None) -> _CmsFeedSpec:
    if not override_by_field:
        return spec
    urls_override = override_by_field.get("urls_by_year")
    override_urls_json = (
        json.dumps(urls_override)
        if isinstance(urls_override, Mapping)
        else str(urls_override or spec.override_urls_json).strip()
    )
    return _CmsFeedSpec(
        dataset_key=spec.dataset_key,
        dataset_id=str(override_by_field.get("dataset_id") or spec.dataset_id).strip() or spec.dataset_id,
        override_url=str(override_by_field.get("url") or spec.override_url).strip(),
        override_urls_json=override_urls_json,
        override_year=str(override_by_field.get("year") or spec.override_year).strip(),
        require_py_match=spec.require_py_match,
        title=spec.title,
    )


async def resolve_v50_cms_sources(
    target_years: list[int],
    *,
    py_extractor: Callable[[Mapping[str, Any]], int | None],
    fail_on_source_error: bool = False,
    source_overrides: Mapping[str, Mapping[str, Any]] | None = None,
) -> dict[str, list[dict[str, Any]]]:
    """Resolve the 4 public CMS v5.0 datasets (7d6a-e7a6, 0ba7-2cb0, n0yb-util, 27ea-46a8)."""
    overrides_by_dataset = source_overrides or {}
    specs = (
        _CmsFeedSpec(
            "cms_ec_public",
            EC_PUBLIC_DATASET_ID,
            EC_PUBLIC_CSV_URL,
            EC_PUBLIC_CSV_URLS_JSON,
            EC_PUBLIC_CSV_YEAR,
            True,
            "CMS Clinician Public Reporting",
        ),
        _CmsFeedSpec(
            "cms_grp_public",
            GRP_PUBLIC_DATASET_ID,
            GRP_PUBLIC_CSV_URL,
            GRP_PUBLIC_CSV_URLS_JSON,
            GRP_PUBLIC_CSV_YEAR,
            True,
            "CMS Group Public Reporting",
        ),
        _CmsFeedSpec(
            "cms_utilization",
            UTILIZATION_DATASET_ID,
            UTILIZATION_CSV_URL,
            "",
            "",
            False,
            "CMS Clinician Utilization",
        ),
        _CmsFeedSpec(
            "cms_facility_affiliation",
            FACILITY_AFFIL_DATASET_ID,
            FACILITY_AFFIL_CSV_URL,
            "",
            "",
            False,
            "CMS Facility Affiliation",
        ),
    )
    sources_by_dataset: dict[str, list[dict[str, Any]]] = {}
    for spec in specs:
        effective_spec = _apply_feed_override(spec, overrides_by_dataset.get(spec.dataset_key))
        sources_by_dataset[effective_spec.dataset_key] = await _resolve_single_cms_source(
            effective_spec,
            target_years,
            py_extractor,
            fail_on_source_error=fail_on_source_error,
        )
    return sources_by_dataset


def _parse_invs_msr_flag(raw_flag: str) -> bool | None:
    cleaned = raw_flag.strip().upper()
    if cleaned in {"Y", "YES", "TRUE", "1"}:
        return True
    if cleaned in {"N", "NO", "FALSE", "0"}:
        return False
    return None


def parse_ec_public_measure_row(raw_row: Mapping[str, Any], reporting_year: int) -> dict[str, Any] | None:
    """Parse one stripped CMS 7d6a-e7a6 ADMIN row into PricingCmsPublicMeasure format."""
    fields = _strip_csv_row(raw_row)
    if fields.get("collection_type", "").upper() != "ADMIN":
        return None
    measure_cd = fields.get("measure_cd", "")
    if not is_expected_admin_lower_is_better(measure_cd, "ec"):
        return None
    invs_flag = _parse_invs_msr_flag(fields.get("invs_msr", ""))
    if invs_flag is not True:
        logger.warning(
            "Skipping EC measure %s without confirmed invs_msr=Y (got %r)", measure_cd, fields.get("invs_msr")
        )
        return None
    npi = _to_npi(fields.get("NPI"))
    prf_rate = _to_float(fields.get("prf_rate"))
    if npi is None or prf_rate is None or prf_rate < 0.0:
        return None
    if measure_cd.startswith("COST_EC_") and prf_rate <= 0.0:
        return None
    return {
        "entity_type": "ec",
        "entity_id": str(npi),
        "measure_cd": measure_cd[:128],
        "year": max(int(reporting_year), 2013),
        "collection_type": "ADMIN",
        "prf_rate": prf_rate,
        "patient_count": _to_int(fields.get("patient_count")),
        "invs_msr": True,
        "aco_id": None,
        "count_display": None,
        "source": f"cms_{EC_PUBLIC_DATASET_ID}",
        "updated_at": datetime.datetime.now(datetime.UTC).replace(tzinfo=None),
    }


def _build_org_aco_row(
    org_id: str, year_val: int, aco_id: str, source_tag: str, now_utc: datetime.datetime
) -> dict[str, Any]:
    return {
        "entity_type": "org_aco",
        "entity_id": org_id,
        "measure_cd": f"ACO_AFFILIATION:{aco_id}"[:128],
        "year": year_val,
        "collection_type": "ACO",
        "prf_rate": None,
        "patient_count": None,
        "invs_msr": None,
        "aco_id": aco_id,
        "count_display": None,
        "source": source_tag,
        "updated_at": now_utc,
    }


def parse_grp_public_measure_rows(raw_row: Mapping[str, Any], reporting_year: int) -> list[dict[str, Any]]:
    """Parse one stripped CMS 0ba7-2cb0 row into org_aco mappings and/or ADMIN measure entry."""
    fields = _strip_csv_row(raw_row)
    org_id = fields.get("org_PAC_ID", "")[:64]
    if not org_id:
        return []
    year_val = max(int(reporting_year), 2013)
    unique_acos = sorted({val[:64] for key in ("ACO_ID_1", "ACO_ID_2") if (val := (fields.get(key, "") or "").strip())})
    # Multi-ACO organizations have ambiguous shared-reporting attribution; preserve every observed
    # ACO ID in org_aco rows so organization-level SQL detects conflicts across rows and flushes.
    aco_id = unique_acos[0] if len(unique_acos) == 1 else None
    now_utc = datetime.datetime.now(datetime.UTC).replace(tzinfo=None)
    source_tag = f"cms_{GRP_PUBLIC_DATASET_ID}"
    parsed_rows: list[dict[str, Any]] = [
        _build_org_aco_row(org_id, year_val, observed_aco, source_tag, now_utc) for observed_aco in unique_acos
    ]
    measure_cd = fields.get("measure_cd", "")
    if fields.get("collection_type", "").upper() != "ADMIN" or not is_expected_admin_lower_is_better(measure_cd, "grp"):
        return parsed_rows
    if _parse_invs_msr_flag(fields.get("invs_msr", "")) is not True:
        logger.warning(
            "Skipping GRP measure %s without confirmed invs_msr=Y (got %r)", measure_cd, fields.get("invs_msr")
        )
        return parsed_rows
    prf_rate = _to_float(fields.get("prf_rate"))
    if prf_rate is None or prf_rate < 0.0 or (measure_cd.startswith("COST_GRP_") and prf_rate <= 0.0):
        return parsed_rows
    parsed_rows.append(
        {
            "entity_type": "grp",
            "entity_id": org_id,
            "measure_cd": measure_cd[:128],
            "year": year_val,
            "collection_type": "ADMIN",
            "prf_rate": prf_rate,
            "patient_count": _to_int(fields.get("patient_count")),
            "invs_msr": True,
            "aco_id": aco_id,
            "count_display": None,
            "source": source_tag,
            "updated_at": now_utc,
        }
    )
    return parsed_rows


def parse_utilization_row(raw_row: Mapping[str, Any], reporting_year: int) -> dict[str, Any] | None:
    """Parse one CMS n0yb-util Utilization.csv row into PricingCmsPublicMeasure (entity_type='util')."""
    row = _strip_csv_row(raw_row)
    if row.get("Profile_Display_Indicator", "").upper() == "N":
        return None
    npi = _to_npi(row.get("NPI"))
    category = row.get("Procedure_Category", "")[:128]
    if npi is None or not category:
        return None
    count_display = row.get("Count", "")[:32] or None
    percentile = _to_float(row.get("Percentile"))
    return {
        "entity_type": "util",
        "entity_id": str(npi),
        "measure_cd": category,
        "year": max(int(reporting_year), 2013),
        "collection_type": "UTIL",
        "prf_rate": percentile,
        "patient_count": None,
        "invs_msr": None,
        "aco_id": None,
        "count_display": count_display,
        "source": f"cms_{UTILIZATION_DATASET_ID}",
        "updated_at": datetime.datetime.now(datetime.UTC).replace(tzinfo=None),
    }


def parse_facility_affiliation_row(
    raw_row: Mapping[str, Any],
    reporting_year: int,
    *,
    chunk_id: str | None = None,
) -> dict[str, Any] | None:
    """Parse one CMS 27ea-46a8 Facility_Affiliation.csv row into normalized staging format."""
    row = _strip_csv_row(raw_row)
    npi = _to_npi(row.get("NPI"))
    ftype = normalize_facility_affiliation_type(row.get("facility_type") or row.get("Facility Type"))
    ccn = normalize_medicare_ccn(row.get("Facility Affiliations Certification Number"))
    if npi is None or ftype is None or ccn is None:
        return None
    return {
        "npi": npi,
        "year": max(int(reporting_year), 2013),
        "medicare_ccn": ccn,
        "facility_type": ftype,
        "chunk_id": chunk_id,
    }


async def _flush_cms_measure_entries(entries: list[dict[str, Any]], stage_cls: type) -> None:
    if not entries:
        return
    entries_by_key: dict[tuple[Any, Any, Any, Any], dict[str, Any]] = {}
    for entry in entries:
        key = (entry["entity_type"], entry["entity_id"], entry["measure_cd"], entry["year"])
        entries_by_key[key] = entry
    await _push_objects_with_retry(list(entries_by_key.values()), stage_cls)
    entries.clear()


async def _load_cms_public_measure_chunk(
    dataset_key: str,
    chunk_path: str,
    stage_cls: type,
    reporting_year: int,
    test_mode: bool,
    *,
    test_row_limit: int | None = None,
) -> None:
    entries: list[dict[str, Any]] = []
    accepted = 0
    row_number = 0
    effective_row_limit = test_row_limit if test_row_limit is not None else PROVIDER_QUALITY_TEST_QPP_ROWS
    progress_start = time.monotonic()
    progress_last = progress_start
    async with async_text_open(chunk_path, "r", encoding="utf-8-sig", newline="") as handle:
        async for raw_row in AsyncDictReader(handle):
            row_number += 1
            if time.monotonic() - progress_last >= ROW_PROGRESS_INTERVAL_SECONDS:
                _print_row_progress(dataset_key, row_number, accepted, progress_start)
                progress_last = time.monotonic()
            if dataset_key == "cms_ec_public":
                parsed = parse_ec_public_measure_row(raw_row, reporting_year)
                batch = [parsed] if parsed is not None else []
            elif dataset_key == "cms_grp_public":
                batch = parse_grp_public_measure_rows(raw_row, reporting_year)
            else:
                parsed = parse_utilization_row(raw_row, reporting_year)
                batch = [parsed] if parsed is not None else []
            if not batch:
                continue
            entries.extend(batch)
            accepted += len(batch)
            if len(entries) >= IMPORT_BATCH_SIZE:
                await _flush_cms_measure_entries(entries, stage_cls)
            if test_mode and accepted >= effective_row_limit:
                break
    await _flush_cms_measure_entries(entries, stage_cls)
    _print_row_progress(dataset_key, row_number, accepted, progress_start, final=True)


async def _load_facility_affiliation_chunk(
    chunk_path: str,
    chunk_id: str,
    classes: Mapping[str, type],
    schema: str,
    reporting_year: int,
    test_mode: bool,
    *,
    test_row_limit: int | None = None,
) -> None:
    raw_table = _provider_quality_facility_affil_raw_table(classes)
    if not await _is_table_available(schema, raw_table):
        await ensure_facility_affil_raw_table(classes, schema)
    attempt_id = f"__attempt:{secrets.token_hex(8)}:{chunk_id}"[:128]
    stale_pattern = f"__attempt:%:{chunk_id}"
    raw_cls = _facility_affil_raw_stage_model(raw_table, schema)
    entries: list[dict[str, Any]] = []
    accepted = 0
    row_number = 0
    effective_row_limit = test_row_limit if test_row_limit is not None else PROVIDER_QUALITY_TEST_QPP_ROWS
    progress_start = time.monotonic()
    progress_last = progress_start
    try:
        async with async_text_open(chunk_path, "r", encoding="utf-8-sig", newline="") as handle:
            async for raw_row in AsyncDictReader(handle):
                row_number += 1
                if time.monotonic() - progress_last >= ROW_PROGRESS_INTERVAL_SECONDS:
                    _print_row_progress("cms_facility_affiliation", row_number, accepted, progress_start)
                    progress_last = time.monotonic()
                parsed = parse_facility_affiliation_row(raw_row, reporting_year, chunk_id=attempt_id)
                if parsed is None:
                    continue
                entries.append(parsed)
                accepted += 1
                if len(entries) >= IMPORT_BATCH_SIZE:
                    await _push_objects_with_retry(entries, raw_cls, rewrite=False, use_copy=True)
                    entries.clear()
                if test_mode and accepted >= effective_row_limit:
                    break
        if entries:
            await _push_objects_with_retry(entries, raw_cls, rewrite=False, use_copy=True)
            entries.clear()
        async with db.transaction():
            await db.status(
                f"DELETE FROM {schema}.{raw_table} "
                f"WHERE chunk_id = :chunk_id OR (chunk_id LIKE :stale_pattern AND chunk_id <> :attempt_id)",
                chunk_id=chunk_id,
                stale_pattern=stale_pattern,
                attempt_id=attempt_id,
            )
            await db.status(
                f"UPDATE {schema}.{raw_table} SET chunk_id = :chunk_id WHERE chunk_id = :attempt_id",
                chunk_id=chunk_id,
                attempt_id=attempt_id,
            )
    except Exception:
        await db.status(f"DELETE FROM {schema}.{raw_table} WHERE chunk_id = :attempt_id", attempt_id=attempt_id)
        raise
    _print_row_progress("cms_facility_affiliation", row_number, accepted, progress_start, final=True)


async def load_v50_chunk_into_stage(
    *,
    dataset_key: str,
    chunk_id: str,
    chunk_path: str,
    classes: Mapping[str, type],
    schema: str,
    year: int,
    test_mode: bool,
    test_row_limit: int | None = None,
) -> None:
    """Dispatch one v5.0 CMS chunk to its staging loader."""
    if dataset_key in {"cms_ec_public", "cms_grp_public", "cms_utilization"}:
        await _load_cms_public_measure_chunk(
            dataset_key,
            chunk_path,
            classes["PricingCmsPublicMeasure"],
            year,
            test_mode,
            test_row_limit=test_row_limit,
        )
        return
    if dataset_key == "cms_facility_affiliation":
        await _load_facility_affiliation_chunk(
            chunk_path,
            chunk_id,
            classes,
            schema,
            year,
            test_mode,
            test_row_limit=test_row_limit,
        )
        return
    raise RuntimeError(f"Unsupported v5.0 dataset_key: {dataset_key}")
