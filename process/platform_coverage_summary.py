# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Precomputed platform-wide coverage summary across published serving datasets."""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import re
import time
from collections import OrderedDict
from collections.abc import Mapping
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import text

from api.serving_epochs import get_serving_epochs
from db.registry_schema import registry_schema
from process.network_stats_sql import canonical_us_state_code_sql

PLATFORM_COVERAGE_SUMMARY_TABLE = "platform_coverage_summary"
PLATFORM_COVERAGE_SUMMARY_KEY = "current"
PLATFORM_COVERAGE_SCHEMA_VERSION = 1

_IDENTIFIER_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,62}\Z")
_POINTER_SCHEMA = "provider_directory_editions"
_FORMULARY_POINTER_SCHEMA = "formulary_editions"
_FORMULARY_EDITION_RE = re.compile(r"^formulary_edition_[0-9a-f]{32}\Z")
_CACHE_TTL_ENV = "HLTHPRT_PLATFORM_COVERAGE_CACHE_TTL_SECONDS"
_DEFAULT_CACHE_TTL_SECONDS = 60.0
_UNMATERIALIZED_CACHE_TTL_SECONDS = 5.0
_CACHE_MAX_ENTRIES = 16
_CLAIMS_IMPORTERS = ("claims-pricing", "claims-procedures", "drug-claims", "provider-quality")

_CacheKey = tuple[int | None, str, str, str]
_SUMMARY_CACHE: OrderedDict[_CacheKey, tuple[float, dict[str, Any]]] = OrderedDict()
_INFLIGHT_LOCKS: OrderedDict[tuple[int, _CacheKey], asyncio.Lock] = OrderedDict()
_CACHE_STATE: dict[str, int] = {"generation": 0}


def _resolve_db_schema(db_schema: str | None = None) -> str:
    candidate = (db_schema or os.getenv("HLTHPRT_DB_SCHEMA") or os.getenv("DB_SCHEMA") or "mrf").strip()
    if _IDENTIFIER_RE.fullmatch(candidate) is None:
        raise ValueError("Database schema identifier is invalid")
    return candidate


def _resolve_reg_schema(reg_schema: str | None = None) -> str:
    candidate = (reg_schema or registry_schema()).strip()
    if _IDENTIFIER_RE.fullmatch(candidate) is None:
        raise ValueError("Registry schema identifier is invalid")
    return candidate


def _qualified(schema_name: str, table_name: str) -> str:
    if _IDENTIFIER_RE.fullmatch(schema_name) is None or _IDENTIFIER_RE.fullmatch(table_name) is None:
        raise ValueError("Relation identifier is invalid")
    return f'"{schema_name}"."{table_name}"'


def _cache_ttl_seconds() -> float:
    raw = os.getenv(_CACHE_TTL_ENV)
    if raw is None or not raw.strip():
        return _DEFAULT_CACHE_TTL_SECONDS
    try:
        return max(0.0, float(raw))
    except ValueError:
        return _DEFAULT_CACHE_TTL_SECONDS


def _session_bind_id(session: Any) -> int | None:
    get_bind = getattr(session, "get_bind", None)
    if not callable(get_bind):
        return None
    try:
        bind = get_bind()
    except Exception:
        return None
    if bind is None:
        return None
    engine = getattr(bind, "sync_engine", None) or getattr(bind, "engine", None) or bind
    resolved = getattr(engine, "sync_engine", None) or engine
    return id(resolved)


def _format_utc(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        utc_dt = value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)
        return utc_dt.isoformat().replace("+00:00", "Z")
    if isinstance(value, str) and value.strip():
        text_value = value.strip()
        if text_value.endswith("Z"):
            text_value = text_value[:-1] + "+00:00"
        try:
            parsed = datetime.fromisoformat(text_value)
        except ValueError:
            return None
        utc_dt = parsed.replace(tzinfo=timezone.utc) if parsed.tzinfo is None else parsed.astimezone(timezone.utc)
        return utc_dt.isoformat().replace("+00:00", "Z")
    return None


def _max_utc(*values: Any, upper_bound: datetime | None = None) -> str | None:
    bound_utc = (
        None
        if upper_bound is None
        else (
            upper_bound.replace(tzinfo=timezone.utc)
            if upper_bound.tzinfo is None
            else upper_bound.astimezone(timezone.utc)
        )
    )
    parsed_pairs: list[tuple[datetime, str]] = []
    for raw in values:
        formatted = _format_utc(raw)
        if formatted is not None:
            dt_value = datetime.fromisoformat(formatted[:-1] + "+00:00")
            if bound_utc is not None and dt_value > bound_utc:
                continue
            parsed_pairs.append((dt_value, formatted))
    if not parsed_pairs:
        return None
    parsed_pairs.sort(key=lambda item: item[0])
    return parsed_pairs[-1][1]


def _int_or_none(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    return int(value)


def _combined_epoch_digest(epochs_by_domain: Mapping[str, str]) -> str:
    canonical = json.dumps(dict(sorted(epochs_by_domain.items())), separators=(",", ":"), sort_keys=True)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:32]


async def _can_select(session: Any, schema_name: str, table_name: str) -> bool:
    if _IDENTIFIER_RE.fullmatch(schema_name) is None or _IDENTIFIER_RE.fullmatch(table_name) is None:
        return False
    qualified_name = _qualified(schema_name, table_name)
    result = await session.execute(
        text("SELECT to_regclass(:rel) IS NOT NULL AND has_table_privilege(current_user, to_regclass(:rel), 'SELECT')"),
        {"rel": qualified_name},
    )
    return result.scalar() is True


async def _safe_fetch_one(
    session: Any,
    sql_text: str,
    params: Mapping[str, Any] | None = None,
) -> Mapping[str, Any] | None:
    result = await session.execute(text(sql_text), dict(params or {}))
    return result.mappings().first()


async def _populate_network_stats_metrics(
    session: Any,
    candidate_schema: str,
    metrics_by_field: dict[str, Any],
) -> None:
    """Read aggregate network counts from a published candidate's network_stats tables."""
    if not _IDENTIFIER_RE.fullmatch(candidate_schema):
        return
    if await _can_select(session, candidate_schema, "network_stats_summary"):
        stats_row = await _safe_fetch_one(
            session,
            "SELECT count(*)::bigint AS published_networks_count, "
            "coalesce(sum(total_npi_count), 0)::bigint AS network_provider_memberships_count, "
            "coalesce(sum(office_npi_count), 0)::bigint AS verified_office_memberships_count, "
            "coalesce(sum(unique_location_count), 0)::bigint AS network_provider_locations_count "
            f"FROM ONLY {_qualified(candidate_schema, 'network_stats_summary')}",
        )
        if stats_row is not None:
            total_memberships = int(stats_row.get("network_provider_memberships_count") or 0)
            office_memberships = int(stats_row.get("verified_office_memberships_count") or 0)
            metrics_by_field["published_networks_count"] = int(stats_row.get("published_networks_count") or 0)
            metrics_by_field["network_provider_memberships_count"] = total_memberships
            metrics_by_field["verified_office_memberships_count"] = office_memberships
            metrics_by_field["verified_office_share"] = (
                round(office_memberships / total_memberships, 4) if total_memberships > 0 else None
            )
            metrics_by_field["network_provider_locations_count"] = int(
                stats_row.get("network_provider_locations_count") or 0
            )
    if await _can_select(session, candidate_schema, "network_stats_state"):
        state_code_expr = canonical_us_state_code_sql("state_code")
        state_row = await _safe_fetch_one(
            session,
            f"SELECT count(DISTINCT {state_code_expr})::bigint AS states_covered_count "
            f"FROM ONLY {_qualified(candidate_schema, 'network_stats_state')}",
        )
        if state_row is not None:
            metrics_by_field["states_covered_count"] = int(state_row.get("states_covered_count") or 0)


async def _populate_network_registry_counts(
    session: Any,
    db_schema: str,
    reg_schema: str,
    metrics_by_field: dict[str, Any],
) -> None:
    """Populate fallback network count, company count, and active directory source count."""
    if metrics_by_field["published_networks_count"] is None and await _can_select(
        session, reg_schema, "network_registry_record"
    ):
        fallback_row = await _safe_fetch_one(
            session,
            f"SELECT count(*)::bigint AS published_networks_count "
            f"FROM {_qualified(reg_schema, 'network_registry_record')} WHERE archived IS FALSE",
        )
        if fallback_row is not None:
            metrics_by_field["published_networks_count"] = int(fallback_row.get("published_networks_count") or 0)

    if await _can_select(session, reg_schema, "company_registry"):
        company_row = await _safe_fetch_one(
            session,
            f"SELECT count(*)::bigint AS companies_count "
            f"FROM {_qualified(reg_schema, 'company_registry')} WHERE archived IS FALSE",
        )
        if company_row is not None:
            metrics_by_field["companies_count"] = int(company_row.get("companies_count") or 0)

    if await _can_select(session, _POINTER_SCHEMA, "current_edition"):
        edition_row = await _safe_fetch_one(
            session,
            f"SELECT count(*)::bigint AS directory_sources_count "
            f"FROM {_qualified(_POINTER_SCHEMA, 'current_edition')} WHERE catalog_schema = :db_schema",
            {"db_schema": db_schema},
        )
        if edition_row is not None:
            metrics_by_field["directory_sources_count"] = int(edition_row.get("directory_sources_count") or 0)


async def _networks_section(session: Any, db_schema: str, reg_schema: str) -> dict[str, Any]:
    """Summarize published network statistics, companies, and provider directory sources."""
    metrics_by_field: dict[str, Any] = {
        "published_networks_count": None,
        "network_provider_memberships_count": None,
        "verified_office_memberships_count": None,
        "verified_office_share": None,
        "network_provider_locations_count": None,
        "states_covered_count": None,
        "companies_count": None,
        "directory_sources_count": None,
        "generation_id": None,
        "updated_at": None,
    }
    if (
        await _can_select(session, reg_schema, "network_serving_control")
        and await _can_select(session, reg_schema, "network_serving_manifest")
        and await _can_select(session, reg_schema, "network_membership_candidate")
    ):
        head_row = await _safe_fetch_one(
            session,
            f"SELECT m.generation_id, m.created_at, c.schema_name "
            f"FROM {_qualified(reg_schema, 'network_serving_control')} ctl "
            f"JOIN {_qualified(reg_schema, 'network_serving_manifest')} m ON m.generation_id = ctl.generation_id "
            f"JOIN {_qualified(reg_schema, 'network_membership_candidate')} c ON c.candidate_id = m.candidate_id "
            "WHERE ctl.id = 1 LIMIT 1",
        )
        if head_row is not None:
            metrics_by_field["generation_id"] = _int_or_none(head_row.get("generation_id"))
            metrics_by_field["updated_at"] = _format_utc(head_row.get("created_at"))
            await _populate_network_stats_metrics(
                session, str(head_row.get("schema_name") or "").strip(), metrics_by_field
            )

    await _populate_network_registry_counts(session, db_schema, reg_schema, metrics_by_field)
    return metrics_by_field


async def _provider_freshness_timestamp(session: Any, db_schema: str, *, as_of: datetime | None = None) -> str | None:
    """Return the latest published timestamp across NPI and entity-address generations."""
    timestamps: list[Any] = []
    for table_name in ("npi_result_generation", "entity_address_result_generation"):
        if await _can_select(session, db_schema, table_name):
            gen_row = await _safe_fetch_one(
                session,
                f"SELECT published_at FROM {_qualified(db_schema, table_name)} WHERE singleton IS TRUE LIMIT 1",
            )
            if gen_row is not None:
                timestamps.append(gen_row.get("published_at"))
    return _max_utc(*timestamps, upper_bound=as_of)


async def _providers_section(
    session: Any, db_schema: str, *, include_heavy_counts: bool, as_of: datetime | None = None
) -> dict[str, Any]:
    """Summarize NPI and unified verified practice location coverage."""
    metrics_by_field: dict[str, Any] = {
        "total_npis_count": None,
        "individual_npis_count": None,
        "organization_npis_count": None,
        "unified_provider_locations_count": None,
        "verified_practice_locations_count": None,
        "corroborated_practice_locations_count": None,
        "updated_at": await _provider_freshness_timestamp(session, db_schema, as_of=as_of),
    }
    if not include_heavy_counts:
        return metrics_by_field

    if await _can_select(session, db_schema, "npi"):
        npi_row = await _safe_fetch_one(
            session,
            "SELECT count(*)::bigint AS total_npis_count, "
            "count(*) FILTER (WHERE entity_type_code = 1)::bigint AS individual_npis_count, "
            "count(*) FILTER (WHERE entity_type_code = 2)::bigint AS organization_npis_count "
            f"FROM {_qualified(db_schema, 'npi')}",
        )
        if npi_row is not None:
            metrics_by_field["total_npis_count"] = int(npi_row.get("total_npis_count") or 0)
            metrics_by_field["individual_npis_count"] = int(npi_row.get("individual_npis_count") or 0)
            metrics_by_field["organization_npis_count"] = int(npi_row.get("organization_npis_count") or 0)

    if await _can_select(session, db_schema, "entity_address_unified"):
        addr_row = await _safe_fetch_one(
            session,
            "SELECT count(*)::bigint AS unified_provider_locations_count, "
            "count(*) FILTER ("
            "WHERE type IN ('primary', 'secondary', 'practice', 'site') "
            "AND (confidence_score IS NULL OR confidence_score >= 45)"
            ")::bigint AS verified_practice_locations_count, "
            "count(*) FILTER ("
            "WHERE type IN ('primary', 'secondary', 'practice', 'site') AND multi_source_confirmed IS TRUE"
            ")::bigint AS corroborated_practice_locations_count "
            f"FROM {_qualified(db_schema, 'entity_address_unified')}",
        )
        if addr_row is not None:
            metrics_by_field["unified_provider_locations_count"] = int(
                addr_row.get("unified_provider_locations_count") or 0
            )
            metrics_by_field["verified_practice_locations_count"] = int(
                addr_row.get("verified_practice_locations_count") or 0
            )
            metrics_by_field["corroborated_practice_locations_count"] = int(
                addr_row.get("corroborated_practice_locations_count") or 0
            )

    return metrics_by_field


async def _hospitals_section(session: Any, db_schema: str) -> dict[str, Any]:
    """Summarize published hospital price transparency coverage."""
    metrics_by_field: dict[str, Any] = {
        "published_hospitals_count": None,
        "priced_services_count": None,
        "standard_charges_count": None,
        "negotiated_rates_count": None,
        "updated_at": None,
    }
    if not await _can_select(session, db_schema, "hospital_price_current"):
        return metrics_by_field
    hospital_row = await _safe_fetch_one(
        session,
        "SELECT count(*) FILTER (WHERE version_id IS NOT NULL)::bigint AS published_hospitals_count, "
        "coalesce(sum(service_count) FILTER (WHERE version_id IS NOT NULL), 0)::bigint AS priced_services_count, "
        "coalesce(sum(charge_count) FILTER (WHERE version_id IS NOT NULL), 0)::bigint AS standard_charges_count, "
        "coalesce(sum(payer_charge_count) FILTER (WHERE version_id IS NOT NULL), 0)::bigint AS negotiated_rates_count, "
        "max(last_success_at) AS updated_at "
        f"FROM {_qualified(db_schema, 'hospital_price_current')}",
    )
    if hospital_row is not None:
        metrics_by_field["published_hospitals_count"] = int(hospital_row.get("published_hospitals_count") or 0)
        metrics_by_field["priced_services_count"] = int(hospital_row.get("priced_services_count") or 0)
        metrics_by_field["standard_charges_count"] = int(hospital_row.get("standard_charges_count") or 0)
        metrics_by_field["negotiated_rates_count"] = int(hospital_row.get("negotiated_rates_count") or 0)
        metrics_by_field["updated_at"] = _format_utc(hospital_row.get("updated_at"))
    return metrics_by_field


async def _populate_pharmacy_metrics(
    session: Any,
    db_schema: str,
    metrics_by_field: dict[str, Any],
    timestamps: list[Any],
    *,
    include_heavy_counts: bool,
) -> None:
    """Read pharmacy snapshot timestamps and active Medicare pharmacy counts."""
    for table_name in ("partd_formulary_snapshot_v2", "pharmacy_license_snapshot_v1"):
        if await _can_select(session, db_schema, table_name):
            snap_row = await _safe_fetch_one(
                session,
                f"SELECT max(imported_at) AS updated_at FROM {_qualified(db_schema, table_name)}",
            )
            if snap_row is not None:
                timestamps.append(snap_row.get("updated_at"))

    if include_heavy_counts and await _can_select(session, db_schema, "partd_pharmacy_activity_v2"):
        pharm_row = await _safe_fetch_one(
            session,
            "SELECT count(DISTINCT npi)::bigint AS active_medicare_pharmacies_count "
            f"FROM {_qualified(db_schema, 'partd_pharmacy_activity_v2')} "
            "WHERE medicare_active IS TRUE "
            "AND effective_from <= current_date "
            "AND (effective_to IS NULL OR effective_to >= current_date)",
        )
        if pharm_row is not None:
            metrics_by_field["active_medicare_pharmacies_count"] = int(
                pharm_row.get("active_medicare_pharmacies_count") or 0
            )


async def _collect_named_formulary_metrics(
    session: Any,
    db_schema: str,
    timestamps: list[Any],
) -> tuple[set[str], int, int, int, bool]:
    """Read published FHIR formulary totals across named editions for db_schema."""
    if not await _can_select(session, _FORMULARY_POINTER_SCHEMA, "current_edition"):
        return set(), 0, 0, 0, False
    pointer_result = await session.execute(
        text(
            "SELECT source_id, dataset_id, schema_name, published_at "
            f"FROM {_qualified(_FORMULARY_POINTER_SCHEMA, 'current_edition')} "
            "WHERE catalog_schema = :catalog_schema ORDER BY source_id"
        ),
        {"catalog_schema": db_schema},
    )
    pointer_entries = tuple(pointer_result.mappings().all())
    named_source_ids: set[str] = set()
    sources_count = 0
    formularies_count = 0
    drug_rows_count = 0
    for pointer_entry in pointer_entries:
        schema_name = pointer_entry.get("schema_name")
        source_id = pointer_entry.get("source_id")
        dataset_id = pointer_entry.get("dataset_id")
        if (
            not isinstance(schema_name, str)
            or _FORMULARY_EDITION_RE.fullmatch(schema_name) is None
            or not isinstance(source_id, str)
            or not await _can_select(session, schema_name, "edition_header")
        ):
            continue
        header_entry = await _safe_fetch_one(
            session,
            f"SELECT list_count, medication_count FROM {_qualified(schema_name, 'edition_header')} "
            "WHERE dataset_id = :dataset_id LIMIT 1",
            {"dataset_id": dataset_id},
        )
        if header_entry is None:
            continue
        named_source_ids.add(source_id)
        sources_count += 1
        formularies_count += int(header_entry.get("list_count") or 0)
        drug_rows_count += int(header_entry.get("medication_count") or 0)
        timestamps.append(pointer_entry.get("published_at"))
    return named_source_ids, sources_count, formularies_count, drug_rows_count, True


async def _collect_legacy_formulary_metrics(
    session: Any,
    db_schema: str,
    named_source_ids: set[str],
    timestamps: list[Any],
) -> tuple[int, int, int, bool]:
    """Read legacy FHIR formulary counts excluding sources served from named editions."""
    if not (
        await _can_select(session, db_schema, "fhir_formulary_current")
        and await _can_select(session, db_schema, "fhir_formulary_dataset")
    ):
        return 0, 0, 0, False
    legacy_where = " WHERE NOT (c.source_id = ANY(CAST(:named_source_ids AS text[])))" if named_source_ids else ""
    legacy_params = {"named_source_ids": sorted(named_source_ids)} if named_source_ids else None
    fhir_row = await _safe_fetch_one(
        session,
        "SELECT count(*)::bigint AS fhir_formulary_sources_count, "
        "coalesce(sum(d.list_count), 0)::bigint AS fhir_formularies_count, "
        "coalesce(sum(d.medication_count), 0)::bigint AS fhir_drug_rows, "
        "max(c.published_at) AS updated_at "
        f"FROM {_qualified(db_schema, 'fhir_formulary_current')} c "
        f"JOIN {_qualified(db_schema, 'fhir_formulary_dataset')} d ON d.dataset_id = c.dataset_id"
        f"{legacy_where}",
        legacy_params,
    )
    if fhir_row is None:
        return 0, 0, 0, False
    timestamps.append(fhir_row.get("updated_at"))
    return (
        int(fhir_row.get("fhir_formulary_sources_count") or 0),
        int(fhir_row.get("fhir_formularies_count") or 0),
        int(fhir_row.get("fhir_drug_rows") or 0),
        True,
    )


async def _populate_formulary_catalog_metrics(
    session: Any,
    db_schema: str,
    metrics_by_field: dict[str, Any],
    timestamps: list[Any],
) -> None:
    """Populate ACA and FHIR formulary counts and aggregate drug coverage row totals."""
    drug_rows_total = 0
    has_drug_rows = False

    if await _can_select(session, db_schema, "plan_formulary"):
        aca_row = await _safe_fetch_one(
            session,
            f"SELECT count(*)::bigint AS aca_formularies_count FROM {_qualified(db_schema, 'plan_formulary')}",
        )
        if aca_row is not None:
            metrics_by_field["aca_formularies_count"] = int(aca_row.get("aca_formularies_count") or 0)

    if await _can_select(session, db_schema, "plan_drug_stats"):
        stats_row = await _safe_fetch_one(
            session,
            "SELECT count(DISTINCT plan_id)::bigint AS plans_with_drugs, "
            "coalesce(sum(total_drugs), 0)::bigint AS aca_drug_rows "
            f"FROM {_qualified(db_schema, 'plan_drug_stats')}",
        )
        if stats_row is not None:
            if metrics_by_field["aca_formularies_count"] is None:
                metrics_by_field["aca_formularies_count"] = int(stats_row.get("plans_with_drugs") or 0)
            drug_rows_total += int(stats_row.get("aca_drug_rows") or 0)
            has_drug_rows = True

    named_source_ids, fhir_sources, fhir_formularies, fhir_drugs, has_named = await _collect_named_formulary_metrics(
        session, db_schema, timestamps
    )
    legacy_sources, legacy_formularies, legacy_drugs, has_legacy = await _collect_legacy_formulary_metrics(
        session, db_schema, named_source_ids, timestamps
    )
    if has_named or has_legacy:
        metrics_by_field["fhir_formulary_sources_count"] = fhir_sources + legacy_sources
        metrics_by_field["fhir_formularies_count"] = fhir_formularies + legacy_formularies
        drug_rows_total += fhir_drugs + legacy_drugs
        has_drug_rows = True

    if has_drug_rows:
        metrics_by_field["drug_coverage_rows_count"] = drug_rows_total


async def _formularies_section(
    session: Any, db_schema: str, *, include_heavy_counts: bool, as_of: datetime | None = None
) -> dict[str, Any]:
    """Summarize ACA and FHIR formularies, drug rows, and pharmacy coverage."""
    metrics_by_field: dict[str, Any] = {
        "aca_formularies_count": None,
        "fhir_formularies_count": None,
        "fhir_formulary_sources_count": None,
        "total_formularies_count": None,
        "drug_coverage_rows_count": None,
        "active_medicare_pharmacies_count": None,
        "updated_at": None,
    }
    timestamps: list[Any] = []
    await _populate_formulary_catalog_metrics(session, db_schema, metrics_by_field, timestamps)

    if metrics_by_field["aca_formularies_count"] is not None or metrics_by_field["fhir_formularies_count"] is not None:
        metrics_by_field["total_formularies_count"] = int(metrics_by_field["aca_formularies_count"] or 0) + int(
            metrics_by_field["fhir_formularies_count"] or 0
        )

    await _populate_pharmacy_metrics(
        session, db_schema, metrics_by_field, timestamps, include_heavy_counts=include_heavy_counts
    )
    metrics_by_field["updated_at"] = _max_utc(*timestamps, upper_bound=as_of)
    return metrics_by_field


async def _marketplace_section(session: Any, db_schema: str, *, as_of: datetime | None = None) -> dict[str, Any]:
    """Summarize ACA Marketplace plans, issuers, and plan years."""
    metrics_by_field: dict[str, Any] = {
        "aca_plans_count": None,
        "aca_issuers_count": None,
        "plan_years": [],
        "updated_at": None,
    }
    timestamps: list[Any] = []

    if await _can_select(session, db_schema, "plan"):
        plan_row = await _safe_fetch_one(
            session,
            "SELECT count(*)::bigint AS aca_plans_count, "
            "coalesce(array_agg(DISTINCT year ORDER BY year) FILTER (WHERE year IS NOT NULL), '{}'::integer[]) "
            "AS plan_years, "
            "max(last_updated_on) FILTER (WHERE last_updated_on <= now()) AS updated_at "
            f"FROM {_qualified(db_schema, 'plan')}",
        )
        if plan_row is not None:
            metrics_by_field["aca_plans_count"] = int(plan_row.get("aca_plans_count") or 0)
            raw_years = plan_row.get("plan_years") or []
            metrics_by_field["plan_years"] = sorted({int(year) for year in raw_years if year is not None})
            timestamps.append(plan_row.get("updated_at"))

    if await _can_select(session, db_schema, "issuer"):
        issuer_row = await _safe_fetch_one(
            session,
            f"SELECT count(*)::bigint AS aca_issuers_count FROM {_qualified(db_schema, 'issuer')}",
        )
        if issuer_row is not None:
            metrics_by_field["aca_issuers_count"] = int(issuer_row.get("aca_issuers_count") or 0)

    if await _can_select(session, db_schema, "plan_search_summary"):
        summary_row = await _safe_fetch_one(
            session,
            "SELECT max(updated_at) FILTER (WHERE updated_at <= now()) AS updated_at "
            f"FROM {_qualified(db_schema, 'plan_search_summary')}",
        )
        if summary_row is not None:
            timestamps.append(summary_row.get("updated_at"))

    metrics_by_field["updated_at"] = _max_utc(*timestamps, upper_bound=as_of)
    return metrics_by_field


async def _claims_section(session: Any, db_schema: str, *, include_heavy_counts: bool) -> dict[str, Any]:
    """Summarize Medicare procedure claims and provider quality coverage."""
    metrics_by_field: dict[str, Any] = {
        "procedure_codes_count": None,
        "providers_with_claims_count": None,
        "zip_codes_covered_count": None,
        "providers_with_quality_scores_count": None,
        "updated_at": None,
    }

    if await _can_select(session, db_schema, "pricing_procedure"):
        proc_row = await _safe_fetch_one(
            session,
            f"SELECT count(*)::bigint AS procedure_codes_count FROM {_qualified(db_schema, 'pricing_procedure')}",
        )
        if proc_row is not None:
            metrics_by_field["procedure_codes_count"] = int(proc_row.get("procedure_codes_count") or 0)

    if await _can_select(session, db_schema, "pricing_provider_quality_score"):
        qual_row = await _safe_fetch_one(
            session,
            "SELECT count(DISTINCT npi)::bigint AS providers_with_quality_scores_count "
            f"FROM {_qualified(db_schema, 'pricing_provider_quality_score')}",
        )
        if qual_row is not None:
            metrics_by_field["providers_with_quality_scores_count"] = int(
                qual_row.get("providers_with_quality_scores_count") or 0
            )

    if include_heavy_counts and await _can_select(session, db_schema, "pricing_provider"):
        prov_row = await _safe_fetch_one(
            session,
            "SELECT count(DISTINCT npi)::bigint AS providers_with_claims_count, "
            "count(DISTINCT zip5) FILTER (WHERE zip5 IS NOT NULL AND length(btrim(zip5)) > 0)::bigint "
            "AS zip_codes_covered_count "
            f"FROM {_qualified(db_schema, 'pricing_provider')}",
        )
        if prov_row is not None:
            metrics_by_field["providers_with_claims_count"] = int(prov_row.get("providers_with_claims_count") or 0)
            metrics_by_field["zip_codes_covered_count"] = int(prov_row.get("zip_codes_covered_count") or 0)

    if await _can_select(session, db_schema, "import_run"):
        run_row = await _safe_fetch_one(
            session,
            f"SELECT max(finished_at) AS updated_at FROM {_qualified(db_schema, 'import_run')} "
            "WHERE status = 'succeeded' AND importer = ANY(:importers)",
            {"importers": list(_CLAIMS_IMPORTERS)},
        )
        if run_row is not None:
            metrics_by_field["updated_at"] = _format_utc(run_row.get("updated_at"))

    return metrics_by_field


async def compute_platform_coverage_summary(
    session: Any,
    *,
    db_schema: str | None = None,
    reg_schema: str | None = None,
    include_heavy_counts: bool = True,
) -> dict[str, Any]:
    """Compute platform-wide coverage counters and freshness timestamps across serving domains."""
    resolved_db = _resolve_db_schema(db_schema)
    resolved_reg = _resolve_reg_schema(reg_schema)
    computed_dt = datetime.now(timezone.utc)
    networks = await _networks_section(session, resolved_db, resolved_reg)
    providers = await _providers_section(
        session, resolved_db, include_heavy_counts=include_heavy_counts, as_of=computed_dt
    )
    hospitals = await _hospitals_section(session, resolved_db)
    formularies = await _formularies_section(
        session, resolved_db, include_heavy_counts=include_heavy_counts, as_of=computed_dt
    )
    marketplace = await _marketplace_section(session, resolved_db, as_of=computed_dt)
    claims = await _claims_section(session, resolved_db, include_heavy_counts=include_heavy_counts)

    computed_at = _format_utc(computed_dt)
    for section in (networks, providers, hospitals, formularies, marketplace, claims):
        section["updated_at"] = _max_utc(section.get("updated_at"), upper_bound=computed_dt)

    freshness_by_domain = {
        "networks": networks["updated_at"],
        "providers": providers["updated_at"],
        "hospitals": hospitals["updated_at"],
        "formularies": formularies["updated_at"],
        "marketplace": marketplace["updated_at"],
        "claims": claims["updated_at"],
    }
    return {
        "schema_version": PLATFORM_COVERAGE_SCHEMA_VERSION,
        "computed_at": computed_at,
        "materialized": include_heavy_counts,
        "networks": networks,
        "providers": providers,
        "hospitals": hospitals,
        "formularies": formularies,
        "marketplace": marketplace,
        "claims": claims,
        "freshness": {
            "latest_updated_at": _max_utc(*freshness_by_domain.values(), upper_bound=computed_dt),
            "domains": freshness_by_domain,
        },
    }


_EMPTY_SECTION_FIELDS: dict[str, tuple[str, ...]] = {
    "networks": (
        "published_networks_count",
        "network_provider_memberships_count",
        "verified_office_memberships_count",
        "verified_office_share",
        "network_provider_locations_count",
        "states_covered_count",
        "companies_count",
        "directory_sources_count",
        "generation_id",
        "updated_at",
    ),
    "providers": (
        "total_npis_count",
        "individual_npis_count",
        "organization_npis_count",
        "unified_provider_locations_count",
        "verified_practice_locations_count",
        "corroborated_practice_locations_count",
        "updated_at",
    ),
    "hospitals": (
        "published_hospitals_count",
        "priced_services_count",
        "standard_charges_count",
        "negotiated_rates_count",
        "updated_at",
    ),
    "formularies": (
        "aca_formularies_count",
        "fhir_formularies_count",
        "fhir_formulary_sources_count",
        "total_formularies_count",
        "drug_coverage_rows_count",
        "active_medicare_pharmacies_count",
        "updated_at",
    ),
    "marketplace": ("aca_plans_count", "aca_issuers_count", "updated_at"),
    "claims": (
        "procedure_codes_count",
        "providers_with_claims_count",
        "zip_codes_covered_count",
        "providers_with_quality_scores_count",
        "updated_at",
    ),
}


def _empty_platform_coverage_summary() -> dict[str, Any]:
    """Return an empty unmaterialized summary skeleton without running live counts."""
    sections_by_name = {name: dict.fromkeys(fields) for name, fields in _EMPTY_SECTION_FIELDS.items()}
    sections_by_name["marketplace"]["plan_years"] = []
    return {
        "schema_version": PLATFORM_COVERAGE_SCHEMA_VERSION,
        "computed_at": None,
        "materialized": False,
        **sections_by_name,
        "freshness": {"latest_updated_at": None, "domains": dict.fromkeys(_EMPTY_SECTION_FIELDS)},
    }


async def read_persisted_platform_coverage_summary(
    session: Any,
    *,
    db_schema: str | None = None,
) -> dict[str, Any] | None:
    """Read the persisted platform coverage summary row via one O(1) key lookup."""
    resolved_db = _resolve_db_schema(db_schema)
    if not await _can_select(session, resolved_db, PLATFORM_COVERAGE_SUMMARY_TABLE):
        return None
    summary_row = await _safe_fetch_one(
        session,
        "SELECT payload_json, computed_at "
        f"FROM {_qualified(resolved_db, PLATFORM_COVERAGE_SUMMARY_TABLE)} "
        "WHERE summary_key = :summary_key LIMIT 1",
        {"summary_key": PLATFORM_COVERAGE_SUMMARY_KEY},
    )
    if summary_row is None:
        return None
    raw_summary = summary_row.get("payload_json")
    if isinstance(raw_summary, str):
        try:
            raw_summary = json.loads(raw_summary)
        except ValueError:
            return None
    if not isinstance(raw_summary, dict):
        return None
    summary_by_field = dict(raw_summary)
    if not summary_by_field.get("computed_at") and summary_row.get("computed_at") is not None:
        summary_by_field["computed_at"] = _format_utc(summary_row.get("computed_at"))
    return summary_by_field


async def persist_platform_coverage_summary(
    session: Any,
    *,
    summary_by_field: Mapping[str, Any],
    source_epoch: str,
    db_schema: str | None = None,
) -> None:
    """Atomically upsert the single persisted platform coverage summary row."""
    resolved_db = _resolve_db_schema(db_schema)
    now = datetime.now(timezone.utc)
    await session.execute(
        text(
            f"INSERT INTO {_qualified(resolved_db, PLATFORM_COVERAGE_SUMMARY_TABLE)} "
            "(summary_key, schema_version, source_epoch, payload_json, computed_at, updated_at) "
            "VALUES (:summary_key, :schema_version, :source_epoch, CAST(:payload_json AS jsonb), :now, :now) "
            "ON CONFLICT (summary_key) DO UPDATE SET "
            "schema_version = EXCLUDED.schema_version, "
            "source_epoch = EXCLUDED.source_epoch, "
            "payload_json = EXCLUDED.payload_json, "
            "computed_at = EXCLUDED.computed_at, "
            "updated_at = EXCLUDED.updated_at"
        ),
        {
            "summary_key": PLATFORM_COVERAGE_SUMMARY_KEY,
            "schema_version": PLATFORM_COVERAGE_SCHEMA_VERSION,
            "source_epoch": source_epoch,
            "payload_json": json.dumps(dict(summary_by_field), sort_keys=True),
            "now": now,
        },
    )


async def _current_epoch_token(session: Any) -> str:
    try:
        epochs = await get_serving_epochs(session)
        if epochs:
            return _combined_epoch_digest(epochs)
    except Exception:
        return "unverified"
    return "unverified"


async def refresh_platform_coverage_summary(
    session: Any,
    *,
    db_schema: str | None = None,
    reg_schema: str | None = None,
) -> dict[str, Any]:
    """Compute and persist the full materialized platform coverage summary."""
    resolved_db = _resolve_db_schema(db_schema)
    resolved_reg = _resolve_reg_schema(reg_schema)
    source_epoch = await _current_epoch_token(session)
    summary_by_field = await compute_platform_coverage_summary(
        session,
        db_schema=resolved_db,
        reg_schema=resolved_reg,
        include_heavy_counts=True,
    )
    await persist_platform_coverage_summary(
        session,
        summary_by_field=summary_by_field,
        source_epoch=source_epoch,
        db_schema=resolved_db,
    )
    return summary_by_field


def _lru_put(cache_key: _CacheKey, expires_at: float, summary_by_field: dict[str, Any]) -> None:
    _SUMMARY_CACHE[cache_key] = (expires_at, dict(summary_by_field))
    _SUMMARY_CACHE.move_to_end(cache_key)
    while len(_SUMMARY_CACHE) > _CACHE_MAX_ENTRIES:
        _SUMMARY_CACHE.popitem(last=False)


def _inflight_lock(cache_key: _CacheKey) -> asyncio.Lock:
    loop_key = (id(asyncio.get_running_loop()), cache_key)
    existing = _INFLIGHT_LOCKS.get(loop_key)
    if existing is not None:
        _INFLIGHT_LOCKS.move_to_end(loop_key)
        return existing
    created = asyncio.Lock()
    _INFLIGHT_LOCKS[loop_key] = created
    while len(_INFLIGHT_LOCKS) > _CACHE_MAX_ENTRIES:
        oldest_key, oldest_lock = next(iter(_INFLIGHT_LOCKS.items()))
        if oldest_lock.locked():
            break
        _INFLIGHT_LOCKS.pop(oldest_key, None)
    return created


async def load_platform_coverage_summary(
    session: Any,
    *,
    db_schema: str | None = None,
    reg_schema: str | None = None,
) -> dict[str, Any]:
    """Return only the persisted platform coverage summary row; never live-count on GET."""
    resolved_db = _resolve_db_schema(db_schema)
    resolved_reg = _resolve_reg_schema(reg_schema)
    epoch_token = await _current_epoch_token(session)
    cache_key: _CacheKey = (_session_bind_id(session), resolved_db, resolved_reg, epoch_token)
    ttl = _cache_ttl_seconds()
    now = time.monotonic()

    if ttl > 0:
        cached = _SUMMARY_CACHE.get(cache_key)
        if cached is not None and cached[0] > now:
            _SUMMARY_CACHE.move_to_end(cache_key)
            return dict(cached[1])

    async with _inflight_lock(cache_key):
        now = time.monotonic()
        if ttl > 0:
            cached = _SUMMARY_CACHE.get(cache_key)
            if cached is not None and cached[0] > now:
                _SUMMARY_CACHE.move_to_end(cache_key)
                return dict(cached[1])
        generation = _CACHE_STATE["generation"]
        summary_by_field = await read_persisted_platform_coverage_summary(session, db_schema=resolved_db)
        entry_ttl = ttl
        if summary_by_field is None:
            summary_by_field = _empty_platform_coverage_summary()
            entry_ttl = min(ttl, _UNMATERIALIZED_CACHE_TTL_SECONDS)
        if entry_ttl > 0 and _CACHE_STATE["generation"] == generation:
            _lru_put(cache_key, now + entry_ttl, summary_by_field)
        return dict(summary_by_field)


def clear_platform_coverage_summary_cache() -> None:
    """Clear in-process platform coverage summary caches."""
    _CACHE_STATE["generation"] += 1
    _SUMMARY_CACHE.clear()
    _INFLIGHT_LOCKS.clear()


async def _run_cli() -> None:
    from db.connection import db

    await db.connect()
    try:
        async with db.session() as session:
            summary_by_field = await refresh_platform_coverage_summary(session)
            await session.commit()
            clear_platform_coverage_summary_cache()
        print(json.dumps(summary_by_field, indent=2, sort_keys=True))
    finally:
        await db.disconnect()


if __name__ == "__main__":
    asyncio.run(_run_cli())
