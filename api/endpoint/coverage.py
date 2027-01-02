# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

from __future__ import annotations

from datetime import UTC, datetime

from sanic import Blueprint, response
from sqlalchemy import func, select, text

from api.control_auth import require_registry_auth
from db.models import (
    ImportHistory,
    Issuer,
    NPIData,
    PartDPharmacyActivity,
    Plan,
    PlanDrugStats,
    PricingProcedure,
    PricingProvider,
    PricingProviderPrescription,
    PricingProviderProcedure,
    PricingProviderQualityScore,
    ProviderEnrichmentSummary,
)

blueprint = Blueprint("coverage", url_prefix="/coverage", version=1)

plan_table = Plan.__table__
issuer_table = Issuer.__table__
import_history_table = ImportHistory.__table__
npi_data_table = NPIData.__table__
provider_enrichment_summary_table = ProviderEnrichmentSummary.__table__
pricing_provider_table = PricingProvider.__table__
pricing_provider_procedure_table = PricingProviderProcedure.__table__
pricing_procedure_table = PricingProcedure.__table__
partd_pharmacy_activity_table = PartDPharmacyActivity.__table__
plan_drug_stats_table = PlanDrugStats.__table__
pricing_provider_quality_score_table = PricingProviderQualityScore.__table__
pricing_provider_prescription_table = PricingProviderPrescription.__table__


def _get_session(request):
    session = getattr(request.ctx, "sa_session", None)
    if session is None:
        raise RuntimeError("SQLAlchemy session not available on request context")
    return session


def _qualified_table_name(table) -> str:
    schema = table.schema or "mrf"
    return f"{schema}.{table.name}"


async def _is_table_available(session, table) -> bool:
    result = await session.execute(
        text("SELECT to_regclass(:name)"),
        {"name": _qualified_table_name(table)},
    )
    return bool(result.scalar())


async def _scalar_int(session, stmt) -> int:
    result = await session.execute(stmt)
    return int(result.scalar() or 0)


async def _latest_snapshot_date(session, table_exists: dict[str, bool]) -> str:
    if table_exists.get(import_history_table.name):
        latest_when = (
            await session.execute(
                select(import_history_table.c.when).order_by(import_history_table.c.when.desc()).limit(1)
            )
        ).scalar()
        if latest_when is not None:
            return latest_when.isoformat()
    return datetime.now(UTC).isoformat()


_TRACKED_COVERAGE_TABLES = (
    import_history_table,
    plan_table,
    issuer_table,
    pricing_provider_table,
    pricing_provider_procedure_table,
    provider_enrichment_summary_table,
    npi_data_table,
    pricing_procedure_table,
    partd_pharmacy_activity_table,
    plan_drug_stats_table,
    pricing_provider_quality_score_table,
    pricing_provider_prescription_table,
)


async def _load_table_availability(session) -> dict[str, bool]:
    table_availability_by_name: dict[str, bool] = {}
    for table in _TRACKED_COVERAGE_TABLES:
        table_availability_by_name[table.name] = await _is_table_available(session, table)
    return table_availability_by_name


def _empty_coverage_statistics() -> dict[str, object]:
    return {
        "marketplace_plans": 0,
        "marketplace_issuers": 0,
        "provider_coverage_profiles": 0,
        "medicare_clinicians": 0,
        "hospitals_with_medicare_enrollment": 0,
        "providers_with_procedure_history": 0,
        "procedure_codes_tracked": 0,
        "zip_codes_with_procedure_coverage": 0,
        "active_medicare_pharmacies": 0,
        "formularies_tracked": 0,
        "drug_coverage_rows": 0,
        "providers_with_quality_scores": 0,
        "quality_score_years": [],
        "latest_quality_score_year": None,
        "providers_with_prescription_history": 0,
        "prescription_codes_tracked": 0,
    }


async def _populate_marketplace_provider_counts(
    session,
    table_availability_by_name: dict[str, bool],
    coverage_by_field: dict[str, object],
) -> None:
    if table_availability_by_name.get(plan_table.name):
        coverage_by_field["marketplace_plans"] = await _scalar_int(
            session, select(func.count()).select_from(plan_table)
        )

    if table_availability_by_name.get(issuer_table.name):
        coverage_by_field["marketplace_issuers"] = await _scalar_int(
            session, select(func.count()).select_from(issuer_table)
        )

    if table_availability_by_name.get(pricing_provider_table.name):
        coverage_by_field["provider_coverage_profiles"] = await _scalar_int(
            session,
            select(func.count(func.distinct(pricing_provider_table.c.npi))),
        )
        coverage_by_field["zip_codes_with_procedure_coverage"] = await _scalar_int(
            session,
            select(func.count(func.distinct(pricing_provider_table.c.zip5)))
            .select_from(pricing_provider_table)
            .where(
                pricing_provider_table.c.zip5.is_not(None),
                func.length(func.trim(pricing_provider_table.c.zip5)) > 0,
            ),
        )

    if table_availability_by_name.get(pricing_provider_procedure_table.name):
        coverage_by_field["providers_with_procedure_history"] = await _scalar_int(
            session,
            select(func.count(func.distinct(pricing_provider_procedure_table.c.npi))).select_from(
                pricing_provider_procedure_table
            ),
        )
    elif table_availability_by_name.get(pricing_provider_table.name):
        coverage_by_field["providers_with_procedure_history"] = await _scalar_int(
            session,
            select(func.count())
            .select_from(pricing_provider_table)
            .where(func.coalesce(pricing_provider_table.c.total_distinct_hcpcs_codes, 0.0) > 0.0),
        )

    if table_availability_by_name.get(pricing_procedure_table.name):
        coverage_by_field["procedure_codes_tracked"] = await _scalar_int(
            session,
            select(func.count()).select_from(pricing_procedure_table),
        )


async def _populate_enrichment_pharmacy_counts(
    session,
    table_availability_by_name: dict[str, bool],
    coverage_by_field: dict[str, object],
) -> None:
    if table_availability_by_name.get(provider_enrichment_summary_table.name):
        coverage_by_field["hospitals_with_medicare_enrollment"] = await _scalar_int(
            session,
            select(func.count(func.distinct(provider_enrichment_summary_table.c.npi)))
            .select_from(provider_enrichment_summary_table)
            .where(provider_enrichment_summary_table.c.has_hospital_enrollment.is_(True)),
        )
        if table_availability_by_name.get(npi_data_table.name):
            coverage_by_field["medicare_clinicians"] = await _scalar_int(
                session,
                select(func.count())
                .select_from(
                    provider_enrichment_summary_table.join(
                        npi_data_table,
                        npi_data_table.c.npi == provider_enrichment_summary_table.c.npi,
                    )
                )
                .where(
                    provider_enrichment_summary_table.c.has_medicare_claims.is_(True),
                    npi_data_table.c.entity_type_code == 1,
                ),
            )

    if table_availability_by_name.get(partd_pharmacy_activity_table.name):
        coverage_by_field["active_medicare_pharmacies"] = await _scalar_int(
            session,
            select(func.count(func.distinct(partd_pharmacy_activity_table.c.npi)))
            .select_from(partd_pharmacy_activity_table)
            .where(
                partd_pharmacy_activity_table.c.medicare_active.is_(True),
                partd_pharmacy_activity_table.c.effective_from <= func.current_date(),
                (
                    partd_pharmacy_activity_table.c.effective_to.is_(None)
                    | (partd_pharmacy_activity_table.c.effective_to >= func.current_date())
                ),
            ),
        )

    if table_availability_by_name.get(plan_drug_stats_table.name):
        coverage_by_field["formularies_tracked"] = await _scalar_int(
            session,
            select(func.count(func.distinct(plan_drug_stats_table.c.plan_id))).select_from(plan_drug_stats_table),
        )
        coverage_by_field["drug_coverage_rows"] = await _scalar_int(
            session,
            select(func.coalesce(func.sum(plan_drug_stats_table.c.total_drugs), 0)).select_from(plan_drug_stats_table),
        )


async def _populate_quality_prescription_counts(
    session,
    table_availability_by_name: dict[str, bool],
    coverage_by_field: dict[str, object],
) -> None:
    if table_availability_by_name.get(pricing_provider_quality_score_table.name):
        eligible_quality_filters = (
            pricing_provider_quality_score_table.c.score_0_100.isnot(None),
            func.coalesce(pricing_provider_quality_score_table.c.score_method, "direct") != "unavailable",
        )
        coverage_by_field["providers_with_quality_scores"] = await _scalar_int(
            session,
            select(func.count(func.distinct(pricing_provider_quality_score_table.c.npi)))
            .select_from(pricing_provider_quality_score_table)
            .where(*eligible_quality_filters),
        )
        quality_years_cursor = await session.execute(
            select(func.distinct(pricing_provider_quality_score_table.c.year))
            .where(*eligible_quality_filters)
            .order_by(pricing_provider_quality_score_table.c.year.desc())
        )
        if hasattr(quality_years_cursor, "scalars"):
            quality_years = [int(year_val) for year_val in quality_years_cursor.scalars().all() if year_val is not None]
        else:
            raw_year = quality_years_cursor.scalar()
            quality_years = [int(raw_year)] if raw_year is not None else []
        coverage_by_field["quality_score_years"] = quality_years
        coverage_by_field["latest_quality_score_year"] = quality_years[0] if quality_years else None

    if table_availability_by_name.get(pricing_provider_prescription_table.name):
        coverage_by_field["providers_with_prescription_history"] = await _scalar_int(
            session,
            select(func.count(func.distinct(pricing_provider_prescription_table.c.npi))).select_from(
                pricing_provider_prescription_table
            ),
        )
        coverage_by_field["prescription_codes_tracked"] = await _scalar_int(
            session,
            select(func.count(func.distinct(pricing_provider_prescription_table.c.rx_code))).select_from(
                pricing_provider_prescription_table
            ),
        )


@blueprint.get("/statistics", name="coverage.statistics")
async def coverage_statistics(request):
    """Summarize coverage availability across published datasets."""

    session = _get_session(request)
    table_availability_by_name = await _load_table_availability(session)
    coverage_by_field = _empty_coverage_statistics()
    coverage_by_field["snapshot_date"] = await _latest_snapshot_date(
        session,
        table_availability_by_name,
    )
    await _populate_marketplace_provider_counts(session, table_availability_by_name, coverage_by_field)
    await _populate_enrichment_pharmacy_counts(session, table_availability_by_name, coverage_by_field)
    await _populate_quality_prescription_counts(session, table_availability_by_name, coverage_by_field)
    return response.json(coverage_by_field)


@blueprint.get("/platform/summary", name="coverage.platform_summary")
async def platform_coverage_summary(request):
    """Return the precomputed platform-wide coverage summary across serving domains."""

    from process.platform_coverage_summary import load_platform_coverage_summary

    session = _get_session(request)
    summary = await load_platform_coverage_summary(session)
    max_age = 60 if summary.get("materialized") is True else 15
    return response.json(summary, headers={"Cache-Control": f"public, max-age={max_age}"})


@blueprint.post("/platform/summary/refresh", name="coverage.platform_summary_refresh")
async def refresh_platform_coverage_summary_endpoint(request):
    """Recompute and persist the materialized platform-wide coverage summary."""

    require_registry_auth(request)
    from process.platform_coverage_summary import (
        clear_platform_coverage_summary_cache,
        refresh_platform_coverage_summary,
    )

    session = _get_session(request)
    summary = await refresh_platform_coverage_summary(session)
    await session.commit()
    clear_platform_coverage_summary_cache()
    return response.json(summary, status=201, headers={"Cache-Control": "private, no-store"})
