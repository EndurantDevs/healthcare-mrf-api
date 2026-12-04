# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Query execution helpers for site-intelligence trade-area scoring."""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass
from types import SimpleNamespace
from typing import Any

from sqlalchemy import String, and_, any_, bindparam, select
from sqlalchemy.dialects.postgresql import ARRAY
from sqlalchemy.ext.asyncio import AsyncSession

from db.connection import db, has_reader_session
from db.models import (
    DoctorClinicianAddress,
    LODESWorkplaceAggregate,
    MedicareEnrollmentStats,
    PartDPharmacyActivity,
    PharmacyEconomicsSummary,
    PricingPlacesZcta,
)

SITE_QUERY_CONCURRENCY = 4


@dataclass(frozen=True, slots=True)
class SiteTradeAreaQuery:
    """Normalized parameters for fetching post-ZIP site-intelligence datasets."""

    all_zip_codes: list[str]
    table_availability_by_name: dict[str, bool]
    lat: float
    lng: float
    lat_delta: float
    lng_delta: float
    max_radius: float
    pharmacy_radius_value: float
    nearest_state: str | None


def can_parallelize_site_queries(session) -> bool:
    """Use bounded parallel pooled sessions only for unbound production AsyncSessions."""
    if not (
        isinstance(session, AsyncSession)
        and db.session_factory is not None
        and db.engine is not None
        and not has_reader_session(db)
        and db._transaction_binding(borrowed_only=True) is None
    ):
        return False
    expected_bind = getattr(db.engine, "sync_engine", db.engine)
    return session.get_bind() is expected_bind


async def run_site_query(session, semaphore: asyncio.Semaphore | None, runner):
    """Run one read query sequentially or on a bounded pooled session."""
    if semaphore is None:
        return await runner(session)
    async with semaphore, db.session() as query_session:
        return await runner(query_session)


async def load_state_economics(
    session,
    nearest_state: str | None,
    *,
    economics_available: bool,
    cache_by_state: dict[str, tuple[float, list[SimpleNamespace]]],
    ttl_seconds: float,
):
    """Fetch top-20 state pharmacy economics rows with an in-process TTL cache."""
    if not nearest_state or not economics_available:
        return []
    use_cache = hasattr(session, "get_bind")
    now = time.monotonic()
    if use_cache:
        cached = cache_by_state.get(nearest_state)
        if cached and (now - cached[0]) < ttl_seconds:
            return cached[1]
    economics_records = (
        await session.execute(
            select(
                PharmacyEconomicsSummary.drug_name,
                PharmacyEconomicsSummary.sdud_volume,
                PharmacyEconomicsSummary.estimated_gross_margin,
            )
            .where(PharmacyEconomicsSummary.state == nearest_state)
            .order_by(PharmacyEconomicsSummary.sdud_volume.desc())
            .limit(20)
        )
    ).all()
    if not use_cache:
        return economics_records
    cached_economics_rows = [
        SimpleNamespace(
            drug_name=economics_row.drug_name,
            sdud_volume=economics_row.sdud_volume,
            estimated_gross_margin=economics_row.estimated_gross_margin,
        )
        for economics_row in economics_records
    ]
    cache_by_state[nearest_state] = (now, cached_economics_rows)
    return cached_economics_rows


def _zip_param(zip_codes: list[str]):
    return bindparam("zip_codes", value=zip_codes, type_=ARRAY(String))


def _population_runners(query: SiteTradeAreaQuery, chronic_measure_ids: set[str]):
    availability = query.table_availability_by_name

    async def _fetch_medicare(query_session):
        if not availability["medicare"]:
            return []
        stmt = select(
            MedicareEnrollmentStats.zcta_code,
            MedicareEnrollmentStats.year,
            MedicareEnrollmentStats.total_beneficiaries,
            MedicareEnrollmentStats.part_d_beneficiaries,
        ).where(MedicareEnrollmentStats.zcta_code == any_(_zip_param(query.all_zip_codes)))
        return (await query_session.execute(stmt)).all()

    async def _fetch_lodes(query_session):
        if not availability["lodes"]:
            return []
        stmt = select(
            LODESWorkplaceAggregate.zcta_code,
            LODESWorkplaceAggregate.year,
            LODESWorkplaceAggregate.total_workers,
        ).where(LODESWorkplaceAggregate.zcta_code == any_(_zip_param(query.all_zip_codes)))
        return (await query_session.execute(stmt)).all()

    async def _fetch_places(query_session):
        if not availability["places"]:
            return []
        stmt = select(
            PricingPlacesZcta.zcta,
            PricingPlacesZcta.year,
            PricingPlacesZcta.measure_id,
            PricingPlacesZcta.measure_name,
            PricingPlacesZcta.data_value,
        ).where(
            and_(
                PricingPlacesZcta.zcta == any_(_zip_param(query.all_zip_codes)),
                PricingPlacesZcta.measure_id.in_(tuple(chronic_measure_ids)),
                PricingPlacesZcta.data_value.isnot(None),
            )
        )
        return (await query_session.execute(stmt)).all()

    return (_fetch_medicare, _fetch_lodes, _fetch_places)


def _supply_runners(query: SiteTradeAreaQuery, site_module: Any, pharmacy_geo_radius: float | None):
    availability = query.table_availability_by_name
    use_unified = (
        site_module._address_serving_source() == site_module.ADDRESS_SERVING_SOURCE_UNIFIED
        and availability["entity_address"]
    )
    can_query_pharmacy_geo = availability["npi_taxonomy"] and (use_unified or availability["npi_address"])

    async def _fetch_doctors(query_session):
        if not availability["doctors"]:
            return []
        stmt = (
            select(
                DoctorClinicianAddress.zip_code,
                DoctorClinicianAddress.npi,
                DoctorClinicianAddress.provider_type,
            )
            .distinct()
            .where(DoctorClinicianAddress.zip_code == any_(_zip_param(query.all_zip_codes)))
        )
        return (await query_session.execute(stmt)).all()

    async def _fetch_partd(query_session):
        if not availability["partd_pharmacy"]:
            return []
        stmt = (
            select(
                PartDPharmacyActivity.zip_code,
                PartDPharmacyActivity.npi,
                PartDPharmacyActivity.medicare_active,
            )
            .distinct()
            .where(PartDPharmacyActivity.zip_code == any_(_zip_param(query.all_zip_codes)))
        )
        return (await query_session.execute(stmt)).all()

    async def _fetch_pharmacy_geo(query_session):
        if not can_query_pharmacy_geo:
            return []
        stmt = site_module._pharmacy_geo_stmt(
            use_unified_addresses=use_unified,
            lat=query.lat,
            lng=query.lng,
            lat_delta=query.lat_delta,
            lng_delta=query.lng_delta,
            geography_radius_miles=pharmacy_geo_radius,
        )
        return (await query_session.execute(stmt)).all()

    return (_fetch_doctors, _fetch_partd, _fetch_pharmacy_geo)


async def fetch_site_trade_area_datasets(session, query: SiteTradeAreaQuery, site_module: Any):
    """Fetch all post-ZIP site-intelligence datasets, parallelizing safely on pooled sessions."""
    availability = query.table_availability_by_name
    use_unified = (
        site_module._address_serving_source() == site_module.ADDRESS_SERVING_SOURCE_UNIFIED
        and availability["entity_address"]
    )
    can_query_pharmacy_geo = availability["npi_taxonomy"] and (use_unified or availability["npi_address"])
    pharmacy_geo_radius = (
        query.max_radius
        if can_query_pharmacy_geo and use_unified and await site_module._should_use_pharmacy_geo_index(session)
        else None
    )

    async def _fetch_radius_weights(query_session):
        return await site_module._radius_zip_weights(query_session, query.lat, query.lng, query.pharmacy_radius_value)

    async def _fetch_anchors(query_session):
        return await site_module._load_anchor_candidates(
            query_session,
            query.lat,
            query.lng,
            search_miles=40.0,
            facility_table_available=availability["facility_anchor"],
        )

    async def _fetch_economics(query_session):
        return await site_module._load_state_economics(
            query_session, query.nearest_state, economics_available=availability["economics"]
        )

    runners = (
        *_population_runners(query, site_module.CHRONIC_MEASURE_IDS),
        *_supply_runners(query, site_module, pharmacy_geo_radius),
        _fetch_radius_weights,
        _fetch_anchors,
        _fetch_economics,
    )
    if can_parallelize_site_queries(session):
        await site_module._is_zcta_overlap_available(session)
        # Release the request session's checked-out connection back to the pool before
        # opening bounded child sessions so concurrent requests cannot hold-and-wait deadlock.
        await session.rollback()
        semaphore = asyncio.Semaphore(SITE_QUERY_CONCURRENCY)
        return await asyncio.gather(*(run_site_query(session, semaphore, runner) for runner in runners))
    return [await runner(session) for runner in runners]
