# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Real PostgreSQL 18 integration, OLS parity, governance, and Alembic migration tests for Provider Quality v5.0."""

from __future__ import annotations

import datetime
import io
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from api.endpoint import pricing as pricing_module
from api.provider_quality_scoring import LiveScoreRequest, score_live_candidates_v3
from db.models import (
    CMSCareCompareFacility,
    CMSDoctorGroupSite,
    PricingProviderQualityFeature,
    PricingProviderQualityMeasure,
    PricingProviderQualityScore,
)
from process.provider_quality_parts import (
    cohort_context,
    cohort_sql_features,
    cohort_sql_scoring,
    cohort_sql_targets,
    cohort_sql_v50,
    model_helpers,
)
from process.provider_quality_parts.scoring_math import (
    CLIN_EC_480_MEASURE_ID_V50,
    CLIN_GRP_ADMIN_MEASURE_ID_V50,
    COST_ADMIN_EC_MEASURE_ID_V50,
    COST_ADMIN_GRP_MEASURE_ID_V50,
    GROUP_CLINICAL_CONFIDENCE_CAP_V50,
    MODEL_VERSION_V50,
)
from process.provider_quality_parts.split_scoring import (
    SPLIT_MODEL_VERSION_V50,
    ClinicalOutcomeOptions,
    compute_clinician_clinical_quality,
)
from tests.test_provider_quality_math_postgres import (
    _AsyncDbFacade,
    _create_base_tables_sync,
    _exec_phase_sql,
)
from tests.test_reference_family_archive_postgres import _database_url

_V50_MIGRATION_PATH = (
    Path(__file__).resolve().parents[1]
    / "alembic/versions/20261219120000_provider_quality_v50_episodes_and_affiliations.py"
)

_EXPECTED_V50_NEW_TABLES = (
    "pricing_cms_public_measure",
    "pricing_provider_episode_profile",
    "pricing_provider_facility_affiliation",
)
_EXPECTED_V50_COLS: dict[str, set[str]] = {
    "pricing_provider_quality_feature": {
        "is_prior_year_carry_forward",
        "resolved_org_pac_id",
        "resolved_aco_id",
        "resolved_org_member_count",
        "org_link_source",
    },
    "pricing_provider_quality_measure": {"attribution_scope", "raw_cms_rate"},
}


def _load_v50_migration():
    spec = spec_from_file_location("pq_v50_mig_pg_test", _V50_MIGRATION_PATH)
    assert spec is not None and spec.loader is not None
    mod = module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _solve_3x3_ols_nonneg(rows: list[tuple[float, float, float, float]]) -> tuple[float, float, float]:
    """Reference pure-Python 3x3 OLS with one-sided >= 0 slope clamping matching Option B SQL."""
    row_count = float(len(rows))
    mx1 = sum(obs_row[0] for obs_row in rows) / row_count
    mx2 = sum(obs_row[1] for obs_row in rows) / row_count
    mx3 = sum(obs_row[2] for obs_row in rows) / row_count
    my = sum(obs_row[3] for obs_row in rows) / row_count
    g11 = sum((obs_row[0] - mx1) ** 2 for obs_row in rows)
    g12 = sum((obs_row[0] - mx1) * (obs_row[1] - mx2) for obs_row in rows)
    g13 = sum((obs_row[0] - mx1) * (obs_row[2] - mx3) for obs_row in rows)
    g22 = sum((obs_row[1] - mx2) ** 2 for obs_row in rows)
    g23 = sum((obs_row[1] - mx2) * (obs_row[2] - mx3) for obs_row in rows)
    g33 = sum((obs_row[2] - mx3) ** 2 for obs_row in rows)
    r1 = sum((obs_row[0] - mx1) * (obs_row[3] - my) for obs_row in rows)
    r2 = sum((obs_row[1] - mx2) * (obs_row[3] - my) for obs_row in rows)
    r3 = sum((obs_row[2] - mx3) * (obs_row[3] - my) for obs_row in rows)
    c11, c12, c13 = g22 * g33 - g23 * g23, g13 * g23 - g12 * g33, g12 * g23 - g13 * g22
    c22, c23, c33 = g11 * g33 - g13 * g13, g12 * g13 - g11 * g23, g11 * g22 - g12 * g12
    det = g11 * c11 + g12 * c12 + g13 * c13
    assert abs(det) > 1e-12
    return (
        max(0.0, (c11 * r1 + c12 * r2 + c13 * r3) / det),
        max(0.0, (c12 * r1 + c22 * r2 + c23 * r3) / det),
        max(0.0, (c13 * r1 + c23 * r2 + c33 * r3) / det),
    )


def _create_v50_tables_sync(sync_conn, schema: str, classes: dict[str, type], raw_qpp: str, raw_affil: str) -> None:
    _create_base_tables_sync(sync_conn, schema, classes, raw_qpp)
    for model_cls in (CMSDoctorGroupSite, CMSCareCompareFacility):
        model_cls.__table__.to_metadata(model_cls.metadata.__class__(), schema=schema).create(sync_conn)
    sync_conn.execute(
        text(
            f"CREATE TABLE {schema}.{raw_affil} ("
            "npi BIGINT NOT NULL, year INTEGER NOT NULL, "
            "medicare_ccn VARCHAR(16) NOT NULL, facility_type VARCHAR(32) NOT NULL, chunk_id VARCHAR(128))"
        )
    )


async def _seed_identity(
    session,
    schema: str,
    npi: int,
    tax: str,
    zip5: str,
    chk: int,
    deact: datetime.date | None = None,
) -> None:
    await session.execute(
        text(f"INSERT INTO {schema}.npi (npi, entity_type_code, npi_deactivation_date) VALUES (:npi, 1, :deact)"),
        {"npi": npi, "deact": deact},
    )
    await session.execute(
        text(
            f"INSERT INTO {schema}.npi_taxonomy "
            "(npi, checksum, healthcare_provider_taxonomy_code, healthcare_provider_primary_taxonomy_switch) "
            "VALUES (:npi, :chk, :tax, 'Y')"
        ),
        {"npi": npi, "chk": chk, "tax": tax},
    )
    await session.execute(
        text(
            f"INSERT INTO {schema}.doctor_clinician_address (npi, address_checksum, state, zip_code) "
            "VALUES (:npi, :chk, 'IL', :z)"
        ),
        {"npi": npi, "chk": chk + 50000, "z": zip5},
    )


async def _seed_im_provider_claims(
    session,
    schema: str,
    svi_tbl: str,
    idx: int,
    npi: int,
    metrics: tuple[str, float, float, float],
) -> None:
    zip5, svi, dual_share, hcc = metrics
    await session.execute(
        text(
            f"INSERT INTO {schema}.{svi_tbl} (zcta, year, svi_overall) VALUES (:z, 2024, :svi) "
            "ON CONFLICT (zcta, year) DO NOTHING"
        ),
        {"z": zip5, "svi": svi},
    )
    await _seed_identity(session, schema, npi, "207R00000X", zip5, idx + 1)
    allow = 45000.0 + (idx % 7) * 4000.0
    await session.execute(
        text(
            f"INSERT INTO {schema}.pricing_provider ("
            "npi, year, provider_type, state, zip5, total_services, total_beneficiaries, total_allowed_amount, "
            "med_tot_benes, med_tot_srvcs, med_tot_allowed_amount, med_tot_standardized_amount, "
            "bene_avg_risk_score, bene_dual_count"
            ") VALUES "
            "(:npi, 2024, 'Internal Medicine', 'IL', :z, 200, 100, :a, 100, 200, :a, :a, :hcc, :dual), "
            "(:npi, 2023, 'Internal Medicine', 'IL', :z, 200, 100, :a23, 100, 200, :a23, :a23, :hcc, :dual)"
        ),
        {"npi": npi, "z": zip5, "a": allow, "a23": allow * 0.96, "hcc": hcc, "dual": int(round(dual_share * 100))},
    )
    await session.execute(
        text(
            f"INSERT INTO {schema}.pricing_provider_procedure_location ("
            "npi, year, procedure_code, place_of_service, drug_ind, reported_code, state, "
            "total_services, total_beneficiary_day_services, total_allowed_amount, total_standardized_amount, location_key"
            ") VALUES (:npi, 2024, 99214, 'O', 'N', '99214', 'IL', 200, 200, :a, :a, :lk)"
        ),
        {"npi": npi, "a": allow, "lk": idx + 1},
    )


async def _seed_im_org_and_admin(
    session,
    schema: str,
    cms_tbl: str,
    raw_qpp: str,
    idx: int,
    npi: int,
    hwr_rate: float,
) -> tuple[str, str | None]:
    org_id = f"ORG_IM_{idx:02d}"
    aco_id = "ACO_SHARED" if idx in (0, 1) else None
    if idx in (0, 2):
        dac_org = "ORG_DAC_STALE" if idx == 0 else org_id
        await session.execute(
            text(
                f"INSERT INTO {schema}.cms_doctor_group_site "
                "(row_number, npi, generation_id, org_pac_id, source_json, observed_at) "
                "VALUES (:rn, :npi, 'gen1', :org, '{}'::jsonb, NOW())"
            ),
            {"rn": idx + 1, "npi": npi, "org": dac_org},
        )
    if idx != 2:
        q_score = None if idx == 25 else 72.0 + (idx % 12) * 2.0
        await session.execute(
            text(
                f"INSERT INTO {schema}.{raw_qpp} "
                "(npi, year, org_pac_id, source_track, quality_score, cost_score, final_score, source, chunk_id) "
                "VALUES (:npi, 2024, :org, 'group', :q, :c, 80.0, 'cms_qpp', 'c1')"
            ),
            {"npi": npi, "q": q_score, "c": 65.0 + (idx % 10) * 2.5, "org": org_id},
        )
    if aco_id:
        await session.execute(
            text(
                f"INSERT INTO {schema}.{cms_tbl} "
                "(entity_type, entity_id, measure_cd, year, collection_type, aco_id) "
                "VALUES ('org_aco', :org, 'ACO_AFFILIATION', 2024, 'ACO', :aco)"
            ),
            {"org": org_id, "aco": aco_id},
        )
    if idx < 24:
        await session.execute(
            text(
                f"INSERT INTO {schema}.{cms_tbl} "
                "(entity_type, entity_id, measure_cd, year, collection_type, prf_rate, patient_count, invs_msr) "
                "VALUES ('ec', :npi_s, 'COST_EC_TPCC_1_overall', 2024, 'ADMIN', :r, 45, TRUE)"
            ),
            {"npi_s": str(npi), "r": 1200.0 + idx * 45.0},
        )
    await session.execute(
        text(
            f"INSERT INTO {schema}.{cms_tbl} "
            "(entity_type, entity_id, measure_cd, year, collection_type, prf_rate, patient_count, invs_msr, aco_id) "
            "VALUES ('grp', :org, 'COST_GRP_TPCC_1_overall', 2024, 'ADMIN', :r1, 120, TRUE, :aco), "
            "('grp', :org, 'MIPS_GRP_479_overall', 2024, 'ADMIN', :r2, NULL, TRUE, :aco)"
        ),
        {"org": org_id, "r1": 1400.0 + idx * 35.0, "r2": hwr_rate, "aco": aco_id},
    )
    return org_id, aco_id


def _median_float(values: list[float]) -> float:
    ordered = sorted(values)
    mid = len(ordered) // 2
    if len(ordered) % 2 == 1:
        return ordered[mid]
    return 0.5 * (ordered[mid - 1] + ordered[mid])


async def _seed_im_cohort(
    session, schema: str, classes: dict[str, type], raw_qpp: str
) -> list[tuple[float, float, float, float]]:
    """Seed 32 IM clinicians across 28 distinct orgs (2 sharing ACO_SHARED) for Option B OLS + cost parity."""
    cms_tbl = classes["PricingCmsPublicMeasure"].__tablename__
    svi_tbl = classes["PricingSviZcta"].__tablename__
    unit_buckets_by_key: dict[str, list[tuple[float, float, float, float]]] = {}

    for idx in range(32):
        npi = 3000000100 + idx
        zip5 = f"{60601 + (idx % 10):05d}"
        svi = round(0.15 + 0.08 * (idx % 10), 4)
        dual_share = round(0.10 + 0.02 * (idx % 15), 4)
        hcc = round(1.00 + 0.06 * ((idx * 3) % 12), 4)
        hwr_rate = round(10.0 + 6.0 * dual_share + 3.0 * svi + 2.5 * max(hcc - 1.30, 0.0) + 0.15 * (idx % 5), 4)
        await _seed_im_provider_claims(session, schema, svi_tbl, idx, npi, (zip5, svi, dual_share, hcc))
        org_id, aco_id = await _seed_im_org_and_admin(session, schema, cms_tbl, raw_qpp, idx, npi, hwr_rate)
        unit_key = f"aco:{aco_id}" if aco_id else f"org:{org_id}"
        unit_buckets_by_key.setdefault(unit_key, []).append((dual_share, svi, hcc, hwr_rate))

    return [
        (
            sum(entry[0] for entry in vals) / len(vals),
            sum(entry[1] for entry in vals) / len(vals),
            sum(entry[2] for entry in vals) / len(vals),
            _median_float([entry[3] for entry in vals]),
        )
        for vals in unit_buckets_by_key.values()
    ]


async def _seed_ortho_org_link(session, schema: str, raw_qpp: str, idx: int, npi: int, org_id: str) -> None:
    if idx == 2:
        await session.execute(
            text(
                f"INSERT INTO {schema}.cms_doctor_group_site "
                "(row_number, npi, generation_id, org_pac_id, source_json, observed_at) "
                "VALUES (:rn, :npi, 'gen1', :org, '{}'::jsonb, NOW())"
            ),
            {"rn": 100 + idx, "npi": npi, "org": org_id},
        )
        return
    await session.execute(
        text(
            f"INSERT INTO {schema}.{raw_qpp} "
            "(npi, year, org_pac_id, source_track, quality_score, cost_score, final_score, source, chunk_id) "
            "VALUES (:npi, 2024, :org, 'group', NULL, NULL, NULL, 'cms_qpp', 'c1')"
        ),
        {"npi": npi, "org": org_id},
    )


async def _seed_ortho_ec480_cohort(session, schema: str, cms_tbl: str, raw_qpp: str) -> None:
    """Seed 32 orthopedic surgeons testing EC_480=0.0%, PY org guard (idx=2 DAC-only), and own-volume episode gate."""
    for idx in range(32):
        npi = 3000000500 + idx
        await _seed_identity(session, schema, npi, "207X00000X", "60601", 200 + idx)
        ortho_allow = 36000.0 if idx == 0 else (60000.0 + (idx % 6) * 4000.0)
        org_id = f"ORG_ORTHO_{idx:02d}"
        await session.execute(
            text(
                f"INSERT INTO {schema}.pricing_provider ("
                "npi, year, provider_type, state, zip5, total_services, total_beneficiaries, total_allowed_amount, "
                "med_tot_benes, med_tot_srvcs, med_tot_allowed_amount, med_tot_standardized_amount, bene_avg_risk_score"
                ") VALUES (:npi, 2024, 'Orthopedic Surgery', 'IL', '60601', 120, 60, :a, 60, 120, :a, :a, 1.0)"
            ),
            {"npi": npi, "a": ortho_allow},
        )
        await _seed_ortho_org_link(session, schema, raw_qpp, idx, npi, org_id)
        if idx != 1:
            await session.execute(
                text(
                    f"INSERT INTO {schema}.pricing_provider_procedure_location ("
                    "npi, year, procedure_code, place_of_service, drug_ind, reported_code, state, "
                    "total_services, total_beneficiary_day_services, total_allowed_amount, "
                    "total_standardized_amount, location_key) "
                    "VALUES (:npi, 2024, 27447, 'F', 'N', '27447', 'IL', 35, 35, 45000, 45000, :lk)"
                ),
                {"npi": npi, "lk": 500 + idx},
            )
        if idx == 0:
            await session.execute(
                text(
                    f"INSERT INTO {schema}.pricing_provider_procedure_location ("
                    "npi, year, procedure_code, place_of_service, drug_ind, reported_code, state, "
                    "total_services, total_beneficiary_day_services, total_allowed_amount, "
                    "total_standardized_amount, location_key) "
                    "VALUES (:npi, 2024, 99999, 'O', 'Y', 'J3301', 'IL', 18, 18, 900, 900, :lk)"
                ),
                {"npi": npi, "lk": 900 + idx},
            )
            await session.execute(
                text(
                    f"INSERT INTO {schema}.{cms_tbl} "
                    "(entity_type, entity_id, measure_cd, year, collection_type, prf_rate, count_display) "
                    "VALUES ('util', :npi_s, 'Knee replacement', 2024, 'UTIL', 88.0, '42')"
                ),
                {"npi_s": str(npi)},
            )
        rate_480 = 0.0 if idx == 0 else round(1.5 + idx * 0.25, 4)
        await session.execute(
            text(
                f"INSERT INTO {schema}.{cms_tbl} "
                "(entity_type, entity_id, measure_cd, year, collection_type, prf_rate, patient_count, invs_msr) "
                "VALUES ('ec', :npi_s, 'MIPS_EC_480_overall', 2024, 'ADMIN', :r1, NULL, TRUE), "
                "('grp', :org, 'COST_GRP_COST_KA_1_overall', 2024, 'ADMIN', :r2, 40, TRUE)"
            ),
            {"npi_s": str(npi), "r1": rate_480, "org": org_id, "r2": 16000.0 + idx * 350.0},
        )


async def _seed_special_v50_cases(session, schema: str, classes: dict[str, type], raw_qpp: str, raw_affil: str) -> None:
    """Seed ortho EC_480, zero-anchor guard, deactivated carry-forward, and affiliated facilities."""
    await _seed_ortho_ec480_cohort(session, schema, classes["PricingCmsPublicMeasure"].__tablename__, raw_qpp)

    await _seed_identity(session, schema, 3000000901, "207R00000X", "60601", 901)
    await session.execute(
        text(
            f"INSERT INTO {schema}.{raw_qpp} "
            "(npi, year, org_pac_id, source_track, quality_score, cost_score, final_score, source, chunk_id) "
            "VALUES (3000000901, 2024, 'ORG_IM_00', 'group', 88.0, 92.0, 90.0, 'cms_qpp', 'c1')"
        )
    )
    for npi_cf, deact, chk in ((3000000902, datetime.date(2024, 6, 1), 902), (3000000903, None, 903)):
        await _seed_identity(session, schema, npi_cf, "207R00000X", "60601", chk, deact=deact)
        await session.execute(
            text(
                f"INSERT INTO {schema}.pricing_provider ("
                "npi, year, provider_type, state, zip5, total_services, total_beneficiaries, total_allowed_amount, "
                "med_tot_benes, med_tot_srvcs, med_tot_allowed_amount, med_tot_standardized_amount, bene_avg_risk_score"
                ") VALUES (:npi, 2023, 'Internal Medicine', 'IL', '60601', 120, 60, 30000, 60, 120, 30000, 30000, 1.0)"
            ),
            {"npi": npi_cf},
        )
    await session.execute(
        text(
            f"INSERT INTO {schema}.cms_care_compare_facility "
            "(facility_type, medicare_ccn, facility_name, city, state, overall_star_rating, "
            "measures_total, measures_better, measures_same, measures_worse, "
            "rating_details, source_dataset_id, import_id, updated_at) VALUES "
            "('hospital', '140001', 'Metro Flagship Hospital', 'CHICAGO', 'IL', 5.0, 12, 4, 8, 0, "
            "'{}'::jsonb, 'xubh-q36u', 'imp1', NOW()), "
            "('nursing_home', '145001', 'Oak Care Center', 'CHICAGO', 'IL', 3.0, 4, 1, 2, 1, "
            "'{}'::jsonb, '4pq5-n9py', 'imp1', NOW())"
        )
    )
    await session.execute(
        text(
            f"INSERT INTO {schema}.{raw_affil} (npi, year, medicare_ccn, facility_type, chunk_id) VALUES "
            "(3000000100, 2024, '145001', 'nursing_home', 'c1'), "
            "(3000000100, 2024, '140001', 'hospital', 'c1')"
        )
    )


async def _exec_v50_enrichment_sql(
    db_facade: _AsyncDbFacade, ctx: dict[str, Any], classes: dict[str, type], raw_affil: str
) -> None:
    await _exec_phase_sql(db_facade, cohort_sql_v50.v50_materialize_facility_affiliations_sql(ctx, raw_affil))
    signals_table = cohort_sql_v50.provider_quality_v50_signals_table(classes)
    await _exec_phase_sql(
        db_facade,
        (
            *cohort_sql_v50.v50_prepare_shared_temp_sql(ctx),
            *cohort_sql_v50.v50_build_admin_signals_sql(ctx, signals_table, shared_temp_ready=True),
            *cohort_sql_v50.v50_materialize_episode_profiles_sql(ctx, shared_temp_ready=True),
        ),
    )
    ctx.update({"v50_signals_table": signals_table, "v50_signals_table_exists": True})


async def _run_v50_pipeline(
    db_facade: _AsyncDbFacade,
    classes: dict[str, type],
    schema: str,
    raw_qpp: str,
    raw_affil: str,
) -> dict[str, Any]:
    await _exec_phase_sql(
        db_facade,
        cohort_sql_features._cohort_sql_deduplicate_qpp(
            schema,
            raw_qpp,
            classes["PricingQppProvider"].__tablename__,
            include_org_cols=True,
            dac_group_site_exists=True,
        ),
    )

    async def _is_present(s_name: str, t_name: str) -> bool:
        return (await db_facade.scalar("SELECT to_regclass(:ref)", ref=f"{s_name}.{t_name}")) is not None

    async def _fetch_cols(s_name: str, t_name: str) -> set[str]:
        rows = await db_facade.all_dicts(
            "SELECT column_name FROM information_schema.columns WHERE table_schema = :s AND table_name = :t",
            s=s_name,
            t=t_name,
        )
        return {str(col_row["column_name"]) for col_row in rows}

    ctx = await cohort_context._build_cohort_materialization_context(
        classes, schema, table_exists=_is_present, table_columns=_fetch_cols
    )
    ctx.update(
        {
            "reporting_years": (2024,),
            "benchmark_modes": ("state", "national"),
            "benchmark_mode_list_sql": "'state', 'national'",
            "benchmark_mode_values": "('state'::varchar), ('national'::varchar)",
            "facility_affil_raw_table": raw_affil,
            "facility_affil_raw_table_exists": True,
            "use_npi_range_shard": True,
        }
    )
    await _exec_phase_sql(db_facade, cohort_sql_features._cohort_sql_phase_1_build_features(ctx))
    await _exec_phase_sql(db_facade, cohort_sql_targets._cohort_sql_phase_4_peer_targets(ctx))
    await _exec_v50_enrichment_sql(db_facade, ctx, classes, raw_affil)

    shard_param_map = {"year": 2024, "npi_lower": 3000000000, "npi_upper": 3000001000}
    await _exec_phase_sql(db_facade, cohort_sql_scoring._cohort_sql_phase_5_measure_shard(ctx), **shard_param_map)
    await _exec_phase_sql(db_facade, cohort_sql_scoring._cohort_sql_phase_6_domain_shard(ctx), **shard_param_map)
    await _exec_phase_sql(
        db_facade, cohort_sql_scoring._cohort_sql_phase_7_score_shard(ctx), **shard_param_map, run_id="run_v50_pg"
    )
    return ctx


def _build_live_observed_map(
    feat: dict[str, Any], qpp: dict[str, Any] | None, admin_measures: dict[str, dict[str, Any]]
) -> dict[str, Any]:
    return {
        **feat,
        "state_key": feat["state"],
        "feature_specialty_key": feat["specialty_key"],
        "feature_taxonomy_code": str(feat["taxonomy_code"]).upper(),
        "has_v3_feature_row": True,
        "total_rx_claims": 0.0,
        "qpp_quality_score": qpp["quality_score"] if qpp else None,
        "qpp_cost_score": qpp["cost_score"] if qpp else None,
        "qpp_final_score": qpp["final_score"] if qpp else None,
        "qpp_attribution_type": qpp["attribution_type"] if qpp else None,
        "qpp_quality_spread": qpp["quality_score_spread"] if qpp else 0.0,
        "qpp_reporting_row_count": qpp["reporting_row_count"] if qpp else None,
        "qpp_org_pac_id": qpp["org_pac_id"] if qpp else None,
        "qpp_org_member_count": qpp["org_member_count"] if qpp else None,
        "resolved_org_member_count": feat.get("resolved_org_member_count"),
        "v50_admin_measures": admin_measures,
    }


async def _assert_v50_live_parity(db_facade: _AsyncDbFacade, schema: str, ctx: dict[str, Any]) -> None:
    """Assert live score_live_candidates_v3 matches materialized v5.0 SQL rows across 4-measure cost & outcomes."""
    feat_list = await db_facade.all_dicts(f"SELECT * FROM {schema}.{ctx['feature_table']}")
    features_by_npi = {int(feat_row["npi"]): feat_row for feat_row in feat_list}
    qpp_list = await db_facade.all_dicts(f"SELECT * FROM {schema}.{ctx['qpp_table']}")
    qpp_by_npi = {int(qpp_row["npi"]): qpp_row for qpp_row in qpp_list}
    peer_rows = await db_facade.all_dicts(f"SELECT * FROM {schema}.{ctx['peer_target_table']}")
    admin_by_npi: dict[int, dict[str, dict[str, Any]]] = {}
    for mrow in await db_facade.all_dicts(
        f"SELECT * FROM {schema}.{ctx['measure_table']} WHERE benchmark_mode = 'state' "
        f"AND measure_id IN ('{COST_ADMIN_EC_MEASURE_ID_V50}', '{COST_ADMIN_GRP_MEASURE_ID_V50}', "
        f"'{CLIN_EC_480_MEASURE_ID_V50}', '{CLIN_GRP_ADMIN_MEASURE_ID_V50}')"
    ):
        admin_by_npi.setdefault(int(mrow["npi"]), {})[str(mrow["measure_id"])] = mrow

    scores = await db_facade.all_dicts(
        f"SELECT * FROM {schema}.{ctx['score_table']} "
        "WHERE benchmark_mode IN ('state', 'national') AND score_method <> 'unavailable'"
    )
    checked = 0
    for score in scores:
        npi = int(score["npi"])
        feat = features_by_npi[npi]
        observed_map = _build_live_observed_map(feat, qpp_by_npi.get(npi), admin_by_npi.get(npi, {}))
        cands = pricing_module._collect_peer_target_candidates(
            peer_rows,
            benchmark_mode=score["benchmark_mode"],
            state_key=feat["state"],
            zip5=feat["zip5"],
            specialty_key=feat["specialty_key"],
            taxonomy_code=str(feat["taxonomy_code"]).upper(),
            requested_procedure_codes=set(),
            provider_class=feat["provider_class"],
        )
        live = score_live_candidates_v3(
            LiveScoreRequest(
                benchmark_mode=score["benchmark_mode"],
                observed_by_field=observed_map,
                candidates=cands,
                specialty_key=feat["specialty_key"],
                taxonomy_code=str(feat["taxonomy_code"]).upper(),
                procedure_match_threshold=0.8,
                build_candidate_context=lambda *_args: {"cohort_context": {}},
                build_mode_payload=lambda s_map, doms, cohort_context=None: {**s_map, "domains": doms},
                model_version=MODEL_VERSION_V50,
            )
        )
        assert live["model_version"] == MODEL_VERSION_V50
        assert live["risk_ratio_point"] == pytest.approx(score["risk_ratio_point"], abs=1e-6)
        assert live["score_0_100"] == pytest.approx(score["score_0_100"], abs=0.01)
        assert live["confidence_0_100"] == pytest.approx(score["confidence_0_100"], abs=0.01)
        assert live["tier"] == score["tier"]
        assert live["has_qpp"] == score["has_qpp"]
        checked += 1
    assert checked >= 30


async def _assert_v50_deactivation_and_ols(
    db_facade: _AsyncDbFacade,
    schema: str,
    ctx: dict[str, Any],
    unit_rows: list[tuple[float, float, float, float]],
) -> None:
    feat_list = await db_facade.all_dicts(f"SELECT * FROM {schema}.{ctx['feature_table']}")
    features_by_npi = {int(feat_row["npi"]): feat_row for feat_row in feat_list}
    assert 3000000902 not in features_by_npi
    assert 3000000903 in features_by_npi and features_by_npi[3000000903]["is_prior_year_carry_forward"] is True
    assert features_by_npi[3000000100]["is_prior_year_carry_forward"] is False

    assert features_by_npi[3000000100]["resolved_org_pac_id"] == "ORG_IM_00"
    assert features_by_npi[3000000100]["org_link_source"] == "qpp_performance_year"
    assert features_by_npi[3000000100]["resolved_aco_id"] == "ACO_SHARED"
    assert features_by_npi[3000000100]["resolved_org_member_count"] == 3
    assert features_by_npi[3000000102]["resolved_org_pac_id"] == "ORG_IM_02"
    assert features_by_npi[3000000102]["org_link_source"] == "dac_current_snapshot"

    med_hcc = _median_float([unit_row[2] for unit_row in unit_rows])
    ols_inputs = [(unit_row[0], unit_row[1], max(unit_row[2] - med_hcc, 0.0), unit_row[3]) for unit_row in unit_rows]
    b_dual, b_svi, b_hcc = _solve_3x3_ols_nonneg(ols_inputs)
    assert b_dual > 0.0 and b_svi > 0.0 and b_hcc > 0.0
    sig_25 = (
        await db_facade.all_dicts(
            f"SELECT * FROM {schema}.{ctx['v50_signals_table']} WHERE npi = 3000000125 AND year = 2024"
        )
    )[0]
    d25, s25, h25, raw25 = next(
        unit_row for unit_row in unit_rows if abs(unit_row[3] - sig_25["clin_grp_admin_raw_rate"]) < 1e-6
    )
    expected_adj25 = raw25 - b_dual * d25 - b_svi * s25 - b_hcc * max(h25 - med_hcc, 0.0)
    assert sig_25["clin_grp_admin_obs"] == pytest.approx(expected_adj25, abs=1e-6)


async def _assert_v50_zero_leak_safeguards(db_facade: _AsyncDbFacade, schema: str, ctx: dict[str, Any]) -> None:
    """Verify zero-anchor cost suppression, group clinical isolation, and EC_480=0.0% non-veto scoring."""
    zero_anchor_cost = await db_facade.all_dicts(
        f"SELECT * FROM {schema}.{ctx['measure_table']} WHERE npi = 3000000901 AND domain = 'cost'"
    )
    assert zero_anchor_cost == []

    grp_only_eff = await db_facade.all_dicts(
        f"SELECT * FROM {schema}.{ctx['measure_table']} WHERE npi = 3000000125 AND domain = 'effectiveness'"
    )
    grp_only_isolated = await db_facade.all_dicts(
        f"SELECT * FROM {schema}.{ctx['measure_table']} "
        "WHERE npi = 3000000125 AND domain = 'effectiveness_group' AND benchmark_mode = 'national'"
    )
    assert grp_only_eff == [] and len(grp_only_isolated) == 1
    grp_clin_card = compute_clinician_clinical_quality(
        None,
        None,
        split_version=SPLIT_MODEL_VERSION_V50,
        options=ClinicalOutcomeOptions(group_clinical_measure=grp_only_isolated[0]),
    )
    assert grp_clin_card["basis"] == "group_clinical_outcomes"
    assert grp_clin_card["tier"] is None
    assert grp_clin_card["confidence_0_100"] <= GROUP_CLINICAL_CONFIDENCE_CAP_V50

    ec480_zero_score = (
        await db_facade.all_dicts(
            f"SELECT * FROM {schema}.{ctx['score_table']} WHERE npi = 3000000500 AND benchmark_mode = 'state'"
        )
    )[0]
    assert ec480_zero_score["model_version"] == MODEL_VERSION_V50
    assert ec480_zero_score["has_qpp"] is False
    assert ec480_zero_score["tier"] == "high" and ec480_zero_score["score_0_100"] > 65.0
    ec480_eff_dom = (
        await db_facade.all_dicts(
            f"SELECT * FROM {schema}.{ctx['domain_table']} "
            "WHERE npi = 3000000500 AND domain = 'effectiveness' AND benchmark_mode = 'state'"
        )
    )[0]
    ec480_clin_card = compute_clinician_clinical_quality(
        ec480_eff_dom,
        None,
        qpp_observed=0.0,
        qpp_target=4.0,
        split_version=SPLIT_MODEL_VERSION_V50,
        options=ClinicalOutcomeOptions(
            basis_override="clinical_outcomes", attribution_scope="individual", allow_qpp_veto=False
        ),
    )
    assert ec480_clin_card["basis"] == "clinical_outcomes"
    assert ec480_clin_card["low_qpp_veto"] is False and ec480_clin_card["tier"] == "high"


async def _assert_v50_episodes_and_affiliations(db_facade: _AsyncDbFacade, schema: str, ctx: dict[str, Any]) -> None:
    """Verify procedural own-volume & PY-org episode gating, EC/GRP dedup, QPP suppression, and facility ranking."""
    ep_rows = await db_facade.all_dicts(f"SELECT * FROM {schema}.{ctx['episode_profile_table']}")
    pos_knee_rows = [ep for ep in ep_rows if ep["npi"] == 3000000500 and ep["episode_key"] == "knee_arthroplasty"]
    assert len(pos_knee_rows) == 1
    assert pos_knee_rows[0]["attribution_scope"] == "group_practice"
    assert pos_knee_rows[0]["cost_score_0_100"] is not None
    assert not any(ep["npi"] == 3000000501 and ep["episode_key"] == "knee_arthroplasty" for ep in ep_rows)
    assert not any(ep["npi"] == 3000000502 and ep["episode_key"] == "knee_arthroplasty" for ep in ep_rows)
    assert all(ep["cost_level"] is None for ep in ep_rows if ep["attribution_scope"] != "individual")

    # EC/GRP identical suffix dedup + CMS-on-CMS QPP cost suppression + DAC-only scoring isolation
    im0_cost_ids = {
        mrow["measure_id"]
        for mrow in await db_facade.all_dicts(
            f"SELECT measure_id FROM {schema}.{ctx['measure_table']} "
            "WHERE npi = 3000000100 AND benchmark_mode = 'state' AND domain = 'cost'"
        )
    }
    assert COST_ADMIN_EC_MEASURE_ID_V50 in im0_cost_ids
    assert COST_ADMIN_GRP_MEASURE_ID_V50 not in im0_cost_ids
    assert "qpp_cost_score_v50" not in im0_cost_ids

    dac_only_admin = await db_facade.all_dicts(
        f"SELECT measure_id FROM {schema}.{ctx['measure_table']} "
        f"WHERE npi = 3000000102 AND measure_id IN ('{COST_ADMIN_GRP_MEASURE_ID_V50}', '{CLIN_GRP_ADMIN_MEASURE_ID_V50}')"
    )
    assert dac_only_admin == []

    aff_rows = await db_facade.all_dicts(
        f"SELECT * FROM {schema}.{ctx['facility_affiliation_table']} "
        "WHERE npi = 3000000100 ORDER BY affiliation_rank ASC"
    )
    assert len(aff_rows) == 2 and aff_rows[0]["facility_type"] == "hospital"
    assert aff_rows[0]["medicare_ccn"] == "140001" and aff_rows[0]["overall_star_rating"] == pytest.approx(5.0)


@pytest.mark.asyncio
async def test_v50_pipeline_ols_episodes_and_parity() -> None:
    """Verify full v5.0 SQL pipeline on PostgreSQL 18: deactivation, org priority, OLS math, zero-leaks, and parity."""
    schema = f"pq_v50_full_{uuid4().hex[:8]}"
    raw_qpp = f"raw_qpp_{uuid4().hex[:6]}"
    raw_affil = f"raw_affil_{uuid4().hex[:6]}"
    engine = create_async_engine(_database_url())
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    classes = model_helpers._staging_classes(
        model_helpers._build_stage_suffix("provider-quality", "20261219_v50"), schema
    )
    db_facade = _AsyncDbFacade(sessions)
    try:
        async with engine.begin() as conn:
            await conn.run_sync(_create_v50_tables_sync, schema, classes, raw_qpp, raw_affil)
        async with sessions() as session, session.begin():
            await session.execute(
                text(
                    f"INSERT INTO {schema}.nucc_taxonomy (code, classification) VALUES "
                    "('207R00000X', 'Internal Medicine'), ('207X00000X', 'Orthopedic Surgery')"
                )
            )
            await session.execute(
                text(
                    f"INSERT INTO {schema}.geo_zip_lookup (zip_code, city, state, latitude, longitude) "
                    "SELECT (60601 + g)::text, 'Chicago', 'IL', 41.885, -87.622 FROM generate_series(0, 9) g"
                )
            )
            unit_rows = await _seed_im_cohort(session, schema, classes, raw_qpp)
            await _seed_special_v50_cases(session, schema, classes, raw_qpp, raw_affil)

        ctx = await _run_v50_pipeline(db_facade, classes, schema, raw_qpp, raw_affil)
        await _assert_v50_deactivation_and_ols(db_facade, schema, ctx, unit_rows)
        await _assert_v50_zero_leak_safeguards(db_facade, schema, ctx)
        await _assert_v50_episodes_and_affiliations(db_facade, schema, ctx)
        await _assert_v50_live_parity(db_facade, schema, ctx)
    finally:
        async with engine.begin() as cleanup_conn:
            await cleanup_conn.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
        await engine.dispose()


async def _assert_v50_migration_upgraded_state(conn, schema: str) -> None:
    table_rows = (
        await conn.execute(
            text("SELECT table_name FROM information_schema.tables WHERE table_schema = :s"),
            {"s": schema},
        )
    ).all()
    table_names = {str(table_row[0]) for table_row in table_rows}
    assert set(_EXPECTED_V50_NEW_TABLES).issubset(table_names)

    for tbl, cols in _EXPECTED_V50_COLS.items():
        col_rows = (
            await conn.execute(
                text(
                    "SELECT column_name, is_nullable FROM information_schema.columns "
                    "WHERE table_schema = :s AND table_name = :t"
                ),
                {"s": schema, "t": tbl},
            )
        ).all()
        null_map = {str(col_name): str(is_null) for col_name, is_null in col_rows}
        assert cols.issubset(null_map.keys())
        assert all(null_map[col_name] == "YES" for col_name in cols)

    fk_cnt = (
        await conn.execute(
            text(
                "SELECT COUNT(*) FROM pg_constraint c JOIN pg_namespace n ON n.oid = c.connamespace "
                "WHERE n.nspname = :s AND c.contype = 'f'"
            ),
            {"s": schema},
        )
    ).scalar()
    trg_cnt = (
        await conn.execute(
            text(
                "SELECT COUNT(*) FROM pg_trigger t "
                "JOIN pg_class cl ON cl.oid = t.tgrelid "
                "JOIN pg_namespace n ON n.oid = cl.relnamespace "
                "WHERE n.nspname = :s AND NOT t.tgisinternal"
            ),
            {"s": schema},
        )
    ).scalar()
    assert fk_cnt == 0 and trg_cnt == 0


async def _assert_v50_migration_downgraded_state(conn, schema: str) -> None:
    rem_rows = (
        await conn.execute(
            text("SELECT table_name FROM information_schema.tables WHERE table_schema = :s"),
            {"s": schema},
        )
    ).all()
    rem_tables = {str(table_row[0]) for table_row in rem_rows}
    assert set(_EXPECTED_V50_NEW_TABLES).isdisjoint(rem_tables)
    for tbl, cols in _EXPECTED_V50_COLS.items():
        col_rows = (
            await conn.execute(
                text("SELECT column_name FROM information_schema.columns WHERE table_schema = :s AND table_name = :t"),
                {"s": schema, "t": tbl},
            )
        ).all()
        rem_cols = {str(col_row[0]) for col_row in col_rows}
        assert cols.isdisjoint(rem_cols)


@pytest.mark.asyncio
async def test_v50_alembic_migration_upgrade_downgrade_and_offline_sql(monkeypatch) -> None:
    """Verify v5.0 migration adds 3 tables + 7 nullable columns idempotently, zero FKs/triggers, offline SQL, downgrade."""
    from alembic.migration import MigrationContext
    from alembic.operations import Operations

    schema = f"pq_v50_mig_{uuid4().hex[:8]}"
    mig_mod = _load_v50_migration()
    engine = create_async_engine(_database_url())
    try:
        async with engine.begin() as conn:
            await conn.execute(text(f'CREATE SCHEMA "{schema}"'))
            await conn.run_sync(
                lambda sc: tuple(
                    cls.__table__.to_metadata(cls.metadata.__class__(), schema=schema).create(sc)
                    for cls in (
                        PricingProviderQualityScore,
                        PricingProviderQualityFeature,
                        PricingProviderQualityMeasure,
                    )
                )
            )
            for tbl, cols in _EXPECTED_V50_COLS.items():
                for col in cols:
                    await conn.execute(text(f'ALTER TABLE "{schema}"."{tbl}" DROP COLUMN "{col}"'))

        monkeypatch.setenv("HLTHPRT_DB_SCHEMA", schema)
        monkeypatch.delenv("DB_SCHEMA", raising=False)
        offline_buf = io.StringIO()
        offline_ctx = MigrationContext.configure(
            dialect_name="postgresql", opts={"as_sql": True, "output_buffer": offline_buf}
        )
        mig_mod.op = Operations(offline_ctx)
        mig_mod.upgrade()
        offline_sql = offline_buf.getvalue()
        assert all(tbl_name in offline_sql for tbl_name in _EXPECTED_V50_NEW_TABLES)
        assert "aclexplode" in offline_sql
        assert "reference_family_result_generation_shape_check" in offline_sql

        def _run_mig(sync_conn, action: str) -> None:
            ctx = MigrationContext.configure(connection=sync_conn, opts={"output_buffer": io.StringIO()})
            mig_mod.op = Operations(ctx)
            getattr(mig_mod, action)()

        async with engine.connect() as conn:
            ac = await conn.execution_options(isolation_level="AUTOCOMMIT")
            await ac.run_sync(_run_mig, "upgrade")
            await ac.run_sync(_run_mig, "upgrade")
        async with engine.begin() as conn:
            await _assert_v50_migration_upgraded_state(conn, schema)
        async with engine.connect() as conn:
            ac = await conn.execution_options(isolation_level="AUTOCOMMIT")
            await ac.run_sync(_run_mig, "downgrade")
        async with engine.begin() as conn:
            await _assert_v50_migration_downgraded_state(conn, schema)
    finally:
        async with engine.begin() as cleanup_conn:
            await cleanup_conn.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
        await engine.dispose()


async def _seed_deferred_generation_trigger_schema(conn, schema: str, v4_check: str, v4_relations: list[str]) -> None:
    await conn.execute(text(f'CREATE SCHEMA "{schema}"'))
    await conn.execute(
        text(
            f'CREATE TABLE "{schema}"."reference_family_result_generation" ('
            "importer_id text PRIMARY KEY, "
            "local_lineage_id uuid NOT NULL, "
            "local_generation bigint NOT NULL, "
            "origin_lineage_id uuid, "
            "origin_generation bigint, "
            "published_at timestamptz, "
            "source_revision_tracked boolean NOT NULL DEFAULT false, "
            "serving_schema varchar(63), "
            "serving_relation_names text[], "
            f"CONSTRAINT reference_family_result_generation_shape_check CHECK ({v4_check}))"
        )
    )
    await conn.execute(
        text(
            f'CREATE FUNCTION "{schema}".cms_serving_doctors_transition() RETURNS trigger '
            "LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$"
        )
    )
    await conn.execute(
        text(
            "CREATE CONSTRAINT TRIGGER cms_serving_doctors_transition "
            f'AFTER INSERT OR UPDATE OR DELETE ON "{schema}"."reference_family_result_generation" '
            f'DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION "{schema}".cms_serving_doctors_transition()'
        )
    )
    lineage = str(uuid4())
    await conn.execute(
        text(
            f'INSERT INTO "{schema}"."reference_family_result_generation" '
            "(importer_id, local_lineage_id, local_generation, origin_lineage_id, origin_generation, "
            "published_at, serving_schema, serving_relation_names) "
            "VALUES ('provider-quality', CAST(:lin AS uuid), 4, CAST(:lin AS uuid), 4, NOW(), :s, CAST(:rel AS text[]))"
        ),
        {"lin": lineage, "s": schema, "rel": v4_relations},
    )


@pytest.mark.asyncio
async def test_v50_alembic_migration_flushes_deferred_generation_trigger(monkeypatch) -> None:
    """Verify v5.0 migration flushes deferred constraint triggers before re-adding shape check."""
    from alembic.migration import MigrationContext
    from alembic.operations import Operations

    schema = f"pq_v50_trg_{uuid4().hex[:8]}"
    mig_mod = _load_v50_migration()
    v4_check = mig_mod._shape_check_expression(mig_mod._PROVIDER_QUALITY_V4_RELATIONS)
    v4_relations = list(mig_mod._PROVIDER_QUALITY_V4_RELATIONS)
    v5_relations = list(mig_mod._PROVIDER_QUALITY_V5_RELATIONS)
    engine = create_async_engine(_database_url())
    try:
        async with engine.begin() as conn:
            await _seed_deferred_generation_trigger_schema(conn, schema, v4_check, v4_relations)

        monkeypatch.setenv("HLTHPRT_DB_SCHEMA", schema)
        monkeypatch.delenv("DB_SCHEMA", raising=False)

        def _run_upgrade(sync_conn) -> None:
            ctx = MigrationContext.configure(connection=sync_conn, opts={"output_buffer": io.StringIO()})
            mig_mod.op = Operations(ctx)
            mig_mod.upgrade()

        async with engine.connect() as conn:
            autocommit_conn = await conn.execution_options(isolation_level="AUTOCOMMIT")
            await autocommit_conn.run_sync(_run_upgrade)
            await autocommit_conn.run_sync(_run_upgrade)

        async with engine.begin() as conn:
            generation_row = (
                await conn.execute(
                    text(
                        "SELECT local_generation, origin_generation, serving_relation_names "
                        f'FROM "{schema}"."reference_family_result_generation" WHERE importer_id = :imp'
                    ),
                    {"imp": "provider-quality"},
                )
            ).one()
            assert generation_row.local_generation == 5
            assert generation_row.origin_generation == 5
            assert list(generation_row.serving_relation_names) == v5_relations
            con_row = (
                await conn.execute(
                    text(
                        "SELECT condeferrable, condeferred FROM pg_catalog.pg_constraint "
                        f'WHERE conrelid = \'"{schema}"."reference_family_result_generation"\'::regclass '
                        "AND conname = 'cms_serving_doctors_transition' AND contype = 't'"
                    )
                )
            ).one()
            assert con_row.condeferrable is True and con_row.condeferred is True
    finally:
        async with engine.begin() as cleanup_conn:
            await cleanup_conn.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
        await engine.dispose()
