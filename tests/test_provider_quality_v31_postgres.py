# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Real PostgreSQL 18 tests for provider-quality v3.1 OLS residualization, low-QPP veto, and partial index."""

from __future__ import annotations

import io
import math
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from api.endpoint import pricing as pricing_module
from api.provider_quality_scoring import LiveScoreRequest, score_live_candidates_v3
from db.models import PricingProviderQualityFeature, PricingProviderQualityPeerTarget
from process.provider_quality_parts import model_helpers
from tests.test_provider_quality_math_postgres import (
    _AsyncDbFacade,
    _create_base_tables_sync,
    _run_full_v3_sql_pipeline,
)
from tests.test_reference_family_archive_postgres import _database_url

_V31_MIGRATION_PATH = (
    Path(__file__).resolve().parents[1]
    / "alembic/versions/20261217120000_provider_quality_v31_calibration_and_partial_idx.py"
)


def _load_v31_migration_module():
    spec = spec_from_file_location("pq_v31_mig_pg_test", _V31_MIGRATION_PATH)
    assert spec is not None and spec.loader is not None
    mod = module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


async def _insert_cardiology_base_row(session, schema: str, idx: int) -> tuple[int, float, float]:
    """Insert NPI, taxonomy, and pricing_provider summary for one synthetic Cardiology clinician."""
    npi = 1000000100 + idx
    is_facility = idx % 2 == 1
    is_null_fac = idx == 38
    is_vetoed = idx == 39
    benes = 1000.0 if is_vetoed else 120.0
    srvcs = benes * (1.6 if is_facility else 2.2)
    spread_factor = 1.0 if is_null_fac else (0.55 + 0.14 * ((idx // 2) % 9))
    raw_per_day = 20.0 if is_vetoed else ((150.0 if is_facility else 300.0) * spread_factor)
    med_allowed = raw_per_day * srvcs
    await session.execute(text(f"INSERT INTO {schema}.npi (npi, entity_type_code) VALUES (:npi, 1)"), {"npi": npi})
    await session.execute(
        text(
            f"INSERT INTO {schema}.npi_taxonomy "
            "(npi, checksum, healthcare_provider_taxonomy_code, healthcare_provider_primary_taxonomy_switch) "
            "VALUES (:npi, :chk, '207RC0000X', 'Y')"
        ),
        {"npi": npi, "chk": idx + 1},
    )
    await session.execute(
        text(
            f"INSERT INTO {schema}.pricing_provider ("
            "npi, year, provider_type, state, zip5, total_services, total_beneficiaries, total_allowed_amount, "
            "med_tot_benes, med_tot_srvcs, med_tot_allowed_amount, med_tot_standardized_amount, bene_avg_risk_score"
            ") VALUES (:npi, 2024, 'Cardiology', 'IL', '60601', :srvcs, :benes, :allow, "
            ":benes, :srvcs, :allow, :allow, 1.0)"
        ),
        {"npi": npi, "srvcs": srvcs, "benes": benes, "allow": med_allowed},
    )
    return npi, srvcs, med_allowed


async def _insert_cardiology_pos_qpp(
    session,
    schema: str,
    raw_qpp_table: str,
    idx: int,
    npi: int,
    srvcs: float,
    med_allowed: float,
) -> None:
    """Insert POS location mix and QPP quality rows for one synthetic Cardiology clinician."""
    is_facility = idx % 2 == 1
    is_null_fac = idx == 38
    is_vetoed = idx == 39
    if is_vetoed:
        await session.execute(
            text(
                f"INSERT INTO {schema}.pricing_provider_procedure_location ("
                "npi, year, procedure_code, place_of_service, drug_ind, reported_code, state, "
                "total_services, total_beneficiary_day_services, total_allowed_amount, total_standardized_amount, location_key"
                ") VALUES "
                "(:npi, 2024, 99214, 'F', 'N', '99214', 'IL', :half_srvcs, :half_srvcs, :half_allow, :half_allow, :lk1), "
                "(:npi, 2024, 99214, 'O', 'N', '99214', 'IL', :half_srvcs, :half_srvcs, :half_allow, :half_allow, :lk2)"
            ),
            {
                "npi": npi,
                "half_srvcs": srvcs / 2.0,
                "half_allow": med_allowed / 2.0,
                "lk1": idx * 2 + 1,
                "lk2": idx * 2 + 2,
            },
        )
    elif not is_null_fac:
        await session.execute(
            text(
                f"INSERT INTO {schema}.pricing_provider_procedure_location ("
                "npi, year, procedure_code, place_of_service, drug_ind, reported_code, state, "
                "total_services, total_beneficiary_day_services, total_allowed_amount, total_standardized_amount, location_key"
                ") VALUES (:npi, 2024, 99214, :pos, 'N', '99214', 'IL', :srvcs, :srvcs, :allow, :allow, :lk)"
            ),
            {"npi": npi, "pos": "F" if is_facility else "O", "srvcs": srvcs, "allow": med_allowed, "lk": idx * 2 + 1},
        )
    qpp_val = 5.0 if is_vetoed else (30.0 + (idx % 5))
    await session.execute(
        text(
            f"INSERT INTO {schema}.{raw_qpp_table} "
            "(npi, year, org_pac_id, source_track, quality_score, cost_score, final_score, source, chunk_id) "
            "VALUES (:npi, 2024, 'ORG1', 'group', :q, 80.0, :q, 'cms_qpp', 'c1')"
        ),
        {"npi": npi, "q": qpp_val},
    )


async def _insert_small_cohort_rows(session, schema: str) -> None:
    """Insert a 5-clinician Pulmonary cohort below the N>=30 facility OLS threshold."""
    for s_idx in range(5):
        npi = 1000000200 + s_idx
        is_fac = s_idx % 2 == 1
        srvcs = 100.0
        allow = 15000.0 if is_fac else 30000.0
        await session.execute(text(f"INSERT INTO {schema}.npi (npi, entity_type_code) VALUES (:npi, 1)"), {"npi": npi})
        await session.execute(
            text(
                f"INSERT INTO {schema}.npi_taxonomy "
                "(npi, checksum, healthcare_provider_taxonomy_code, healthcare_provider_primary_taxonomy_switch) "
                "VALUES (:npi, :chk, '207RP1001X', 'Y')"
            ),
            {"npi": npi, "chk": 500 + s_idx},
        )
        await session.execute(
            text(
                f"INSERT INTO {schema}.pricing_provider ("
                "npi, year, provider_type, state, zip5, total_services, total_beneficiaries, total_allowed_amount, "
                "med_tot_benes, med_tot_srvcs, med_tot_allowed_amount, med_tot_standardized_amount, bene_avg_risk_score"
                ") VALUES (:npi, 2024, 'Pulmonary Disease', 'IL', '60601', :srvcs, 50.0, :allow, "
                "50.0, :srvcs, :allow, :allow, 1.0)"
            ),
            {"npi": npi, "srvcs": srvcs, "allow": allow},
        )
        await session.execute(
            text(
                f"INSERT INTO {schema}.pricing_provider_procedure_location ("
                "npi, year, procedure_code, place_of_service, drug_ind, reported_code, state, "
                "total_services, total_beneficiary_day_services, total_allowed_amount, total_standardized_amount, location_key"
                ") VALUES (:npi, 2024, 99214, :pos, 'N', '99214', 'IL', :srvcs, :srvcs, :allow, :allow, :lk)"
            ),
            {"npi": npi, "pos": "F" if is_fac else "O", "srvcs": srvcs, "allow": allow, "lk": 500 + s_idx},
        )


async def _seed_v31_cohort(session, schema: str, raw_qpp_table: str) -> None:
    """Seed 40 Cardiology clinicians (office/facility gap + NULL fac + low-QPP veto) and 5 Pulmonary rows."""
    await session.execute(
        text(
            f"INSERT INTO {schema}.nucc_taxonomy (code, classification) VALUES "
            "('207RC0000X', 'Cardiovascular Disease'), ('207RP1001X', 'Pulmonary Disease')"
        )
    )
    await session.execute(
        text(
            f"INSERT INTO {schema}.geo_zip_lookup (zip_code, city, state, latitude, longitude) VALUES "
            "('60601', 'Chicago', 'IL', 41.885, -87.622)"
        )
    )
    for idx in range(40):
        npi, srvcs, med_allowed = await _insert_cardiology_base_row(session, schema, idx)
        await _insert_cardiology_pos_qpp(session, schema, raw_qpp_table, idx, npi, srvcs, med_allowed)
    await _insert_small_cohort_rows(session, schema)


async def _assert_v31_feature_ols(session, feat_table: str) -> dict[int, dict]:
    """Assert Phase 1 facility OLS equalizes office/facility rates while preserving NULL-fac and small cohorts."""
    feat_rows = (
        (
            await session.execute(
                text(
                    f"SELECT npi, specialty_key, facility_service_share, cost_med_per_bene, cost_allowed_per_day, "
                    f"utilization_day_rate, cost_proc_oe, cost_matched_allowed_share, "
                    f"cost_matched_service_share, effective_bene_n, cost_effective_bene_n "
                    f"FROM {feat_table} ORDER BY npi"
                )
            )
        )
        .mappings()
        .all()
    )
    features_by_npi = {int(feature_row["npi"]): dict(feature_row) for feature_row in feat_rows}
    office_days = [features_by_npi[1000000100 + idx]["cost_allowed_per_day"] for idx in range(0, 38, 2)]
    facility_days = [features_by_npi[1000000100 + idx]["cost_allowed_per_day"] for idx in range(1, 38, 2)]
    mean_office = sum(office_days) / len(office_days)
    mean_facility = sum(facility_days) / len(facility_days)
    assert abs(mean_office - mean_facility) / mean_facility < 0.05
    assert features_by_npi[1000000138]["facility_service_share"] is None
    assert features_by_npi[1000000138]["cost_allowed_per_day"] == pytest.approx(300.0, rel=1e-6)
    assert features_by_npi[1000000200]["cost_allowed_per_day"] == pytest.approx(300.0, rel=1e-6)
    assert features_by_npi[1000000201]["cost_allowed_per_day"] == pytest.approx(150.0, rel=1e-6)
    return features_by_npi


async def _assert_v31_live_python_parity(session, pt_table: str, feat_row_map: dict, vetoed_sql_map: dict) -> None:
    """Assert live Python v3.1 scoring matches SQL score, tier, borderline, and veto flags."""
    pt_rows = (
        (await session.execute(text(f"SELECT * FROM {pt_table} WHERE year = 2024 AND benchmark_mode = 'state'")))
        .mappings()
        .all()
    )
    candidates = [
        {
            "row": dict(target_row),
            "payload_lower": dict(target_row),
            "geography_scope": target_row["geography_scope"],
            "selected_geography": target_row["geography_value"],
            "cohort_level": target_row["cohort_level"],
            "peer_count": target_row["peer_n"],
            "min_peer_n": 30,
        }
        for target_row in pt_rows
    ]
    obs_vetoed_map = {
        **feat_row_map,
        "state_key": "IL",
        "zip5": "60601",
        "provider_class": "clinician",
        "feature_specialty_key": "cardiology",
        "feature_taxonomy_code": "207rc0000x",
        "has_v3_feature_row": True,
        "qpp_quality_score": 5.0,
        "qpp_cost_score": 80.0,
        "qpp_final_score": 5.0,
        "qpp_attribution_type": "group",
        "qpp_quality_spread": 0.0,
        "qpp_reporting_row_count": 1,
    }
    live_score_map = score_live_candidates_v3(
        LiveScoreRequest(
            benchmark_mode="state",
            observed_by_field=obs_vetoed_map,
            candidates=candidates,
            specialty_key="cardiology",
            taxonomy_code="207rc0000x",
            procedure_match_threshold=0.5,
            build_candidate_context=lambda *_args: {"cohort_context": {}},
            build_mode_payload=lambda score_map, domains, cohort_context: {
                **score_map,
                "domains": domains,
                "cohort_context": cohort_context,
            },
        )
    )
    assert math.isclose(live_score_map["score_0_100"], vetoed_sql_map["score_0_100"], abs_tol=1e-9)
    assert live_score_map["tier"] == "acceptable"
    assert live_score_map["tier"] == vetoed_sql_map["tier"]
    assert live_score_map["borderline_status"] is False
    assert live_score_map["high_score_threshold_passed"] is True
    assert live_score_map["high_confidence_threshold_passed"] is True


@pytest.mark.asyncio
async def test_v31_facility_ols_per_day_cost_veto_and_python_parity():
    """Verify Phase 1 facility OLS, NULL-fac preservation, small-cohort no-op, low-QPP veto, and SQL=Python parity."""
    schema = f"pq_v31_math_{uuid4().hex[:8]}"
    raw_qpp = f"raw_qpp_{uuid4().hex[:6]}"
    engine = create_async_engine(_database_url())
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    classes = model_helpers._staging_classes(
        model_helpers._build_stage_suffix("provider-quality", "20261217_v31"), schema
    )
    try:
        async with engine.begin() as conn:
            await conn.run_sync(_create_base_tables_sync, schema, classes, raw_qpp)
        async with sessions() as session, session.begin():
            await _seed_v31_cohort(session, schema, raw_qpp)

        pipeline_ctx = await _run_full_v3_sql_pipeline(_AsyncDbFacade(sessions), classes, schema, raw_qpp)
        feat_table = f"{schema}.{pipeline_ctx['feature_table']}"
        score_table = f"{schema}.{pipeline_ctx['score_table']}"
        pt_table = f"{schema}.{pipeline_ctx['peer_target_table']}"

        async with sessions() as session:
            features_by_npi = await _assert_v31_feature_ols(session, feat_table)
            vetoed_sql_map = dict(
                (
                    await session.execute(
                        text(
                            f"SELECT score_0_100, tier, borderline_status, high_score_threshold_passed, "
                            f"high_confidence_threshold_passed, confidence_0_100 "
                            f"FROM {score_table} WHERE npi = 1000000139 AND benchmark_mode = 'state'"
                        )
                    )
                )
                .mappings()
                .one()
            )
            assert vetoed_sql_map["high_score_threshold_passed"] is True
            assert vetoed_sql_map["high_confidence_threshold_passed"] is True
            assert vetoed_sql_map["tier"] == "acceptable"
            assert vetoed_sql_map["borderline_status"] is False
            await _assert_v31_live_python_parity(session, pt_table, features_by_npi[1000000139], vetoed_sql_map)
    finally:
        async with engine.begin() as cleanup_conn:
            await cleanup_conn.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
        await engine.dispose()


async def _assert_v31_partial_index_plan(conn, schema: str) -> None:
    """Assert the v3.1 migration added cost_allowed_per_day and the partial est_rr_point index."""
    has_col = await conn.scalar(
        text(
            "SELECT 1 FROM information_schema.columns "
            "WHERE table_schema = :s AND table_name = 'pricing_provider_quality_feature' "
            "AND column_name = 'cost_allowed_per_day'"
        ),
        {"s": schema},
    )
    assert has_col == 1
    idx_def = await conn.scalar(
        text(
            "SELECT indexdef FROM pg_indexes "
            "WHERE schemaname = :s AND tablename = 'pricing_provider_quality_peer_target' "
            "AND indexname = 'pricing_provider_quality_peer_target_est_year_idx'"
        ),
        {"s": schema},
    )
    assert idx_def is not None and "WHERE (est_rr_point IS NOT NULL)" in idx_def

    for row_i in range(500):
        await conn.execute(
            text(
                f'INSERT INTO "{schema}"."pricing_provider_quality_peer_target" '
                "(year, benchmark_mode, geography_scope, geography_value, cohort_level, "
                "specialty_key, taxonomy_code, procedure_bucket, est_rr_point) "
                "VALUES (2024, 'state', 'state', :gv, 'L2', 'cardiology', 'all', 'class:individual', :est)"
            ),
            {"gv": f"state:S{row_i:03d}", "est": 1.0 if row_i < 10 else None},
        )
    await conn.execute(text(f'ANALYZE "{schema}"."pricing_provider_quality_peer_target"'))
    await conn.execute(text("SET LOCAL enable_seqscan = off"))
    plan_lines = (
        (
            await conn.execute(
                text(
                    f'EXPLAIN SELECT EXISTS (SELECT 1 FROM "{schema}"."pricing_provider_quality_peer_target" '
                    "WHERE year = 2024 AND est_rr_point IS NOT NULL LIMIT 1)"
                )
            )
        )
        .scalars()
        .all()
    )
    assert "pricing_provider_quality_peer_target_est_year_idx" in "\n".join(plan_lines)
    pricing_module.clear_pricing_catalog_cache()
    assert any(
        idx.get("name") == "pricing_provider_quality_peer_target_est_year_idx"
        and idx.get("where") == "est_rr_point IS NOT NULL"
        for idx in PricingProviderQualityPeerTarget.__my_additional_indexes__
    )


@pytest.mark.asyncio
async def test_v31_migration_and_partial_index_plan(monkeypatch):
    """Verify live v3.1 migration upgrade/downgrade and partial index usage on precomputed estimate EXISTS."""
    from alembic.migration import MigrationContext
    from alembic.operations import Operations

    schema = f"pq_v31_mig_{uuid4().hex[:8]}"
    migration_mod = _load_v31_migration_module()
    engine = create_async_engine(_database_url())
    try:
        async with engine.begin() as conn:
            await conn.execute(text(f'CREATE SCHEMA "{schema}"'))
            await conn.run_sync(
                lambda sync_conn: (
                    PricingProviderQualityFeature.__table__.to_metadata(
                        PricingProviderQualityFeature.metadata.__class__(), schema=schema
                    ).create(sync_conn),
                    PricingProviderQualityPeerTarget.__table__.to_metadata(
                        PricingProviderQualityPeerTarget.metadata.__class__(), schema=schema
                    ).create(sync_conn),
                )
            )
            await conn.execute(
                text(f'ALTER TABLE "{schema}"."pricing_provider_quality_feature" DROP COLUMN cost_allowed_per_day')
            )

        def _run_mig(sync_conn, action: str) -> None:
            monkeypatch.setenv("HLTHPRT_DB_SCHEMA", schema)
            ctx = MigrationContext.configure(connection=sync_conn, opts={"output_buffer": io.StringIO()})
            migration_mod.op = Operations(ctx)
            getattr(migration_mod, action)()

        async with engine.connect() as conn:
            autocommit_conn = await conn.execution_options(isolation_level="AUTOCOMMIT")
            await autocommit_conn.run_sync(_run_mig, "upgrade")
        async with engine.begin() as conn:
            await _assert_v31_partial_index_plan(conn, schema)
        async with engine.connect() as conn:
            autocommit_conn = await conn.execution_options(isolation_level="AUTOCOMMIT")
            await autocommit_conn.run_sync(_run_mig, "downgrade")
        async with engine.begin() as conn:
            idx_after = await conn.scalar(
                text(
                    "SELECT indexname FROM pg_indexes "
                    "WHERE schemaname = :s AND indexname = 'pricing_provider_quality_peer_target_est_year_idx'"
                ),
                {"s": schema},
            )
            assert idx_after is None
    finally:
        async with engine.begin() as cleanup_conn:
            await cleanup_conn.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
        await engine.dispose()
