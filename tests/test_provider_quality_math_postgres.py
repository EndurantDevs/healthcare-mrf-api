# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Real PostgreSQL differential, migration, and lock-safety proofs for provider-quality v3.0."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager, suppress
from importlib import import_module
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from api.endpoint import pricing as pricing_module
from api.provider_quality_scoring import (
    LiveScoreRequest,
    PrecomputedEstimateRequest,
    load_precomputed_estimated_mode_v3,
    score_live_candidates_v3,
)
from db.models import (
    DoctorClinicianAddress,
    EntityAddressUnified,
    GeoZipLookup,
    NPIAddress,
    NPIData,
    NPIDataTaxonomy,
    NUCCTaxonomy,
    PricingProvider,
    PricingProviderPrescription,
    PricingProviderProcedure,
    PricingProviderProcedureLocation,
    PricingProviderQualityDomain,
    PricingProviderQualityFeature,
    PricingProviderQualityMeasure,
    PricingProviderQualityPeerTarget,
    PricingProviderQualityScore,
    PricingQppProvider,
    PricingQualityRun,
    PricingSviZcta,
    ProviderEnrichmentSummary,
)
from process.provider_quality_parts import (
    cohort_context,
    cohort_sql_features,
    cohort_sql_scoring,
    cohort_sql_targets,
    model_helpers,
    publish_helpers,
    table_helpers,
)
from process.provider_quality_parts.scoring_math import (
    QPP_APM_ZERO_FINAL_FLOOR,
    evaluate_tier_v3,
    logistic_score_from_rr,
)
from tests.test_reference_family_archive_postgres import _database_url

provider_quality = import_module("process.provider_quality")

_V3_MIGRATION_PATH = (
    Path(__file__).resolve().parents[1] / "alembic/versions/20261216230000_provider_quality_v3_inputs.py"
)


class _AsyncDbFacade:
    """Minimal db facade mirroring process.provider_quality_parts expectations."""

    def __init__(self, sessions):
        self.sessions = sessions
        self.active = None

    @asynccontextmanager
    async def transaction(self):
        async with self.sessions() as session, session.begin():
            self.active = session
            try:
                yield session
            finally:
                self.active = None

    async def _exec(self, stmt, params=None):
        sql = text(stmt) if isinstance(stmt, str) else stmt
        if self.active is not None:
            return await self.active.execute(sql, params or {})
        async with self.sessions() as session, session.begin():
            return await session.execute(sql, params or {})

    async def status(self, stmt, **params):
        res = await self._exec(stmt, params)
        return getattr(res, "rowcount", None)

    async def scalar(self, stmt, **params):
        return (await self._exec(stmt, params)).scalar()

    async def all(self, stmt, **params):
        return list((await self._exec(stmt, params)).all())

    async def all_dicts(self, stmt, **params):
        return [dict(row._mapping) for row in (await self._exec(stmt, params)).all()]


def _create_base_tables_sync(sync_conn, schema: str, classes: dict[str, type], raw_qpp_table: str) -> None:
    sync_conn.execute(text(f"CREATE SCHEMA {schema}"))
    for model_cls in (
        NPIData,
        NPIDataTaxonomy,
        NUCCTaxonomy,
        ProviderEnrichmentSummary,
        DoctorClinicianAddress,
        EntityAddressUnified,
        NPIAddress,
        GeoZipLookup,
        PricingProvider,
        PricingProviderProcedure,
        PricingProviderProcedureLocation,
        PricingProviderPrescription,
    ):
        model_cls.__table__.to_metadata(model_cls.metadata.__class__(), schema=schema).create(sync_conn)
    for stage_cls in classes.values():
        stage_cls.__table__.create(sync_conn, checkfirst=True)
    sync_conn.execute(
        text(
            f"""
            CREATE TABLE {schema}.{raw_qpp_table} (
                npi bigint,
                year integer,
                org_pac_id varchar(64),
                source_track varchar(64),
                quality_score double precision,
                cost_score double precision,
                final_score double precision,
                raw_json_text text,
                source varchar(128),
                chunk_id varchar(128)
            )
            """
        )
    )


async def _seed_provider_identity_and_address(session, schema: str, npi: int, zip5: str, idx: int) -> None:
    """Seed NPI, taxonomy, address, and enrollment summary rows for one synthetic clinician."""
    await session.execute(text(f"INSERT INTO {schema}.npi (npi, entity_type_code) VALUES (:npi, 1)"), {"npi": npi})
    await session.execute(
        text(
            f"INSERT INTO {schema}.npi_taxonomy "
            f"(npi, checksum, healthcare_provider_taxonomy_code, healthcare_provider_primary_taxonomy_switch) "
            f"VALUES (:npi, :chk, '207Q00000X', 'Y')"
        ),
        {"npi": npi, "chk": idx + 1},
    )
    await session.execute(
        text(
            f"INSERT INTO {schema}.doctor_clinician_address (npi, address_checksum, state, zip_code) "
            f"VALUES (:npi, :chk, 'IL', :zip5)"
        ),
        {"npi": npi, "chk": idx + 1001, "zip5": zip5},
    )
    await session.execute(
        text(
            f"INSERT INTO {schema}.provider_enrichment_summary (npi, has_any_enrollment, primary_state) "
            f"VALUES (:npi, TRUE, 'IL')"
        ),
        {"npi": npi},
    )


async def _seed_provider_procedure_and_qpp(
    session, schema: str, raw_qpp_table: str, npi: int, idx: int, day_rate: float, benes: float, med_allowed: float
) -> None:
    """Seed procedure-location rows (pure drug_ind='Y' for idx==1) and raw QPP rows for one provider."""
    if idx == 1:
        await session.execute(
            text(
                f"INSERT INTO {schema}.pricing_provider_procedure_location ("
                f"npi, year, procedure_code, place_of_service, drug_ind, reported_code, state, "
                f"total_services, total_beneficiary_day_services, total_allowed_amount, total_standardized_amount, location_key"
                f") VALUES (:npi, 2024, 99999, 'O', 'Y', 'J0129', 'IL', 10.0, 10.0, 25000.0, 25000.0, :lk2)"
            ),
            {"npi": npi, "lk2": idx * 2 + 2},
        )
    else:
        await session.execute(
            text(
                f"INSERT INTO {schema}.pricing_provider_procedure_location ("
                f"npi, year, procedure_code, place_of_service, drug_ind, reported_code, state, "
                f"total_services, total_beneficiary_day_services, total_allowed_amount, total_standardized_amount, location_key"
                f") VALUES "
                f"(:npi, 2024, 90791, 'O', NULL, '90791', 'IL', :srvcs, :srvcs, :med_allow, :med_allow, :lk1), "
                f"(:npi, 2024, 99999, 'O', 'Y', 'J0129', 'IL', 10.0, 10.0, 25000.0, 25000.0, :lk2)"
            ),
            {
                "npi": npi,
                "srvcs": day_rate * benes,
                "med_allow": max(med_allowed, 100.0),
                "lk1": idx * 2 + 1,
                "lk2": idx * 2 + 2,
            },
        )
    if idx < 105:
        qpp_score = 70.0 + (idx % 25)
        await session.execute(
            text(
                f"INSERT INTO {schema}.{raw_qpp_table} "
                f"(npi, year, org_pac_id, source_track, quality_score, cost_score, final_score, source, chunk_id) "
                f"VALUES (:npi, 2024, :org, :track, :q, 80.0, :f, 'cms_qpp', 'c1')"
            ),
            {
                "npi": npi,
                "org": f"ORG{idx % 5}",
                "track": "individual" if idx % 3 == 0 else "group",
                "q": qpp_score,
                "f": qpp_score,
            },
        )


async def _seed_one_synthetic_provider(session, schema: str, raw_qpp_table: str, idx: int) -> None:
    """Seed one synthetic clinician across identity, claims pricing, procedure, and raw QPP tables."""
    npi = 1000000100 + idx
    zip5 = "60601" if idx < 20 else ("60602" if idx < 45 else "60699")
    benes = 40.0 + (idx % 30) * 4.0
    cost_per_bene = 900.0 if idx == 0 else (500.0 + ((idx % 11) - 5) * 35.0)
    med_allowed = 0.0 if idx == 1 else (cost_per_bene * benes)
    total_allowed = 50000.0 if idx == 1 else (med_allowed + 1000.0)
    day_rate = 3.2 if idx == 2 else (1.8 + ((idx % 7) - 3) * 0.12)
    hcc = 1.0 + ((idx % 5) - 2) * 0.1
    await _seed_provider_identity_and_address(session, schema, npi, zip5, idx)
    await session.execute(
        text(
            f"INSERT INTO {schema}.pricing_provider ("
            f"npi, year, provider_type, state, zip5, total_services, total_beneficiaries, total_allowed_amount, "
            f"med_tot_benes, med_tot_srvcs, med_tot_allowed_amount, med_tot_standardized_amount, "
            f"drug_tot_allowed_amount, bene_avg_risk_score, bene_avg_age"
            f") VALUES (:npi, 2024, 'Family Medicine', 'IL', :zip5, :srvcs, :benes, :tot_allow, "
            f":med_benes, :med_srvcs, :med_allow, :med_std, :drug_allow, :hcc, :age)"
        ),
        {
            "npi": npi,
            "zip5": zip5,
            "srvcs": float("nan") if idx == 3 else (0.0 if idx == 1 else day_rate * benes),
            "benes": benes,
            "tot_allow": 80000.0 if idx == 4 else total_allowed,
            "med_benes": None if idx == 4 else (0.0 if idx == 1 else benes),
            "med_srvcs": None if idx == 4 else (0.0 if idx == 1 else (float("nan") if idx == 3 else day_rate * benes)),
            "med_allow": None if idx == 4 else med_allowed,
            "med_std": None if idx == 4 else med_allowed,
            "drug_allow": None if idx == 4 else (50000.0 if idx == 1 else 1000.0),
            "hcc": None if idx == 4 else hcc,
            "age": 71.2 if idx == 4 else 70.0,
        },
    )
    if idx != 4:
        await _seed_provider_procedure_and_qpp(session, schema, raw_qpp_table, npi, idx, day_rate, benes, med_allowed)


async def _seed_synthetic_cohort(session, schema: str, raw_qpp_table: str) -> None:
    await session.execute(
        text(
            f"INSERT INTO {schema}.nucc_taxonomy (code, classification) VALUES "
            f"('207Q00000X', 'Family Medicine'), ('2084P0800X', 'Psychiatry')"
        )
    )
    await session.execute(
        text(
            f"INSERT INTO {schema}.geo_zip_lookup (zip_code, city, state, latitude, longitude) VALUES "
            f"('60601', 'Chicago', 'IL', 41.885, -87.622), "
            f"('60602', 'Chicago', 'IL', 41.883, -87.629), "
            f"('60699', 'Evanston', 'IL', 42.150, -87.950)"
        )
    )
    for idx in range(110):
        await _seed_one_synthetic_provider(session, schema, raw_qpp_table, idx)
    await _seed_provider_identity_and_address(session, schema, 1000000250, "60601", 250)
    await session.execute(
        text(
            f"INSERT INTO {schema}.{raw_qpp_table} "
            f"(npi, year, org_pac_id, source_track, quality_score, final_score, source, chunk_id) VALUES "
            f"(1000000101, 2024, 'APM1', 'apm', 0.0, {QPP_APM_ZERO_FINAL_FLOOR + 5.0}, 'cms_qpp', 'c1'), "
            f"(1000000105, 2024, 'ORG_ALT', 'group', 30.0, 60.0, 'cms_qpp', 'c1'), "
            f"(1000000250, 2024, 'ORG_QPP', 'individual', 92.0, 92.0, 'cms_qpp', 'c1')"
        )
    )


async def _exec_phase_sql(db_facade: _AsyncDbFacade, sql_or_stmts, **params) -> list[int | None]:
    """Execute one SQL string or transactional statement tuple matching production shard execution."""
    statements = (sql_or_stmts,) if isinstance(sql_or_stmts, str) else tuple(sql_or_stmts)
    counts: list[int | None] = []
    async with db_facade.transaction():
        for statement in statements:
            if statement:
                counts.append(await db_facade.status(statement, **params))
    return counts


async def _run_full_v3_sql_pipeline(
    db_facade: _AsyncDbFacade, classes: dict[str, type], schema: str, raw_qpp: str
) -> dict:
    async def is_present(s_name: str, t_name: str) -> bool:
        return (await db_facade.scalar("SELECT to_regclass(:ref)", ref=f"{s_name}.{t_name}")) is not None

    async def fetch_columns(s_name: str, t_name: str) -> set[str]:
        rows = await db_facade.all_dicts(
            "SELECT column_name FROM information_schema.columns WHERE table_schema = :s AND table_name = :t",
            s=s_name,
            t=t_name,
        )
        return {str(r["column_name"]) for r in rows}

    qpp_table = classes["PricingQppProvider"].__tablename__
    await _exec_phase_sql(db_facade, cohort_sql_features._cohort_sql_deduplicate_qpp(schema, raw_qpp, qpp_table))

    ctx = await cohort_context._build_cohort_materialization_context(
        classes, schema, table_exists=is_present, table_columns=fetch_columns
    )
    ctx["reporting_years"] = (2024,)
    ctx["benchmark_modes"] = ("zip", "state", "national")
    ctx["benchmark_mode_list_sql"] = "'zip', 'state', 'national'"
    ctx["benchmark_mode_values"] = "('zip'::varchar), ('state'::varchar), ('national'::varchar)"

    await _exec_phase_sql(db_facade, cohort_sql_features._cohort_sql_phase_1_build_features(ctx))
    await _exec_phase_sql(db_facade, cohort_sql_targets._cohort_sql_phase_4_peer_targets(ctx))

    ctx["use_npi_range_shard"] = True
    shard_param_map = {"year": 2024, "npi_lower": 1000000100, "npi_upper": 1000000300}
    await _exec_phase_sql(db_facade, cohort_sql_scoring._cohort_sql_phase_5_measure_shard(ctx), **shard_param_map)
    await _exec_phase_sql(db_facade, cohort_sql_scoring._cohort_sql_phase_6_domain_shard(ctx), **shard_param_map)
    await _exec_phase_sql(
        db_facade, cohort_sql_scoring._cohort_sql_phase_7_score_shard(ctx), **shard_param_map, run_id="run_v3_test"
    )
    est_sql = cohort_sql_targets._precompute_peer_estimates_sql(ctx)
    assert est_sql
    await _exec_phase_sql(db_facade, est_sql)
    return ctx


async def _assert_production_api_sql_paths(sessions, schema: str, ctx: dict, monkeypatch) -> None:
    """Exercise production pricing_module SQL queries directly against real PostgreSQL."""
    monkeypatch.setattr(pricing_module, "PRICING_SCHEMA", schema)
    monkeypatch.setattr(pricing_module, "QUALITY_PEER_TARGET_TABLE_NAME", ctx["peer_target_table"])
    monkeypatch.setattr(pricing_module, "QUALITY_SCORE_TABLE_NAME", ctx["score_table"])
    async with sessions() as session:
        monkeypatch.setattr(pricing_module, "PRICING_DEFAULT_YEAR", None)
        assert await pricing_module._resolve_quality_year(session, None) == (2024, "data_max")
        monkeypatch.setattr(pricing_module, "PRICING_DEFAULT_YEAR", 2025)
        assert await pricing_module._resolve_quality_year(session, None) == (2024, "env_fallback_max")
        loaded_targets = await pricing_module._load_quality_peer_targets(
            session, year=2024, benchmark_modes=("zip", "state", "national"), state_key="IL", zip5="60601"
        )
        assert any(target_row["geography_scope"] == "state" for target_row in loaded_targets)
        assert any(target_row["geography_scope"] == "zip" for target_row in loaded_targets)
        est_doc = await load_precomputed_estimated_mode_v3(
            session,
            PrecomputedEstimateRequest(
                schema=schema,
                peer_target_table=ctx["peer_target_table"],
                profile_by_field={"state_key": "IL", "zip5": "60601", "specialty_key": "family medicine"},
                year=2024,
                mode="state",
                specialty_key="family medicine",
                taxonomy_code="207Q00000X",
                provider_class="clinician",
            ),
            {
                "row_to_dict": pricing_module._row_to_dict,
                "selected_geo_label": pricing_module._selected_geography_label,
                "data_coverage": lambda _p: 35.0,
                "build_mode_payload": lambda s_map, doms, cohort_context=None: {
                    **s_map,
                    "domains": doms,
                    "cohort_context": cohort_context,
                },
            },
        )
        assert est_doc is not None
        assert est_doc["score_method"] == "estimated"
        assert est_doc["cohort_context"]["selected_geography"] == "state:IL"
        assert est_doc["peer_distribution"]["p50"] == pytest.approx(est_doc["risk_ratio_point"], abs=1e-9)


def _compare_live_vs_sql_for_npi(
    feature_row: dict, qpp_row: dict | None, peer_rows: list[dict], sql_score: dict
) -> None:
    """Assert live Python v3.0 scoring matches SQL Phase 5/6/7 outputs for one provider."""
    observed_by_field = {
        **feature_row,
        "state_key": feature_row["state"],
        "feature_specialty_key": feature_row["specialty_key"],
        "feature_taxonomy_code": feature_row["taxonomy_code"].upper(),
        "total_rx_claims": 0.0,
        "qpp_quality_score": qpp_row["quality_score"] if qpp_row else None,
        "qpp_cost_score": qpp_row.get("cost_score") if qpp_row else None,
        "qpp_final_score": qpp_row["final_score"] if qpp_row else None,
        "qpp_attribution_type": qpp_row["attribution_type"] if qpp_row else None,
        "qpp_quality_spread": qpp_row["quality_score_spread"] if qpp_row else 0.0,
        "qpp_reporting_row_count": qpp_row["reporting_row_count"] if qpp_row else None,
        "qpp_org_pac_id": qpp_row.get("org_pac_id") if qpp_row else None,
        "qpp_org_member_count": qpp_row.get("org_member_count") if qpp_row else None,
    }
    candidates = pricing_module._collect_peer_target_candidates(
        peer_rows,
        benchmark_mode=sql_score["benchmark_mode"],
        state_key=feature_row["state"],
        zip5=feature_row["zip5"],
        specialty_key=feature_row["specialty_key"],
        taxonomy_code=feature_row["taxonomy_code"].upper(),
        requested_procedure_codes=set(),
        provider_class=feature_row["provider_class"],
    )
    live_doc = score_live_candidates_v3(
        LiveScoreRequest(
            benchmark_mode=sql_score["benchmark_mode"],
            observed_by_field=observed_by_field,
            candidates=candidates,
            specialty_key=feature_row["specialty_key"],
            taxonomy_code=feature_row["taxonomy_code"].upper(),
            procedure_match_threshold=0.8,
            build_candidate_context=lambda *_args: {"cohort_context": {}},
            build_mode_payload=lambda s_map, doms, cohort_context=None: {**s_map, "domains": doms},
        )
    )
    assert live_doc["score_0_100"] == pytest.approx(sql_score["score_0_100"], abs=0.01)
    assert live_doc["risk_ratio_point"] == pytest.approx(sql_score["risk_ratio_point"], abs=1e-9)
    assert live_doc["confidence_0_100"] == pytest.approx(sql_score["confidence_0_100"], abs=0.01)
    assert live_doc["tier"] == sql_score["tier"]
    assert live_doc["borderline_status"] is bool(sql_score["borderline_status"])


async def _assert_feature_and_qpp_hygiene(db_facade: _AsyncDbFacade, schema: str, ctx: dict, monkeypatch) -> None:
    """Check shard bounds, drug-only/CMS-suppressed isolation, QPP-only inclusion, and ZIP rings."""
    monkeypatch.setattr(provider_quality, "db", db_facade)
    monkeypatch.setattr(table_helpers, "db", db_facade)
    shard_ranges = await provider_quality._compute_npi_shard_ranges(schema, ctx["feature_table"], (2024,), 3)
    assert len(shard_ranges[2024]) == 3

    drug_only_feat = (
        await db_facade.all_dicts(f"SELECT * FROM {schema}.{ctx['feature_table']} WHERE npi = 1000000101")
    )[0]
    assert (
        drug_only_feat["cost_med_per_bene"] is None
        and drug_only_feat["cost_proc_oe"] is None
        and drug_only_feat["utilization_day_rate"] is None
    )

    suppressed_feat = (
        await db_facade.all_dicts(f"SELECT * FROM {schema}.{ctx['feature_table']} WHERE npi = 1000000104")
    )[0]
    assert suppressed_feat["cost_med_per_bene"] is None and suppressed_feat["utilization_day_rate"] is None

    qpp_only_feat = (
        await db_facade.all_dicts(f"SELECT * FROM {schema}.{ctx['feature_table']} WHERE npi = 1000000250")
    )[0]
    assert qpp_only_feat["has_medicare_claims"] is False
    qpp_only_scores = await db_facade.all_dicts(f"SELECT * FROM {schema}.{ctx['score_table']} WHERE npi = 1000000250")
    assert qpp_only_scores and all(
        score_row["has_qpp"] and score_row["tier"] == "acceptable" for score_row in qpp_only_scores
    )

    zip_measures = await db_facade.all_dicts(
        f"SELECT DISTINCT peer_group, cohort_level FROM {schema}.{ctx['measure_table']} WHERE benchmark_mode = 'zip'"
    )
    assert all(row_map["cohort_level"] != "L3" for row_map in zip_measures)
    assert any(":r" in (row_map["peer_group"] or "") for row_map in zip_measures)


async def _assert_v3_pipeline_invariants(
    db_facade: _AsyncDbFacade, sessions, schema: str, ctx: dict, monkeypatch
) -> None:
    """Verify v3.0 SQL feature hygiene, live Python parity, production API SQL, and estimate clearing."""
    await _assert_feature_and_qpp_hygiene(db_facade, schema, ctx, monkeypatch)
    peer_rows = await db_facade.all_dicts(f"SELECT * FROM {schema}.{ctx['peer_target_table']}")
    assert any(row_map.get("est_rr_point") is not None and row_map["geography_scope"] == "zip" for row_map in peer_rows)
    await _assert_production_api_sql_paths(sessions, schema, ctx, monkeypatch)
    features_by_npi = {
        row_map["npi"]: row_map
        for row_map in await db_facade.all_dicts(f"SELECT * FROM {schema}.{ctx['feature_table']}")
    }
    qpp_by_npi = {
        row_map["npi"]: row_map for row_map in await db_facade.all_dicts(f"SELECT * FROM {schema}.{ctx['qpp_table']}")
    }
    sql_scores = await db_facade.all_dicts(
        f"SELECT * FROM {schema}.{ctx['score_table']} WHERE npi IN (1000000100, 1000000102, 1000000105, 1000000110)"
    )
    assert len(sql_scores) == 12
    for sql_score in sql_scores:
        _compare_live_vs_sql_for_npi(
            features_by_npi[sql_score["npi"]], qpp_by_npi.get(sql_score["npi"]), peer_rows, sql_score
        )
        assert sql_score["score_0_100"] == logistic_score_from_rr(sql_score["risk_ratio_point"])
        tier_check = evaluate_tier_v3(
            sql_score["risk_ratio_point"],
            sql_score["ci90_low"],
            sql_score["ci90_high"],
            sql_score["confidence_0_100"],
        )
        assert sql_score["tier"] == tier_check["tier"]

    await db_facade.status(f"DELETE FROM {schema}.{ctx['score_table']}")
    est_clear_sql = cohort_sql_targets._precompute_peer_estimates_sql(ctx)
    assert est_clear_sql
    await _exec_phase_sql(db_facade, est_clear_sql)
    remaining_est = await db_facade.scalar(
        f"SELECT COUNT(*) FROM {schema}.{ctx['peer_target_table']} WHERE est_rr_point IS NOT NULL"
    )
    assert remaining_est == 0


@pytest.mark.asyncio
async def test_v3_pipeline_sql_vs_python_differential_and_live_parity(monkeypatch):
    """Execute the full v3.0 SQL pipeline on PostgreSQL and prove live Python scoring parity."""
    db_url = _database_url()
    schema = f"pq_v3_diff_{uuid4().hex[:8]}"
    raw_qpp = "raw_qpp_stage"
    stage_suffix = model_helpers._build_stage_suffix("provider-quality", "20261216190000_run")
    classes = model_helpers._staging_classes(stage_suffix, schema)
    engine = create_async_engine(db_url)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    db_facade = _AsyncDbFacade(sessions)
    try:
        async with engine.begin() as conn:
            await conn.run_sync(_create_base_tables_sync, schema, classes, raw_qpp)
        async with sessions() as session, session.begin():
            await _seed_synthetic_cohort(session, schema, raw_qpp)
        ctx = await _run_full_v3_sql_pipeline(db_facade, classes, schema, raw_qpp)
        await _assert_v3_pipeline_invariants(db_facade, sessions, schema, ctx, monkeypatch)
    finally:
        async with engine.begin() as conn:
            await conn.execute(text(f"DROP SCHEMA IF EXISTS {schema} CASCADE"))
        await engine.dispose()


def _load_v3_migration_module():
    spec = spec_from_file_location("pq_v3_migration_pg_test", _V3_MIGRATION_PATH)
    assert spec is not None and spec.loader is not None
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _seed_migration_tables(sync_conn, schema: str, model_list: tuple[type, ...]) -> None:
    sync_conn.execute(text(f"CREATE SCHEMA {schema}"))
    for model_cls in model_list:
        model_cls.__table__.to_metadata(model_cls.metadata.__class__(), schema=schema).create(sync_conn)


def _catalog_columns_for_table(sync_conn, schema: str, table_name: str) -> list[str]:
    """Return ordered column names from information_schema for one schema/table pair."""
    return [
        col_row[0]
        for col_row in sync_conn.execute(
            text(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_schema = :s AND table_name = :t ORDER BY ordinal_position"
            ),
            {"s": schema, "t": table_name},
        ).all()
    ]


def _run_v3_migration_cycle(sync_conn, schema: str, model_list: tuple[type, ...], migration_mod, monkeypatch) -> None:
    from alembic.migration import MigrationContext
    from alembic.operations import Operations

    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", schema)
    v3_cols_by_table = {
        table_name: {col_name for col_name, _col_type in col_specs}
        for table_name, col_specs in migration_mod._TABLE_COLUMN_ADDITIONS
    }
    op_ctx = MigrationContext.configure(sync_conn)
    migration_mod.op = Operations(op_ctx)
    with op_ctx.begin_transaction():
        migration_mod.downgrade()
    for model_cls in model_list:
        downgraded_cols = _catalog_columns_for_table(sync_conn, schema, model_cls.__tablename__)
        dropped_v3_cols = v3_cols_by_table.get(model_cls.__tablename__, set())
        orm_cols = [col.name for col in model_cls.__table__.columns]
        assert not (set(downgraded_cols) & dropped_v3_cols), (
            f"Downgrade retained v3 columns on {model_cls.__tablename__}"
        )
        assert downgraded_cols == [col for col in orm_cols if col not in dropped_v3_cols]
    with op_ctx.begin_transaction():
        migration_mod.upgrade()
    for model_cls in model_list:
        upgraded_cols = _catalog_columns_for_table(sync_conn, schema, model_cls.__tablename__)
        orm_cols = [col.name for col in model_cls.__table__.columns]
        assert set(upgraded_cols) == set(orm_cols), f"Post-upgrade column mismatch for {model_cls.__tablename__}"
    with op_ctx.begin_transaction():
        migration_mod.upgrade()
    for model_cls in model_list:
        reupgraded_cols = _catalog_columns_for_table(sync_conn, schema, model_cls.__tablename__)
        orm_cols = [col.name for col in model_cls.__table__.columns]
        assert set(reupgraded_cols) == set(orm_cols), f"Idempotent upgrade mismatch for {model_cls.__tablename__}"


@pytest.mark.asyncio
async def test_v3_migration_upgrade_downgrade_and_ordinal_parity(monkeypatch):
    db_url = _database_url()
    schema = f"pq_v3_mig_{uuid4().hex[:8]}"
    migration_mod = _load_v3_migration_module()
    model_list = (
        PricingProvider,
        PricingProviderProcedureLocation,
        PricingQppProvider,
        PricingSviZcta,
        PricingProviderQualityFeature,
        PricingProviderQualityPeerTarget,
        PricingProviderQualityMeasure,
        PricingProviderQualityDomain,
        PricingProviderQualityScore,
        PricingQualityRun,
    )
    engine = create_async_engine(db_url)
    try:
        async with engine.begin() as setup_conn:
            await setup_conn.run_sync(_seed_migration_tables, schema, model_list)
        async with engine.connect() as mig_conn:
            await mig_conn.run_sync(_run_v3_migration_cycle, schema, model_list, migration_mod, monkeypatch)
    finally:
        async with engine.begin() as conn:
            await conn.execute(text(f"DROP SCHEMA IF EXISTS {schema} CASCADE"))
        await engine.dispose()


async def _seed_lock_swap_tables(engine, schema: str, classes: dict[str, type]) -> None:
    """Create live, staged, and _old rollback tables with distinct sentinel values."""
    async with engine.begin() as conn:
        await conn.execute(text(f"CREATE SCHEMA {schema}"))
        for stage_cls in classes.values():
            live_name = stage_cls.__tablename__.removesuffix("_stage_lock")
            await conn.execute(text(f"CREATE TABLE {schema}.{stage_cls.__tablename__} (id int)"))
            await conn.execute(text(f"INSERT INTO {schema}.{stage_cls.__tablename__} VALUES (99)"))
            await conn.execute(text(f"CREATE TABLE {schema}.{live_name} (id int)"))
            await conn.execute(text(f"INSERT INTO {schema}.{live_name} VALUES (7)"))
            await conn.execute(text(f"CREATE TABLE {schema}.{live_name}_old (id int)"))
            await conn.execute(text(f"INSERT INTO {schema}.{live_name}_old VALUES (42)"))


def _extract_pgcode(error: BaseException) -> str | None:
    """Walk an exception chain and return the first PostgreSQL SQLSTATE code."""
    seen_ids: set[int] = set()
    current: BaseException | None = error
    while current is not None and id(current) not in seen_ids:
        seen_ids.add(id(current))
        pgcode = getattr(current, "pgcode", None) or getattr(current, "sqlstate", None)
        if pgcode:
            return str(pgcode)
        current = getattr(current, "orig", None) or current.__cause__ or current.__context__
    return None


async def _wait_reader_ready(
    reader_task: asyncio.Task, ready_event: asyncio.Event, timeout_seconds: float = 15.0
) -> None:
    """Wait for a lock-holding reader to report ready or propagate any early setup failure."""
    ready_waiter = asyncio.create_task(ready_event.wait())
    try:
        done_tasks, _pending_tasks = await asyncio.wait(
            {ready_waiter, reader_task},
            timeout=timeout_seconds,
            return_when=asyncio.FIRST_COMPLETED,
        )
        if not done_tasks:
            raise TimeoutError("Timed out waiting for lock-holding reader setup")
        if reader_task in done_tasks:
            reader_task.result()
            if not ready_event.is_set():
                raise RuntimeError("Lock-holding reader exited before setting readiness event")
    finally:
        ready_waiter.cancel()
        with suppress(asyncio.CancelledError):
            await ready_waiter


async def _assert_lock_timeout_and_retry_swap(
    sessions, db_facade: _AsyncDbFacade, classes: dict[str, type], schema: str, monkeypatch
) -> None:
    """Verify exact 55P03 failure preserves _old and subsequent retry swaps staging to live."""
    blocker_ready, release_blocker = asyncio.Event(), asyncio.Event()

    async def _hold_reader_lock():
        async with sessions() as reader_sess, reader_sess.begin():
            await reader_sess.execute(text(f"SELECT * FROM {schema}.pricing_provider_quality_score"))
            blocker_ready.set()
            await release_blocker.wait()

    blocker_task = asyncio.create_task(_hold_reader_lock())
    try:
        await _wait_reader_ready(blocker_task, blocker_ready)
        with pytest.raises(Exception) as exc_info:
            await publish_helpers._publish_by_table_rename(classes, schema)
        assert _extract_pgcode(exc_info.value) == "55P03"
    finally:
        release_blocker.set()
        await blocker_task

    assert await db_facade.scalar(f"SELECT id FROM {schema}.pricing_provider_quality_score_old") == 42
    assert await db_facade.scalar(f"SELECT id FROM {schema}.pricing_provider_quality_score") == 7

    monkeypatch.setattr(publish_helpers, "PROVIDER_QUALITY_PUBLISH_LOCK_RETRIES", 8)
    swap_attempt_counts = [0]
    retry_ready, retry_release = asyncio.Event(), asyncio.Event()
    original_swap_once = publish_helpers._publish_swap_once

    async def _counting_swap_once(*args, **kwargs):
        swap_attempt_counts[0] += 1
        try:
            return await original_swap_once(*args, **kwargs)
        except Exception as exc:
            if swap_attempt_counts[0] == 1:
                assert _extract_pgcode(exc) == "55P03"
                retry_release.set()
            raise

    monkeypatch.setattr(publish_helpers, "_publish_swap_once", _counting_swap_once)

    async def _hold_brief_lock():
        async with sessions() as reader_sess, reader_sess.begin():
            await reader_sess.execute(text(f"SELECT * FROM {schema}.pricing_provider_quality_score"))
            retry_ready.set()
            await retry_release.wait()

    brief_task = asyncio.create_task(_hold_brief_lock())
    try:
        await _wait_reader_ready(brief_task, retry_ready)
        await publish_helpers._publish_by_table_rename(classes, schema)
    finally:
        retry_release.set()
        await brief_task
    assert retry_release.is_set() and swap_attempt_counts[0] >= 2
    assert await db_facade.scalar(f"SELECT id FROM {schema}.pricing_provider_quality_score") == 99
    assert await db_facade.scalar(f"SELECT id FROM {schema}.pricing_provider_quality_score_old") == 7


@pytest.mark.asyncio
async def test_v3_publish_lock_contention_preserves_rollback_tables(monkeypatch):
    """Prove lock_timeout aborts cleanly under reader contention and retries to atomic swap."""
    db_url = _database_url()
    schema = f"pq_v3_lock_{uuid4().hex[:8]}"
    classes = model_helpers._staging_classes("stage_lock", schema)
    engine = create_async_engine(db_url)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    db_facade = _AsyncDbFacade(sessions)
    monkeypatch.setattr(publish_helpers, "db", db_facade)
    monkeypatch.setattr(table_helpers, "db", db_facade)
    monkeypatch.setattr(publish_helpers, "publish_local_reference_family_generation", AsyncMock())
    monkeypatch.setattr(publish_helpers, "mark_procedure_taxonomy_inputs_changed", AsyncMock())
    monkeypatch.setattr(publish_helpers, "PROVIDER_QUALITY_PUBLISH_LOCK_TIMEOUT", "50ms")
    monkeypatch.setattr(publish_helpers, "PROVIDER_QUALITY_PUBLISH_LOCK_RETRIES", 1)
    monkeypatch.setattr(publish_helpers, "PROVIDER_QUALITY_PUBLISH_LOCK_RETRY_BASE_SECONDS", 0.01)
    monkeypatch.setattr(publish_helpers, "PROVIDER_QUALITY_PUBLISH_LOCK_RETRY_MAX_SECONDS", 0.02)
    try:
        await _seed_lock_swap_tables(engine, schema, classes)
        await _assert_lock_timeout_and_retry_swap(sessions, db_facade, classes, schema, monkeypatch)
    finally:
        async with engine.begin() as conn:
            await conn.execute(text(f"DROP SCHEMA IF EXISTS {schema} CASCADE"))
        await engine.dispose()


async def _seed_apm_qpp_dedup_fixture(conn, schema: str) -> None:
    """Create raw and canonical QPP tables seeded with multi-org and single-org APM zero cases."""
    await conn.execute(text(f"CREATE SCHEMA {schema}"))
    await conn.execute(
        text(
            f"""
            CREATE TABLE {schema}.qpp_raw (
                npi bigint, year int, org_pac_id varchar(32), source_track varchar(64),
                quality_score float8, cost_score float8, final_score float8,
                raw_json_text text, source varchar(128), chunk_id varchar(64)
            )
            """
        )
    )
    await conn.execute(
        text(
            f"""
            CREATE TABLE {schema}.qpp_canon (
                npi bigint PRIMARY KEY, year int, quality_score float8, cost_score float8,
                final_score float8, raw_json_text text, source varchar(128), updated_at timestamp,
                attribution_type varchar(32), reporting_row_count int,
                reporting_org_count int, quality_score_spread float8
            )
            """
        )
    )
    await conn.execute(
        text(
            f"""
            INSERT INTO {schema}.qpp_raw (
                npi, year, org_pac_id, source_track,
                quality_score, cost_score, final_score, raw_json_text, source, chunk_id
            ) VALUES
                (1000000001, 2024, 'ORG_A', 'apm', 0.0, NULL, NULL, '{{}}', 'cms', 'c1'),
                (1000000001, 2024, 'ORG_B', 'apm', 0.0, NULL, NULL, '{{}}', 'cms', 'c1'),
                (1000000001, 2024, 'ORG_C', 'apm', 80.0, NULL, 95.0, '{{}}', 'cms', 'c1'),
                (1000000002, 2024, 'ORG_S', 'apm', 0.0, NULL, NULL, '{{}}', 'cms', 'c1'),
                (1000000002, 2024, 'ORG_S', 'apm', 0.0, NULL, NULL, '{{}}', 'cms', 'c1'),
                (1000000002, 2024, 'ORG_S', 'apm', 80.0, NULL, 95.0, '{{}}', 'cms', 'c1'),
                (1000000003, 2024, 'ORG_P', 'apm', 0.0, NULL, 95.0, '{{}}', 'cms', 'c1')
            """
        )
    )


@pytest.mark.asyncio
async def test_v3_qpp_dedup_preserves_valid_apm_zero_across_orgs():
    """Verify multi-org and single-org APM zero quality rows stay valid after canonical dedup."""
    from process.provider_quality_parts.cohort_sql_features import (
        _cohort_sql_deduplicate_qpp,
        _valid_qpp_quality_sql,
    )
    from process.provider_quality_parts.scoring_math import is_valid_qpp_quality_score

    schema = f"pq_v3_qpp_apm_{uuid4().hex[:8]}"
    engine = create_async_engine(_database_url())
    try:
        async with engine.begin() as conn:
            await _seed_apm_qpp_dedup_fixture(conn, schema)
            for dedup_sql in _cohort_sql_deduplicate_qpp(schema, "qpp_raw", "qpp_canon"):
                await conn.execute(text(dedup_sql))
            valid_sql = _valid_qpp_quality_sql("quality_score", "attribution_type", "final_score")
            dedup_select_sql = (
                f"SELECT npi, quality_score, final_score, attribution_type, ({valid_sql}) AS sql_valid "
                f"FROM {schema}.qpp_canon"
            )
            rows_by_npi = {
                int(canon_row.npi): canon_row for canon_row in (await conn.execute(text(dedup_select_sql))).all()
            }
        for valid_npi in (1000000001, 1000000002):
            canonical_row = rows_by_npi[valid_npi]
            assert (
                canonical_row.quality_score == 0.0
                and canonical_row.final_score is None
                and canonical_row.attribution_type == "apm"
            )
            assert canonical_row.sql_valid is True
            assert (
                is_valid_qpp_quality_score(
                    canonical_row.quality_score, canonical_row.attribution_type, canonical_row.final_score
                )
                is True
            )
        placeholder_row = rows_by_npi[1000000003]
        assert (
            placeholder_row.quality_score is None
            and placeholder_row.final_score == 95.0
            and placeholder_row.sql_valid is False
        )
        assert (
            is_valid_qpp_quality_score(
                placeholder_row.quality_score, placeholder_row.attribution_type, placeholder_row.final_score
            )
            is False
        )
    finally:
        async with engine.begin() as conn:
            await conn.execute(text(f"DROP SCHEMA IF EXISTS {schema} CASCADE"))
        await engine.dispose()


@pytest.mark.asyncio
async def test_v3_optional_pricing_reads_savepoint_survives_missing_column(monkeypatch):
    """Verify optional pricing lookups isolate missing-column errors so later queries succeed."""
    from sqlalchemy import BigInteger, Column, MetaData, Table

    from api.endpoint import pricing as pricing_endpoint

    schema = f"pq_v3_sp_{uuid4().hex[:8]}"
    engine = create_async_engine(_database_url())
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    rx_table = Table(
        "pricing_provider_rx_drift",
        MetaData(),
        Column("npi", BigInteger),
        Column("year", BigInteger),
        Column("total_claims", BigInteger),
        Column("total_benes", BigInteger),
        schema=schema,
    )
    monkeypatch.setattr(pricing_endpoint, "PRICING_SCHEMA", schema)
    monkeypatch.setattr(pricing_endpoint, "provider_prescription_table", rx_table)
    monkeypatch.setattr(pricing_endpoint, "_is_table_available", AsyncMock(return_value=True))
    try:
        async with engine.begin() as conn:
            await conn.execute(text(f"CREATE SCHEMA {schema}"))
            for table_sql in (
                f"CREATE TABLE {schema}.{pricing_endpoint.QUALITY_QPP_TABLE_NAME} (npi bigint)",
                f"CREATE TABLE {schema}.pricing_provider_rx_drift (npi bigint)",
                f"CREATE TABLE {schema}.{pricing_endpoint.QUALITY_SVI_TABLE_NAME} (zcta varchar(10))",
                f"CREATE TABLE {schema}.{pricing_endpoint.QUALITY_PEER_TARGET_TABLE_NAME} (id bigint)",
            ):
                await conn.execute(text(table_sql))
        async with sessions() as sess, sess.begin():
            assert await pricing_endpoint._load_provider_qpp_scores(sess, npi=1234567890, year=2024) == {}
            assert await pricing_endpoint._load_provider_rx_totals(sess, npi=1234567890, year=2024) == (0.0, 0.0)
            assert (
                await pricing_endpoint._load_provider_svi(sess, zip5="02108", year=2024)
                == pricing_endpoint.PROVIDER_QUALITY_DEFAULT_SVI
            )
            assert (
                await pricing_endpoint._load_quality_peer_targets(
                    sess, year=2024, benchmark_modes=["zip"], state_key="MA", zip5="02108"
                )
                == []
            )
            assert await sess.scalar(text("SELECT 1")) == 1
    finally:
        async with engine.begin() as conn:
            await conn.execute(text(f"DROP SCHEMA IF EXISTS {schema} CASCADE"))
        await engine.dispose()


_V3_MIGRATION_MODELS = (
    PricingProvider,
    PricingProviderProcedureLocation,
    PricingQppProvider,
    PricingSviZcta,
    PricingProviderQualityFeature,
    PricingProviderQualityPeerTarget,
    PricingProviderQualityMeasure,
    PricingProviderQualityDomain,
    PricingProviderQualityScore,
    PricingQualityRun,
)
_COMPANION_MIGRATION_TABLES = ("pricing_provider", "pricing_provider_procedure_location")


def _run_alembic_v3_step(sync_conn, schema: str, migration_mod, monkeypatch, *, action: str) -> None:
    from alembic.migration import MigrationContext
    from alembic.operations import Operations

    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", schema)
    migration_context = MigrationContext.configure(sync_conn)
    migration_mod.op = Operations(migration_context)
    with migration_context.begin_transaction():
        getattr(migration_mod, action)()


async def _provision_split_ownership_schema(
    admin_engine,
    schema: str,
    owner_role: str,
    publisher_role: str,
    app_role: str,
    role_password: str,
) -> None:
    """Create downgraded v3 tables split between companion owner and app roles."""
    migration_mod = _load_v3_migration_module()
    async with admin_engine.begin() as setup_conn:
        await setup_conn.run_sync(_seed_migration_tables, schema, _V3_MIGRATION_MODELS)
    async with admin_engine.connect() as downgrade_conn:
        autocommit_conn = await downgrade_conn.execution_options(isolation_level="AUTOCOMMIT")
        await autocommit_conn.run_sync(migration_mod.apply_table_column_removals, schema)
    async with admin_engine.begin() as role_conn:
        await role_conn.execute(
            text(f'CREATE ROLE "{owner_role}" NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS')
        )
        for login_role in (publisher_role, app_role):
            await role_conn.execute(
                text(
                    f'CREATE ROLE "{login_role}" LOGIN INHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE '
                    f"NOREPLICATION NOBYPASSRLS PASSWORD '{role_password}'"
                )
            )
        await role_conn.execute(text(f'GRANT "{owner_role}" TO "{publisher_role}" WITH INHERIT TRUE, SET TRUE'))
        await role_conn.execute(text(f'GRANT USAGE ON SCHEMA "{schema}" TO "{owner_role}"'))
        await role_conn.execute(text(f'GRANT USAGE, CREATE ON SCHEMA "{schema}" TO "{app_role}"'))
        for model_cls in _V3_MIGRATION_MODELS:
            table_name = model_cls.__tablename__
            if table_name in _COMPANION_MIGRATION_TABLES:
                await role_conn.execute(text(f'ALTER TABLE ONLY "{schema}"."{table_name}" OWNER TO "{owner_role}"'))
                await role_conn.execute(
                    text(
                        f'REVOKE ALL PRIVILEGES ON "{schema}"."{table_name}" FROM PUBLIC, "{app_role}", "{owner_role}"'
                    )
                )
                await role_conn.execute(text(f'GRANT SELECT ON "{schema}"."{table_name}" TO "{app_role}"'))
                await role_conn.execute(text(f'GRANT SELECT, MAINTAIN ON "{schema}"."{table_name}" TO "{owner_role}"'))
            else:
                await role_conn.execute(text(f'ALTER TABLE ONLY "{schema}"."{table_name}" OWNER TO "{app_role}"'))


async def _cleanup_split_ownership_schema(
    admin_engine,
    schema: str,
    owner_role: str,
    publisher_role: str,
    app_role: str,
) -> None:
    async with admin_engine.begin() as cleanup_conn:
        await cleanup_conn.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
        for role_name in (publisher_role, app_role, owner_role):
            await cleanup_conn.execute(text(f'DROP ROLE IF EXISTS "{role_name}"'))


async def _verify_split_ownership_upgrade(
    engines_tuple: tuple,
    schema: str,
    owner_role: str,
    migration_mod,
    monkeypatch,
) -> None:
    """Assert companion pre-step preserves owner and enables app-role upgrade."""
    admin_engine, publisher_engine, app_engine = engines_tuple
    async with publisher_engine.connect() as pub_conn:
        autocommit_pub = await pub_conn.execution_options(isolation_level="AUTOCOMMIT")
        altered_first = await autocommit_pub.run_sync(
            lambda sync_conn: migration_mod.apply_table_column_additions(
                sync_conn, schema, table_names=_COMPANION_MIGRATION_TABLES
            )
        )
        altered_second = await autocommit_pub.run_sync(
            lambda sync_conn: migration_mod.apply_table_column_additions(
                sync_conn, schema, table_names=_COMPANION_MIGRATION_TABLES
            )
        )
    assert altered_first == list(_COMPANION_MIGRATION_TABLES)
    assert altered_second == []
    async with app_engine.connect() as app_conn:
        await app_conn.run_sync(_run_alembic_v3_step, schema, migration_mod, monkeypatch, action="upgrade")
    async with admin_engine.connect() as verify_conn:
        for model_cls in _V3_MIGRATION_MODELS:
            actual_cols = await verify_conn.run_sync(_catalog_columns_for_table, schema, model_cls.__tablename__)
            assert set(actual_cols) == {column.name for column in model_cls.__table__.columns}
        companion_owners = (
            await verify_conn.execute(
                text(
                    "SELECT tablename, tableowner FROM pg_tables "
                    "WHERE schemaname = :schema_name AND tablename = ANY(:table_names)"
                ),
                {"schema_name": schema, "table_names": list(_COMPANION_MIGRATION_TABLES)},
            )
        ).all()
        assert dict(companion_owners) == {name: owner_role for name in _COMPANION_MIGRATION_TABLES}


@pytest.mark.asyncio
async def test_v3_migration_split_ownership_and_unauthorized_ddl(monkeypatch):
    """Verify split companion/app table ownership rejects unauthorized ALTER and succeeds after companion pre-step."""
    from sqlalchemy.engine import make_url
    from sqlalchemy.exc import ProgrammingError

    base_url = make_url(_database_url())
    suffix = uuid4().hex[:8]
    schema = f"pq_v3_split_{suffix}"
    owner_role = f"pq_v3_owner_{suffix}"
    publisher_role = f"pq_v3_pub_{suffix}"
    app_role = f"pq_v3_app_{suffix}"
    role_password = f"pw_{uuid4().hex}"
    migration_mod = _load_v3_migration_module()
    admin_engine = create_async_engine(base_url)
    publisher_engine = create_async_engine(base_url.set(username=publisher_role, password=role_password))
    app_engine = create_async_engine(base_url.set(username=app_role, password=role_password))
    try:
        await _provision_split_ownership_schema(
            admin_engine, schema, owner_role, publisher_role, app_role, role_password
        )
        with pytest.raises(ProgrammingError) as unauthorized_exc:
            async with app_engine.connect() as app_conn:
                await app_conn.run_sync(_run_alembic_v3_step, schema, migration_mod, monkeypatch, action="upgrade")
        assert _extract_pgcode(unauthorized_exc.value) == "42501"
        await _verify_split_ownership_upgrade(
            (admin_engine, publisher_engine, app_engine), schema, owner_role, migration_mod, monkeypatch
        )
        async with publisher_engine.connect() as pub_conn:
            autocommit_pub = await pub_conn.execution_options(isolation_level="AUTOCOMMIT")
            removed_companions = await autocommit_pub.run_sync(
                lambda sync_conn: migration_mod.apply_table_column_removals(
                    sync_conn, schema, table_names=_COMPANION_MIGRATION_TABLES
                )
            )
        assert removed_companions == list(reversed(_COMPANION_MIGRATION_TABLES))
        async with app_engine.connect() as app_conn:
            await app_conn.run_sync(_run_alembic_v3_step, schema, migration_mod, monkeypatch, action="downgrade")
    finally:
        await publisher_engine.dispose()
        await app_engine.dispose()
        await _cleanup_split_ownership_schema(admin_engine, schema, owner_role, publisher_role, app_role)
        await admin_engine.dispose()


async def _assert_partial_and_incompatible_column_guards(autocommit_conn, schema: str, migration_mod) -> None:
    """Exercise partial completion, type mismatch, NOT NULL mismatch, and unknown-table rejection."""
    await autocommit_conn.run_sync(migration_mod.apply_table_column_removals, schema)
    await autocommit_conn.execute(
        text(f'ALTER TABLE "{schema}"."pricing_provider" ADD COLUMN med_tot_benes DOUBLE PRECISION')
    )
    altered_tables = await autocommit_conn.run_sync(
        lambda sync_conn: migration_mod.apply_table_column_additions(
            sync_conn, schema, table_names=("pricing_provider",)
        )
    )
    assert altered_tables == ["pricing_provider"]
    upgraded_cols = await autocommit_conn.run_sync(_catalog_columns_for_table, schema, "pricing_provider")
    assert upgraded_cols == [column.name for column in PricingProvider.__table__.columns]
    await autocommit_conn.execute(
        text(
            f'ALTER TABLE "{schema}"."pricing_provider" '
            "DROP COLUMN med_tot_allowed_amount, ADD COLUMN med_tot_allowed_amount NUMERIC(10, 2)"
        )
    )
    with pytest.raises(RuntimeError, match="Incompatible existing column pricing_provider.med_tot_allowed_amount"):
        await autocommit_conn.run_sync(
            lambda sync_conn: migration_mod.apply_table_column_additions(
                sync_conn, schema, table_names=("pricing_provider",)
            )
        )
    await autocommit_conn.execute(
        text(f'ALTER TABLE "{schema}"."pricing_svi_zcta" ADD COLUMN release_year INTEGER NOT NULL DEFAULT 2022')
    )
    with pytest.raises(RuntimeError, match="Incompatible existing column pricing_svi_zcta.release_year"):
        await autocommit_conn.run_sync(
            lambda sync_conn: migration_mod.apply_table_column_additions(
                sync_conn, schema, table_names=("pricing_svi_zcta",)
            )
        )
    with pytest.raises(ValueError, match="Unsupported migration table subset"):
        await autocommit_conn.run_sync(
            lambda sync_conn: migration_mod.apply_table_column_additions(
                sync_conn, schema, table_names=("nonexistent_table",)
            )
        )


def _assert_offline_sql_migration_generation(schema: str, migration_mod, monkeypatch) -> None:
    """Verify offline --sql generation emits all column additions and removals without DB access."""
    import io

    from alembic.migration import MigrationContext
    from alembic.operations import Operations

    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", schema)
    sql_buffer = io.StringIO()
    offline_context = MigrationContext.configure(
        dialect_name="postgresql",
        opts={"as_sql": True, "output_buffer": sql_buffer},
    )
    migration_mod.op = Operations(offline_context)
    with offline_context.begin_transaction():
        migration_mod.upgrade()
        migration_mod.downgrade()
    emitted_sql = sql_buffer.getvalue()
    expected_columns = sum(len(column_specs) for _table_name, column_specs in migration_mod._TABLE_COLUMN_ADDITIONS)
    assert emitted_sql.count("ADD COLUMN IF NOT EXISTS") == expected_columns
    assert emitted_sql.count("DROP COLUMN IF EXISTS") == expected_columns
    assert emitted_sql.count("SET lock_timeout = '100ms'") == 2
    assert emitted_sql.count("RESET lock_timeout") == 2
    assert emitted_sql.count("COMMIT;") >= 2
    assert emitted_sql.count("BEGIN;") >= 2


@pytest.mark.asyncio
async def test_v3_migration_partial_completion_and_validation_guards(monkeypatch):
    """Verify partial column completion, incompatible-column rejection, autocommit guard, and offline SQL."""
    schema = f"pq_v3_guard_{uuid4().hex[:8]}"
    migration_mod = _load_v3_migration_module()
    engine = create_async_engine(_database_url())
    try:
        async with engine.begin() as setup_conn:
            await setup_conn.run_sync(_seed_migration_tables, schema, _V3_MIGRATION_MODELS)
        async with engine.connect() as raw_conn:
            with pytest.raises(RuntimeError, match="AUTOCOMMIT"):
                await raw_conn.run_sync(
                    lambda sync_conn: migration_mod.apply_table_column_additions(
                        sync_conn, schema, table_names=("pricing_provider",)
                    )
                )
        async with engine.connect() as autocommit_base:
            autocommit_conn = await autocommit_base.execution_options(isolation_level="AUTOCOMMIT")
            await _assert_partial_and_incompatible_column_guards(autocommit_conn, schema, migration_mod)
        _assert_offline_sql_migration_generation(schema, migration_mod, monkeypatch)
    finally:
        async with engine.begin() as cleanup_conn:
            await cleanup_conn.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
        await engine.dispose()
