# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL planner, edge-case, and session-reuse proofs for optimized provider-quality v3.0 SQL."""

from __future__ import annotations

from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from process.provider_quality_parts import (
    cohort_sql_features,
    cohort_sql_scoring,
    cohort_sql_targets,
    model_helpers,
)
from process.provider_quality_parts.scoring_math import DEFAULT_COST_APPROP_CORR
from tests.test_provider_quality_math_postgres import (
    _AsyncDbFacade,
    _create_base_tables_sync,
    _exec_phase_sql,
    _run_full_v3_sql_pipeline,
    _seed_synthetic_cohort,
)
from tests.test_reference_family_archive_postgres import _database_url


def _walk_plan_nodes(plan_node: dict) -> list[dict]:
    """Flatten every PostgreSQL EXPLAIN JSON node in pre-order traversal."""
    nodes = [plan_node]
    for child in plan_node.get("Plans") or ():
        nodes.extend(_walk_plan_nodes(child))
    return nodes


async def _seed_adversarial_addresses(session, schema: str) -> None:
    """Seed address-cascade edge cases across doctor, unified, and NPI address tables."""
    await session.execute(
        text(
            f"INSERT INTO {schema}.geo_zip_lookup (zip_code, city, state, latitude, longitude) VALUES "
            "('10001', 'New York', 'NY', 40.750, -73.997), "
            "('90001', 'Los Angeles', 'CA', 33.973, -118.248), "
            "('99546', 'Adak', 'AK', 51.880, -179.650), "
            "('99547', 'Atka', 'AK', 51.880, 179.750)"
        )
    )
    await session.execute(
        text(f"INSERT INTO {schema}.nucc_taxonomy (code, classification) VALUES ('207R00000X', 'Internal Medicine')")
    )
    address_cases = (
        (1000000501, "   ", "CA", "90001", "CA", "10001", "NY"),
        (1000000502, "99999", None, "90001", "CA", "10001", "NY"),
        (1000000503, None, None, None, "NY", "10001", "NY"),
        (1000000504, None, None, None, "TX", None, None),
    )
    for idx, (npi, da_zip, da_state, ua_zip, ua_state, na_zip, na_state) in enumerate(address_cases):
        await session.execute(text(f"INSERT INTO {schema}.npi (npi, entity_type_code) VALUES (:npi, 1)"), {"npi": npi})
        await session.execute(
            text(
                f"INSERT INTO {schema}.pricing_provider ("
                "npi, year, provider_type, total_services, total_beneficiaries, total_allowed_amount, "
                "med_tot_benes, med_tot_srvcs, med_tot_allowed_amount, med_tot_standardized_amount, bene_avg_risk_score"
                ") VALUES (:npi, 2024, 'Internal Medicine', 80.0, 40.0, 20000.0, 40.0, 80.0, 20000.0, 20000.0, 1.0)"
            ),
            {"npi": npi},
        )
        await _seed_one_adversarial_address(
            session, schema, idx, (npi, da_zip, da_state, ua_zip, ua_state, na_zip, na_state)
        )


async def _seed_one_adversarial_address(session, schema: str, idx: int, spec: tuple) -> None:
    """Insert doctor, unified, and NPI address rows for one adversarial test provider."""
    npi, da_zip, da_state, ua_zip, ua_state, na_zip, na_state = spec
    if da_zip is not None or da_state is not None:
        await session.execute(
            text(
                f"INSERT INTO {schema}.doctor_clinician_address (npi, address_checksum, state, zip_code) "
                "VALUES (:npi, :chk, :st, :zip5)"
            ),
            {"npi": npi, "chk": 5000 + idx, "st": da_state, "zip5": da_zip},
        )
    if ua_zip is not None or ua_state is not None:
        await session.execute(
            text(
                f"INSERT INTO {schema}.entity_address_unified "
                "(location_key, entity_type, entity_id, npi, type, state_code, zip5, checksum) "
                "VALUES (:lk, 'npi', :eid, :npi, 'practice', :st, :zip5, :chk)"
            ),
            {
                "lk": f"lk-{6000 + idx}",
                "eid": str(npi),
                "npi": npi,
                "st": ua_state,
                "zip5": ua_zip,
                "chk": 6000 + idx,
            },
        )
    if na_zip is not None or na_state is not None:
        await session.execute(
            text(
                f"INSERT INTO {schema}.npi_address (npi, type, checksum, state_name, postal_code) "
                "VALUES (:npi, 'primary', :chk, :st, :zip5)"
            ),
            {"npi": npi, "chk": 7000 + idx, "st": na_state, "zip5": na_zip},
        )


async def _seed_adversarial_drug_rows(session, schema: str) -> None:
    """Seed short-circuit and fallback drug-classification procedure rows."""
    await session.execute(
        text(
            f"INSERT INTO {schema}.pricing_provider_procedure "
            "(npi, year, procedure_code, reported_code, total_services, total_beneficiary_day_services) VALUES "
            "(1000000501, 2024, 1001, 'J0129', 10.0, 10.0), "
            "(1000000501, 2024, 1002, '90791', 50.0, 50.0)"
        )
    )
    await session.execute(
        text(
            f"INSERT INTO {schema}.pricing_provider_procedure_location ("
            "npi, year, procedure_code, place_of_service, drug_ind, reported_code, state, "
            "total_services, total_beneficiary_day_services, total_allowed_amount, total_standardized_amount, location_key"
            ") VALUES "
            "(1000000501, 2024, 1001, 'O', NULL, NULL, 'CA', 10.0, 10.0, 5000.0, 5000.0, 8101), "
            "(1000000501, 2024, 1002, 'O', NULL, NULL, 'CA', 50.0, 50.0, 9000.0, 9000.0, 8102), "
            "(1000000501, 2024, 1003, 'O', 'n', 'J0129', 'CA', 20.0, 20.0, 3000.0, 3000.0, 8103), "
            "(1000000501, 2024, 1004, 'O', 'U', '99213', 'CA', 15.0, 15.0, 2000.0, 2000.0, 8104), "
            "(1000000501, 2024, 1005, 'O', ' ', 'J0129', 'CA', 5.0, 5.0, 1000.0, 1000.0, 8105)"
        )
    )


async def _seed_antimeridian_and_constant_ring_cohorts(session, schema: str) -> None:
    """Seed an antimeridian-crossing cohort with constant cost/day-rate and zero QPP peers."""
    for idx in range(36):
        npi = 1000000600 + idx
        zip5 = "99546" if idx < 18 else "99547"
        await session.execute(text(f"INSERT INTO {schema}.npi (npi, entity_type_code) VALUES (:npi, 1)"), {"npi": npi})
        await session.execute(
            text(
                f"INSERT INTO {schema}.npi_taxonomy "
                "(npi, checksum, healthcare_provider_taxonomy_code, healthcare_provider_primary_taxonomy_switch) "
                "VALUES (:npi, :chk, '207R00000X', 'Y')"
            ),
            {"npi": npi, "chk": 9000 + idx},
        )
        await session.execute(
            text(
                f"INSERT INTO {schema}.doctor_clinician_address (npi, address_checksum, state, zip_code) "
                "VALUES (:npi, :chk, 'AK', :zip5)"
            ),
            {"npi": npi, "chk": 9500 + idx, "zip5": zip5},
        )
        await session.execute(
            text(
                f"INSERT INTO {schema}.pricing_provider ("
                "npi, year, provider_type, state, zip5, total_services, total_beneficiaries, total_allowed_amount, "
                "med_tot_benes, med_tot_srvcs, med_tot_allowed_amount, med_tot_standardized_amount, bene_avg_risk_score"
                ") VALUES (:npi, 2024, 'Internal Medicine', 'AK', :zip5, 100.0, 50.0, 25000.0, "
                "50.0, 100.0, 25000.0, 25000.0, 1.0)"
            ),
            {"npi": npi, "zip5": zip5},
        )


async def _assert_adversarial_results(db_facade: _AsyncDbFacade, schema: str, ctx: dict) -> None:
    """Verify address cascade, short-circuit drug fallback, antimeridian rings, and CORR parity."""
    feat_rows = await db_facade.all_dicts(
        f"SELECT npi, zip5, state, location_source, utilization_raw_day_rate "
        f"FROM {schema}.{ctx['feature_table']} WHERE npi BETWEEN 1000000501 AND 1000000504 ORDER BY npi"
    )
    by_npi = {entry["npi"]: entry for entry in feat_rows}
    assert by_npi[1000000501]["zip5"] == "90001"
    assert by_npi[1000000501]["location_source"] == "entity_address_unified"
    assert by_npi[1000000501]["utilization_raw_day_rate"] == pytest.approx(70.0 / 40.0, abs=1e-9)
    assert by_npi[1000000502]["zip5"] == "99999" and by_npi[1000000502]["state"] is None
    assert by_npi[1000000502]["location_source"] == "doctor_clinician_address"
    assert by_npi[1000000503]["zip5"] == "10001" and by_npi[1000000503]["location_source"] == "npi_address"
    assert by_npi[1000000504]["zip5"] is None and by_npi[1000000504]["state"] == "TX"
    assert by_npi[1000000504]["location_source"] == "entity_address_unified"

    ring_table = ctx["zip_ring_table"]
    ring_counts = (
        await db_facade.all_dicts(
            f"SELECT COUNT(*) AS total_rows, "
            f"COUNT(DISTINCT (year, provider_class, specialty, taxonomy, anchor_zip5, neighbor_zip5)) AS uniq_rows "
            f"FROM {schema}.{ring_table}"
        )
    )[0]
    assert ring_counts["total_rows"] == ring_counts["uniq_rows"]

    ak_targets = await db_facade.all_dicts(
        f"SELECT geography_value, peer_n, peer_n_effectiveness, cov_cost_approp "
        f"FROM {schema}.{ctx['peer_target_table']} "
        "WHERE benchmark_mode = 'zip' AND geography_scope = 'zip' "
        "AND geography_value IN ('zip:99546', 'zip:99547') ORDER BY geography_value"
    )
    assert len(ak_targets) == 2
    for target_entry in ak_targets:
        assert target_entry["peer_n"] == 36
        assert target_entry["peer_n_effectiveness"] == 0
        assert target_entry["cov_cost_approp"] == pytest.approx(DEFAULT_COST_APPROP_CORR, abs=1e-12)

    il_corr = (
        await db_facade.all_dicts(
            f"SELECT pt.cov_cost_approp AS optimized_corr, "
            f"LEAST(0.8, GREATEST(0.0, COALESCE(CORR("
            f"  LEAST(pt.cost_p99, GREATEST(pt.cost_p01, LN(f.cost_allowed_per_day))), "
            f"  LEAST(pt.approp_p99, GREATEST(pt.approp_p01, LN(f.utilization_day_rate)))"
            f"), {DEFAULT_COST_APPROP_CORR}))) AS direct_corr "
            f"FROM {schema}.{ctx['peer_target_table']} pt "
            f"JOIN {schema}.{ring_table} zr "
            "  ON zr.year = pt.year AND zr.provider_class = pt.provider_class "
            " AND zr.specialty = pt.specialty_key AND zr.taxonomy = pt.taxonomy_code "
            " AND ('zip:' || zr.anchor_zip5) = pt.geography_value "
            f"JOIN {schema}.{ctx['feature_table']} f "
            "  ON f.year = zr.year AND f.provider_class = zr.provider_class "
            " AND f.specialty_key = zr.specialty AND f.taxonomy_code = zr.taxonomy AND f.zip5 = zr.neighbor_zip5 "
            "WHERE pt.benchmark_mode = 'zip' AND pt.geography_scope = 'zip' AND pt.geography_value = 'zip:60601' "
            "  AND f.cost_allowed_per_day > 0.0 AND f.utilization_day_rate > 0.0 AND f.effective_bene_n >= 11.0 "
            "GROUP BY pt.cov_cost_approp"
        )
    )[0]
    assert il_corr["optimized_corr"] == pytest.approx(il_corr["direct_corr"], abs=1e-12)


@pytest.mark.asyncio
async def test_v3_sql_adversarial_edge_cases_and_exact_corr_parity():
    """Prove exact equivalence on address cascade, drug fallback, antimeridian rings, CORR, and stale clearing."""
    schema = f"pq_v3_adv_{uuid4().hex[:8]}"
    raw_qpp = "raw_qpp_stage"
    stage_suffix = model_helpers._build_stage_suffix("provider-quality", "20261217090000_adv")
    classes = model_helpers._staging_classes(stage_suffix, schema)
    engine = create_async_engine(_database_url())
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    db_facade = _AsyncDbFacade(sessions)
    try:
        async with engine.begin() as conn:
            await conn.run_sync(_create_base_tables_sync, schema, classes, raw_qpp)
        async with sessions() as session, session.begin():
            await _seed_synthetic_cohort(session, schema, raw_qpp)
            await _seed_adversarial_addresses(session, schema)
            await _seed_adversarial_drug_rows(session, schema)
            await _seed_antimeridian_and_constant_ring_cohorts(session, schema)
        ctx = await _run_full_v3_sql_pipeline(db_facade, classes, schema, raw_qpp)
        await _assert_adversarial_results(db_facade, schema, ctx)

        await db_facade.status(
            f"UPDATE {schema}.{ctx['peer_target_table']} SET est_rr_point = 1.42, est_peer_n = 99 "
            "WHERE geography_value = 'zip:99546'"
        )
        est_sql = cohort_sql_targets._precompute_peer_estimates_sql(ctx)
        assert est_sql is not None
        await _exec_phase_sql(db_facade, est_sql)
        cleared_ak = (
            await db_facade.all_dicts(
                f"SELECT est_rr_point, est_peer_n FROM {schema}.{ctx['peer_target_table']} "
                "WHERE benchmark_mode = 'zip' AND geography_value = 'zip:99546'"
            )
        )[0]
        assert cleared_ak["est_rr_point"] is None and cleared_ak["est_peer_n"] is None
        second_counts = await _exec_phase_sql(db_facade, est_sql)
        assert second_counts[-2] == 0 and second_counts[-1] == 0
    finally:
        async with engine.begin() as conn:
            await conn.execute(text(f"DROP SCHEMA IF EXISTS {schema} CASCADE"))
        await engine.dispose()


async def _assert_phase1_plan(db_facade: _AsyncDbFacade, schema: str, ctx: dict) -> None:
    """Verify Phase 1 skips procedure-table fallback subplans when drug indicators are populated."""
    async with db_facade.transaction():
        phase1_stmts = cohort_sql_features._cohort_sql_phase_1_build_features(ctx)
        for prep_stmt in phase1_stmts[:-1]:
            await db_facade.status(prep_stmt)
        await db_facade.status(f"TRUNCATE TABLE {schema}.{ctx['feature_table']}")
        p1_plan_doc = await db_facade.scalar(f"EXPLAIN (ANALYZE, FORMAT JSON) {phase1_stmts[-1]}")
        p1_nodes = _walk_plan_nodes(p1_plan_doc[0]["Plan"])
        subplan_pp_loops = [
            node.get("Actual Loops", 0)
            for node in p1_nodes
            if node.get("Relation Name") == "pricing_provider_procedure"
            and str(node.get("Parent Relationship") or "") == "SubPlan"
        ]
        assert all(loop_count == 0 for loop_count in subplan_pp_loops)


async def _assert_phase5_plan(
    db_facade: _AsyncDbFacade, schema: str, ctx: dict, shard_param_map: dict[str, int]
) -> None:
    """Verify Phase 5 hashes all 8 peer-target lookup keys with zero winning_ranks self-joins."""
    async with db_facade.transaction():
        await db_facade.status(f"ANALYZE {schema}.{ctx['peer_target_table']}")
        await db_facade.status("SET LOCAL enable_nestloop = off")
        await db_facade.status("SET LOCAL enable_mergejoin = off")
        await db_facade.status(f"TRUNCATE TABLE {schema}.{ctx['measure_table']}")
        p5_plan_doc = await db_facade.scalar(
            f"EXPLAIN (ANALYZE, FORMAT JSON) {cohort_sql_scoring._cohort_sql_phase_5_measure_shard(ctx)}",
            **shard_param_map,
        )
        p5_nodes = _walk_plan_nodes(p5_plan_doc[0]["Plan"])
        peer_hash_joins = [
            node
            for node in p5_nodes
            if node.get("Node Type") == "Hash Join"
            and any(
                child.get("Relation Name") == ctx["peer_target_table"]
                for child in _walk_plan_nodes(node)
                if child is not node
            )
        ]
        assert peer_hash_joins
        hash_cond = str(peer_hash_joins[0].get("Hash Cond") or "")
        join_filter = str(peer_hash_joins[0].get("Join Filter") or "")
        for required_col in (
            "year",
            "benchmark_mode",
            "geography_scope",
            "geography_value",
            "cohort_level",
            "specialty_key",
            "taxonomy_code",
            "procedure_bucket",
        ):
            assert required_col in hash_cond
        assert "geography_value" not in join_filter
        assert "taxonomy_code" not in join_filter
        cte_scan_names = [node.get("CTE Name") for node in p5_nodes if node.get("Node Type") == "CTE Scan"]
        assert cte_scan_names.count("winning_ranks") <= 1
        assert cte_scan_names.count("mode_candidates") <= 1


async def _assert_phase7_plan(
    db_facade: _AsyncDbFacade, schema: str, ctx: dict, shard_param_map: dict[str, int]
) -> None:
    """Verify Phase 7 scans the measure table exactly once per shard."""
    async with db_facade.transaction():
        await db_facade.status(f"TRUNCATE TABLE {schema}.{ctx['score_table']}")
        p7_plan_doc = await db_facade.scalar(
            f"EXPLAIN (ANALYZE, FORMAT JSON) {cohort_sql_scoring._cohort_sql_phase_7_score_shard(ctx)}",
            **shard_param_map,
            run_id="run_explain",
        )
        p7_nodes = _walk_plan_nodes(p7_plan_doc[0]["Plan"])
        measure_scans = [node for node in p7_nodes if node.get("Relation Name") == ctx["measure_table"]]
        assert len(measure_scans) == 1


async def _assert_pg18_explain_plans(db_facade: _AsyncDbFacade, schema: str, ctx: dict) -> None:
    """Assert structural PG18 EXPLAIN invariants on Phases 1, 5, and 7."""
    shard_param_map = {"year": 2024, "npi_lower": 1000000100, "npi_upper": 1000000300}
    await _assert_phase1_plan(db_facade, schema, ctx)
    await _assert_phase5_plan(db_facade, schema, ctx, shard_param_map)
    await _assert_phase7_plan(db_facade, schema, ctx, shard_param_map)


@pytest.mark.asyncio
async def test_v3_sql_pg18_explain_plan_invariants_and_session_reuse():
    """Verify two consecutive full pipeline runs on one pooled connection and PG18 EXPLAIN invariants."""
    schema = f"pq_v3_plan_{uuid4().hex[:8]}"
    raw_qpp = "raw_qpp_stage"
    stage_suffix = model_helpers._build_stage_suffix("provider-quality", "20261217091000_plan")
    classes = model_helpers._staging_classes(stage_suffix, schema)
    engine = create_async_engine(
        _database_url(),
        pool_size=1,
        max_overflow=0,
        connect_args={"statement_cache_size": 100},
    )
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    db_facade = _AsyncDbFacade(sessions)
    try:
        async with engine.begin() as conn:
            await conn.run_sync(_create_base_tables_sync, schema, classes, raw_qpp)
        async with sessions() as session, session.begin():
            await _seed_synthetic_cohort(session, schema, raw_qpp)
            await session.execute(
                text(f"UPDATE {schema}.pricing_provider_procedure_location SET drug_ind = 'N' WHERE drug_ind IS NULL")
            )
        ctx = await _run_full_v3_sql_pipeline(db_facade, classes, schema, raw_qpp)
        for table_key in (
            "feature_table",
            "peer_target_table",
            "measure_table",
            "domain_table",
            "score_table",
        ):
            await db_facade.status(f"TRUNCATE TABLE {schema}.{ctx[table_key]}")
        await _run_full_v3_sql_pipeline(db_facade, classes, schema, raw_qpp)
        await _assert_pg18_explain_plans(db_facade, schema, ctx)
    finally:
        async with engine.begin() as conn:
            await conn.execute(text(f"DROP SCHEMA IF EXISTS {schema} CASCADE"))
        await engine.dispose()
