# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Real PostgreSQL 18 integration and Alembic migration tests for provider-quality v4.1."""

from __future__ import annotations

import io
from dataclasses import dataclass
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
    CMSDoctorGroupSite,
    PricingProviderQualityFeature,
    PricingProviderQualityPeerTarget,
    PricingQppProvider,
)
from process.provider_quality_parts import (
    cohort_context,
    cohort_sql_features,
    cohort_sql_scoring,
    cohort_sql_targets,
    model_helpers,
)
from process.provider_quality_parts.scoring_math import (
    COST_BENE_MEASURE_ID_V41,
    COST_POOL_CARRYFORWARD_MAX_BENES,
    COST_POOL_PANEL_OVERLAP_WEIGHT,
    COST_QPP_MEASURE_ID_V41,
    MODEL_VERSION_V41,
    QPP_MEASURE_ID_V41,
)
from tests.test_provider_quality_math_postgres import (
    _AsyncDbFacade,
    _create_base_tables_sync,
    _exec_phase_sql,
)
from tests.test_reference_family_archive_postgres import _database_url

_V41_MIGRATION_PATH = (
    Path(__file__).resolve().parents[1]
    / "alembic/versions/20261219020000_provider_quality_v41_qpp_org_and_cost_targets.py"
)

_EXPECTED_V41_COLS_BY_TABLE: dict[str, set[str]] = {
    "pricing_qpp_provider": {"org_pac_id", "org_member_count"},
    "pricing_provider_quality_feature": {"cost_effective_bene_n"},
    "pricing_provider_quality_peer_target": {
        "peer_n_qpp_cost",
        "target_qpp_cost_iqr",
        "qpp_cost_q25_0",
        "qpp_cost_q25_1",
        "qpp_cost_q25_2",
        "qpp_cost_q50_0",
        "qpp_cost_q50_1",
        "qpp_cost_q50_2",
        "qpp_cost_q75_0",
        "qpp_cost_q75_1",
        "qpp_cost_q75_2",
    },
}


@dataclass(frozen=True)
class _LocLineSpec:
    npi: int
    year: int
    code: int
    rcode: str
    pos: str
    srvcs: float
    allow: float
    loc_key: int


def _load_v41_migration():
    spec = spec_from_file_location("pq_v41_mig_pg_test", _V41_MIGRATION_PATH)
    assert spec is not None and spec.loader is not None
    mod = module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _create_v41_base_tables(sync_conn, schema: str, classes: dict, raw_qpp: str) -> None:
    _create_base_tables_sync(sync_conn, schema, classes, raw_qpp)
    CMSDoctorGroupSite.__table__.to_metadata(CMSDoctorGroupSite.metadata.__class__(), schema=schema).create(sync_conn)


async def _insert_clinician_identity(session, schema: str, npi: int, tax: str, chk: int) -> None:
    await session.execute(text(f"INSERT INTO {schema}.npi (npi, entity_type_code) VALUES (:npi, 1)"), {"npi": npi})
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
            "VALUES (:npi, :chk, 'IL', '60601')"
        ),
        {"npi": npi, "chk": chk + 10000},
    )


async def _insert_prov_year(session, schema: str, npi: int, year: int, spec: str, benes: float, allow: float) -> None:
    srvcs = benes * 2.0
    await session.execute(
        text(
            f"INSERT INTO {schema}.pricing_provider ("
            "npi, year, provider_type, state, zip5, total_services, total_beneficiaries, total_allowed_amount, "
            "med_tot_benes, med_tot_srvcs, med_tot_allowed_amount, med_tot_standardized_amount, bene_avg_risk_score"
            ") VALUES (:npi, :yr, :spec, 'IL', '60601', :srvcs, :benes, :allow, :benes, :srvcs, :allow, :allow, 1.0)"
        ),
        {"npi": npi, "yr": year, "spec": spec, "srvcs": srvcs, "benes": benes, "allow": allow},
    )


async def _insert_loc_line(session, schema: str, line: _LocLineSpec) -> None:
    await session.execute(
        text(
            f"INSERT INTO {schema}.pricing_provider_procedure_location ("
            "npi, year, procedure_code, place_of_service, drug_ind, reported_code, state, "
            "total_services, total_beneficiary_day_services, total_allowed_amount, total_standardized_amount, location_key"
            ") VALUES (:npi, :yr, :code, :pos, 'N', :rcode, 'IL', :srvcs, :srvcs, :allow, :allow, :lk)"
        ),
        {
            "npi": line.npi,
            "yr": line.year,
            "code": line.code,
            "pos": line.pos,
            "rcode": line.rcode,
            "srvcs": line.srvcs,
            "allow": line.allow,
            "lk": line.loc_key,
        },
    )


async def _seed_one_2024_loc(session, schema: str, idx: int, npi: int, allow_24: float, lk: int) -> int:
    pos = "F" if idx % 2 == 1 else "O"
    if idx == 0:
        await _insert_loc_line(session, schema, _LocLineSpec(npi, 2024, 99214, "99214", "O", 120.0, 30000.0, lk))
        await _insert_loc_line(session, schema, _LocLineSpec(npi, 2024, 439, "G0439", "O", 80.0, 20000.0, lk + 1))
        return lk + 2
    if idx == 2:
        await _insert_loc_line(session, schema, _LocLineSpec(npi, 2024, 99214, "99214", "O", 40.0, 10000.0, lk))
        await _insert_loc_line(session, schema, _LocLineSpec(npi, 2024, 439, "G0439", "O", 160.0, 40000.0, lk + 1))
        return lk + 2
    if idx == 1:
        await _insert_loc_line(session, schema, _LocLineSpec(npi, 2024, 99232, "99232", "F", 180.0, 21600.0, lk))
        await _insert_loc_line(session, schema, _LocLineSpec(npi, 2024, 99214, "99214", "F", 20.0, 2400.0, lk + 1))
        return lk + 2
    if idx == 3:
        await _insert_loc_line(session, schema, _LocLineSpec(npi, 2024, 99232, "99232", "F", 120.0, 14400.0, lk))
        await _insert_loc_line(session, schema, _LocLineSpec(npi, 2024, 99214, "99214", "F", 80.0, 9600.0, lk + 1))
        return lk + 2
    await _insert_loc_line(session, schema, _LocLineSpec(npi, 2024, 99214, "99214", pos, 200.0, allow_24, lk))
    return lk + 1


async def _seed_one_2023_history(session, schema: str, idx: int, npi: int, allow_24: float, lk: int) -> int:
    pos = "F" if idx % 2 == 1 else "O"
    if idx == 4:
        await _insert_prov_year(session, schema, npi, 2023, "Internal Medicine", 120.0, 42000.0)
        await _insert_loc_line(session, schema, _LocLineSpec(npi, 2023, 99214, "99214", "O", 240.0, 42000.0, lk))
        return lk + 1
    if idx == 6:
        await _insert_prov_year(session, schema, npi, 2023, "Cardiology", 120.0, 90000.0)
        await _insert_loc_line(session, schema, _LocLineSpec(npi, 2023, 99214, "99214", "O", 240.0, 90000.0, lk))
        return lk + 1
    if 10 <= idx < 45:
        await _insert_prov_year(session, schema, npi, 2023, "Internal Medicine", 100.0, allow_24 * 0.95)
        await _insert_loc_line(
            session, schema, _LocLineSpec(npi, 2023, 99214, "99214", pos, 200.0, allow_24 * 0.95, lk)
        )
        return lk + 1
    return lk


async def _seed_im_taper_and_carveout(session, schema: str, raw_qpp: str) -> None:
    """Seed 75 Internal Medicine clinicians: 40 mega-org + 35 distinct orgs, pooling, carve-out, and taper."""
    lk = 1
    for idx in range(75):
        npi = 2000000100 + idx
        await _insert_clinician_identity(session, schema, npi, "207R00000X", idx + 1)
        allow_24 = 24000.0 if idx % 2 == 1 else 50000.0
        await _insert_prov_year(session, schema, npi, 2024, "Internal Medicine", 100.0, allow_24)
        lk = await _seed_one_2024_loc(session, schema, idx, npi, allow_24, lk)
        lk = await _seed_one_2023_history(session, schema, idx, npi, allow_24, lk)
        org_id = "ORG_MEGA" if idx < 40 else f"ORG_{idx:03d}"
        q_val = 95.0 if idx < 40 else (60.0 + float(idx - 40))
        c_val = 90.0 if idx < 40 else (55.0 + float(idx - 40))
        await session.execute(
            text(
                f"INSERT INTO {schema}.{raw_qpp} "
                "(npi, year, org_pac_id, source_track, quality_score, cost_score, final_score, source, chunk_id) "
                "VALUES (:npi, 2024, :org, 'group', :q, :c, :q, 'cms_qpp', 'c1')"
            ),
            {"npi": npi, "org": org_id, "q": q_val, "c": c_val},
        )


async def _seed_special_v41_cases(session, schema: str, raw_qpp: str) -> None:
    """Seed carry-forward, low-bene cross-specialty block, +Inf/NaN safety, admin-zero, and safeguard cases."""
    await session.execute(
        text(
            f"INSERT INTO {schema}.cms_doctor_group_site "
            "(row_number, npi, org_pac_id, facility_name, num_org_mem, generation_id, source_json, observed_at) "
            "VALUES (1, 2000000100, 'ORG_MEGA', 'Mega Health System', 400, 'gen_v41', '{}'::json, NOW())"
        )
    )
    # 300: 2023-only carry-forward capped at <= 25 benes
    await _insert_clinician_identity(session, schema, 2000000300, "207R00000X", 300)
    await _insert_prov_year(session, schema, 2000000300, 2023, "Internal Medicine", 150.0, 60000.0)
    await _insert_loc_line(session, schema, _LocLineSpec(2000000300, 2023, 99214, "99214", "O", 300.0, 60000.0, 9001))

    # 301: Admin zero (q=0, final=0); 302: Individual admin zero (q=0, cost=75, final=22)
    await _insert_clinician_identity(session, schema, 2000000301, "207R00000X", 301)
    await _insert_prov_year(session, schema, 2000000301, 2024, "Internal Medicine", 100.0, 50000.0)
    await _insert_loc_line(session, schema, _LocLineSpec(2000000301, 2024, 99214, "99214", "O", 200.0, 50000.0, 9002))
    await _insert_clinician_identity(session, schema, 2000000302, "207R00000X", 302)
    await _insert_clinician_identity(session, schema, 2000000303, "207R00000X", 303)
    await _insert_clinician_identity(session, schema, 2000000304, "207R00000X", 304)
    await session.execute(
        text(
            f"INSERT INTO {schema}.{raw_qpp} "
            "(npi, year, org_pac_id, source_track, quality_score, cost_score, final_score, source, chunk_id) VALUES "
            "(2000000301, 2024, 'ORG_ZERO', 'group', 0.0, NULL, 0.0, 'cms_qpp', 'c1'), "
            "(2000000302, 2024, NULL, 'individual', 0.0, 75.0, 22.0, 'cms_qpp', 'c1'), "
            "(2000000303, 2024, 'ORG_GRP_ONLY', 'group', 85.0, 92.0, 86.0, 'cms_qpp', 'c1'), "
            "(2000000304, 2024, NULL, 'individual', 85.0, 92.0, 86.0, 'cms_qpp', 'c1')"
        )
    )
    # 305: Low-bene (<11) cross-specialty switch (2023 IM -> 2024 Cardiology with 5 benes) must NOT inherit 2023 IM!
    await _insert_clinician_identity(session, schema, 2000000305, "207RC0000X", 305)
    await _insert_prov_year(session, schema, 2000000305, 2023, "Internal Medicine", 150.0, 60000.0)
    await _insert_prov_year(session, schema, 2000000305, 2024, "Cardiology", 5.0, 5000.0)
    # 306: Low-bene (<11) same-specialty (2023 IM -> 2024 IM with 5 benes) MUST carry forward 2023 (capped <= 25)!
    await _insert_clinician_identity(session, schema, 2000000306, "207R00000X", 306)
    await _insert_prov_year(session, schema, 2000000306, 2023, "Internal Medicine", 150.0, 60000.0)
    await _insert_prov_year(session, schema, 2000000306, 2024, "Internal Medicine", 5.0, 5000.0)
    # 307: +Infinity med_tot_benes in pricing_provider must be ignored without poisoning specialty moments
    await _insert_clinician_identity(session, schema, 2000000307, "207R00000X", 307)
    await _insert_prov_year(session, schema, 2000000307, 2024, "Internal Medicine", float("inf"), 50000.0)
    # 308-310: Heterogeneous single-org (ORG_HET: [10.0, 90.0, 90.0]) -> collapses duplicate 90s to 1 entry while exact LOO removes 10.0!
    for het_idx, het_score in enumerate((10.0, 90.0, 90.0)):
        het_npi = 2000000308 + het_idx
        await _insert_clinician_identity(session, schema, het_npi, "207R00000X", 308 + het_idx)
        await session.execute(
            text(
                f"INSERT INTO {schema}.{raw_qpp} "
                "(npi, year, org_pac_id, source_track, quality_score, cost_score, final_score, source, chunk_id) "
                "VALUES (:npi, 2024, 'ORG_HET', 'group', :q, 80.0, :q, 'cms_qpp', 'c1')"
            ),
            {"npi": het_npi, "q": het_score},
        )


async def _run_v41_pipeline(db_facade: _AsyncDbFacade, classes: dict, schema: str, raw_qpp: str) -> dict:
    qpp_table = classes["PricingQppProvider"].__tablename__
    await _exec_phase_sql(
        db_facade,
        cohort_sql_features._cohort_sql_deduplicate_qpp(
            schema, raw_qpp, qpp_table, include_org_cols=True, dac_group_site_exists=True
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
    ctx["reporting_years"] = (2024,)
    ctx["benchmark_modes"] = ("state", "national")
    ctx["benchmark_mode_list_sql"] = "'state', 'national'"
    ctx["benchmark_mode_values"] = "('state'::varchar), ('national'::varchar)"

    await _exec_phase_sql(db_facade, cohort_sql_features._cohort_sql_phase_1_build_features(ctx))
    await _exec_phase_sql(db_facade, cohort_sql_targets._cohort_sql_phase_4_peer_targets(ctx))
    ctx["use_npi_range_shard"] = True
    shard_params_map = {"year": 2024, "npi_lower": 2000000000, "npi_upper": 2000000500}
    await _exec_phase_sql(db_facade, cohort_sql_scoring._cohort_sql_phase_5_measure_shard(ctx), **shard_params_map)
    await _exec_phase_sql(db_facade, cohort_sql_scoring._cohort_sql_phase_6_domain_shard(ctx), **shard_params_map)
    await _exec_phase_sql(
        db_facade, cohort_sql_scoring._cohort_sql_phase_7_score_shard(ctx), **shard_params_map, run_id="run_v41_pg"
    )
    return ctx


async def _assert_v41_feature_invariants(db_facade: _AsyncDbFacade, schema: str, ctx: dict) -> dict[int, dict]:
    feature_rows = await db_facade.all_dicts(f"SELECT * FROM {schema}.{ctx['feature_table']}")
    features_by_npi = {int(row["npi"]): row for row in feature_rows}
    assert features_by_npi[2000000100]["cost_med_per_bene"] < features_by_npi[2000000108]["cost_med_per_bene"] * 0.65
    assert features_by_npi[2000000102]["cost_med_per_bene"] == pytest.approx(
        0.50 * features_by_npi[2000000108]["cost_med_per_bene"], rel=1e-5
    )
    assert features_by_npi[2000000101]["cost_med_per_bene"] < features_by_npi[2000000103]["cost_med_per_bene"]
    assert features_by_npi[2000000103]["cost_med_per_bene"] < features_by_npi[2000000105]["cost_med_per_bene"]
    expected_pooled = 100.0 + COST_POOL_PANEL_OVERLAP_WEIGHT * 120.0
    assert features_by_npi[2000000104]["cost_effective_bene_n"] == pytest.approx(expected_pooled, rel=1e-6)
    assert features_by_npi[2000000106]["cost_effective_bene_n"] == pytest.approx(100.0, rel=1e-6)
    assert features_by_npi[2000000300]["has_medicare_claims"] is True
    assert features_by_npi[2000000300]["effective_bene_n"] is None
    assert features_by_npi[2000000300]["cost_effective_bene_n"] == pytest.approx(
        COST_POOL_CARRYFORWARD_MAX_BENES, rel=1e-6
    )
    # Cross-specialty low-bene switch (305) stays at 5.0 benes; same-specialty low-bene (306) carries forward 25.0
    assert features_by_npi[2000000305]["cost_effective_bene_n"] == pytest.approx(5.0, rel=1e-6)
    assert features_by_npi[2000000306]["cost_effective_bene_n"] == pytest.approx(
        COST_POOL_CARRYFORWARD_MAX_BENES, rel=1e-6
    )
    # +Infinity provider (307) produces NULL cost_med_per_bene without poisoning peers
    assert features_by_npi[2000000307]["cost_med_per_bene"] is None
    return features_by_npi


async def _assert_v41_qpp_and_safeguards(db_facade: _AsyncDbFacade, schema: str, ctx: dict) -> dict[int, dict]:
    qpp_rows = await db_facade.all_dicts(f"SELECT * FROM {schema}.{ctx['qpp_table']}")
    qpp_by_npi = {int(qpp_row["npi"]): qpp_row for qpp_row in qpp_rows}
    assert qpp_by_npi[2000000100]["org_pac_id"] == "ORG_MEGA"
    assert qpp_by_npi[2000000100]["org_member_count"] == 400
    assert qpp_by_npi[2000000301]["quality_score"] is None
    assert qpp_by_npi[2000000302]["quality_score"] is None
    assert qpp_by_npi[2000000302]["cost_score"] == pytest.approx(75.0)

    pt_state = (
        await db_facade.all_dicts(
            f"SELECT * FROM {schema}.{ctx['peer_target_table']} "
            "WHERE benchmark_mode = 'state' AND cohort_level = 'L1' AND specialty_key = 'internal medicine'"
        )
    )[0]
    # ORG_HET ([10.0, 90.0, 90.0]) contributes 2 distinct quality units (10.0 & 90.0) + 1 cost unit (80.0) -> 40 & 40!
    assert pt_state["peer_n_effectiveness"] == 40
    assert pt_state["peer_n_qpp_cost"] == 40
    assert 74.0 <= pt_state["target_effectiveness"] <= 82.0
    het_low_row = (
        await db_facade.all_dicts(
            f"SELECT target FROM {schema}.{ctx['measure_table']} "
            "WHERE npi = 2000000308 AND benchmark_mode = 'state' AND measure_id = :mid",
            mid=QPP_MEASURE_ID_V41,
        )
    )[0]
    het_high_row = (
        await db_facade.all_dicts(
            f"SELECT target FROM {schema}.{ctx['measure_table']} "
            "WHERE npi = 2000000309 AND benchmark_mode = 'state' AND measure_id = :mid",
            mid=QPP_MEASURE_ID_V41,
        )
    )[0]
    # Exact brute-force LOO medians over the 40 distinct org-score votes:
    # [10.0, 60.0..94.0 (35), 85.0 (303), 85.0 (304), 90.0 (ORG_HET), 95.0 (ORG_MEGA)]
    distinct_votes = sorted([10.0, 90.0, 95.0, 85.0, 85.0, *(60.0 + float(idx) for idx in range(35))])
    remaining_low_list = list(distinct_votes)
    remaining_low_list.remove(10.0)
    remaining_high_list = list(distinct_votes)
    remaining_high_list.remove(90.0)
    assert het_low_row["target"] == pytest.approx(remaining_low_list[len(remaining_low_list) // 2], abs=1e-9)
    assert het_high_row["target"] == pytest.approx(remaining_high_list[len(remaining_high_list) // 2], abs=1e-9)
    assert het_low_row["target"] > het_high_row["target"]

    measures_by_npi: dict[int, set[str]] = {}
    for meas_row in await db_facade.all_dicts(
        f"SELECT npi, measure_id FROM {schema}.{ctx['measure_table']} WHERE benchmark_mode = 'state'"
    ):
        measures_by_npi.setdefault(int(meas_row["npi"]), set()).add(meas_row["measure_id"])

    assert COST_QPP_MEASURE_ID_V41 not in measures_by_npi.get(2000000303, set())
    assert QPP_MEASURE_ID_V41 in measures_by_npi.get(2000000303, set())
    assert COST_QPP_MEASURE_ID_V41 in measures_by_npi.get(2000000304, set())
    assert QPP_MEASURE_ID_V41 in measures_by_npi.get(2000000304, set())
    assert COST_BENE_MEASURE_ID_V41 in measures_by_npi.get(2000000100, set())
    assert COST_QPP_MEASURE_ID_V41 in measures_by_npi.get(2000000100, set())
    assert QPP_MEASURE_ID_V41 not in measures_by_npi.get(2000000301, set())
    assert QPP_MEASURE_ID_V41 not in measures_by_npi.get(2000000302, set())
    return qpp_by_npi


def _assert_v41_live_parity(
    features_by_npi: dict[int, dict],
    qpp_by_npi: dict[int, dict],
    peer_rows: list[dict],
    sql_scores: list[dict],
) -> None:
    checked = 0
    for score in sql_scores:
        if score["score_method"] == "unavailable":
            continue
        npi = int(score["npi"])
        feat = features_by_npi[npi]
        qpp = qpp_by_npi.get(npi)
        observed_map = {
            **feat,
            "state_key": feat["state"],
            "feature_specialty_key": feat["specialty_key"],
            "feature_taxonomy_code": feat["taxonomy_code"].upper(),
            "has_v3_feature_row": True,
            "qpp_quality_score": qpp["quality_score"] if qpp else None,
            "qpp_cost_score": qpp["cost_score"] if qpp else None,
            "qpp_final_score": qpp["final_score"] if qpp else None,
            "qpp_attribution_type": qpp["attribution_type"] if qpp else None,
            "qpp_quality_spread": qpp["quality_score_spread"] if qpp else 0.0,
            "qpp_reporting_row_count": qpp["reporting_row_count"] if qpp else None,
            "qpp_org_pac_id": qpp["org_pac_id"] if qpp else None,
            "qpp_org_member_count": qpp["org_member_count"] if qpp else None,
        }
        cands = pricing_module._collect_peer_target_candidates(
            peer_rows,
            benchmark_mode=score["benchmark_mode"],
            state_key=feat["state"],
            zip5=feat["zip5"],
            specialty_key=feat["specialty_key"],
            taxonomy_code=feat["taxonomy_code"].upper(),
            requested_procedure_codes=set(),
            provider_class=feat["provider_class"],
        )
        live = score_live_candidates_v3(
            LiveScoreRequest(
                benchmark_mode=score["benchmark_mode"],
                observed_by_field=observed_map,
                candidates=cands,
                specialty_key=feat["specialty_key"],
                taxonomy_code=feat["taxonomy_code"].upper(),
                procedure_match_threshold=0.8,
                build_candidate_context=lambda *_args: {"cohort_context": {}},
                build_mode_payload=lambda s_map, doms, cohort_context=None: {**s_map, "domains": doms},
                model_version=MODEL_VERSION_V41,
            )
        )
        assert live["model_version"] == MODEL_VERSION_V41
        assert live["risk_ratio_point"] == pytest.approx(score["risk_ratio_point"], abs=1e-6)
        assert live["score_0_100"] == pytest.approx(score["score_0_100"], abs=0.01)
        assert live["confidence_0_100"] == pytest.approx(score["confidence_0_100"], abs=0.01)
        assert live["tier"] == score["tier"]
        checked += 1
    assert checked == 84


@pytest.mark.asyncio
async def test_v41_pipeline_features_org_dedup_and_parity():
    """Verify v4.1 pooling, carve-out, inpatient taper, org-dedup LOO, safeguards, and SQL<->Python parity."""
    schema = f"pq_v41_full_{uuid4().hex[:8]}"
    raw_qpp = f"raw_qpp_{uuid4().hex[:6]}"
    engine = create_async_engine(_database_url())
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    classes = model_helpers._staging_classes(
        model_helpers._build_stage_suffix("provider-quality", "20261219_v41"), schema
    )
    db_facade = _AsyncDbFacade(sessions)
    try:
        async with engine.begin() as conn:
            await conn.run_sync(_create_v41_base_tables, schema, classes, raw_qpp)
        async with sessions() as session, session.begin():
            await session.execute(
                text(
                    f"INSERT INTO {schema}.nucc_taxonomy (code, classification) VALUES "
                    "('207R00000X', 'Internal Medicine'), ('207RC0000X', 'Cardiology')"
                )
            )
            await session.execute(
                text(
                    f"INSERT INTO {schema}.geo_zip_lookup (zip_code, city, state, latitude, longitude) "
                    "VALUES ('60601', 'Chicago', 'IL', 41.885, -87.622)"
                )
            )
            await _seed_im_taper_and_carveout(session, schema, raw_qpp)
            await _seed_special_v41_cases(session, schema, raw_qpp)

        ctx = await _run_v41_pipeline(db_facade, classes, schema, raw_qpp)
        features_by_npi = await _assert_v41_feature_invariants(db_facade, schema, ctx)
        qpp_by_npi = await _assert_v41_qpp_and_safeguards(db_facade, schema, ctx)
        peer_rows = await db_facade.all_dicts(f"SELECT * FROM {schema}.{ctx['peer_target_table']}")
        sql_scores = await db_facade.all_dicts(f"SELECT * FROM {schema}.{ctx['score_table']}")
        _assert_v41_live_parity(features_by_npi, qpp_by_npi, peer_rows, sql_scores)
    finally:
        async with engine.begin() as cleanup_conn:
            await cleanup_conn.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
        await engine.dispose()


async def _table_column_nullability(conn, schema: str, table_name: str) -> dict[str, str]:
    result = await conn.execute(
        text(
            "SELECT column_name, is_nullable FROM information_schema.columns "
            "WHERE table_schema = :s AND table_name = :t"
        ),
        {"s": schema, "t": table_name},
    )
    return {str(col_name): str(nullable) for col_name, nullable in result.all()}


@pytest.mark.asyncio
async def test_v41_alembic_migration_upgrade_and_downgrade(monkeypatch):
    """Verify v4.1 Alembic migration adds all 14 nullable columns idempotently and downgrades cleanly."""
    from alembic.migration import MigrationContext
    from alembic.operations import Operations

    schema = f"pq_v41_mig_{uuid4().hex[:8]}"
    mig_mod = _load_v41_migration()
    engine = create_async_engine(_database_url())
    try:
        async with engine.begin() as conn:
            await conn.execute(text(f'CREATE SCHEMA "{schema}"'))
            await conn.run_sync(
                lambda sc: tuple(
                    cls.__table__.to_metadata(cls.metadata.__class__(), schema=schema).create(sc)
                    for cls in (PricingQppProvider, PricingProviderQualityFeature, PricingProviderQualityPeerTarget)
                )
            )
            for tbl, col_set in _EXPECTED_V41_COLS_BY_TABLE.items():
                for col in col_set:
                    await conn.execute(text(f'ALTER TABLE "{schema}"."{tbl}" DROP COLUMN "{col}"'))

        def _run_mig(sync_conn, action: str) -> None:
            monkeypatch.setenv("HLTHPRT_DB_SCHEMA", schema)
            monkeypatch.delenv("DB_SCHEMA", raising=False)
            ctx = MigrationContext.configure(connection=sync_conn, opts={"output_buffer": io.StringIO()})
            mig_mod.op = Operations(ctx)
            getattr(mig_mod, action)()

        async with engine.connect() as conn:
            ac = await conn.execution_options(isolation_level="AUTOCOMMIT")
            await ac.run_sync(_run_mig, "upgrade")
            await ac.run_sync(_run_mig, "upgrade")

        async with engine.begin() as conn:
            for tbl, col_set in _EXPECTED_V41_COLS_BY_TABLE.items():
                nullability_by_col = await _table_column_nullability(conn, schema, tbl)
                assert col_set.issubset(nullability_by_col.keys())
                assert all(nullability_by_col[col] == "YES" for col in col_set)

        async with engine.connect() as conn:
            ac = await conn.execution_options(isolation_level="AUTOCOMMIT")
            await ac.run_sync(_run_mig, "downgrade")

        async with engine.begin() as conn:
            for tbl, col_set in _EXPECTED_V41_COLS_BY_TABLE.items():
                assert col_set.isdisjoint((await _table_column_nullability(conn, schema, tbl)).keys())
    finally:
        async with engine.begin() as cleanup_conn:
            await cleanup_conn.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
        await engine.dispose()
