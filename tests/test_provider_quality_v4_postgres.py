# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Real PostgreSQL 18 golden 1,000-NPI Python<->SQL parity and atomic version-switch tests for v4.0."""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Any
from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from api.endpoint import pricing as pricing_module
from api.provider_quality_scoring import LiveScoreRequest, score_live_candidates_v3
from api.provider_quality_split import (
    SplitEnrichmentContext,
    enrich_materialized_score_modes,
    load_materialized_quality_domains,
    resolve_active_quality_model_version,
)
from db.models import (
    PricingProviderQualityMeasure,
    PricingProviderQualityScore,
    PricingQualityRun,
)
from process.provider_quality_parts import (
    cohort_context,
    cohort_sql_features,
    cohort_sql_scoring,
    cohort_sql_targets,
    model_helpers,
)
from process.provider_quality_parts.scoring_math import (
    COST_BENE_MEASURE_ID_V50,
    COST_BENE_SD_CEIL,
    COST_BENE_SD_FLOOR,
    COST_SCALE_LOG_PER_SD,
    FACILITY_NET_EXP_MAX_V41,
    FACILITY_NET_EXP_MIN_V41,
    MODEL_VERSION_V3,
    MODEL_VERSION_V4,
    MODEL_VERSION_V41,
    MODEL_VERSION_V50,
    QPP_MEASURE_ID_V50,
)
from process.provider_quality_parts.split_scoring import (
    MEDICARE_COST_BENCHMARK_METHOD_V4,
    SPLIT_MODEL_VERSION_V50,
)
from tests.test_provider_quality_math_postgres import (
    _AsyncDbFacade,
    _create_base_tables_sync,
    _exec_phase_sql,
)
from tests.test_reference_family_archive_postgres import _database_url


@dataclass(frozen=True)
class _SyntheticProviderSpec:
    """Parameters describing one deterministic synthetic provider in the 1,000-NPI test cohort."""

    npi: int
    entity_type: int
    tax_code: str
    spec_name: str
    benes: float | None
    srvcs_per_bene: float
    unit_price: float
    fac_share: float | None
    qpp_val: float | None
    qpp_track: str = "group"
    proc_code: int = 99214


class _CohortRowBuilder:
    """Deterministic accumulator for bulk-inserting synthetic 1,000-NPI tables."""

    def __init__(self) -> None:
        self.npi_rows: list[dict[str, Any]] = []
        self.tax_rows: list[dict[str, Any]] = []
        self.prov_rows: list[dict[str, Any]] = []
        self.loc_rows: list[dict[str, Any]] = []
        self.qpp_rows: list[dict[str, Any]] = []
        self._loc_key = 1

    def add(self, spec: _SyntheticProviderSpec) -> None:
        """Append one synthetic provider across NPI, taxonomy, claims, POS, and QPP buffers."""
        self.npi_rows.append({"npi": spec.npi, "entity_type_code": spec.entity_type})
        self.tax_rows.append({"npi": spec.npi, "chk": spec.npi - 1000000000, "tax": spec.tax_code})
        if spec.benes is not None:
            srvcs = spec.benes * spec.srvcs_per_bene
            allow = srvcs * spec.unit_price
            self.prov_rows.append(
                {"npi": spec.npi, "ptype": spec.spec_name, "srvcs": srvcs, "benes": spec.benes, "allow": allow}
            )
            self._append_pos_rows(spec, srvcs)
        if spec.qpp_val is not None:
            self.qpp_rows.append({"npi": spec.npi, "track": spec.qpp_track, "q": spec.qpp_val})

    def _append_pos_rows(self, spec: _SyntheticProviderSpec, srvcs: float) -> None:
        if spec.fac_share is None:
            return
        for pos, share in (("F", spec.fac_share), ("O", 1.0 - spec.fac_share)):
            part_srvcs = srvcs * share
            if part_srvcs > 0.0:
                self.loc_rows.append(
                    {
                        "npi": spec.npi,
                        "pcode": spec.proc_code,
                        "pos": pos,
                        "rcode": str(spec.proc_code),
                        "srvcs": part_srvcs,
                        "allow": part_srvcs * spec.unit_price,
                        "lk": self._loc_key,
                    }
                )
                self._loc_key += 1


def _populate_primary_regimes(builder: _CohortRowBuilder) -> None:
    """Populate Regimes A-D (680 clinicians covering site-of-care proxy, gating, and SD floor/ceil)."""
    for idx in range(260):
        is_fac = idx % 2 == 1
        spread = math.exp(-0.55 + 1.10 * ((idx % 20) / 19.0))
        builder.add(
            _SyntheticProviderSpec(
                npi=1000001000 + idx,
                entity_type=1,
                tax_code="207RC0000X",
                spec_name="Cardiology",
                benes=450.0 if idx < 5 else 150.0,
                srvcs_per_bene=7.0 if idx == 0 else (5.5 if idx < 5 else (1.8 + 0.08 * (idx % 7))),
                unit_price=(95.0 if is_fac else 320.0) * spread,
                fac_share=1.0 if is_fac else 0.0,
                qpp_val=96.0 if idx < 5 else (68.0 + (idx % 28)),
            )
        )
    for idx in range(140):
        builder.add(
            _SyntheticProviderSpec(
                npi=1000001260 + idx,
                entity_type=1,
                tax_code="207RC0200X",
                spec_name="Critical Care",
                benes=140.0,
                srvcs_per_bene=2.0,
                unit_price=240.0 * math.exp(-0.35 + 0.70 * ((idx % 14) / 13.0)),
                fac_share=0.80 if idx < 14 else 0.98,
                qpp_val=72.0 + (idx % 22),
            )
        )
        builder.add(
            _SyntheticProviderSpec(
                npi=1000001400 + idx,
                entity_type=1,
                tax_code="207N00000X",
                spec_name="Dermatology",
                benes=200.0,
                srvcs_per_bene=1.5,
                unit_price=160.0 * math.exp(-0.08 + 0.16 * ((idx % 10) / 9.0)),
                fac_share=0.20 if idx < 10 else 0.0,
                qpp_val=75.0 + (idx % 20),
            )
        )
        builder.add(
            _SyntheticProviderSpec(
                npi=1000001540 + idx,
                entity_type=1,
                tax_code="207RX0202X",
                spec_name="Medical Oncology",
                benes=160.0,
                srvcs_per_bene=2.4,
                unit_price=300.0 * math.exp(-1.60 + 3.20 * ((idx % 14) / 13.0)),
                fac_share=0.0,
                qpp_val=70.0 + (idx % 25),
            )
        )


def _populate_np_im_regimes(builder: _CohortRowBuilder) -> None:
    """Populate Regime E (120 NP at 85% MPFS fee + 120 Internal Medicine at 100% MPFS fee)."""
    for idx in range(120):
        spread = math.exp(-0.30 + 0.60 * ((idx % 12) / 11.0))
        builder.add(
            _SyntheticProviderSpec(
                1000001680 + idx,
                1,
                "363L00000X",
                "Nurse Practitioner",
                130.0,
                2.0,
                85.0 * spread,
                0.0,
                74.0 + (idx % 20),
            )
        )
        builder.add(
            _SyntheticProviderSpec(
                1000001800 + idx,
                1,
                "207R00000X",
                "Internal Medicine",
                130.0,
                2.0,
                100.0 * spread,
                0.0,
                74.0 + (idx % 20),
            )
        )


def _populate_edge_regimes(builder: _CohortRowBuilder) -> None:
    """Populate Regime F (40 organizations, 15 claims-only, 15 QPP-only, 10 small-specialty clinicians)."""
    for idx in range(40):
        is_fac = idx % 2 == 1
        builder.add(
            _SyntheticProviderSpec(
                1000001920 + idx,
                2,
                "261QA1903X",
                "Ambulatory Surgical Center",
                180.0,
                1.5,
                400.0 if is_fac else 500.0,
                1.0 if is_fac else 0.0,
                None,
            )
        )
    for idx in range(15):
        builder.add(
            _SyntheticProviderSpec(1000001960 + idx, 1, "207RC0000X", "Cardiology", 180.0, 2.0, 280.0, 0.0, None)
        )
        builder.add(
            _SyntheticProviderSpec(
                1000001975 + idx, 1, "207R00000X", "Internal Medicine", None, 0.0, 0.0, None, 82.0 + (idx % 12)
            )
        )
    for idx in range(10):
        is_fac = idx % 2 == 1
        builder.add(
            _SyntheticProviderSpec(
                1000001990 + idx,
                1,
                "207RP1001X",
                "Pulmonary Disease",
                120.0,
                2.0,
                150.0 if is_fac else 300.0,
                1.0 if is_fac else 0.0,
                80.0,
            )
        )


def _build_1000_npi_cohort() -> _CohortRowBuilder:
    """Build all 1,000 synthetic providers deterministically."""
    builder = _CohortRowBuilder()
    _populate_primary_regimes(builder)
    _populate_np_im_regimes(builder)
    _populate_edge_regimes(builder)
    assert len(builder.npi_rows) == 1000
    return builder


async def _seed_1000_npi_cohort(session, schema: str, raw_qpp: str) -> None:
    """Bulk-insert 1,000 synthetic NPIs and lookup metadata into PostgreSQL."""
    await session.execute(
        text(
            f"INSERT INTO {schema}.nucc_taxonomy (code, classification) VALUES "
            "('207RC0000X', 'Cardiology'), ('207RC0200X', 'Critical Care'), "
            "('207N00000X', 'Dermatology'), ('207RX0202X', 'Medical Oncology'), "
            "('363L00000X', 'Nurse Practitioner'), ('207R00000X', 'Internal Medicine'), "
            "('261QA1903X', 'Ambulatory Surgical Center'), ('207RP1001X', 'Pulmonary Disease')"
        )
    )
    await session.execute(
        text(
            f"INSERT INTO {schema}.geo_zip_lookup (zip_code, city, state, latitude, longitude) "
            "VALUES ('60601', 'Chicago', 'IL', 41.885, -87.622)"
        )
    )
    cohort = _build_1000_npi_cohort()
    await session.execute(
        text(f"INSERT INTO {schema}.npi (npi, entity_type_code) VALUES (:npi, :entity_type_code)"), cohort.npi_rows
    )
    await session.execute(
        text(
            f"INSERT INTO {schema}.npi_taxonomy "
            "(npi, checksum, healthcare_provider_taxonomy_code, healthcare_provider_primary_taxonomy_switch) "
            "VALUES (:npi, :chk, :tax, 'Y')"
        ),
        cohort.tax_rows,
    )
    await session.execute(
        text(
            f"INSERT INTO {schema}.pricing_provider ("
            "npi, year, provider_type, state, zip5, total_services, total_beneficiaries, total_allowed_amount, "
            "med_tot_benes, med_tot_srvcs, med_tot_allowed_amount, med_tot_standardized_amount, bene_avg_risk_score"
            ") VALUES (:npi, 2024, :ptype, 'IL', '60601', :srvcs, :benes, :allow, "
            ":benes, :srvcs, :allow, :allow, 1.0)"
        ),
        cohort.prov_rows,
    )
    await session.execute(
        text(
            f"INSERT INTO {schema}.pricing_provider_procedure_location ("
            "npi, year, procedure_code, place_of_service, drug_ind, reported_code, state, "
            "total_services, total_beneficiary_day_services, total_allowed_amount, total_standardized_amount, location_key"
            ") VALUES (:npi, 2024, :pcode, :pos, 'N', :rcode, 'IL', :srvcs, :srvcs, :allow, :allow, :lk)"
        ),
        cohort.loc_rows,
    )
    await session.execute(
        text(
            f"INSERT INTO {schema}.{raw_qpp} "
            "(npi, year, org_pac_id, source_track, quality_score, cost_score, final_score, source, chunk_id) "
            "VALUES (:npi, 2024, 'ORG1', :track, :q, 80.0, :q, 'cms_qpp', 'c1')"
        ),
        cohort.qpp_rows,
    )


async def _run_v4_sql_pipeline(db_facade: _AsyncDbFacade, classes: dict, schema: str, raw_qpp: str) -> dict:
    """Execute Phases 0, 1, 4, 5, 6, 7 and precomputed estimates on the 1,000-NPI schema."""
    await _exec_phase_sql(
        db_facade,
        cohort_sql_features._cohort_sql_deduplicate_qpp(schema, raw_qpp, classes["PricingQppProvider"].__tablename__),
    )

    async def _is_present(schema_name: str, table_name: str) -> bool:
        return bool(
            await db_facade.scalar(
                "SELECT 1 FROM information_schema.tables WHERE table_schema = :s AND table_name = :t",
                s=schema_name,
                t=table_name,
            )
        )

    async def _fetch_columns(schema_name: str, table_name: str) -> set[str]:
        col_rows = await db_facade.all_dicts(
            "SELECT column_name FROM information_schema.columns WHERE table_schema = :s AND table_name = :t",
            s=schema_name,
            t=table_name,
        )
        return {entry["column_name"] for entry in col_rows}

    ctx = await cohort_context._build_cohort_materialization_context(
        classes, schema, table_exists=_is_present, table_columns=_fetch_columns
    )
    ctx["reporting_years"] = (2024,)
    ctx["benchmark_modes"] = ("zip", "state", "national")
    ctx["benchmark_mode_list_sql"] = "'zip', 'state', 'national'"
    ctx["benchmark_mode_values"] = "('zip'::varchar), ('state'::varchar), ('national'::varchar)"

    await _exec_phase_sql(db_facade, cohort_sql_features._cohort_sql_phase_1_build_features(ctx))
    await _exec_phase_sql(db_facade, cohort_sql_targets._cohort_sql_phase_4_peer_targets(ctx))
    ctx["use_npi_range_shard"] = True
    shard_param_map = {"year": 2024, "npi_lower": 1000001000, "npi_upper": 1000002000}
    await _exec_phase_sql(db_facade, cohort_sql_scoring._cohort_sql_phase_5_measure_shard(ctx), **shard_param_map)
    await _exec_phase_sql(db_facade, cohort_sql_scoring._cohort_sql_phase_6_domain_shard(ctx), **shard_param_map)
    await _exec_phase_sql(
        db_facade, cohort_sql_scoring._cohort_sql_phase_7_score_shard(ctx), **shard_param_map, run_id="run_v4_golden"
    )
    est_sql = cohort_sql_targets._precompute_peer_estimates_sql(ctx)
    assert est_sql
    await _exec_phase_sql(db_facade, est_sql)
    return ctx


async def _verify_v4_measure_hygiene(db_facade: _AsyncDbFacade, schema: str, ctx: dict) -> None:
    """Assert active v4.1 measure IDs and specialty-stratified cost_proc_oe for NP vs IM."""
    measure_pairs = {
        (row["measure_id"], row["source"])
        for row in await db_facade.all_dicts(f"SELECT DISTINCT measure_id, source FROM {schema}.{ctx['measure_table']}")
    }
    assert (COST_BENE_MEASURE_ID_V50, "claims_pricing_v50") in measure_pairs
    assert (QPP_MEASURE_ID_V50, "cms_qpp_v50") in measure_pairs
    assert all(
        mid not in {"cost_proc_oe_v3", "cost_allowed_per_day_v3", "qpp_quality_score_v3"} for mid, _ in measure_pairs
    )
    np_oe = await db_facade.scalar(
        f"SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY cost_proc_oe) "
        f"FROM {schema}.{ctx['feature_table']} WHERE specialty_key = 'nurse practitioner'"
    )
    im_oe = await db_facade.scalar(
        f"SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY cost_proc_oe) "
        f"FROM {schema}.{ctx['feature_table']} WHERE specialty_key = 'internal medicine' AND cost_proc_oe IS NOT NULL"
    )
    assert np_oe == pytest.approx(1.0, abs=0.05) and im_oe == pytest.approx(1.0, abs=0.05)


async def _verify_v4_site_bounds(db_facade: _AsyncDbFacade, schema: str, ctx: dict) -> None:
    """Assert site-of-care proxy gating/clamping and SD floor (0.25) / ceiling (0.90) enforcement."""
    card_rows = await db_facade.all_dicts(
        f"SELECT f.npi, f.cost_med_per_bene / (p.med_tot_standardized_amount / p.med_tot_benes) AS adj_ratio "
        f"FROM {schema}.{ctx['feature_table']} f JOIN {schema}.pricing_provider p ON p.npi = f.npi AND p.year = f.year "
        f"WHERE f.npi IN (1000001020, 1000001021) ORDER BY f.npi"
    )
    assert card_rows[0]["adj_ratio"] == pytest.approx(math.exp(1.55 * (0.0 - 130.0 / 275.0)), rel=1e-6)
    assert card_rows[1]["adj_ratio"] == pytest.approx(math.exp(FACILITY_NET_EXP_MAX_V41), rel=1e-6)
    assert card_rows[1]["adj_ratio"] > card_rows[0]["adj_ratio"]

    card_ratio_rows = await db_facade.all_dicts(
        f"SELECT f.cost_med_per_bene / (p.med_tot_standardized_amount / p.med_tot_benes) AS adj_ratio "
        f"FROM {schema}.{ctx['feature_table']} f JOIN {schema}.pricing_provider p ON p.npi = f.npi AND p.year = f.year "
        f"WHERE f.specialty_key = 'cardiology' AND f.facility_service_share IS NOT NULL"
    )
    assert all(
        math.exp(FACILITY_NET_EXP_MIN_V41) - 1e-6 <= entry["adj_ratio"] <= math.exp(FACILITY_NET_EXP_MAX_V41) + 1e-6
        for entry in card_ratio_rows
    )

    for gated_spec in ("critical care", "dermatology"):
        gated_rows = await db_facade.all_dicts(
            f"SELECT f.cost_med_per_bene / (p.med_tot_standardized_amount / p.med_tot_benes) AS adj_ratio "
            f"FROM {schema}.{ctx['feature_table']} f "
            f"JOIN {schema}.pricing_provider p ON p.npi = f.npi AND p.year = f.year "
            f"WHERE f.specialty_key = :spec AND f.facility_service_share IS NOT NULL",
            spec=gated_spec,
        )
        assert gated_rows and all(abs(entry["adj_ratio"] - 1.0) < 0.03 for entry in gated_rows)

    org_means = await db_facade.all_dicts(
        f"SELECT facility_service_share, AVG(cost_med_per_bene) AS avg_cost "
        f"FROM {schema}.{ctx['feature_table']} WHERE specialty_key = 'ambulatory surgical center' "
        f"GROUP BY facility_service_share ORDER BY facility_service_share"
    )
    assert len(org_means) == 2 and org_means[0]["avg_cost"] == pytest.approx(org_means[1]["avg_cost"], rel=1e-4)

    pulm_rows = await db_facade.all_dicts(
        f"SELECT cost_med_per_bene FROM {schema}.{ctx['feature_table']} "
        f"WHERE specialty_key = 'pulmonary disease' ORDER BY npi"
    )
    assert pulm_rows[0]["cost_med_per_bene"] == pytest.approx(600.0, rel=1e-6)
    assert pulm_rows[1]["cost_med_per_bene"] == pytest.approx(300.0, rel=1e-6)


async def _verify_v4_sd_bounds(db_facade: _AsyncDbFacade, schema: str, ctx: dict) -> None:
    """Assert winsorized peer-SD floor (0.25) and ceiling (0.90) enforcement in Phase 5 measures."""
    for npi_val, expected_sd in ((1000001400, COST_BENE_SD_FLOOR), (1000001540, COST_BENE_SD_CEIL)):
        measure_row = (
            await db_facade.all_dicts(
                f"SELECT m.observed, m.target, m.log_risk_ratio, m.shrinkage_reliability, pt.cost_p01, pt.cost_p99 "
                f"FROM {schema}.{ctx['measure_table']} m "
                f"JOIN {schema}.{ctx['peer_target_table']} pt "
                "  ON pt.year = m.year AND pt.benchmark_mode = m.benchmark_mode "
                " AND pt.geography_scope = m.cohort_geography_scope AND pt.geography_value = m.cohort_geography_value "
                " AND pt.cohort_level = m.cohort_level AND pt.specialty_key = m.cohort_specialty_key "
                " AND pt.taxonomy_code = m.cohort_taxonomy_code AND pt.procedure_bucket = m.cohort_procedure_bucket "
                f"WHERE m.npi = :npi AND m.benchmark_mode = 'state' AND m.domain = 'cost'",
                npi=npi_val,
            )
        )[0]
        w_log = max(measure_row["cost_p01"], min(measure_row["cost_p99"], math.log(measure_row["observed"])))
        raw_expected = (w_log - math.log(measure_row["target"])) / expected_sd * COST_SCALE_LOG_PER_SD
        assert measure_row["log_risk_ratio"] == pytest.approx(
            measure_row["shrinkage_reliability"] * raw_expected, abs=1e-6
        )


def _assert_one_row_parity(
    sql_score: dict[str, Any],
    live_doc: dict[str, Any],
    sql_domains_by_key: dict[tuple[int, str, str], dict[str, Any]],
) -> None:
    """Assert SQL vs live Python parity for one scored provider-mode row."""
    npi = int(sql_score["npi"])
    mode = sql_score["benchmark_mode"]
    for dom_name in ("cost", "appropriateness", "effectiveness"):
        sql_dom = sql_domains_by_key.get((npi, mode, dom_name))
        live_dom = live_doc["domains"][dom_name]
        if sql_dom is None:
            assert live_dom["risk_ratio_point"] is None
        else:
            assert live_dom["risk_ratio_point"] == pytest.approx(sql_dom["risk_ratio"], abs=1e-9)
            assert live_dom["score_0_100"] == pytest.approx(sql_dom["score_0_100"], abs=0.01)
    assert sql_score["model_version"] == MODEL_VERSION_V50 and live_doc["model_version"] == MODEL_VERSION_V50
    assert live_doc["risk_ratio_point"] == pytest.approx(sql_score["risk_ratio_point"], abs=1e-9)
    assert live_doc["score_0_100"] == pytest.approx(sql_score["score_0_100"], abs=0.01)
    assert live_doc["confidence_0_100"] == pytest.approx(sql_score["confidence_0_100"], abs=0.01)
    assert live_doc["data_coverage_0_100"] == pytest.approx(sql_score["data_coverage_0_100"], abs=0.01)
    assert live_doc["tier"] == sql_score["tier"]
    assert live_doc["borderline_status"] is bool(sql_score["borderline_status"])
    assert live_doc["estimated_cost_level"] == sql_score["estimated_cost_level"]


def _build_live_observed_map(feat: dict[str, Any], qpp: dict[str, Any] | None) -> dict[str, Any]:
    """Assemble live scoring observed dict from materialized feature and QPP rows."""
    return {
        **feat,
        "state_key": feat["state"],
        "feature_specialty_key": feat["specialty_key"],
        "feature_taxonomy_code": feat["taxonomy_code"].upper(),
        "has_v3_feature_row": True,
        "total_rx_claims": 0.0,
        "qpp_quality_score": qpp["quality_score"] if qpp else None,
        "qpp_cost_score": qpp.get("cost_score") if qpp else None,
        "qpp_final_score": qpp["final_score"] if qpp else None,
        "qpp_attribution_type": qpp["attribution_type"] if qpp else None,
        "qpp_quality_spread": qpp["quality_score_spread"] if qpp else 0.0,
        "qpp_reporting_row_count": qpp["reporting_row_count"] if qpp else None,
        "qpp_org_pac_id": qpp.get("org_pac_id") if qpp else None,
        "qpp_org_member_count": qpp.get("org_member_count") if qpp else None,
    }


def _verify_live_python_parity(
    features_by_npi: dict[int, dict[str, Any]],
    qpp_by_npi: dict[int, dict[str, Any]],
    peer_rows: list[dict[str, Any]],
    sql_scores: list[dict[str, Any]],
    sql_domains_by_key: dict[tuple[int, str, str], dict[str, Any]],
) -> None:
    """Assert 1,000-NPI SQL vs live Python parity across all scored state/national rows."""
    candidates_by_key: dict[tuple[str, str | None, str | None, str, str, str], list[dict[str, Any]]] = {}
    checked = 0
    for sql_score in sql_scores:
        if sql_score["score_method"] == "unavailable":
            continue
        npi, mode = int(sql_score["npi"]), sql_score["benchmark_mode"]
        feat = features_by_npi[npi]
        tax_upper = feat["taxonomy_code"].upper()
        cache_key = (mode, feat["state"], feat["zip5"], feat["specialty_key"], tax_upper, feat["provider_class"])
        if cache_key not in candidates_by_key:
            candidates_by_key[cache_key] = pricing_module._collect_peer_target_candidates(
                peer_rows,
                benchmark_mode=mode,
                state_key=feat["state"],
                zip5=feat["zip5"],
                specialty_key=feat["specialty_key"],
                taxonomy_code=tax_upper,
                requested_procedure_codes=set(),
                provider_class=feat["provider_class"],
            )
        live_doc = score_live_candidates_v3(
            LiveScoreRequest(
                benchmark_mode=mode,
                observed_by_field=_build_live_observed_map(feat, qpp_by_npi.get(npi)),
                candidates=candidates_by_key[cache_key],
                specialty_key=feat["specialty_key"],
                taxonomy_code=tax_upper,
                procedure_match_threshold=0.8,
                build_candidate_context=lambda *_args: {"cohort_context": {}},
                build_mode_payload=lambda s_map, doms, cohort_context=None: {**s_map, "domains": doms},
                model_version=MODEL_VERSION_V50,
            )
        )
        _assert_one_row_parity(sql_score, live_doc, sql_domains_by_key)
        checked += 1
    assert checked >= 1900


async def _enrich_one_mode(
    session,
    npi: int,
    split_ctx: SplitEnrichmentContext,
) -> dict[str, Any]:
    """Load materialized domains for one NPI and enrich state mode under v4.1."""
    _, raw_doms = await load_materialized_quality_domains(session, npi=npi, year=2024, ctx=split_ctx)
    payload_map: dict[str, Any] = {"model_version": MODEL_VERSION_V50, "provider_class": "clinician"}
    await enrich_materialized_score_modes(
        session,
        npi=npi,
        year=2024,
        selected_mode="state",
        selected_payload=payload_map,
        scores_by_benchmark_mode={"zip": None, "state": payload_map, "national": None},
        raw_domains_by_mode=raw_doms,
        ctx=split_ctx,
    )
    return payload_map


async def _assert_materialized_split_enrichment(sessions, schema: str, ctx: dict, monkeypatch) -> None:
    """Verify materialized split enrichment applies v4.1 pure-QPP and 2.00/1.50 safety cap on real PG rows."""
    import api.provider_quality_split as split_mod

    monkeypatch.setattr(split_mod, "QUALITY_SCORE_TABLE_NAME", ctx["score_table"])
    monkeypatch.setattr(split_mod, "QUALITY_DOMAIN_TABLE_NAME", ctx["domain_table"])
    monkeypatch.setattr(split_mod, "QUALITY_MEASURE_TABLE_NAME", ctx["measure_table"])
    monkeypatch.setattr(split_mod, "QUALITY_FEATURE_TABLE_NAME", ctx["feature_table"])
    monkeypatch.setattr(split_mod, "QUALITY_PEER_TARGET_TABLE_NAME", ctx["peer_target_table"])

    async def _is_avail(session: Any, table_name: str) -> bool:
        return bool(
            await session.scalar(
                text("SELECT 1 FROM information_schema.tables WHERE table_schema = :s AND table_name = :t"),
                {"s": schema, "t": table_name},
            )
        )

    split_ctx = SplitEnrichmentContext(
        schema=schema,
        is_table_available=_is_avail,
        row_to_dict=lambda row: dict(row._mapping),
        parse_specialty=lambda val: str(val).lower() if val else None,
    )
    async with sessions() as session:
        sel_cap_map = await _enrich_one_mode(session, 1000001000, split_ctx)
        assert sel_cap_map["clinical_quality"]["model_version"] == SPLIT_MODEL_VERSION_V50
        assert sel_cap_map["clinical_quality"]["basis"] == "effectiveness_only"
        assert sel_cap_map["clinical_quality"]["tier"] == "acceptable"
        assert "utilization_safety_cap" in sel_cap_map["clinical_quality"]["reasons"]
        assert sel_cap_map["cost_efficiency"]["benchmark_method"] == MEDICARE_COST_BENCHMARK_METHOD_V4

        sel_mod_map = await _enrich_one_mode(session, 1000001001, split_ctx)
        assert sel_mod_map["clinical_quality"]["tier"] == "high"
        assert "utilization_safety_cap" not in sel_mod_map["clinical_quality"]["reasons"]

        sel_no_qpp_map = await _enrich_one_mode(session, 1000001960, split_ctx)
        assert sel_no_qpp_map["clinical_quality"]["source"] == "unavailable"
        assert sel_no_qpp_map["clinical_quality"]["data_coverage_0_100"] == pytest.approx(0.0)
        assert sel_no_qpp_map["clinical_quality"]["utilization_screen"] is not None


@pytest.mark.asyncio
async def test_v4_1000_npi_golden_sql_vs_python_parity(monkeypatch):
    """Run full v4.0 SQL pipeline on 1,000 synthetic NPIs and assert exact Python<->SQL parity."""
    schema = f"pq_v4_gold_{uuid4().hex[:8]}"
    raw_qpp = f"raw_qpp_{uuid4().hex[:6]}"
    engine = create_async_engine(_database_url())
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    classes = model_helpers._staging_classes(
        model_helpers._build_stage_suffix("provider-quality", "20261218_v4"), schema
    )
    db_facade = _AsyncDbFacade(sessions)
    try:
        async with engine.begin() as conn:
            await conn.run_sync(_create_base_tables_sync, schema, classes, raw_qpp)
        async with sessions() as session, session.begin():
            await _seed_1000_npi_cohort(session, schema, raw_qpp)

        ctx = await _run_v4_sql_pipeline(db_facade, classes, schema, raw_qpp)
        await _verify_v4_measure_hygiene(db_facade, schema, ctx)
        await _verify_v4_site_bounds(db_facade, schema, ctx)
        await _verify_v4_sd_bounds(db_facade, schema, ctx)

        peer_rows = await db_facade.all_dicts(f"SELECT * FROM {schema}.{ctx['peer_target_table']}")
        features_by_npi = {
            int(entry["npi"]): entry
            for entry in await db_facade.all_dicts(f"SELECT * FROM {schema}.{ctx['feature_table']}")
        }
        assert len(features_by_npi) == 1000
        qpp_by_npi = {
            int(entry["npi"]): entry
            for entry in await db_facade.all_dicts(f"SELECT * FROM {schema}.{ctx['qpp_table']}")
        }
        sql_scores = await db_facade.all_dicts(
            f"SELECT * FROM {schema}.{ctx['score_table']} WHERE benchmark_mode IN ('state', 'national')"
        )
        sql_domains_by_key = {
            (int(entry["npi"]), entry["benchmark_mode"], entry["domain"]): entry
            for entry in await db_facade.all_dicts(
                f"SELECT * FROM {schema}.{ctx['domain_table']} WHERE benchmark_mode IN ('state', 'national')"
            )
        }
        _verify_live_python_parity(features_by_npi, qpp_by_npi, peer_rows, sql_scores, sql_domains_by_key)
        await _assert_materialized_split_enrichment(sessions, schema, ctx, monkeypatch)
    finally:
        async with engine.begin() as cleanup_conn:
            await cleanup_conn.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
        await engine.dispose()


async def _assert_version_resolution_sequence(sessions, schema: str, ctx: SplitEnrichmentContext) -> None:
    """Exercise fallback cascade and live atomic v3.1->v4.0->v4.1->v5.0 switch against PostgreSQL."""
    async with sessions() as session:
        assert await resolve_active_quality_model_version(session, year=2024, ctx=ctx) == MODEL_VERSION_V50

    async with sessions() as session, session.begin():
        await session.execute(
            text(
                f'INSERT INTO "{schema}".pricing_quality_run (run_id, year, status, model_version) '
                "VALUES ('run_1', 2024, 'published', 'v3.1')"
            )
        )
    async with sessions() as session:
        assert await resolve_active_quality_model_version(session, year=2024, ctx=ctx) == MODEL_VERSION_V3

    async with sessions() as session, session.begin():
        await session.execute(
            text(
                f'INSERT INTO "{schema}".pricing_provider_quality_measure '
                "(npi, year, benchmark_mode, measure_id, domain, source) "
                "VALUES (1000000001, 2024, 'state', 'cost_med_per_bene_v4', 'cost', 'claims_pricing_v4')"
            )
        )
    async with sessions() as session:
        assert await resolve_active_quality_model_version(session, year=2024, ctx=ctx) == MODEL_VERSION_V4

    async with sessions() as session, session.begin():
        await session.execute(
            text(
                f'INSERT INTO "{schema}".pricing_provider_quality_score '
                "(npi, year, benchmark_mode, model_version) VALUES (1000000001, 2024, 'state', 'v3.1')"
            )
        )
    async with sessions() as session:
        assert await resolve_active_quality_model_version(session, year=2024, ctx=ctx) == MODEL_VERSION_V3

    async with sessions() as session, session.begin():
        await session.execute(
            text(f'UPDATE "{schema}".pricing_provider_quality_score SET model_version = :v WHERE year = 2024'),
            {"v": MODEL_VERSION_V4},
        )
    async with sessions() as session:
        assert await resolve_active_quality_model_version(session, year=2024, ctx=ctx) == MODEL_VERSION_V4

    async with sessions() as session, session.begin():
        await session.execute(
            text(f'UPDATE "{schema}".pricing_provider_quality_score SET model_version = :v WHERE year = 2024'),
            {"v": MODEL_VERSION_V41},
        )
    async with sessions() as session:
        assert await resolve_active_quality_model_version(session, year=2024, ctx=ctx) == MODEL_VERSION_V41

    async with sessions() as session, session.begin():
        await session.execute(
            text(f'UPDATE "{schema}".pricing_provider_quality_score SET model_version = :v WHERE year = 2024'),
            {"v": MODEL_VERSION_V50},
        )
    async with sessions() as session:
        assert await resolve_active_quality_model_version(session, year=2024, ctx=ctx) == MODEL_VERSION_V50


@pytest.mark.asyncio
async def test_resolve_active_quality_model_version_live_atomic_switch_postgres():
    """Verify transaction-scoped version resolution reflects v3.1->v4.0 switch immediately with zero TTL lag."""
    schema = f"pq_v4_ver_{uuid4().hex[:8]}"
    engine = create_async_engine(_database_url())
    sessions = async_sessionmaker(engine, expire_on_commit=False)

    def _create_tables(sync_conn) -> None:
        sync_conn.execute(text(f'CREATE SCHEMA "{schema}"'))
        for model_cls in (PricingProviderQualityScore, PricingProviderQualityMeasure, PricingQualityRun):
            model_cls.__table__.to_metadata(model_cls.metadata.__class__(), schema=schema).create(sync_conn)

    async def _is_avail(session: Any, table_name: str) -> bool:
        return bool(
            await session.scalar(
                text("SELECT 1 FROM information_schema.tables WHERE table_schema = :s AND table_name = :t"),
                {"s": schema, "t": table_name},
            )
        )

    ctx = SplitEnrichmentContext(
        schema=schema,
        is_table_available=_is_avail,
        row_to_dict=lambda row: dict(row._mapping),
        parse_specialty=lambda val: str(val).lower() if val else None,
    )
    try:
        async with engine.begin() as conn:
            await conn.run_sync(_create_tables)
        await _assert_version_resolution_sequence(sessions, schema, ctx)
    finally:
        async with engine.begin() as cleanup_conn:
            await cleanup_conn.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
        await engine.dispose()
