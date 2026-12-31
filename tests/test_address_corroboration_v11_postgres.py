# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Synthetic V11 Two-Level GLS (GLS-B) unit, PyO3, and PostgreSQL tri-engine parity tests."""

from __future__ import annotations

import importlib
import json
import math
import os
from datetime import date
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import asyncpg
import pytest

from process import address_corroboration_phase as corr_phase
from process import address_corroboration_rust_runner as rust_runner
from process import address_corroboration_scoring as scoring
from process import address_corroboration_v10 as v10
from process import address_corroboration_v11 as v11
from process import entity_address_candidate_preparation as candidate_preparation
from process import network_geo_search_loo as loo
from tests.ptg2_v4_stale_metadata_postgres_support import database_for_dsn
from tests.test_address_corroboration_premise_postgres import _install_v9_canon_functions

_PINNED_AS_OF = date(2026, 12, 17)


def _uuid(seed: int) -> UUID:
    return UUID(int=seed)


def _dsn() -> str:
    dsn = (
        os.getenv("NETWORK_REGISTRY_TEST_DSN")
        or os.getenv("HLTHPRT_PROVIDER_DIRECTORY_PROJECTION_POSTGRES_DSN")
        or os.getenv("TEST_DATABASE_URL")
        or ""
    )
    if not dsn:
        if (
            os.getenv("HLTHPRT_ADDRESS_CORROBORATION_V11_POSTGRES_REQUIRED") == "1"
            or os.getenv("HLTHPRT_ADDRESS_CORROBORATION_V10_POSTGRES_REQUIRED") == "1"
        ):
            raise RuntimeError("PostgreSQL test DSN is required for V11 PG18 tests")
        pytest.skip("requires a PostgreSQL test DSN")
    return dsn


def _make_rel(p_val: float, q_val: float) -> tuple[float, float, float, float]:
    p_q = v11.quantize_f32_for_storage(p_val)
    q_q = v11.quantize_f32_for_storage(q_val)
    llr_pos = v11.quantize_f32_for_storage(max(0.0, math.log(p_q / max(q_q, 0.05))))
    p_neg = min(p_q, 0.80)
    llr_neg = v11.quantize_f32_for_storage(min(0.0, 0.85 * math.log((1.0 - p_neg) / (1.0 - q_q))))
    return p_q, q_q, llr_pos, llr_neg


def _build_pyo3_parity_fixtures() -> tuple[tuple[v11.PyV11ActivePayer, ...], tuple[v11.PyV11BuildingInput, ...]]:
    p_a, q_a, pos_a, neg_a = _make_rel(0.86, 0.14)
    p_b, q_b, pos_b, neg_b = _make_rel(0.74, 0.24)
    p_z, q_z, pos_z, neg_z = _make_rel(0.18, 0.25)
    payers = (
        v11.PyV11ActivePayer("f", "FAM_A1", "FAM_A", 2, p_a, q_a, pos_a, neg_a, 500, ("BB", "AA"), ("BB",)),
        v11.PyV11ActivePayer("f", "FAM_A2", "FAM_A", 1, p_b, q_b, pos_b, neg_b, 500, ("BB", "AA"), ("BB",)),
        v11.PyV11ActivePayer("m", "FAM_A3", "FAM_A", 1, p_b, q_b, pos_b, neg_b, 500, ("BB", "AA"), ("BB",)),
        v11.PyV11ActivePayer("f", "IND_1", "IND_1", 20, p_a, q_a, pos_a, neg_a, 500, ("BB", "AA"), ("BB", "AA")),
        v11.PyV11ActivePayer("f", "REG_BB", "REG_BB", 1, p_a, q_a, pos_a, neg_a, 500, ("BB",), ("BB",)),
        v11.PyV11ActivePayer("f", "ZERO_INFO", "ZERO_INFO", 1, p_z, q_z, pos_z, neg_z, 500, ("BB",), ("BB",)),
        v11.PyV11ActivePayer(
            "f", "TAIL_DUMP", "TAIL_DUMP", 200, p_a, q_a, pos_a, neg_a, 500, ("BB", "AA"), ("BB", "AA")
        ),
    )
    bldgs = (
        v11.PyV11BuildingInput(True, False, True, False, True, "BB", 0.0, True, False, (0, 1, 3, 4)),
        v11.PyV11BuildingInput(False, False, False, False, True, "BB", 6.0, False, False, (2, 5)),
        v11.PyV11BuildingInput(False, False, False, False, True, "AA", 95.0, False, True, (0, 3, 6)),
    )
    return payers, bldgs


def _drop_payer_from_fixtures(
    payers: tuple[v11.PyV11ActivePayer, ...],
    bldgs: tuple[v11.PyV11BuildingInput, ...],
    drop_idx: int,
) -> tuple[tuple[v11.PyV11ActivePayer, ...], tuple[v11.PyV11BuildingInput, ...]]:
    sub_payers = tuple(payer for i, payer in enumerate(payers) if i != drop_idx)
    idx_map = {old: new for new, old in enumerate(i for i in range(len(payers)) if i != drop_idx)}
    sub_bldgs = tuple(
        v11.PyV11BuildingInput(
            bldg.has_cms_doctors,
            bldg.has_pecos_ffs,
            bldg.eff_has_nppes_primary,
            bldg.has_recent_nppes_primary,
            bldg.has_street_row,
            bldg.state,
            bldg.distance_to_anchor_miles,
            bldg.is_distance_anchor,
            bldg.moved_out_of_state,
            tuple(idx_map[i] for i in bldg.present_payer_indices if i in idx_map),
        )
        for bldg in bldgs
    )
    return sub_payers, sub_bldgs


def test_v11_python_oracle_gls_loo_and_validation():
    """Python oracle matches independent rescore, auto-unions states, rejects non-ASCII states and invalid bounds."""
    payers, bldgs = _build_pyo3_parity_fixtures()
    py_outputs = v11.score_npi_v11_py(
        bldgs, payers, n_doc_bldgs=1, n_pecos_bldgs=0, eff_has_pri_any=True, is_organization=False
    )
    assert len(py_outputs) == 3
    assert py_outputs[1].complete_debits["ZERO_INFO"] == 0.0
    loo_exact = scoring.compute_loo_logit(
        py_outputs[1].pre_suite_logit,
        py_outputs[1].complete_debits["FAM_A3"],
        becomes_zero_evidence=True,
        complete_debit=True,
    )
    sub_payers, sub_bldgs = _drop_payer_from_fixtures(payers, bldgs, drop_idx=2)
    naive_outputs = v11.score_npi_v11_py(
        sub_bldgs, sub_payers, n_doc_bldgs=1, n_pecos_bldgs=0, eff_has_pri_any=True, is_organization=False
    )
    assert loo_exact == pytest.approx(min(py_outputs[1].pre_suite_logit, naive_outputs[1].pre_suite_logit), abs=1e-11)
    assert v11._normalize_state_code(" in ") == "IN"
    assert v11._normalize_state_code("\u0131n") is None
    p_a, q_a, pos_a, neg_a = _make_rel(0.86, 0.14)
    omitted_payers = (v11.PyV11ActivePayer("f", "REG_AUTO", "REG_AUTO", 0, p_a, q_a, pos_a, neg_a, 500, ("BB",), ()),)
    omitted_bldgs = (
        v11.PyV11BuildingInput(False, False, False, False, True, "AA", None, False, False, (0,)),
        v11.PyV11BuildingInput(False, False, False, False, True, "AA", None, False, False, ()),
    )
    py_auto = v11.score_npi_v11_py(
        omitted_bldgs, omitted_payers, n_doc_bldgs=0, n_pecos_bldgs=0, eff_has_pri_any=False, is_organization=False
    )
    assert py_auto[1].guard_logit < scoring.V5_LOGIT_BIAS - 0.1
    neg_locs_payer = (v11.PyV11ActivePayer("f", "NEG", "NEG", -1, p_a, q_a, pos_a, neg_a, 500, ("BB",), ()),)
    bad_idx_bldg = (v11.PyV11BuildingInput(False, False, False, False, True, "BB", 0.0, False, False, (-1,)),)
    bad_dist_bldg = (v11.PyV11BuildingInput(False, False, False, False, True, "BB", float("nan"), False, False, ()),)
    for check_bldgs, check_payers, n_doc, err_match in (
        (bad_idx_bldg, omitted_payers, 0, "out of range"),
        (bad_dist_bldg, omitted_payers, 0, "finite"),
        (omitted_bldgs, neg_locs_payer, 0, "n_locs"),
        (omitted_bldgs, omitted_payers, -1, "n_doc_bldgs"),
    ):
        with pytest.raises(ValueError, match=err_match):
            v11.score_npi_v11_py(
                check_bldgs,
                check_payers,
                n_doc_bldgs=n_doc,
                n_pecos_bldgs=0,
                eff_has_pri_any=False,
                is_organization=False,
            )


def test_v11_pyo3_native_binding_parity():
    """Verify full PyO3 vs Python parity without fallback when extension matches SCORING_VERSION."""
    canon_mod = pytest.importorskip("ptg2_address_canon", exc_type=ModuleNotFoundError)
    ver_fn = getattr(canon_mod, "address_corroboration_scoring_version", None)
    if (
        not hasattr(canon_mod, "v11_score_npi_gls_json")
        or not callable(ver_fn)
        or int(ver_fn()) != scoring.SCORING_VERSION
    ):
        if os.getenv("HLTHPRT_ADDRESS_CORROBORATION_V11_POSTGRES_REQUIRED") == "1":
            pytest.fail(f"CI requires ptg2_address_canon matching scoring version {scoring.SCORING_VERSION}")
        pytest.skip(f"installed ptg2_address_canon wheel predates scoring version {scoring.SCORING_VERSION}")
    payers, bldgs = _build_pyo3_parity_fixtures()
    py_outputs = v11.score_npi_v11_py(
        bldgs, payers, n_doc_bldgs=1, n_pecos_bldgs=0, eff_has_pri_any=True, is_organization=False
    )
    nat_outputs = v11.score_npi_v11_native(
        bldgs, payers, n_doc_bldgs=1, n_pecos_bldgs=0, eff_has_pri_any=True, is_organization=False
    )
    raw_decoded = json.loads(
        canon_mod.v11_score_npi_gls_json(
            v11._serialize_v11_native_request(
                bldgs, payers, n_doc_bldgs=1, n_pecos_bldgs=0, eff_has_pri_any=True, is_organization=False
            )
        )
    )
    assert len(py_outputs) == len(nat_outputs) == len(raw_decoded) == 3
    for py_bldg, nat_bldg, raw_entry in zip(py_outputs, nat_outputs, raw_decoded, strict=True):
        assert py_bldg.guard_logit == pytest.approx(nat_bldg.guard_logit, abs=1e-11)
        assert py_bldg.pre_suite_logit == pytest.approx(nat_bldg.pre_suite_logit, abs=1e-11)
        assert py_bldg.pre_suite_logit == pytest.approx(float(raw_entry["pre_suite_logit"]), abs=1e-11)
        assert py_bldg.eff_is_anchored == nat_bldg.eff_is_anchored
        assert set(py_bldg.complete_debits) == set(nat_bldg.complete_debits)
        for parent_key, debit in py_bldg.complete_debits.items():
            assert debit == pytest.approx(nat_bldg.complete_debits[parent_key], abs=1e-11)
    p_a, q_a, pos_a, neg_a = _make_rel(0.86, 0.14)
    ct_payer = (v11.PyV11ActivePayer("f", "CT_ONLY", "CT_ONLY", 1, p_a, q_a, pos_a, neg_a, 500, ("CT",), ()),)
    non_ascii_bldgs = (
        v11.PyV11BuildingInput(False, False, False, False, True, "CT", None, False, False, (0,)),
        v11.PyV11BuildingInput(False, False, False, False, True, "\u0131n", None, False, False, ()),
    )
    py_na = v11.score_npi_v11_py(
        non_ascii_bldgs, ct_payer, n_doc_bldgs=0, n_pecos_bldgs=0, eff_has_pri_any=False, is_organization=False
    )
    nat_na = v11.score_npi_v11_native(
        non_ascii_bldgs, ct_payer, n_doc_bldgs=0, n_pecos_bldgs=0, eff_has_pri_any=False, is_organization=False
    )
    assert py_na[1].guard_logit == pytest.approx(nat_na[1].guard_logit, abs=1e-11)
    _assert_v11_family_permutation_invariance(include_native=True)


def _assert_v11_family_permutation_invariance(*, include_native: bool) -> None:
    """Assert 6-family GLS threshold boundary is invariant to input payer/family permutation."""
    base_payers = (
        v11.PyV11ActivePayer("f", "F0", "F0", 1, 0.70, 0.22, 88.0 / 128.0, -60.0 / 128.0, 1000),
        v11.PyV11ActivePayer("f", "F1", "F1", 1, 0.70, 0.22, 224.0 / 128.0, -48.0 / 128.0, 1000),
        v11.PyV11ActivePayer("f", "F2", "F2", 1, 0.70, 0.22, 26.0 / 128.0, -6.0 / 128.0, 1000),
        v11.PyV11ActivePayer("f", "F3", "F3", 1, 0.70, 0.22, 88.0 / 128.0, -60.0 / 128.0, 1000),
        v11.PyV11ActivePayer("f", "F4", "F4", 1, 0.70, 0.22, 224.0 / 128.0, -48.0 / 128.0, 1000),
        v11.PyV11ActivePayer("f", "F5", "F5", 1, 0.70, 0.22, 26.0 / 128.0, -6.0 / 128.0, 1000),
    )
    perm_order = (2, 1, 0, 5, 4, 3)
    perm_payers = tuple(base_payers[idx] for idx in perm_order)
    bldg_base = (v11.PyV11BuildingInput(False, False, False, False, True, "CA", None, False, False, (0, 1, 2)),)
    bldg_perm = (v11.PyV11BuildingInput(False, False, False, False, True, "CA", None, False, False, (2, 1, 0)),)
    py_base = v11.score_npi_v11_py(
        bldg_base, base_payers, n_doc_bldgs=0, n_pecos_bldgs=0, eff_has_pri_any=False, is_organization=False
    )
    py_perm = v11.score_npi_v11_py(
        bldg_perm, perm_payers, n_doc_bldgs=0, n_pecos_bldgs=0, eff_has_pri_any=False, is_organization=False
    )
    assert scoring.score_from_logit(py_base[0].pre_suite_logit) == 45
    assert py_perm[0].guard_logit == py_base[0].guard_logit
    if include_native:
        nat_base = v11.score_npi_v11_native(
            bldg_base, base_payers, n_doc_bldgs=0, n_pecos_bldgs=0, eff_has_pri_any=False, is_organization=False
        )
        nat_perm = v11.score_npi_v11_native(
            bldg_perm, perm_payers, n_doc_bldgs=0, n_pecos_bldgs=0, eff_has_pri_any=False, is_organization=False
        )
        assert nat_base[0].guard_logit == py_base[0].guard_logit
        assert nat_perm[0].guard_logit == py_base[0].guard_logit


def test_v11_python_family_permutation_invariance():
    """Verify alphabetical GLS accumulation is invariant under input payer permutations."""
    _assert_v11_family_permutation_invariance(include_native=False)


def test_v11_pyo3_native_falls_back_on_stale_extension_version(monkeypatch):
    """Stale or unversioned native extensions are never invoked; wrapper falls back cleanly to Python."""
    payers, bldgs = _build_pyo3_parity_fixtures()
    expected = v11.score_npi_v11_py(
        bldgs, payers, n_doc_bldgs=1, n_pecos_bldgs=0, eff_has_pri_any=True, is_organization=False
    )

    def _forbid_stale(_payload: str) -> str:
        raise AssertionError("stale native scorer must not be invoked")

    for fake_mod in (
        SimpleNamespace(v11_score_npi_gls_json=_forbid_stale),
        SimpleNamespace(
            address_corroboration_scoring_version=lambda: scoring.SCORING_VERSION - 1,
            v11_score_npi_gls_json=_forbid_stale,
        ),
        SimpleNamespace(
            address_corroboration_scoring_version=lambda: scoring.SCORING_VERSION + 1,
            v11_score_npi_gls_json=_forbid_stale,
        ),
    ):
        monkeypatch.setattr(v11.importlib, "import_module", lambda _name, mod=fake_mod: mod)
        got = v11.score_npi_v11_native(
            bldgs, payers, n_doc_bldgs=1, n_pecos_bldgs=0, eff_has_pri_any=True, is_organization=False
        )
        assert got == expected


def test_v11_family_based_revocation_blocks_echo_family_flood():
    """100 echo-family clones count as 1 family and cannot revoke a stale primary."""
    fam_map = {f"ECHO_{i}": "ECHO_ROOT" for i in range(100)}
    fam_map["INDEP"] = "INDEP"
    echo_payers = frozenset(("f", f"ECHO_{i}") for i in range(100))
    pri = v10.PyRevokeBuilding(True, False, False, False, (40.78, -73.95), "AA", frozenset(), frozenset())
    med_one_fam = v10.PyRevokeBuilding(False, False, True, False, (41.05, -73.54), "BB", echo_payers, echo_payers)
    assert not v11.should_revoke_primary_v11([pri, med_one_fam], fam_map, is_stale_60m_registry=True)

    two_fams = echo_payers | {("f", "INDEP")}
    med_two_fams = v10.PyRevokeBuilding(False, False, True, False, (41.05, -73.54), "BB", two_fams, two_fams)
    assert v11.should_revoke_primary_v11([pri, med_two_fams], fam_map, is_stale_60m_registry=True)

    pri_with_sib = v10.PyRevokeBuilding(
        True, False, False, False, (40.78, -73.95), "AA", frozenset({("f", "ECHO_99")}), frozenset()
    )
    assert not v11.should_revoke_primary_v11([pri_with_sib, med_two_fams], fam_map, is_stale_60m_registry=True)


async def _assert_v11_publish_gates(base_by_field: dict) -> None:
    """Assert publish_source_stats rejects unversioned, incomplete, malformed, and stale V10 payloads."""
    full_cols = [
        (col,)
        for col in (
            "channel",
            "parent_key",
            "scoring_version",
            "canonical_parent_key",
            "covered_states",
            "high_rho_peers",
            "source_avg_other_families",
        )
    ]
    for cols, ver_val, peers_val, err_match in (
        ([("channel",), ("parent_key",)], scoring.SCORING_VERSION, {"_family": "ORG:LEGACY_PLAN"}, "scoring_version"),
        ([("channel",), ("parent_key",)], 11, {"_family": "ORG:LEGACY_PLAN"}, "scoring_version"),
        ([("channel",), ("parent_key",), ("scoring_version",)], scoring.SCORING_VERSION, None, "metadata columns"),
        (full_cols, scoring.SCORING_VERSION, None, "non-empty '_family'"),
        (full_cols, scoring.SCORING_VERSION, {"ORG:OTHER": 0.91}, "non-empty '_family'"),
        (full_cols, scoring.SCORING_VERSION - 1, {"_family": "ORG:LEGACY_PLAN"}, "stale scoring version"),
        (full_cols, scoring.SCORING_VERSION + 1, {"_family": "ORG:LEGACY_PLAN"}, "unsupported scoring version"),
    ):
        mock_db = SimpleNamespace(all=AsyncMock(return_value=cols), status=AsyncMock())
        with pytest.raises(ValueError, match=err_match):
            await rust_runner.publish_source_stats(
                mock_db,
                "mrf",
                [{**base_by_field, "scoring_version": ver_val, "p": 0.75, "q": 0.2, "high_rho_peers": peers_val}],
            )
        mock_db.status.assert_not_awaited()


@pytest.mark.asyncio
async def test_v11_snapshot_and_publish_fail_closed_gates():
    """Snapshot loader and stats publisher fail closed when V11 _family metadata or columns are missing."""
    base_by_field = {
        "channel": "f",
        "parent_key": "ORG:LEGACY_PLAN",
        "n_npis": 500,
        "llr_pos": 1.2,
        "llr_neg": -0.7,
        "sensitivity_p": 0.75,
        "false_positive_q": 0.2,
        "scoring_version": scoring.SCORING_VERSION,
        "canonical_parent_key": None,
        "covered_states": None,
    }
    avail_v8 = SimpleNamespace(
        source_stats_exists=True,
        has_source_stats_table=True,
        has_source_stats_v8_cols=True,
        has_source_stats_version_col=True,
        has_source_stats_pq_cols=True,
        has_source_stats_avg_other_col=True,
        has_captive_buildings_table=True,
    )
    for bad_peers in ({"ORG:OTHER": 0.91}, None, {"_family": "  "}):
        bad_json = json.dumps([{**base_by_field, "high_rho_peers": bad_peers}])
        callbacks = SimpleNamespace(database=SimpleNamespace(scalar=AsyncMock(return_value=bad_json)))
        with pytest.raises(RuntimeError, match="V11 echo-family metadata"):
            await corr_phase._load_and_validate_source_stats_snapshot("mrf", avail_v8, callbacks)

    avail_no_v8 = SimpleNamespace(
        source_stats_exists=True,
        has_source_stats_table=True,
        has_source_stats_v8_cols=False,
        has_source_stats_version_col=True,
        has_source_stats_pq_cols=True,
    )
    valid_json = json.dumps([{**base_by_field, "high_rho_peers": {"_family": "ORG:LEGACY_PLAN"}}])
    callbacks_no_v8 = SimpleNamespace(database=SimpleNamespace(scalar=AsyncMock(return_value=valid_json)))
    with pytest.raises(RuntimeError, match="V11 echo-family metadata columns"):
        await corr_phase._load_and_validate_source_stats_snapshot("mrf", avail_no_v8, callbacks_no_v8)
    await _assert_v11_publish_gates(base_by_field)


_V11_PARITY_DDL = """
    CREATE SCHEMA {schema};
    CREATE TABLE {schema}.npi (
        npi bigint PRIMARY KEY, last_update_date date, certification_date date
    );
    CREATE TABLE {schema}.offices (
        location_key text, npi bigint, inferred_npi bigint, entity_type text, entity_subtype text,
        first_line text, zip5 text, postal_code text, premise_key uuid, address_key uuid, type text,
        address_source_mask int, date_added date, state_name text, state_code text, lat float8, long float8,
        address_precision text, building_key text, distinct_payer_count int, distinct_fhir_payer_count int,
        distinct_mrf_only_payer_count int, fhir_payer_credit numeric, mrf_only_payer_credit numeric,
        is_hospital_facility boolean, min_payer_npi_location_count int, global_logit real,
        confidence_score smallint, confidence_tier smallint, payer_positive_logits jsonb
    );
    CREATE TABLE {schema}.offices_sql (LIKE {schema}.offices INCLUDING ALL);
    CREATE TABLE {schema}.offices_partial (LIKE {schema}.offices INCLUDING ALL);
    CREATE TABLE {schema}.offices_partial_rust (LIKE {schema}.offices INCLUDING ALL);
    CREATE TABLE {schema}.affected_npis (entity_npi bigint);
    CREATE TABLE {schema}.address_corroboration_source_stats (
        channel char(1) NOT NULL, parent_key varchar(128) NOT NULL, n_npis bigint NOT NULL DEFAULT 0,
        avg_locs_per_npi real NOT NULL DEFAULT 2.0, sensitivity_p real NOT NULL, false_positive_q real NOT NULL,
        llr_pos real NOT NULL, llr_neg real NOT NULL, updated_at timestamptz NOT NULL DEFAULT now(),
        scoring_version smallint, canonical_parent_key varchar(128),
        covered_states varchar(2)[], high_rho_peers jsonb, source_avg_other_families real,
        PRIMARY KEY (channel, parent_key)
    );
    CREATE TABLE {schema}.address_corroboration_captive_buildings (
        scoring_version smallint NOT NULL, building_key varchar(128) NOT NULL, family_key varchar(128) NOT NULL,
        state_code varchar(2) NOT NULL DEFAULT '', n_family_npis int NOT NULL, n_solo_npis int NOT NULL,
        avg_other_families real NOT NULL, n_anchored int NOT NULL, enrichment_ratio real NOT NULL,
        kappa_bldg real NOT NULL, updated_at timestamptz NOT NULL DEFAULT now(),
        PRIMARY KEY (scoring_version, building_key, family_key)
    );
    CREATE TABLE {schema}.provider_directory_source (
        source_id text PRIMARY KEY, org_name text, api_base text,
        canonical_api_base text, corroboration_eligible boolean DEFAULT true
    );
    CREATE TABLE {schema}.provider_directory_address_overlay (
        npi bigint, first_line text, postal_code text, source_id text,
        last_seen_run_id text, premise_key uuid, address_key uuid
    );
    CREATE TABLE {schema}.mrf_address_evidence (
        npi bigint, first_line text, postal_code text, issuer_id text, issuer_name text,
        source_url text, type text DEFAULT 'practice', address_key uuid, year int DEFAULT 2026
    );
"""


async def _create_v11_parity_tables(pg_conn, schema: str) -> None:
    """Create schema tables and synthetic FHIR sources for V11 PG18 tri-engine parity."""
    await pg_conn.execute(_V11_PARITY_DDL.format(schema=schema))
    feed_specs = [
        ("s_big", "Big Plan", "https://big.example.org/fhir"),
        ("s_sub", "Sub Plan", "https://sub.example.org/fhir"),
        ("s_ea", "Echo Alpha", "https://echoa.example.org/fhir"),
        ("s_eb", "Echo Beta", "https://echob.example.org/fhir"),
        ("s_ec", "Echo Gamma", "https://echoc.example.org/fhir"),
        ("s_ind1", "Indep One", "https://ind1.example.org/fhir"),
        ("s_ind2", "Indep Two", "https://ind2.example.org/fhir"),
        ("s_reg", "BB Regional", "https://regbb.example.org/fhir"),
        ("s_zero", "Zero Info", "https://zero.example.org/fhir"),
    ]
    await pg_conn.executemany(
        f"INSERT INTO {schema}.provider_directory_source (source_id, org_name, api_base) VALUES ($1, $2, $3)",
        feed_specs,
    )
    await _install_v9_canon_functions(pg_conn, schema)


def _append_v11_calibration_rows(offices: list[tuple], overlay_entries: list[tuple]) -> None:
    """Append 135 calibration NPIs exercising subset-clone collapse and complete-link echo families."""
    for n in range(1, 136):
        pri, sec, alt = f"{n} Main St", f"{n} Oak Ave", f"{n} Echo Ln"
        offices.append(
            (
                f"c{n}-p",
                n,
                "individual",
                pri,
                "02001",
                _uuid(10000 + n),
                "primary",
                5,
                date(2025, 1, 1),
                "BB",
                40.4,
                -73.5,
            )
        )
        if n <= 60:
            offices.append(
                (f"c{n}-s", n, "individual", sec, "02001", _uuid(20000 + n), "practice", 0, None, "BB", 40.41, -73.51)
            )
            offices.append(
                (f"c{n}-a", n, "individual", alt, "02001", _uuid(30000 + n), "practice", 0, None, "BB", 40.42, -73.52)
            )
            for sid in ("s_big", "s_ea", "s_eb", "s_ec", "s_ind1", "s_ind2", "s_reg"):
                overlay_entries.append((n, pri, "02001", sid, _uuid(10000 + n)))
            overlay_entries.append((n, sec, "02001", "s_big", _uuid(20000 + n)))
            if n <= 25:
                overlay_entries.append((n, pri, "02001", "s_sub", _uuid(10000 + n)))
                overlay_entries.append((n, sec, "02001", "s_sub", _uuid(20000 + n)))
            if n <= 45:
                for sid in ("s_ea", "s_eb", "s_ec"):
                    overlay_entries.append((n, alt, "02001", sid, _uuid(30000 + n)))
            decoy = f"{n} Decoy Ct"
            offices.append(
                (f"c{n}-z", n, "individual", decoy, "02001", _uuid(50000 + n), "practice", 0, None, "BB", 40.44, -73.54)
            )
            overlay_entries.append((n, decoy, "02001", "s_zero", _uuid(50000 + n)))
        else:
            extra = f"{n} Reg Rd"
            offices.append(
                (f"c{n}-e", n, "individual", extra, "02001", _uuid(40000 + n), "practice", 0, None, "BB", 40.43, -73.53)
            )
            overlay_entries.append((n, pri, "02001", "s_reg", _uuid(10000 + n)))
            sid = "s_ea" if n <= 85 else ("s_eb" if n <= 110 else "s_ec")
            overlay_entries.append((n, extra, "02001", sid, _uuid(40000 + n)))


_V11_SPOTLIGHT_OFFICES: tuple[tuple, ...] = (
    (
        "sp-9101-aa",
        9101,
        "individual",
        "10 Old St",
        "01001",
        _uuid(91011),
        "primary",
        1,
        date(2019, 1, 1),
        "AA",
        40.0,
        -74.0,
    ),
    ("sp-9101-bb", 9101, "individual", "20 New Rd", "02001", _uuid(91012), "practice", 4, None, "BB", 40.9, -73.0),
    (
        "sp-9102-aa",
        9102,
        "individual",
        "12 Old St",
        "01001",
        _uuid(91021),
        "primary",
        1,
        date(2019, 1, 1),
        "AA",
        40.0,
        -74.0,
    ),
    ("sp-9102-bb", 9102, "individual", "22 New Rd", "02001", _uuid(91022), "practice", 4, None, "BB", 40.9, -73.0),
    (
        "sp-9103-hub",
        9103,
        "individual",
        "100 Hub Way",
        "02001",
        _uuid(91031),
        "primary",
        1,
        date(2025, 1, 1),
        "BB",
        40.4,
        -73.5,
    ),
    (
        "sp-9103-ste1",
        9103,
        "individual",
        "200 Maple Pl Ste 100",
        "02001",
        _uuid(91032),
        "practice",
        4,
        None,
        "BB",
        40.41,
        -73.51,
    ),
    (
        "sp-9103-ste2",
        9103,
        "individual",
        "200 Maple Pl Ste 200",
        "02001",
        _uuid(91033),
        "practice",
        0,
        None,
        "BB",
        40.41,
        -73.51,
    ),
    (
        "sp-9103-sole",
        9103,
        "individual",
        "300 Solo Ct",
        "02001",
        _uuid(91034),
        "practice",
        0,
        None,
        "BB",
        40.42,
        -73.52,
    ),
    (
        "sp-9104-p1",
        9104,
        "individual",
        "400 Dental Rd",
        "02001",
        _uuid(91041),
        "primary",
        1,
        date(2025, 1, 1),
        "BB",
        40.4,
        -73.5,
    ),
    (
        "sp-9104-p2",
        9104,
        "individual",
        "410 Clinic Ave",
        "02001",
        _uuid(91042),
        "practice",
        0,
        None,
        "BB",
        40.42,
        -73.52,
    ),
)


def _append_v12_fanout_spotlights(offices: list[tuple], overlay_entries: list[tuple]) -> None:
    """Append high-fan-out spotlights 9107 (20-office power branch) and 9109 (40-office 25/L tail)."""
    for idx in range(1, 21):
        street = f"{500 + idx} Multi Clinic Rd"
        addr_id = _uuid(910700 + idx)
        offices.append(
            (
                f"sp-9107-c{idx:02d}",
                9107,
                "individual",
                street,
                "02001",
                addr_id,
                "primary" if idx == 1 else "practice",
                1 if idx == 1 else 0,
                date(2025, 1, 1) if idx == 1 else None,
                "BB",
                40.40 + 0.001 * idx,
                -73.50 - 0.001 * idx,
            )
        )
        for sid in ("s_big", "s_ind1", "s_ind2", "s_reg"):
            overlay_entries.append((9107, street, "02001", sid, addr_id))
    for idx in range(1, 41):
        street = f"{700 + idx} Spray Roster Ave"
        addr_id = _uuid(910900 + idx)
        offices.append(
            (
                f"sp-9109-d{idx:02d}",
                9109,
                "individual",
                street,
                "02001",
                addr_id,
                "practice",
                0,
                None,
                "BB",
                40.45 + 0.0005 * idx,
                -73.55 - 0.0005 * idx,
            )
        )
        overlay_entries.append((9109, street, "02001", "s_big", addr_id))


def _append_v11_spotlight_rows(
    offices: list[tuple],
    overlay_entries: list[tuple],
    mrf_entries: list[tuple],
    npi_dates: list[tuple],
) -> None:
    """Append spotlight NPIs 9101..9109 exercising revocation, suite dampening, subset clones, and fan-out tail."""
    offices.extend(_V11_SPOTLIGHT_OFFICES)
    for sid in ("s_ind1", "s_ind2", "s_reg"):
        overlay_entries.append((9101, "20 New Rd", "02001", sid, _uuid(91012)))
    for sid in ("s_ea", "s_eb", "s_ec"):
        overlay_entries.append((9102, "22 New Rd", "02001", sid, _uuid(91022)))
    for sid in ("s_big", "s_ind1", "s_ind2", "s_ea", "s_eb"):
        overlay_entries.append((9103, "100 Hub Way", "02001", sid, _uuid(91031)))
        overlay_entries.append((9103, "200 Maple Pl Ste 100", "02001", sid, _uuid(91032)))
    overlay_entries.append((9103, "300 Solo Ct", "02001", "s_sub", _uuid(91034)))
    for sid in ("s_big", "s_ind1", "s_ind2", "s_reg"):
        overlay_entries.append((9104, "400 Dental Rd", "02001", sid, _uuid(91041)))
        overlay_entries.append((9104, "410 Clinic Ave", "02001", sid, _uuid(91042)))
    overlay_entries.append((9104, "410 Clinic Ave", "02001", "s_zero", _uuid(91042)))
    mrf_entries.append((9104, "410 Clinic Ave", "02001", "mrf-1", "Market Plan One", _uuid(91042)))
    _append_v12_fanout_spotlights(offices, overlay_entries)
    npi_dates.extend([(9101, date(2020, 1, 1), None), (9102, date(2020, 1, 1), None)])


async def _seed_v11_parity_schema(pg_conn, schema: str) -> None:
    """Create and seed synthetic V11 parity schema exercising subset clones, echo families, revocation, suite & LOO."""
    await _create_v11_parity_tables(pg_conn, schema)
    offices: list[tuple] = []
    overlay_entries: list[tuple] = []
    mrf_entries: list[tuple] = []
    npi_dates: list[tuple] = []
    _append_v11_calibration_rows(offices, overlay_entries)
    _append_v11_spotlight_rows(offices, overlay_entries, mrf_entries, npi_dates)
    insert_office = """INSERT INTO {tbl} (
        location_key, npi, entity_type, entity_subtype, first_line, zip5, address_key,
        type, address_source_mask, date_added, state_code, lat, long, address_precision
    ) VALUES ($1, $2, 'npi', $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, 'street')"""
    for tbl in ("offices", "offices_sql", "offices_partial", "offices_partial_rust"):
        await pg_conn.executemany(insert_office.format(tbl=f"{schema}.{tbl}"), offices)
    await pg_conn.executemany(
        f"INSERT INTO {schema}.provider_directory_address_overlay "
        "(npi, first_line, postal_code, source_id, address_key) VALUES ($1, $2, $3, $4, $5)",
        overlay_entries,
    )
    await pg_conn.executemany(
        f"INSERT INTO {schema}.mrf_address_evidence "
        "(npi, first_line, postal_code, issuer_id, issuer_name, address_key) VALUES ($1, $2, $3, $4, $5, $6)",
        mrf_entries,
    )
    await pg_conn.executemany(
        f"INSERT INTO {schema}.npi (npi, last_update_date, certification_date) VALUES ($1, $2, $3)",
        npi_dates,
    )
    await pg_conn.executemany(
        f"INSERT INTO {schema}.affected_npis VALUES ($1)",
        [(9101,), (9102,), (9103,), (9104,), (9107,), (9109,)],
    )


def _assert_v11_spotlight_contracts(rust_by_key: dict) -> None:
    """Assert behavioral contracts on spotlight NPIs 9101..9109."""
    rev_logits = json.loads(rust_by_key["sp-9101-aa"]["payer_positive_logits"])
    assert type(rev_logits.get("_anchored")) is int and rev_logits["_anchored"] == 0
    assert rust_by_key["sp-9101-aa"]["confidence_score"] < 45
    assert json.loads(rust_by_key["sp-9102-aa"]["payer_positive_logits"]) == {}
    assert rust_by_key["sp-9102-aa"]["confidence_score"] > rust_by_key["sp-9101-aa"]["confidence_score"]
    assert rust_by_key["sp-9103-ste2"]["confidence_score"] == 44
    ste2_logits = json.loads(rust_by_key["sp-9103-ste2"]["payer_positive_logits"])
    assert type(ste2_logits["_complete_debit"]) is int and ste2_logits["_complete_debit"] == 1
    assert "_raw_logit" in ste2_logits
    sole_logits = json.loads(rust_by_key["sp-9103-sole"]["payer_positive_logits"])
    assert type(sole_logits["_complete_debit"]) is int and sole_logits["_complete_debit"] == 1
    assert "HOST:big.example.org" in sole_logits
    assert rust_by_key["sp-9104-p1"]["confidence_score"] >= 45
    assert rust_by_key["sp-9104-p2"]["confidence_score"] >= 45
    assert rust_by_key["sp-9107-c01"]["confidence_score"] >= 45
    assert rust_by_key["sp-9107-c20"]["confidence_score"] >= 45
    assert rust_by_key["sp-9109-d01"]["confidence_score"] < 45
    assert rust_by_key["sp-9109-d40"]["confidence_score"] < 45


def _assert_v11_row_parity(rust_by_key: dict, other_by_key: dict, other_label: str) -> None:
    """Assert Rust and SQL/partial rows match identically on scores, tiers, float4 bits, and JSONB logits."""
    assert set(rust_by_key) == set(other_by_key), f"row set vs {other_label}"
    for loc_key, rust_entry in rust_by_key.items():
        other_entry = other_by_key[loc_key]
        assert rust_entry["confidence_score"] == other_entry["confidence_score"], f"{loc_key} vs {other_label}"
        assert rust_entry["confidence_tier"] == other_entry["confidence_tier"], f"{loc_key} tier vs {other_label}"
        assert rust_entry["distinct_payer_count"] == other_entry["distinct_payer_count"]
        if "gbytes" in rust_entry and "gbytes" in other_entry:
            assert rust_entry["gbytes"] == other_entry["gbytes"], f"{loc_key} float4send vs {other_label}"
        else:
            assert rust_entry["global_logit"] == other_entry["global_logit"], f"{loc_key} logit vs {other_label}"
        rust_logits = json.loads(rust_entry["payer_positive_logits"])
        other_logits = json.loads(other_entry["payer_positive_logits"])
        assert rust_logits == other_logits, f"{loc_key} JSONB logits vs {other_label}"
        for flag_key in ("_complete_debit", "_anchored"):
            if flag_key in rust_logits:
                assert type(rust_logits[flag_key]) is int and type(other_logits[flag_key]) is int


async def _assert_exact_table_pair_parity(
    pg_conn: asyncpg.Connection,
    schema: str,
    left_table: str,
    right_table: str,
) -> None:
    """Assert bidirectional bit-exact equality including ``float4send(global_logit)`` between two tables."""
    diff_cnt = await pg_conn.fetchval(
        f"SELECT COUNT(*) FROM ("
        f"(SELECT *, float4send(global_logit) AS gbytes FROM {schema}.{left_table} "
        f"EXCEPT ALL SELECT *, float4send(global_logit) AS gbytes FROM {schema}.{right_table}) "
        f"UNION ALL "
        f"(SELECT *, float4send(global_logit) AS gbytes FROM {schema}.{right_table} "
        f"EXCEPT ALL SELECT *, float4send(global_logit) AS gbytes FROM {schema}.{left_table})"
        f") d"
    )
    assert diff_cnt == 0, f"{left_table} vs {right_table} differed on {diff_cnt} rows"


async def _cleanup_v11_schema(pg_conn, writer, schema: str) -> None:
    """Drop isolated test schema and guarantee both database handles attempt cleanup."""
    try:
        await pg_conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
    finally:
        try:
            await pg_conn.close()
        finally:
            await writer.disconnect()


async def _assert_v11_loo_complete_debit(pg_conn, schema: str) -> None:
    """Verify ``network_loo_scores_update_sql`` handles ``_complete_debit: 1``, malformed values, and double-precision bounds."""
    loo_expr = loo._loo_score_expr("c", has_inline_logits=True)
    for flag_json, expected_score in (
        ('{"HOST:big.example.org": 2.0, "_complete_debit": 1}', 23),
        ('{"HOST:big.example.org": 2.0}', 6),
        ('{"HOST:big.example.org": 2.0, "_complete_debit": "1.0"}', 6),
        ('{"HOST:big.example.org": 2.0, "_complete_debit": true}', 6),
        ('{"HOST:big.example.org": 2.0, "_complete_debit": 0}', 6),
    ):
        actual = await pg_conn.fetchval(
            f"""
            WITH a AS (
                SELECT 1::int AS distinct_payer_count, 'practice'::text AS type, 0::int AS address_source_mask,
                       0.80::real AS global_logit, $1::jsonb AS payer_positive_logits
            ), c AS (SELECT 'HOST:big.example.org'::text AS parent_key, 2.0::double precision AS pos_logit)
            SELECT {loo_expr} FROM a, c
            """,
            flag_json,
        )
        assert actual == expected_score
    # Exercise real `_loo_credit_rows_sql` (network_loo_scores_update_sql) on exact float32-sensitive cutoffs:
    # 44/45 (0.367504 - 0.588398 -> 44, whereas real cast crossed to 45) and 96/97 (5.6779379575783269 - 2.361158 -> 96).
    await pg_conn.execute(f"""
        CREATE TABLE {schema}.offices_bnd (
            location_key text PRIMARY KEY, npi bigint, inferred_npi bigint, building_key text,
            type text, address_source_mask int, distinct_payer_count int,
            global_logit real, payer_positive_logits jsonb
        );
        CREATE TABLE {schema}.geo_bnd (
            location_key text PRIMARY KEY, canonical_network_ids int[], address_precision text,
            confidence_score smallint, network_scores smallint[], max_network_score smallint
        );
        INSERT INTO {schema}.offices_bnd VALUES
            ('bnd-44', 9901, NULL, '1|BND|02001', 'practice', 0, 2,
             (0.36750415933543246::double precision)::real,
             '{{"HOST:big.example.org": 0.588398, "_complete_debit": 1}}'::jsonb),
            ('bnd-96', 9902, NULL, '2|BND|02001', 'practice', 0, 2,
             (5.6779379575783269::double precision)::real,
             '{{"HOST:big.example.org": 2.361158, "_complete_debit": 1}}'::jsonb);
        INSERT INTO {schema}.geo_bnd VALUES
            ('bnd-44', ARRAY[101], 'street', 59, ARRAY[59], 59),
            ('bnd-96', ARRAY[101], 'street', 100, ARRAY[100], 100);
    """)
    await pg_conn.execute(
        loo.network_loo_scores_update_sql(
            f"{schema}.geo_bnd",
            f"{schema}.offices_bnd",
            None,
            "network_parent_map(network_id, parent_key) AS (VALUES (101, 'HOST:big.example.org'))",
            has_inline_logits=True,
        )
    )
    bnd_scores_by_key = {
        rec["location_key"]: list(rec["network_scores"])
        for rec in await pg_conn.fetch(f"SELECT location_key, network_scores FROM {schema}.geo_bnd")
    }
    assert bnd_scores_by_key == {"bnd-44": [44], "bnd-96": [96]}


async def _run_v11_tri_engine_builds(monkeypatch, native, writer, schema: str) -> list[dict]:
    """Run Rust full, SQL full, SQL partial, and pinned Rust partial builds on the same published stats."""
    avail_by_table = {"provider_directory_address_overlay": True, "provider_directory_source": True}
    monkeypatch.setattr(scoring, "DEFAULT_PAYER_CORROBORATION_RUST_ENABLED", True)
    ctx_by_key: dict = {}
    await native._run_payer_corroboration_phase(
        schema,
        "offices",
        context=ctx_by_key,
        affected_group_table=None,
        available=avail_by_table,
        is_address_canon_available=False,
        run_id=None,
    )
    stats_entries = ctx_by_key["payer_source_stats"]
    async with writer.transaction():
        await rust_runner.publish_source_stats(writer, schema, stats_entries)
    monkeypatch.setattr(scoring, "DEFAULT_PAYER_CORROBORATION_RUST_ENABLED", False)
    for stage_table, affected in (("offices_sql", None), ("offices_partial", "affected_npis")):
        await native._run_payer_corroboration_phase(
            schema,
            stage_table,
            context={},
            affected_group_table=affected,
            available=avail_by_table,
            is_address_canon_available=False,
            run_id=None,
        )
    monkeypatch.setattr(scoring, "DEFAULT_PAYER_CORROBORATION_RUST_ENABLED", True)
    partial_rust_ctx_by_key: dict = {}
    await native._run_payer_corroboration_phase(
        schema,
        "offices_partial_rust",
        context=partial_rust_ctx_by_key,
        affected_group_table="affected_npis",
        available=avail_by_table,
        is_address_canon_available=False,
        run_id=None,
    )
    assert partial_rust_ctx_by_key["phase_timings"]["entity-address-unified rust v5 payer corroboration"]["rows"] > 0
    assert "payer_source_stats" not in partial_rust_ctx_by_key
    assert "payer_source_stats_fitted" not in partial_rust_ctx_by_key
    return stats_entries


@pytest.mark.asyncio
async def test_v11_rust_sql_partial_and_loo_consumer_exact_parity_postgres(monkeypatch):
    """Verify Rust CLI, full PG18 SQL, partial PG18 SQL, and network_geo_search LOO match identically."""
    if scoring.resolve_rust_scorer_binary() is None:
        if (
            os.getenv("HLTHPRT_ADDRESS_CORROBORATION_V11_POSTGRES_REQUIRED") == "1"
            or os.getenv("HLTHPRT_ADDRESS_CORROBORATION_V10_POSTGRES_REQUIRED") == "1"
        ):
            pytest.fail("V11 PostgreSQL CI job requires compiled address_corroboration_score binary")
        pytest.skip("requires compiled address_corroboration_score binary")
    dsn, schema = _dsn(), f"v11_parity_{uuid4().hex[:10]}"
    writer = database_for_dsn(dsn)
    native = importlib.import_module("process.entity_address_unified")
    monkeypatch.setattr(native, "db", writer)
    monkeypatch.setattr(rust_runner, "db", None)
    monkeypatch.setattr(candidate_preparation, "semantic_as_of_date", lambda: _PINNED_AS_OF, raising=False)
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_EVIDENCE_SHARDS", "2")
    monkeypatch.setattr(rust_runner, "_DEFAULT_SAMPLE_MOD", 1)
    pg_conn = await asyncpg.connect(dsn.replace("postgresql+asyncpg://", "postgresql://", 1))
    try:
        await _seed_v11_parity_schema(pg_conn, schema)
        stats_entries = await _run_v11_tri_engine_builds(monkeypatch, native, writer, schema)
        assert all(entry["scoring_version"] == scoring.SCORING_VERSION for entry in stats_entries)
        stat_by_key = {(entry["channel"], entry["parent_key"]): entry for entry in stats_entries}
        assert stat_by_key[("f", "HOST:sub.example.org")]["canonical_parent_key"] == "HOST:big.example.org"
        assert stat_by_key[("f", "HOST:zero.example.org")]["llr_pos"] == 0.0
        fam_a = stat_by_key[("f", "HOST:echoa.example.org")]["high_rho_peers"]["_family"]
        assert stat_by_key[("f", "HOST:echob.example.org")]["high_rho_peers"]["_family"] == fam_a
        assert stat_by_key[("f", "HOST:echoc.example.org")]["high_rho_peers"]["_family"] == fam_a
        all_q = f"SELECT *, float4send(global_logit) AS gbytes FROM {schema}.{{tbl}}"
        rust_all_by_key = {entry["location_key"]: entry for entry in await pg_conn.fetch(all_q.format(tbl="offices"))}
        sql_all_by_key = {
            entry["location_key"]: entry for entry in await pg_conn.fetch(all_q.format(tbl="offices_sql"))
        }
        _assert_v11_row_parity(rust_all_by_key, sql_all_by_key, "sql_all_rows")
        spot_rust_by_key = {key: val for key, val in rust_all_by_key.items() if key.startswith("sp-")}
        spot_part_by_key = {
            entry["location_key"]: entry
            for entry in await pg_conn.fetch(
                f"SELECT *, float4send(global_logit) AS gbytes FROM {schema}.offices_partial WHERE location_key LIKE 'sp-%'"
            )
        }
        spot_part_rust_by_key = {
            entry["location_key"]: entry
            for entry in await pg_conn.fetch(
                f"SELECT *, float4send(global_logit) AS gbytes FROM {schema}.offices_partial_rust WHERE location_key LIKE 'sp-%'"
            )
        }
        _assert_v11_spotlight_contracts(spot_rust_by_key)
        _assert_v11_row_parity(spot_rust_by_key, spot_part_by_key, "partial")
        _assert_v11_row_parity(spot_rust_by_key, spot_part_rust_by_key, "partial_rust")
        await _assert_exact_table_pair_parity(pg_conn, schema, "offices_partial", "offices_partial_rust")
        await _assert_exact_table_pair_parity(pg_conn, schema, "offices", "offices_sql")
        await _assert_v11_loo_complete_debit(pg_conn, schema)
    finally:
        await _cleanup_v11_schema(pg_conn, writer, schema)


def _build_cross_channel_extra_rows() -> tuple[list[tuple], list[tuple]]:
    """Build even calibration rows (distinct echo-family parents, non-clones) and odd spotlight NPI 9105."""
    extra_offices, extra_overlays = [], []
    for npi in range(136, 260, 2):
        pri, alt = f"{npi} Main St", f"{npi} Echo Ln"
        p_id, a_id = _uuid(60000 + npi), _uuid(70000 + npi)
        extra_offices.append(
            (f"ce{npi}-p", npi, "individual", pri, "02001", p_id, "primary", 5, date(2025, 1, 1), "BB", 40.4, -73.5)
        )
        extra_offices.append(
            (f"ce{npi}-a", npi, "individual", alt, "02001", a_id, "practice", 0, None, "BB", 40.42, -73.52)
        )
        extra_overlays.extend((npi, pri, "02001", sid, p_id) for sid in ("s_ea", "s_eb", "s_ind1", "s_ind2"))
        extra_overlays.extend((npi, alt, "02001", sid, a_id) for sid in ("s_ea", "s_eb"))
    # Disjoint non-anchor NPIs keep echoa/echob below clone collapse (<75% Jaccard, <85% containment)
    # while preserving Ochiai=1.00 >= 0.85 on their 84 shared sampled NPIs so they share ONE echo family.
    for npi, sid in (*((n, "s_ea") for n in range(260, 320, 2)), *((n, "s_eb") for n in range(320, 380, 2))):
        pri, solo = f"{npi} Main St", f"{npi} Disjoint Ln"
        p_id, s_id = _uuid(60000 + npi), _uuid(80000 + npi)
        extra_offices.append(
            (f"cd{npi}-p", npi, "individual", pri, "02001", p_id, "primary", 5, date(2025, 1, 1), "BB", 40.4, -73.5)
        )
        extra_offices.append(
            (f"cd{npi}-s", npi, "individual", solo, "02001", s_id, "practice", 0, None, "BB", 40.43, -73.53)
        )
        extra_overlays.append((npi, pri, "02001", "s_ind1", p_id))
        extra_overlays.append((npi, solo, "02001", sid, s_id))
    extra_offices.append(
        ("sp-9105-x", 9105, "individual", "500 Cross Rd", "02001", _uuid(91051), "practice", 0, None, "BB", 40.4, -73.5)
    )
    extra_overlays.append((9105, "500 Cross Rd", "02001", "s_ea", _uuid(91051)))
    return extra_offices, extra_overlays


async def _seed_cross_channel_extra_rows(pg_conn, schema: str) -> None:
    """Seed even calibration NPIs for sample_mod=2 and odd spotlight NPI 9105 with cross-channel MRF echo."""
    extra_offices, extra_overlays = _build_cross_channel_extra_rows()
    insert_office = """INSERT INTO {tbl} (
        location_key, npi, entity_type, entity_subtype, first_line, zip5, address_key,
        type, address_source_mask, date_added, state_code, lat, long, address_precision
    ) VALUES ($1, $2, 'npi', $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, 'street')"""
    for tbl in ("offices", "offices_sql", "offices_partial", "offices_partial_rust"):
        await pg_conn.executemany(insert_office.format(tbl=f"{schema}.{tbl}"), extra_offices)
    await pg_conn.executemany(
        f"INSERT INTO {schema}.provider_directory_address_overlay "
        "(npi, first_line, postal_code, source_id, address_key) VALUES ($1, $2, $3, $4, $5)",
        extra_overlays,
    )
    await pg_conn.execute(
        f"INSERT INTO {schema}.mrf_address_evidence "
        "(npi, first_line, postal_code, issuer_id, issuer_name, source_url, address_key) "
        "VALUES (9105, '500 Cross Rd', '02001', 'mrf-eb', 'Echo Beta', "
        "'https://echob.example.org/mrf.json', $1)",
        _uuid(91051),
    )
    await pg_conn.execute(f"INSERT INTO {schema}.affected_npis VALUES (9105)")


@pytest.mark.asyncio
async def test_v11_sample_mod_cross_channel_echo_family_parity_postgres(monkeypatch):
    """Under sample_mod=2, an unsampled MRF echo-family member inherits its FHIR echo family across Rust and SQL."""
    if scoring.resolve_rust_scorer_binary() is None:
        if (
            os.getenv("HLTHPRT_ADDRESS_CORROBORATION_V11_POSTGRES_REQUIRED") == "1"
            or os.getenv("HLTHPRT_ADDRESS_CORROBORATION_V10_POSTGRES_REQUIRED") == "1"
        ):
            pytest.fail("V11 PostgreSQL CI job requires compiled address_corroboration_score binary")
        pytest.skip("requires compiled address_corroboration_score binary")
    dsn, schema = _dsn(), f"v11_xchan_{uuid4().hex[:10]}"
    writer = database_for_dsn(dsn)
    native = importlib.import_module("process.entity_address_unified")
    monkeypatch.setattr(native, "db", writer)
    monkeypatch.setattr(rust_runner, "db", None)
    monkeypatch.setattr(candidate_preparation, "semantic_as_of_date", lambda: _PINNED_AS_OF, raising=False)
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_EVIDENCE_SHARDS", "2")
    monkeypatch.setattr(rust_runner, "_DEFAULT_SAMPLE_MOD", 2)
    pg_conn = await asyncpg.connect(dsn.replace("postgresql+asyncpg://", "postgresql://", 1))
    try:
        await _seed_v11_parity_schema(pg_conn, schema)
        await _seed_cross_channel_extra_rows(pg_conn, schema)
        stats_entries = await _run_v11_tri_engine_builds(monkeypatch, native, writer, schema)
        stat_by_key = {(entry["channel"], entry["parent_key"]): entry for entry in stats_entries}
        assert ("m", "HOST:echob.example.org") in stat_by_key
        assert stat_by_key[("m", "HOST:echob.example.org")]["n_npis"] == 1
        assert (
            stat_by_key[("m", "HOST:echob.example.org")]["high_rho_peers"]["_family"]
            == stat_by_key[("f", "HOST:echoa.example.org")]["high_rho_peers"]["_family"]
        )
        assert stat_by_key[("f", "HOST:echoa.example.org")]["canonical_parent_key"] is None
        assert stat_by_key[("f", "HOST:echob.example.org")]["canonical_parent_key"] is None
        assert (
            stat_by_key[("f", "HOST:echoa.example.org")]["high_rho_peers"]["_family"]
            == stat_by_key[("f", "HOST:echob.example.org")]["high_rho_peers"]["_family"]
        )
        rust_all_by_key = {
            entry["location_key"]: entry for entry in await pg_conn.fetch(f"SELECT * FROM {schema}.offices")
        }
        sql_all_by_key = {
            entry["location_key"]: entry for entry in await pg_conn.fetch(f"SELECT * FROM {schema}.offices_sql")
        }
        spot_9105 = rust_all_by_key["sp-9105-x"]
        assert spot_9105["distinct_fhir_payer_count"] == 1
        assert spot_9105["distinct_mrf_only_payer_count"] == 1
        assert spot_9105["distinct_payer_count"] == 2
        _assert_v11_row_parity(rust_all_by_key, sql_all_by_key, "sql_sample_mod_2")
        spot_part_by_key = {
            entry["location_key"]: entry
            for entry in await pg_conn.fetch(f"SELECT * FROM {schema}.offices_partial WHERE location_key = 'sp-9105-x'")
        }
        spot_part_rust_by_key = {
            entry["location_key"]: entry
            for entry in await pg_conn.fetch(
                f"SELECT * FROM {schema}.offices_partial_rust WHERE location_key = 'sp-9105-x'"
            )
        }
        _assert_v11_row_parity({"sp-9105-x": rust_all_by_key["sp-9105-x"]}, spot_part_by_key, "partial_9105")
        _assert_v11_row_parity({"sp-9105-x": rust_all_by_key["sp-9105-x"]}, spot_part_rust_by_key, "partial_rust_9105")
    finally:
        await _cleanup_v11_schema(pg_conn, writer, schema)
