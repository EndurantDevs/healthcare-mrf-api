# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Synthetic V10-C (PPCC-Cont, stale-primary revocation, FullMargin, LOO) tests."""

from __future__ import annotations

import importlib
import json
import math
import os
from datetime import date
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import asyncpg
import pytest

from process import address_corroboration_phase as corr_phase
from process import address_corroboration_rust_runner as rust_runner
from process import address_corroboration_scoring as scoring
from process import address_corroboration_v8_sql as v8_sql
from process import address_corroboration_v10 as v10
from process import entity_address_candidate_preparation as candidate_preparation
from process import entity_address_native_publication as native_pub
from process import network_geo_search_loo as loo
from tests.ptg2_v4_stale_metadata_postgres_support import database_for_dsn
from tests.test_address_corroboration_premise_postgres import _install_v9_canon_functions

_PINNED_AS_OF = date(2026, 12, 17)
_CALIBRATION_SOURCES = ("src_p1", "src_p2", "src_p3", "src_p4", "src_p5")
_EXTRA_SOURCES = ("src_q1", "src_q2", "src_q3", "src_q4", "src_q5", "src_q6", "src_q7")
_TIE17_SOURCES = tuple(f"src_t{idx}" for idx in range(1, 18))


def _uuid(seed: int) -> UUID:
    """Return a deterministic synthetic UUID from an integer seed."""
    return UUID(int=seed)


_REVOCATION_OFFICE_ROWS: tuple[tuple, ...] = (
    (
        "s9001-pri",
        9001,
        "individual",
        "100 Maple Ave Ste 10",
        "02001",
        _uuid(90011),
        "primary",
        1,
        date(2020, 1, 1),
        "BB",
        40.400,
        -73.500,
    ),
    ("s9001-sec", 9001, "individual", "200 Oak Ave", "02001", _uuid(90012), "practice", 0, None, "BB", 40.410, -73.505),
    (
        "s9002-aa",
        9002,
        "individual",
        "10 Cedar St",
        "01001",
        _uuid(90021),
        "primary",
        1,
        date(2019, 1, 1),
        "AA",
        40.000,
        -74.000,
    ),
    (
        "s9002-bb",
        9002,
        "individual",
        "20 Birch Park",
        "02001",
        _uuid(90022),
        "practice",
        4,
        None,
        "BB",
        40.400,
        -73.500,
    ),
    (
        "s9003-aa",
        9003,
        "individual",
        "30 Pine St",
        "01001",
        _uuid(90031),
        "primary",
        1,
        date(2019, 1, 1),
        "AA",
        40.000,
        -74.000,
    ),
    ("s9003-bb", 9003, "individual", "40 Spruce Rd", "02001", _uuid(90032), "practice", 4, None, "BB", 40.400, -73.500),
    (
        "s9004-aa",
        9004,
        "individual",
        "50 Willow St",
        "01001",
        _uuid(90041),
        "primary",
        1,
        date(2019, 1, 1),
        "AA",
        40.000,
        -74.000,
    ),
    (
        "s9004-bb",
        9004,
        "individual",
        "60 Aspen Park",
        "02001",
        _uuid(90042),
        "practice",
        4,
        None,
        "BB",
        40.400,
        -73.500,
    ),
    (
        "s9005-zero",
        9005,
        "individual",
        "10 Null Rd",
        "02001",
        _uuid(90051),
        "primary",
        1,
        date(2020, 1, 1),
        "BB",
        0.0,
        0.0,
    ),
    (
        "s9005-real",
        9005,
        "individual",
        "20 Harbor Rd",
        "02001",
        _uuid(90052),
        "practice",
        0,
        None,
        "BB",
        40.400,
        -73.500,
    ),
    (
        "s9010-pri",
        9010,
        "individual",
        "70 Plaza Dr Ste 100",
        "01001",
        _uuid(90101),
        "primary",
        1,
        date(2019, 1, 1),
        "AA",
        40.000,
        -74.000,
    ),
    (
        "s9010-sib",
        9010,
        "individual",
        "70 Plaza Dr Ste 200",
        "01001",
        _uuid(90102),
        "practice",
        0,
        None,
        "AA",
        40.000,
        -74.000,
    ),
    (
        "s9010-bb",
        9010,
        "individual",
        "80 Summit Way",
        "02001",
        _uuid(90103),
        "practice",
        4,
        None,
        "BB",
        40.400,
        -73.500,
    ),
    (
        "s9011-aa",
        9011,
        "individual",
        "11 Ungeo St",
        "01001",
        _uuid(90111),
        "primary",
        1,
        date(2019, 1, 1),
        "AA",
        None,
        None,
    ),
    ("s9011-bb", 9011, "individual", "22 Ungeo Ave", "02001", _uuid(90112), "practice", 4, None, "BB", None, None),
    (
        "s9012-aa",
        9012,
        "individual",
        "12 Reg St",
        "01001",
        _uuid(90121),
        "primary",
        1,
        date(2019, 1, 1),
        "AA",
        40.000,
        -74.000,
    ),
    ("s9012-bb", 9012, "individual", "24 Reg Ave", "02001", _uuid(90122), "practice", 16, None, "BB", 40.400, -73.500),
    (
        "s9013-aa",
        9013,
        "individual",
        "13 RegM St",
        "01001",
        _uuid(90131),
        "primary",
        1,
        date(2019, 1, 1),
        "AA",
        40.000,
        -74.000,
    ),
    ("s9013-bb", 9013, "individual", "26 RegM Ave", "02001", _uuid(90132), "practice", 16, None, "BB", 40.400, -73.500),
)

_REVOCATION_OVERLAY_ROWS: tuple[tuple, ...] = (
    (9001, "100 Maple Ave Ste 10", "02001", "src_p1", _uuid(90011)),
    (9001, "200 Oak Ave", "02001", "src_p4", _uuid(90012)),
    (9001, "200 Oak Ave", "02001", "src_p5", _uuid(90012)),
    (9002, "10 Cedar St", "01001", "src_p1", _uuid(90021)),
    (9002, "20 Birch Park", "02001", "src_p1", _uuid(90022)),
    (9002, "20 Birch Park", "02001", "src_p2", _uuid(90022)),
    (9002, "20 Birch Park", "02001", "src_p3", _uuid(90022)),
    (9003, "40 Spruce Rd", "02001", "src_p1", _uuid(90032)),
    (9003, "40 Spruce Rd", "02001", "src_p2", _uuid(90032)),
    (9004, "50 Willow St", "01001", "src_p1", _uuid(90041)),
    (9004, "60 Aspen Park", "02001", "src_p1", _uuid(90042)),
    (9004, "60 Aspen Park", "02001", "src_p2", _uuid(90042)),
    (9004, "60 Aspen Park", "02001", "src_p3", _uuid(90042)),
    (9005, "20 Harbor Rd", "02001", "src_p1", _uuid(90052)),
    (9010, "70 Plaza Dr Ste 200", "01001", "src_p1", _uuid(90102)),
    (9010, "80 Summit Way", "02001", "src_p1", _uuid(90103)),
    (9010, "80 Summit Way", "02001", "src_p2", _uuid(90103)),
    (9010, "80 Summit Way", "02001", "src_p3", _uuid(90103)),
    (9011, "22 Ungeo Ave", "02001", "src_p1", _uuid(90112)),
    (9011, "22 Ungeo Ave", "02001", "src_p2", _uuid(90112)),
    (9012, "24 Reg Ave", "02001", "src_p1", _uuid(90122)),
    (9012, "24 Reg Ave", "02001", "src_bb_only", _uuid(90122)),
    (9013, "26 RegM Ave", "02001", "src_p1", _uuid(90132)),
    (9013, "26 RegM Ave", "02001", "src_bb_only", _uuid(90132)),
)

_REVOCATION_NPI_DATES: tuple[tuple, ...] = (
    (9002, date(2021, 12, 17), None),
    (9003, date(2019, 6, 1), None),
    (9004, date(2021, 12, 18), None),
    (9010, date(2019, 6, 1), None),
)

_MARGIN_ORG_OFFICE_ROWS: tuple[tuple, ...] = (
    (
        "s9006-hq",
        9006,
        "organization",
        "100 Org Way",
        "02001",
        _uuid(90061),
        "primary",
        5,
        date(2025, 1, 1),
        "BB",
        40.400,
        -73.500,
    ),
    (
        "s9006-s1",
        9006,
        "organization",
        "200 Branch Rd",
        "02001",
        _uuid(90062),
        "practice",
        0,
        None,
        "BB",
        40.410,
        -73.500,
    ),
    (
        "s9006-s2",
        9006,
        "organization",
        "300 Clinic Rd",
        "02001",
        _uuid(90063),
        "practice",
        0,
        None,
        "BB",
        40.420,
        -73.500,
    ),
    (
        "s9007-hub",
        9007,
        "individual",
        "10 Hub St",
        "02001",
        _uuid(90071),
        "primary",
        5,
        date(2025, 1, 1),
        "BB",
        40.400,
        -73.500,
    ),
    ("s9007-sat", 9007, "individual", "20 Sat St", "02001", _uuid(90072), "practice", 0, None, "BB", 40.410, -73.500),
    (
        "s9008-hub",
        9008,
        "individual",
        "10 Peak Rd",
        "02001",
        _uuid(90081),
        "primary",
        5,
        date(2020, 1, 1),
        "BB",
        40.400,
        -73.500,
    ),
    ("s9008-edge", 9008, "individual", "20 Edge Rd", "02001", _uuid(90082), "practice", 0, None, "BB", 40.410, -73.500),
    ("s9009-a", 9009, "individual", "10 SatA Way", "02001", _uuid(90091), "practice", 0, None, "BB", 40.400, -73.500),
    ("s9009-b", 9009, "individual", "20 SatB Way", "02001", _uuid(90092), "practice", 0, None, "BB", 40.410, -73.500),
)

_MARGIN_ORG_OVERLAY_ROWS: tuple[tuple, ...] = (
    (9006, "100 Org Way", "02001", "src_p1", _uuid(90061)),
    (9006, "100 Org Way", "02001", "src_p2", _uuid(90061)),
    (9006, "100 Org Way", "02001", "src_p3", _uuid(90061)),
    (9006, "200 Branch Rd", "02001", "src_p4", _uuid(90062)),
    (9006, "300 Clinic Rd", "02001", "src_p4", _uuid(90063)),
    (9006, "300 Clinic Rd", "02001", "src_p5", _uuid(90063)),
    (9007, "10 Hub St", "02001", "src_p1", _uuid(90071)),
    (9007, "10 Hub St", "02001", "src_p3", _uuid(90071)),
    (9007, "10 Hub St", "02001", "src_p4", _uuid(90071)),
    (9007, "10 Hub St", "02001", "src_p5", _uuid(90071)),
    (9007, "20 Sat St", "02001", "src_p1", _uuid(90072)),
    (9007, "20 Sat St", "02001", "src_p2", _uuid(90072)),
    (9007, "999 Offstage Way", "02001", "src_p5", _uuid(90079)),
    (9008, "10 Peak Rd", "02001", "src_p2", _uuid(90081)),
    (9008, "10 Peak Rd", "02001", "src_p3", _uuid(90081)),
    (9008, "10 Peak Rd", "02001", "src_p4", _uuid(90081)),
    (9008, "20 Edge Rd", "02001", "src_p1", None),
    (9008, "20 Edge Rd", "02001", "src_p2", None),
    (9008, "20 Edge Rd", "02001", "src_p3", None),
    (9008, "20 Edge Rd", "02001", "src_p4", None),
    (9009, "10 SatA Way", "02001", "src_p1", None),
)


def _dsn() -> str:
    """Return the configured PostgreSQL test DSN, failing closed when CI requires it."""
    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN") or os.getenv("HLTHPRT_PROVIDER_DIRECTORY_PROJECTION_POSTGRES_DSN")
    if not dsn:
        if os.getenv("HLTHPRT_ADDRESS_CORROBORATION_V10_POSTGRES_REQUIRED") == "1":
            pytest.fail("V10 PostgreSQL CI job requires NETWORK_REGISTRY_TEST_DSN or projection Postgres DSN")
        pytest.skip("requires a PostgreSQL test DSN")
    return dsn


def _rel_tuple(p_val: float, q_val: float) -> tuple[float, float, float]:
    """Return f32-quantized ``(p, q, llr_neg)`` for unit tests."""
    rel = scoring.SourceReliability(p=p_val, q=q_val, avg_locs_per_npi=2.0, n_npis=500)
    return (
        v10.quantize_f32_for_storage(rel.p),
        v10.quantize_f32_for_storage(rel.q),
        v10.quantize_f32_for_storage(rel.llr_neg),
    )


def _assert_ppcc_bridge_recomputation(
    rel_by_payer: dict[tuple[str, str], tuple[float, float, float]],
    states: list[str],
) -> None:
    """Assert bridge vs disjoint PPCC silence LOO debits match exact recomputation."""
    present_by_payer = {
        ("f", "P1"): frozenset({0, 1}),
        ("f", "P2"): frozenset({0}),
        ("f", "P3"): frozenset({1}),
        ("f", "P4"): frozenset({1}),
        ("f", "P5"): frozenset({1}),
    }
    full_b, ppcc_b, debits_by_payer = v10.compute_ppcc_silence_py(
        0,
        is_org=False,
        building_states=states,
        present_by_payer=present_by_payer,
        positive_by_payer=present_by_payer,
        rel_by_payer=rel_by_payer,
    )
    assert ppcc_b > full_b
    assert debits_by_payer[("f", "P1")] < 0.0
    assert debits_by_payer[("f", "P2")] > 0.0
    for removed in (("f", "P1"), ("f", "P2")):
        rem_present_by_payer = {key: val for key, val in present_by_payer.items() if key != removed}
        rem_rel_by_payer = {key: val for key, val in rel_by_payer.items() if key != removed}
        _, without_ppcc, _ = v10.compute_ppcc_silence_py(
            0,
            is_org=False,
            building_states=states,
            present_by_payer=rem_present_by_payer,
            positive_by_payer=rem_present_by_payer,
            rel_by_payer=rem_rel_by_payer,
        )
        assert debits_by_payer[removed] == pytest.approx(ppcc_b - without_ppcc, abs=1e-12)


def test_v10_ppcc_bridge_signed_loo_and_oracle_normalization():
    """Verify PPCC signed LOO, monotonic clamp, org gate, stage-scoping, and f32 rounding."""
    rel = _rel_tuple(0.75, 0.15)
    rel_by_payer = {("f", f"P{idx}"): rel for idx in range(1, 6)}
    states = ["AA", "AA", "AA"]

    assert v10.quantize_f32_for_storage(0.6953125) == pytest.approx(0.6953129768, abs=1e-9)

    full_0, ppcc_0, debits_0 = v10.compute_ppcc_silence_py(
        0,
        is_org=False,
        building_states=states,
        present_by_payer={("f", "P1"): frozenset({1}), ("f", "P2"): frozenset({1})},
        positive_by_payer={("f", "P1"): frozenset({1}), ("f", "P2"): frozenset({1})},
        rel_by_payer={("f", "P1"): rel, ("f", "P2"): rel},
    )
    assert ppcc_0 == pytest.approx(full_0, abs=1e-12) and debits_0 == {}

    # Off-stage building index 99 must not inflate pair overlap in stage-scoped PPCC.
    _, ppcc_offstage, _ = v10.compute_ppcc_silence_py(
        0,
        is_org=False,
        building_states=["AA"],
        present_by_payer={("f", "P1"): frozenset({0, 99}), ("f", "P2"): frozenset({99})},
        positive_by_payer={("f", "P1"): frozenset({0, 99}), ("f", "P2"): frozenset({99})},
        rel_by_payer={("f", "P1"): rel, ("f", "P2"): rel},
    )
    expected_disjoint = v10.llr_neg_at_pi(*rel, v10.SILENCE_COCONTRACT_PRIOR / (v10.SILENCE_COCONTRACT_PRIOR + 1.0))
    assert ppcc_offstage == pytest.approx(expected_disjoint, abs=1e-12)

    _assert_ppcc_bridge_recomputation(rel_by_payer, states)

    org2_by_payer = {
        ("f", "P1"): frozenset({0}),
        ("f", "P2"): frozenset({0}),
        ("f", "P3"): frozenset({1}),
        ("f", "P4"): frozenset({1}),
    }
    full_org2, ppcc_org2, debits_org2 = v10.compute_ppcc_silence_py(
        0,
        is_org=True,
        building_states=states,
        present_by_payer=org2_by_payer,
        positive_by_payer=org2_by_payer,
        rel_by_payer={key: rel for key in org2_by_payer},
    )
    assert ppcc_org2 > full_org2
    assert debits_org2[("f", "P1")] == pytest.approx(ppcc_org2 - full_org2, abs=1e-12)


def test_v10_monotonic_loo_clamp_on_weak_bridge_payer():
    """Verify a weak bridge payer yields negative PPCC silence delta before monotonic LOO clamping."""
    weak_bridge = _rel_tuple(0.70, 0.22)
    full_b, ppcc_b, bridge_debits_by_payer = v10.compute_ppcc_silence_py(
        0,
        is_org=False,
        building_states=["AA", "AA", "AA"],
        present_by_payer={("f", "P1"): frozenset({0, 1}), ("f", "P2"): frozenset({0}), ("f", "P3"): frozenset({1})},
        positive_by_payer={("f", "P1"): frozenset({0, 1}), ("f", "P2"): frozenset({0}), ("f", "P3"): frozenset({1})},
        rel_by_payer={("f", "P1"): weak_bridge, ("f", "P2"): weak_bridge, ("f", "P3"): weak_bridge},
    )
    assert ppcc_b > full_b
    # Removing bridge P1 relaxes site-0 PPCC silence further (cur_neg - wo_neg < 0).
    assert bridge_debits_by_payer[("f", "P1")] < -0.005
    assert bridge_debits_by_payer[("f", "P2")] > 0.0


def _mk_bldg(
    *,
    has_pri: bool = False,
    has_recent_pri: bool = False,
    has_doc: bool = False,
    has_pecos: bool = False,
    geo: tuple[float, float] | None = None,
    state: str | None = None,
    payers: tuple[str, ...] = (),
) -> v10.PyRevokeBuilding:
    """Build a synthetic ``PyRevokeBuilding`` fixture."""
    payer_keys = frozenset(("f", payer) for payer in payers)
    return v10.PyRevokeBuilding(
        has_pri=has_pri,
        has_recent_pri=has_recent_pri,
        has_doc=has_doc,
        has_pecos=has_pecos,
        geo=geo,
        state=state,
        present_payers=payer_keys,
        positive_payers=payer_keys,
    )


def test_v10_revocation_guard_matrix():
    """Verify every V10 stale-primary revocation branch, Null-Island handling, and veto."""
    pri_1 = _mk_bldg(has_pri=True, geo=(40.000, -74.000), state="AA", payers=("P1",))
    doc_3 = _mk_bldg(has_doc=True, geo=(40.400, -73.500), state="BB", payers=("P1", "P2", "P3"))
    assert v10.should_revoke_stale_primary_py([pri_1, doc_3], is_stale_60m_registry=True) is True
    assert v10.should_revoke_stale_primary_py([pri_1, doc_3], is_stale_60m_registry=False) is False
    assert (
        v10.should_revoke_stale_primary_py(
            [pri_1, doc_3], has_recent_registry_activity=True, is_stale_60m_registry=True
        )
        is False
    )
    assert v10.should_revoke_stale_primary_py([pri_1, doc_3], is_organization=True, is_stale_60m_registry=True) is False
    assert (
        v10.should_revoke_stale_primary_py(
            [pri_1, doc_3],
            is_stale_60m_registry=True,
            is_regionally_skipped=lambda _ch, payer, st: st == "AA" and payer in {"P2", "P3"},
        )
        is False
    )
    no_overlap = _mk_bldg(has_doc=True, geo=(40.400, -73.500), state="BB", payers=("P2", "P3", "P4"))
    assert v10.should_revoke_stale_primary_py([pri_1, no_overlap], is_stale_60m_registry=True) is False
    far_same_state = _mk_bldg(has_doc=True, geo=(41.500, -74.000), state="AA", payers=("P2", "P3", "P4"))
    assert v10.should_revoke_stale_primary_py([pri_1, far_same_state], is_stale_60m_registry=True) is True
    pri_0_zero = _mk_bldg(has_pri=True, geo=(0.0, 0.0), state="AA")
    same_state_doc_2 = _mk_bldg(has_doc=True, geo=(40.400, -73.500), state="AA", payers=("P1", "P2"))
    assert v10.should_revoke_stale_primary_py([pri_0_zero, same_state_doc_2]) is False
    same_state_doc_3 = _mk_bldg(has_doc=True, geo=(40.400, -73.500), state="AA", payers=("P1", "P2", "P3"))
    assert v10.should_revoke_stale_primary_py([pri_0_zero, same_state_doc_3]) is True


def _append_calibration_fixtures(
    offices: list[tuple],
    overlay_rows: list[tuple],
    mrf_rows: list[tuple],
) -> None:
    """Append deterministic synthetic calibration NPIs (8000..8149) for EM fitting."""
    for idx in range(150):
        npi = 8000 + idx
        state_code, zip5, lat, lon = ("AA", "01001", 40.000, -74.000) if idx < 50 else ("BB", "02001", 40.400, -73.500)
        primary_key, decoy_key = _uuid(20_000 + idx * 2), _uuid(20_001 + idx * 2)
        offices.append(
            (
                f"cal-{npi}-p",
                npi,
                "individual",
                "100 Alpha St",
                zip5,
                primary_key,
                "primary",
                5,
                None,
                state_code,
                lat,
                lon,
            )
        )
        offices.append(
            (
                f"cal-{npi}-d",
                npi,
                "individual",
                "999 Decoy Rd",
                zip5,
                decoy_key,
                "practice",
                0,
                None,
                state_code,
                lat + 0.03,
                lon,
            )
        )
        for src_idx, src in enumerate(_CALIBRATION_SOURCES):
            if (idx + src_idx) % 6 != 0:
                overlay_rows.append((npi, "100 Alpha St", zip5, src, primary_key))
            if (idx + src_idx) % 7 == 0:
                overlay_rows.append((npi, "999 Decoy Rd", zip5, src, decoy_key))
        if idx % 5 != 0:
            mrf_rows.append((npi, "100 Alpha St", zip5, "mrf-issuer-1", "Market Plan One", primary_key))
        if idx >= 50:
            overlay_rows.append((npi, "100 Alpha St", zip5, "src_bb_only", primary_key))
            if idx >= 130:
                overlay_rows.append((npi, "999 Decoy Rd", zip5, "src_bb_only", decoy_key))


def _append_credit_tie_fixtures(offices: list[tuple], overlay_rows: list[tuple]) -> None:
    """Append synthetic 9014 ((16,25,64)->0.58) and 9015 (8x1+8x25+1x64->9.73) credit fixtures."""
    for loc_idx in range(64):
        street, addr_key = f"{100 + loc_idx} Fanout Rd", _uuid(901400 + loc_idx)
        offices.append(
            (
                f"s9014-{loc_idx:02d}",
                9014,
                "organization",
                street,
                "02001",
                addr_key,
                "practice",
                0,
                None,
                "BB",
                40.400,
                -73.500,
            )
        )
        overlay_rows.append((9014, street, "02001", _EXTRA_SOURCES[0], addr_key))
        if loc_idx < 25:
            overlay_rows.append((9014, street, "02001", _EXTRA_SOURCES[1], addr_key))
        if loc_idx < 16:
            overlay_rows.append((9014, street, "02001", _EXTRA_SOURCES[2], addr_key))
    for loc_idx in range(64):
        street, addr_key = f"{200 + loc_idx} Tie Rd", _uuid(901500 + loc_idx)
        offices.append(
            (
                f"s9015-{loc_idx:02d}",
                9015,
                "organization",
                street,
                "02001",
                addr_key,
                "practice",
                0,
                None,
                "BB",
                40.400,
                -73.500,
            )
        )
        overlay_rows.append((9015, street, "02001", _TIE17_SOURCES[0], addr_key))
        if loc_idx < 25:
            for src in _TIE17_SOURCES[1:9]:
                overlay_rows.append((9015, street, "02001", src, addr_key))
        if loc_idx == 0:
            for src in _TIE17_SOURCES[9:17]:
                overlay_rows.append((9015, street, "02001", src, addr_key))


def _append_spotlight_fixtures(
    offices: list[tuple],
    overlay_rows: list[tuple],
    mrf_rows: list[tuple],
    npi_dates: list[tuple],
) -> None:
    """Append synthetic spotlight rows (9001..9015) covering every V10-C mechanism."""
    offices.extend(_REVOCATION_OFFICE_ROWS)
    offices.extend(_MARGIN_ORG_OFFICE_ROWS)
    overlay_rows.extend(_REVOCATION_OVERLAY_ROWS)
    overlay_rows.extend(_MARGIN_ORG_OVERLAY_ROWS)
    common_9009 = ("src_p2", "src_p3", "src_p4", "src_p5", "src_bb_only", *_EXTRA_SOURCES)
    for src in common_9009:
        overlay_rows.append((9009, "10 SatA Way", "02001", src, None))
        overlay_rows.append((9009, "20 SatB Way", "02001", src, None))
    mrf_rows.append((9013, "26 RegM Ave", "02001", "mrf-issuer-1", "Market Plan One", _uuid(90132)))
    _append_credit_tie_fixtures(offices, overlay_rows)
    npi_dates.extend(_REVOCATION_NPI_DATES)


_V10_SCHEMA_DDL = """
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


async def _create_v10_schema_tables(pg_conn, schema: str) -> None:
    """Create minimal schema tables for V10 corroboration parity and SQL tests."""
    await pg_conn.execute(_V10_SCHEMA_DDL.format(schema=schema))
    source_rows = [
        ("src_p1", "Payer One"),
        ("src_p2", "Payer Two"),
        ("src_p3", "Payer Three"),
        ("src_p4", "Payer Four"),
        ("src_p5", "Payer Five"),
        ("src_bb_only", "BB Regional"),
        *((src, f"Extra {idx}") for idx, src in enumerate(_EXTRA_SOURCES, start=1)),
        *((src, f"Tie {idx:02d}") for idx, src in enumerate(_TIE17_SOURCES, start=1)),
    ]
    await pg_conn.executemany(
        f"INSERT INTO {schema}.provider_directory_source (source_id, org_name) VALUES ($1, $2)", source_rows
    )
    await _install_v9_canon_functions(pg_conn, schema)


async def _seed_v10_parity_schema(pg_conn, schema: str) -> None:
    """Populate deterministic synthetic fixtures across offices, overlay, MRF, and npi dates."""
    offices: list[tuple] = []
    overlay_rows: list[tuple] = []
    mrf_rows: list[tuple] = []
    npi_dates: list[tuple] = []
    _append_calibration_fixtures(offices, overlay_rows, mrf_rows)
    _append_spotlight_fixtures(offices, overlay_rows, mrf_rows, npi_dates)
    await _create_v10_schema_tables(pg_conn, schema)
    insert_office = """INSERT INTO {tbl} (
        location_key, npi, entity_type, entity_subtype, first_line, zip5, address_key,
        type, address_source_mask, date_added, state_code, lat, long, address_precision
    ) VALUES ($1, $2, 'npi', $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, 'street')"""
    for tbl in ("offices", "offices_sql", "offices_partial"):
        await pg_conn.executemany(insert_office.format(tbl=f"{schema}.{tbl}"), offices)
    await pg_conn.executemany(
        f"INSERT INTO {schema}.provider_directory_address_overlay "
        "(npi, first_line, postal_code, source_id, address_key) VALUES ($1, $2, $3, $4, $5)",
        overlay_rows,
    )
    await pg_conn.executemany(
        f"INSERT INTO {schema}.mrf_address_evidence "
        "(npi, first_line, postal_code, issuer_id, issuer_name, address_key) VALUES ($1, $2, $3, $4, $5, $6)",
        mrf_rows,
    )
    await pg_conn.executemany(
        f"INSERT INTO {schema}.npi (npi, last_update_date, certification_date) VALUES ($1, $2, $3)",
        npi_dates,
    )
    affected_rows = [(npi,) for npi in range(9001, 9016)]
    await pg_conn.executemany(f"INSERT INTO {schema}.affected_npis VALUES ($1)", affected_rows)


def _assert_spotlight_contracts(rows_by_key: dict) -> None:
    """Assert behavioral contracts on every V10-C spotlight provider."""
    assert rows_by_key["s9001-sec"]["confidence_score"] >= 45
    assert rows_by_key["s9001-pri"]["confidence_score"] > rows_by_key["s9002-aa"]["confidence_score"]
    assert rows_by_key["s9002-aa"]["confidence_score"] < 45
    assert json.loads(rows_by_key["s9002-aa"]["payer_positive_logits"])["_anchored"] == 0
    assert rows_by_key["s9002-bb"]["confidence_score"] >= 45
    assert json.loads(rows_by_key["s9003-aa"]["payer_positive_logits"]) == {"_anchored": 0}
    assert json.loads(rows_by_key["s9004-aa"]["payer_positive_logits"])["_anchored"] == 1
    assert rows_by_key["s9006-s2"]["global_logit"] > rows_by_key["s9006-s1"]["global_logit"]
    sat_logits = json.loads(rows_by_key["s9007-sat"]["payer_positive_logits"])
    assert sat_logits["ORG:PAYER_ONE"] < sat_logits["ORG:PAYER_TWO"]
    edge_logits = json.loads(rows_by_key["s9008-edge"]["payer_positive_logits"])
    assert rows_by_key["s9008-edge"]["confidence_score"] >= 45 and "_raw_logit" not in edge_logits
    assert edge_logits["ORG:PAYER_ONE"] > edge_logits["ORG:PAYER_TWO"] + 0.5
    assert json.loads(rows_by_key["s9010-pri"]["payer_positive_logits"])["_anchored"] == 0
    assert "_suite_pivotal_parent" not in json.loads(rows_by_key["s9010-sib"]["payer_positive_logits"])
    assert json.loads(rows_by_key["s9011-aa"]["payer_positive_logits"]) == {"_anchored": 0}
    assert json.loads(rows_by_key["s9012-aa"]["payer_positive_logits"]) == {}
    assert json.loads(rows_by_key["s9013-aa"]["payer_positive_logits"]) == {"_anchored": 0}
    assert rows_by_key["s9014-00"]["fhir_payer_credit"] == Decimal("0.58")
    assert rows_by_key["s9014-63"]["fhir_payer_credit"] == Decimal("0.13")
    assert rows_by_key["s9015-00"]["fhir_payer_credit"] == Decimal("9.73")


def _assert_engine_row_parity(base_by_key: dict, other_by_key: dict, label: str) -> None:
    """Assert strict 1e-5 parity on every row, credit, score, tier, hospital flag, and LOO JSONB key."""
    assert set(base_by_key) == set(other_by_key), label
    for loc_key, base_row in base_by_key.items():
        other_row = other_by_key[loc_key]
        assert base_row["building_key"] == other_row["building_key"], (loc_key, label)
        assert base_row["confidence_score"] == other_row["confidence_score"], (loc_key, label)
        assert base_row["confidence_tier"] == other_row["confidence_tier"], (loc_key, label)
        assert base_row["is_hospital_facility"] == other_row["is_hospital_facility"], (loc_key, label)
        assert base_row["distinct_payer_count"] == other_row["distinct_payer_count"], (loc_key, label)
        assert base_row["distinct_fhir_payer_count"] == other_row["distinct_fhir_payer_count"], (loc_key, label)
        assert base_row["distinct_mrf_only_payer_count"] == other_row["distinct_mrf_only_payer_count"], (loc_key, label)
        assert base_row["fhir_payer_credit"] == other_row["fhir_payer_credit"], (loc_key, label)
        assert base_row["mrf_only_payer_credit"] == other_row["mrf_only_payer_credit"], (loc_key, label)
        assert base_row["min_payer_npi_location_count"] == other_row["min_payer_npi_location_count"], (loc_key, label)
        assert base_row["global_logit"] == pytest.approx(other_row["global_logit"], abs=1e-5), (loc_key, label)
        base_logits = json.loads(base_row["payer_positive_logits"] or "{}")
        other_logits = json.loads(other_row["payer_positive_logits"] or "{}")
        assert set(base_logits) == set(other_logits), (loc_key, label, base_logits, other_logits)
        for pkey, base_val in base_logits.items():
            assert base_val == pytest.approx(other_logits[pkey], abs=1e-5), (loc_key, label, pkey)


async def _fetch_rows_by_key(pg_conn, schema: str, table_name: str, *, where_sql: str = "") -> dict:
    """Fetch rows from ``schema.table_name`` keyed by ``location_key``."""
    fetched = await pg_conn.fetch(f"SELECT * FROM {schema}.{table_name} {where_sql}")
    return {office_row["location_key"]: office_row for office_row in fetched}


async def _run_loo_consumer(pg_conn, schema: str, source_table: str, geo_table: str) -> dict[str, list[int] | None]:
    """Run ``network_loo_scores_update_sql`` across spotlight offices and all eight mapped networks."""
    await pg_conn.execute(f"""
        DROP TABLE IF EXISTS {schema}.{geo_table};
        CREATE TABLE {schema}.{geo_table} (
            location_key text PRIMARY KEY, canonical_network_ids int[], address_precision text,
            confidence_score smallint, network_scores smallint[], max_network_score smallint
        );
        INSERT INTO {schema}.{geo_table} (
            location_key, canonical_network_ids, address_precision, confidence_score, network_scores
        )
        SELECT location_key, ARRAY[101, 102, 103, 104, 105, 106, 107, 108], address_precision, confidence_score,
               ARRAY[confidence_score, confidence_score, confidence_score, confidence_score,
                     confidence_score, confidence_score, confidence_score, confidence_score]
          FROM {schema}.{source_table}
         WHERE location_key LIKE 's90%'
           AND (location_key NOT LIKE 's9014-%' OR location_key IN ('s9014-00', 's9014-63'))
           AND (location_key NOT LIKE 's9015-%' OR location_key = 's9015-00');
    """)
    update_loo = loo.network_loo_scores_update_sql(
        f"{schema}.{geo_table}",
        f"{schema}.{source_table}",
        None,
        (
            "network_parent_map(network_id, parent_key) AS (VALUES "
            "(101, 'ORG:PAYER_ONE'), (102, 'ORG:PAYER_TWO'), (103, 'ORG:PAYER_THREE'), "
            "(104, 'ORG:PAYER_FOUR'), (105, 'ORG:PAYER_FIVE'), "
            "(106, 'ORG:EXTRA_1'), (107, 'ORG:EXTRA_2'), (108, 'ORG:EXTRA_3'))"
        ),
        has_inline_logits=True,
    )
    await pg_conn.execute(update_loo)
    fetched = await pg_conn.fetch(f"SELECT location_key, network_scores FROM {schema}.{geo_table}")
    return {
        geo_row["location_key"]: (list(geo_row["network_scores"]) if geo_row["network_scores"] is not None else None)
        for geo_row in fetched
    }


def _assert_loo_consumer_outcomes(loo_by_key: dict[str, list[int]], rows_by_key: dict) -> None:
    """Assert revoked zero-evidence penalty, margin transition to 44, and saturated 100 preservation."""
    revoked_row = rows_by_key["s9002-aa"]
    revoked_logits = json.loads(revoked_row["payer_positive_logits"])
    debit_p1 = revoked_logits["ORG:PAYER_ONE"]
    extra_zero_ev = 0.0 if revoked_logits.get("_complete_debit") == 1 else 1.50
    exp_revoked = math.floor(
        100.0 / (1.0 + math.exp(-(float(revoked_row["global_logit"]) - debit_p1 - extra_zero_ev))) + 0.5
    )
    assert loo_by_key["s9002-aa"][0] == exp_revoked
    assert loo_by_key["s9002-aa"][0] < loo_by_key["s9004-aa"][0]
    # V11 replaces the hard 44 building-gap cliff with a smooth soft competition gap,
    # so dropping the stronger payer (P1) drops s9008-edge more than dropping P2.
    assert loo_by_key["s9008-edge"][0] < loo_by_key["s9008-edge"][1]
    assert loo_by_key["s9008-edge"][1] >= 70
    assert loo_by_key["s9009-a"][0] >= 90


def _synthetic_v10_calibrated_entries() -> list[dict]:
    """Return synthetic current-version calibration entries for pure-SQL CI testing."""
    return [
        {
            "channel": "f",
            "parent_key": f"ORG:PAYER_{label}",
            "n_npis": 150,
            "avg_locs_per_npi": 1.3,
            "p": 0.83,
            "q": 0.14,
            "llr_pos": 1.78,
            "llr_neg": -1.10,
            "scoring_version": scoring.SCORING_VERSION,
            "high_rho_peers": {"_family": f"ORG:PAYER_{label}"},
        }
        for label in ("ONE", "TWO", "THREE", "FOUR", "FIVE")
    ] + [
        {
            "channel": "f",
            "parent_key": "ORG:BB_REGIONAL",
            "n_npis": 100,
            "avg_locs_per_npi": 1.2,
            "p": 0.85,
            "q": 0.12,
            "llr_pos": 1.95,
            "llr_neg": -1.15,
            "scoring_version": scoring.SCORING_VERSION,
            "covered_states": ["BB"],
            "high_rho_peers": {"_family": "ORG:BB_REGIONAL"},
        }
    ]


async def _assert_v10_explain_plan(pg_conn, schema: str) -> None:
    """Verify full SQL with pinned calibration, registry dates, and affected_npis has zero SubPlans."""
    await pg_conn.execute(scoring.prepare_payer_corroboration_table_sql(schema, "corrob_plan", unlogged=False))
    snapshot_json = json.dumps(
        [
            {
                "channel": "f",
                "parent_key": "ORG:PAYER_ONE",
                "n_npis": 150,
                "llr_pos": 1.78,
                "llr_neg": -1.10,
                "sensitivity_p": 0.83,
                "false_positive_q": 0.14,
                "scoring_version": scoring.SCORING_VERSION,
                "canonical_parent_key": None,
                "covered_states": "{BB}",
                "high_rho_peers": {"_family": "ORG:PAYER_ONE"},
            }
        ]
    )
    plan_sql = scoring.apply_payer_corroboration_shard_sql(
        schema,
        "offices_partial",
        "corrob_plan",
        config=scoring.ShardCorroborationSqlConfig(
            shards=2,
            shard=0,
            has_source_stats_table=True,
            has_source_stats_v8_columns=True,
            has_source_stats_version_column=True,
            has_source_stats_pq_columns=True,
            has_entity_subtype_column=True,
            has_payer_logits_column=True,
            affected_group_table="affected_npis",
            has_npi_registry_dates=True,
            recent_cutoff_iso="2024-12-17",
            stale_primary_cutoff_iso="2021-12-17",
            source_stats_snapshot_json=snapshot_json,
        ),
    )
    plan_lines = "\n".join(line[0] for line in await pg_conn.fetch("EXPLAIN (COSTS OFF) " + plan_sql))
    assert "SubPlan" not in plan_lines


async def _assert_loo_monotonic_boundary_postgres(pg_conn, schema: str) -> None:
    """Verify real-quantized -0.220893831918 boundary with zero debit stays 44 rather than jumping to 45."""
    await pg_conn.execute(f"""
        CREATE TABLE {schema}.offices_mono (
            location_key text PRIMARY KEY, npi bigint, inferred_npi bigint, building_key text,
            type text, address_source_mask int, distinct_payer_count int,
            global_logit real, payer_positive_logits jsonb
        );
        CREATE TABLE {schema}.geo_mono (
            location_key text PRIMARY KEY, canonical_network_ids int[], address_precision text,
            confidence_score smallint, network_scores smallint[], max_network_score smallint
        );
        INSERT INTO {schema}.offices_mono VALUES (
            'mono-44', 9901, NULL, '1|MONO|02001', 'practice', 0, 2,
            (-0.220893831918::double precision)::real,
            '{{"ORG:PAYER_ONE": 0.0, "ORG:PAYER_TWO": 0.5, "_anchored": 0}}'::jsonb
        );
        INSERT INTO {schema}.geo_mono VALUES ('mono-44', ARRAY[101, 102], 'street', 44, ARRAY[44, 44], 44);
    """)
    await pg_conn.execute(
        loo.network_loo_scores_update_sql(
            f"{schema}.geo_mono",
            f"{schema}.offices_mono",
            None,
            "network_parent_map(network_id, parent_key) AS (VALUES (101, 'ORG:PAYER_ONE'), (102, 'ORG:PAYER_TWO'))",
            has_inline_logits=True,
        )
    )
    scores = await pg_conn.fetchval(f"SELECT network_scores FROM {schema}.geo_mono WHERE location_key = 'mono-44'")
    assert list(scores) == [44, 33]


@pytest.mark.asyncio
async def test_v10_sql_execution_explain_and_loo_postgres(monkeypatch):
    """Run full V10 SQL, partial SQL, LOO consumer, and zero-SubPlan EXPLAIN unconditionally in CI."""
    dsn, schema = _dsn(), f"v10_sql_{uuid4().hex[:10]}"
    writer = database_for_dsn(dsn)
    native = importlib.import_module("process.entity_address_unified")
    monkeypatch.setattr(native, "db", writer)
    monkeypatch.setattr(rust_runner, "_semantic_reference_date", lambda _ref=None: _PINNED_AS_OF)
    monkeypatch.setattr(scoring, "DEFAULT_PAYER_CORROBORATION_RUST_ENABLED", False)
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_EVIDENCE_SHARDS", "2")
    avail_by_name = {"provider_directory_address_overlay": True, "provider_directory_source": True, "npi": True}
    pg_conn = await asyncpg.connect(dsn.replace("postgresql+asyncpg://", "postgresql://", 1))
    try:
        await _seed_v10_parity_schema(pg_conn, schema)
        async with writer.transaction():
            await rust_runner.publish_source_stats(writer, schema, _synthetic_v10_calibrated_entries())
        for stage_name, affected in (("offices_sql", None), ("offices_partial", "affected_npis")):
            await native._run_payer_corroboration_phase(
                schema,
                stage_name,
                context={},
                affected_group_table=affected,
                available=avail_by_name,
                is_address_canon_available=False,
                run_id=None,
            )
        sql_by_key = await _fetch_rows_by_key(
            pg_conn, schema, "offices_sql", where_sql="WHERE location_key LIKE 's90%'"
        )
        partial_by_key = await _fetch_rows_by_key(
            pg_conn, schema, "offices_partial", where_sql="WHERE location_key LIKE 's90%'"
        )
        _assert_engine_row_parity(sql_by_key, partial_by_key, "sql_vs_partial")
        _assert_spotlight_contracts(sql_by_key)
        sql_loo_by_key = await _run_loo_consumer(pg_conn, schema, "offices_sql", "geo_loo_sql")
        partial_loo_by_key = await _run_loo_consumer(pg_conn, schema, "offices_partial", "geo_loo_partial")
        assert sql_loo_by_key == partial_loo_by_key
        _assert_loo_consumer_outcomes(sql_loo_by_key, sql_by_key)
        await _assert_loo_monotonic_boundary_postgres(pg_conn, schema)
        await _assert_v10_explain_plan(pg_conn, schema)
    finally:
        await pg_conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await pg_conn.close()
        await writer.disconnect()


_CLONED_OFFICE_COLUMNS = (
    "entity_type, entity_subtype, first_line, zip5, address_key, type, address_source_mask, date_added, "
    "state_code, lat, long, address_precision"
)


async def _repeat_partial_providers(pg_conn, schema: str, copies: int) -> None:
    """Repeat every affected provider with its offices, payer rows and registry dates under new NPIs."""
    step, clones = 100_000, f"generate_series(1, {copies - 1}) AS n"
    await pg_conn.execute(f"""
        INSERT INTO {schema}.offices_partial (location_key, npi, {_CLONED_OFFICE_COLUMNS})
        SELECT location_key || '-' || n, npi + n * {step}, {_CLONED_OFFICE_COLUMNS}
          FROM {schema}.offices_partial, {clones} WHERE location_key LIKE 's90%';
        INSERT INTO {schema}.provider_directory_address_overlay (npi, first_line, postal_code, source_id, address_key)
        SELECT npi + n * {step}, first_line, postal_code, source_id, address_key
          FROM {schema}.provider_directory_address_overlay, {clones} WHERE npi BETWEEN 9001 AND 9015;
        INSERT INTO {schema}.mrf_address_evidence (npi, first_line, postal_code, issuer_id, issuer_name, address_key)
        SELECT npi + n * {step}, first_line, postal_code, issuer_id, issuer_name, address_key
          FROM {schema}.mrf_address_evidence, {clones} WHERE npi BETWEEN 9001 AND 9015;
        INSERT INTO {schema}.npi
        SELECT npi + n * {step}, last_update_date, certification_date
          FROM {schema}.npi, {clones} WHERE npi BETWEEN 9001 AND 9015;
        INSERT INTO {schema}.affected_npis SELECT entity_npi + n * {step} FROM {schema}.affected_npis, {clones};
    """)


@pytest.mark.asyncio
async def test_partial_scoring_stays_fast_with_many_providers_postgres(monkeypatch):
    """Nested loops over the scorer's CTEs take minutes for a few thousand offices; each shard needs seconds."""
    dsn, schema = _dsn(), f"v10_scale_{uuid4().hex[:10]}"
    writer = database_for_dsn(dsn)
    native = importlib.import_module("process.entity_address_unified")
    monkeypatch.setattr(native, "db", writer)
    monkeypatch.setattr(rust_runner, "_semantic_reference_date", lambda _ref=None: _PINNED_AS_OF)
    monkeypatch.setattr(scoring, "DEFAULT_PAYER_CORROBORATION_RUST_ENABLED", False)
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_EVIDENCE_SHARDS", "1")
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_STATEMENT_TIMEOUT", "45s")
    copies = 25
    pg_conn = await asyncpg.connect(dsn.replace("postgresql+asyncpg://", "postgresql://", 1))
    try:
        await _seed_v10_parity_schema(pg_conn, schema)
        await _repeat_partial_providers(pg_conn, schema, copies)
        async with writer.transaction():
            nestloop_before = await writer.scalar("SELECT current_setting('enable_nestloop')")
            await rust_runner.publish_source_stats(writer, schema, _synthetic_v10_calibrated_entries())
            await native._run_payer_corroboration_phase(
                schema,
                "offices_partial",
                context={},
                affected_group_table="affected_npis",
                available={"provider_directory_address_overlay": True, "provider_directory_source": True, "npi": True},
                is_address_canon_available=False,
                run_id=None,
            )
            assert await writer.scalar("SELECT current_setting('enable_nestloop')") == nestloop_before
        uneven = await pg_conn.fetch(f"""
            SELECT split_part(location_key, '-', 1) || '-' || split_part(location_key, '-', 2) AS office,
                   count(*) AS offices, count(DISTINCT (confidence_score, payer_positive_logits)) AS outcomes
              FROM {schema}.offices_partial WHERE location_key LIKE 's90%'
             GROUP BY 1 HAVING count(*) <> {copies} OR count(DISTINCT (confidence_score, payer_positive_logits)) <> 1
        """)
        assert uneven == []
    finally:
        await pg_conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await pg_conn.close()
        await writer.disconnect()


@pytest.mark.asyncio
async def test_stage_rows_reuse_compiled_address_patterns_postgres():
    """Building keys and unit parsing overflow the session's pattern cache together: ten times slower than apart."""
    schema, offices = f"v10_keys_{uuid4().hex[:10]}", 8000
    pg_conn = await asyncpg.connect(_dsn().replace("postgresql+asyncpg://", "postgresql://", 1))
    try:
        await _create_v10_schema_tables(pg_conn, schema)
        await pg_conn.execute(f"""
            INSERT INTO {schema}.offices (location_key, npi, entity_type, first_line, zip5, type, address_precision)
            SELECT n::text, n, 'npi', format(shapes[n % 4 + 1], n, n % 400 + 1), '10001', 'practice', 'street'
              FROM generate_series(1, {offices}) AS n, (SELECT ARRAY[
                   '%s N MAIN ST STE %s', '%s W 12TH AVE # %s', '%s STATE HIGHWAY 9 BLDG %s', '%s-10 QUEENS BLVD FL %s'
              ] AS shapes) AS s;
            ANALYZE {schema}.offices;
            SET max_parallel_workers_per_gather = 0;  -- the scorer's UPDATE never runs in parallel
            SET statement_timeout = '10s';
        """)
        stage_rows_sql = v8_sql.stage_rows_cte_sql(
            schema, "offices", "true", ("", "computed.building_key"), has_entity_subtype_column=True
        )
        counts = await pg_conn.fetchrow(
            stage_rows_sql.rstrip().removesuffix(",")
            + " SELECT count(*), count(DISTINCT base_building_key) FROM stage_rows_raw"
        )
        assert tuple(counts) == (offices, offices)
    finally:
        await pg_conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await pg_conn.close()


async def _run_v10_tri_engine_phases(monkeypatch, native, writer, schema: str) -> None:
    """Execute Rust full build, publish fitted V10 weights, then run full SQL and partial SQL."""
    avail_by_name = {"provider_directory_address_overlay": True, "provider_directory_source": True, "npi": True}
    monkeypatch.setattr(scoring, "DEFAULT_PAYER_CORROBORATION_RUST_ENABLED", True)
    context_by_key: dict = {}
    await native._run_payer_corroboration_phase(
        schema,
        "offices",
        context=context_by_key,
        affected_group_table=None,
        available=avail_by_name,
        is_address_canon_available=False,
        run_id=None,
    )
    stats_entries = context_by_key["payer_source_stats"]
    assert all(entry["scoring_version"] == scoring.SCORING_VERSION for entry in stats_entries)
    async with writer.transaction():
        await rust_runner.publish_source_stats(writer, schema, stats_entries, clear_when_empty=True)
    monkeypatch.setattr(scoring, "DEFAULT_PAYER_CORROBORATION_RUST_ENABLED", False)
    for stage_name, affected in (("offices_sql", None), ("offices_partial", "affected_npis")):
        await native._run_payer_corroboration_phase(
            schema,
            stage_name,
            context={},
            affected_group_table=affected,
            available=avail_by_name,
            is_address_canon_available=False,
            run_id=None,
        )


@pytest.mark.asyncio
async def test_v10_tri_engine_loo_parity_postgres(monkeypatch):
    """Verify exact 1e-5 Rust vs full SQL vs partial SQL and integer LOO parity across all rows."""
    if scoring.resolve_rust_scorer_binary() is None:
        if os.getenv("HLTHPRT_ADDRESS_CORROBORATION_V10_POSTGRES_REQUIRED") == "1":
            pytest.fail("V10 PostgreSQL CI job requires compiled address_corroboration_score binary")
        pytest.skip("requires compiled address_corroboration_score binary")
    dsn, schema = _dsn(), f"v10_parity_{uuid4().hex[:10]}"
    writer = database_for_dsn(dsn)
    native = importlib.import_module("process.entity_address_unified")
    monkeypatch.setattr(native, "db", writer)
    monkeypatch.setattr(rust_runner, "db", None)
    monkeypatch.setattr(rust_runner, "_semantic_reference_date", lambda _ref=None: _PINNED_AS_OF)
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_EVIDENCE_SHARDS", "2")
    monkeypatch.setattr(rust_runner, "_DEFAULT_SAMPLE_MOD", 1)
    pg_conn = await asyncpg.connect(dsn.replace("postgresql+asyncpg://", "postgresql://", 1))
    try:
        await _seed_v10_parity_schema(pg_conn, schema)
        await _run_v10_tri_engine_phases(monkeypatch, native, writer, schema)
        rust_by_key = await _fetch_rows_by_key(pg_conn, schema, "offices")
        sql_by_key = await _fetch_rows_by_key(pg_conn, schema, "offices_sql")
        _assert_engine_row_parity(rust_by_key, sql_by_key, "rust_vs_sql_all_rows")
        spot_rust_by_key = {key: office_row for key, office_row in rust_by_key.items() if key.startswith("s90")}
        spot_partial_by_key = await _fetch_rows_by_key(
            pg_conn, schema, "offices_partial", where_sql="WHERE location_key LIKE 's90%'"
        )
        _assert_engine_row_parity(spot_rust_by_key, spot_partial_by_key, "rust_vs_partial")
        _assert_spotlight_contracts(spot_rust_by_key)
        rust_loo_by_key = await _run_loo_consumer(pg_conn, schema, "offices", "geo_loo_rust")
        sql_loo_by_key = await _run_loo_consumer(pg_conn, schema, "offices_sql", "geo_loo_sql")
        partial_loo_by_key = await _run_loo_consumer(pg_conn, schema, "offices_partial", "geo_loo_partial")
        assert rust_loo_by_key == sql_loo_by_key == partial_loo_by_key
        _assert_loo_consumer_outcomes(rust_loo_by_key, spot_rust_by_key)
    finally:
        await pg_conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await pg_conn.close()
        await writer.disconnect()


async def _make_role_callbacks(writer) -> SimpleNamespace:
    """Build minimal callbacks bound to ``writer`` for privilege and calibration gate tests."""
    return SimpleNamespace(
        database=writer,
        has_table=AsyncMock(return_value=True),
        has_table_column=AsyncMock(return_value=True),
    )


@pytest.mark.asyncio
async def test_v10_fail_closed_calibration_and_empty_fit_postgres():
    """Verify fail-closed SQL calibration gates (unversioned, stale, NULL, mixed) and empty-fit retirement."""
    dsn, schema = _dsn(), f"v10_gate_{uuid4().hex[:10]}"
    writer = database_for_dsn(dsn)
    pg_conn = await asyncpg.connect(dsn.replace("postgresql+asyncpg://", "postgresql://", 1))
    try:
        await pg_conn.execute(f"""
            CREATE SCHEMA {schema};
            CREATE TABLE {schema}.address_corroboration_source_stats (
                channel char(1) NOT NULL, parent_key varchar(128) NOT NULL,
                llr_pos real NOT NULL, llr_neg real NOT NULL, scoring_version smallint,
                PRIMARY KEY (channel, parent_key)
            );
            INSERT INTO {schema}.address_corroboration_source_stats VALUES ('f', 'ORG:OLD', 1.5, -0.8, 9);
        """)
        callbacks = await _make_role_callbacks(writer)
        avail_ver = SimpleNamespace(
            source_stats_exists=True,
            has_source_stats_table=True,
            has_source_stats_v8_cols=False,
            has_source_stats_version_col=True,
            has_source_stats_pq_cols=False,
        )
        with pytest.raises(RuntimeError, match=f"clean scoring version {scoring.SCORING_VERSION}"):
            await corr_phase._load_and_validate_source_stats_snapshot(schema, avail_ver, callbacks)

        avail_unver = SimpleNamespace(
            source_stats_exists=True,
            has_source_stats_table=True,
            has_source_stats_v8_cols=False,
            has_source_stats_version_col=False,
            has_source_stats_pq_cols=False,
        )
        with pytest.raises(RuntimeError, match="populated unversioned calibration"):
            await corr_phase._load_and_validate_source_stats_snapshot(schema, avail_unver, callbacks)

        async with writer.transaction():
            await rust_runner.publish_source_stats(writer, schema, [], clear_when_empty=True)
        assert await pg_conn.fetchval(f"SELECT count(*) FROM {schema}.address_corroboration_source_stats") == 0
        assert await corr_phase._load_and_validate_source_stats_snapshot(schema, avail_ver, callbacks) == "[]"

        avail_denied = SimpleNamespace(source_stats_exists=True, has_source_stats_table=False)
        with pytest.raises(RuntimeError, match="cannot read"):
            await corr_phase._load_and_validate_source_stats_snapshot(schema, avail_denied, callbacks)
    finally:
        await pg_conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await pg_conn.close()
        await writer.disconnect()


@pytest.mark.asyncio
async def test_v10_column_only_and_denied_npi_privileges_postgres():
    """Verify column-only SELECT grants succeed, missing columns return False, and denied grants raise."""
    dsn, schema = _dsn(), f"v10_priv_{uuid4().hex[:10]}"
    role_col = f"v10_col_{uuid4().hex[:8]}"
    role_none = f"v10_none_{uuid4().hex[:8]}"
    writer = database_for_dsn(dsn)
    pg_conn = await asyncpg.connect(dsn.replace("postgresql+asyncpg://", "postgresql://", 1))
    try:
        await pg_conn.execute(f"""
            CREATE SCHEMA {schema};
            CREATE TABLE {schema}.npi (npi bigint, last_update_date date, certification_date date, secret text);
            CREATE TABLE {schema}.npi_partial (npi bigint, last_update_date date);
            CREATE ROLE {role_col} NOLOGIN;
            CREATE ROLE {role_none} NOLOGIN;
            GRANT USAGE ON SCHEMA {schema} TO {role_col}, {role_none};
            GRANT SELECT (npi, last_update_date, certification_date) ON {schema}.npi TO {role_col};
        """)
        callbacks = await _make_role_callbacks(writer)
        async with writer.transaction():
            await writer.status(f"SET LOCAL ROLE {role_col}")
            assert await corr_phase._has_npi_registry_dates(schema, callbacks) is True

        async with writer.transaction():
            await writer.status(f"SET LOCAL ROLE {role_none}")
            with pytest.raises(RuntimeError, match="cannot read registry dates"):
                await corr_phase._has_npi_registry_dates(schema, callbacks)

        await pg_conn.execute(f"DROP TABLE {schema}.npi; ALTER TABLE {schema}.npi_partial RENAME TO npi;")
        assert await corr_phase._has_npi_registry_dates(schema, callbacks) is False
    finally:
        await pg_conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await pg_conn.execute(f"DROP ROLE IF EXISTS {role_col}, {role_none}")
        await pg_conn.close()
        await writer.disconnect()


async def _assert_whitespace_sql_parity(pg_conn, schema: str) -> None:
    """Verify SQL ranked-source fallback and separator-boundary truncation match Python."""
    src_cte, _, _, _ = scoring._fhir_source_clauses_sql(
        schema, has_source_table=True, has_dataset_table=False, has_eligible_column=True
    )
    sql_parents = await pg_conn.fetch(
        f"{src_cte} "
        f"SELECT source_id, {scoring.payer_parent_key_sql('org_name', 'api_base')} AS parent_key "
        "FROM fhir_src_ranked"
    )
    sql_by_source = {src_row["source_id"]: src_row["parent_key"] for src_row in sql_parents}
    assert sql_by_source == {
        "src_blank": "ORG:SRC_BLANK",
        "src_tab": "ORG:SRC_TAB",
        "src_nbsp": "ORG:SRC_NBSP",
        "src_canon": "HOST:canonical.example.org",
        "src_tab_base": "HOST:fallback.example.org",
    }
    for sample in ("a" * 63 + " beta", "a" * 63 + " !!!"):
        sql_key = await pg_conn.fetchval(f"SELECT {scoring.payer_parent_key_sql('$1', '$2')}", sample, "")
        assert sql_key == scoring.normalize_payer_parent_key(sample, "", None)


async def _assert_legacy_api_base_fallback_candidates(pg_conn, schema: str, parent_by_net: dict[int, str]) -> None:
    """Verify legacy raw ``api_base`` keys and their aliases stay reachable in LOO fallback matching."""
    canon_by_net, legacy_by_net = await loo._load_network_parent_candidates(
        pg_conn, f"{schema}.bindings", f"{schema}.provider_directory_source"
    )
    assert canon_by_net == parent_by_net
    assert legacy_by_net == {703: "HOST:legacy.example.org"}
    direct_by_p, fallback_by_p = loo._split_direct_and_fallback_networks(
        canon_by_net,
        {"HOST:legacy.example.org": "HOST:legacy-clone.example.org"},
        raw_parent_by_net=canon_by_net,
        legacy_parent_by_net=legacy_by_net,
        authoritative_aliases={"HOST:legacy.example.org": "HOST:auth-legacy.example.org"},
    )
    assert direct_by_p["HOST:canonical.example.org"] == (703,)
    assert fallback_by_p["HOST:legacy.example.org"] == (703,)
    assert fallback_by_p["HOST:legacy-clone.example.org"] == (703,)
    assert fallback_by_p["HOST:auth-legacy.example.org"] == (703,)


@pytest.mark.asyncio
async def test_v10_cutoffs_source_query_and_whitespace_org_loo_postgres():
    """Verify _SOURCE_QUERY cutoff precedence, leap-year math, whitespace org fallback, and token truncation."""
    token = candidate_preparation._SOURCE_QUERY.set(SimpleNamespace(semantic_as_of="2028-02-29"))
    try:
        assert rust_runner._semantic_reference_date() == date(2028, 2, 29)
    finally:
        candidate_preparation._SOURCE_QUERY.reset(token)
    assert scoring.subtract_calendar_months(date(2028, 2, 29), scoring.RECENT_PRIMARY_LOOKBACK_MONTHS) == date(
        2026, 2, 28
    )
    assert scoring.subtract_calendar_months(date(2028, 2, 29), v10.STALE_PRIMARY_LOOKBACK_MONTHS) == date(2023, 2, 28)

    dsn, schema = _dsn(), f"v10_apibase_{uuid4().hex[:10]}"
    pg_conn = await asyncpg.connect(dsn.replace("postgresql+asyncpg://", "postgresql://", 1))
    try:
        await pg_conn.execute(f"""
            CREATE SCHEMA {schema};
            CREATE TABLE {schema}.bindings (
                network_id int, source_id text, archived boolean DEFAULT false, created_at timestamptz DEFAULT now()
            );
            CREATE TABLE {schema}.provider_directory_source (
                source_id text PRIMARY KEY, org_name text, api_base text,
                canonical_api_base text, corroboration_eligible boolean DEFAULT true
            );
            INSERT INTO {schema}.provider_directory_source VALUES
                ('src_blank', '   ', '', '', true),
                ('src_tab', E'\t\r\n', '', E'\t ', true),
                ('src_nbsp', U&'\\00A0', '', U&'\\2003\\3000', true),
                ('src_canon', 'Plan Alpha', 'https://legacy.example.org/fhir', 'https://canonical.example.org/fhir', true),
                ('src_tab_base', 'Plan Beta', 'https://fallback.example.org/fhir', E'\t\n', true);
            INSERT INTO {schema}.bindings (network_id, source_id) VALUES
                (701, 'src_blank'), (702, 'src_tab'), (703, 'src_canon'), (704, 'src_tab_base'), (705, 'src_nbsp');
        """)
        parent_by_net = await loo._load_network_parent_map(
            pg_conn, f"{schema}.bindings", f"{schema}.provider_directory_source"
        )
        assert parent_by_net == {
            701: "ORG:SRC_BLANK",
            702: "ORG:SRC_TAB",
            703: "HOST:canonical.example.org",
            704: "HOST:fallback.example.org",
            705: "ORG:SRC_NBSP",
        }
        await _assert_legacy_api_base_fallback_candidates(pg_conn, schema, parent_by_net)
        await _assert_whitespace_sql_parity(pg_conn, schema)
    finally:
        await pg_conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await pg_conn.close()


@pytest.mark.asyncio
async def test_v10_pinned_snapshot_ignores_live_mutation_postgres():
    """Verify pinned calibration snapshot isolates shard scoring from concurrent live-table updates."""
    dsn, schema = _dsn(), f"v10_pin_{uuid4().hex[:10]}"
    writer = database_for_dsn(dsn)
    pg_conn = await asyncpg.connect(dsn.replace("postgresql+asyncpg://", "postgresql://", 1))
    try:
        await _create_v10_schema_tables(pg_conn, schema)
        await pg_conn.execute(f"""
            INSERT INTO {schema}.address_corroboration_source_stats
                (channel, parent_key, n_npis, avg_locs_per_npi, sensitivity_p, false_positive_q,
                 llr_pos, llr_neg, scoring_version, high_rho_peers)
            VALUES ('f', 'ORG:PAYER_ONE', 150, 1.2, 0.85, 0.12, 2.50, -1.10,
                    {scoring.SCORING_VERSION}, '{{"_family": "ORG:PAYER_ONE"}}'::jsonb);
            INSERT INTO {schema}.offices (location_key, npi, entity_type, entity_subtype, first_line, zip5,
                address_key, type, address_source_mask, state_code, lat, long, address_precision)
            VALUES ('pin-1', 7001, 'npi', 'individual', '10 Pin St', '02001',
                '{_uuid(70011)}', 'practice', 0, 'BB', 40.400, -73.500, 'street');
        """)
        await pg_conn.execute(scoring.prepare_payer_corroboration_table_sql(schema, "corrob", unlogged=False))
        await pg_conn.execute(
            f"INSERT INTO {schema}.corrob (shard, npi, building_key, channel, parent_key, address_key) "
            f"VALUES (0, 7001, '10|PIN|02001', 'f', 'ORG:PAYER_ONE', '{_uuid(70011)}')"
        )
        callbacks = await _make_role_callbacks(writer)
        avail_flags = SimpleNamespace(
            source_stats_exists=True,
            has_source_stats_table=True,
            has_source_stats_v8_cols=True,
            has_source_stats_version_col=True,
            has_source_stats_pq_cols=True,
            has_source_stats_avg_other_col=True,
            has_captive_buildings_table=True,
        )
        pinned_json = await corr_phase._load_and_validate_source_stats_snapshot(schema, avail_flags, callbacks)
        await pg_conn.execute(
            f"UPDATE {schema}.address_corroboration_source_stats SET llr_pos = 0.05, scoring_version = 9"
        )
        shard_cfg = scoring.ShardCorroborationSqlConfig(
            shards=1,
            shard=0,
            has_source_stats_table=True,
            has_source_stats_v8_columns=True,
            has_source_stats_version_column=True,
            has_source_stats_pq_columns=True,
            has_payer_logits_column=True,
            source_stats_snapshot_json=pinned_json,
        )
        await pg_conn.execute(
            scoring.apply_payer_corroboration_shard_sql(schema, "offices", "corrob", config=shard_cfg)
        )
        scored_logit = await pg_conn.fetchval(f"SELECT global_logit FROM {schema}.offices WHERE location_key='pin-1'")
        # Single source GLS identity: d_c = 1 - rho0, h = 1/(1-rho0), D_0 = 1/(1-rho0) => exact 1.0 * llr_pos.
        assert scored_logit == pytest.approx(scoring.V5_LOGIT_BIAS + 2.50, abs=1e-5)
    finally:
        await pg_conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await pg_conn.close()
        await writer.disconnect()


async def _assert_handoff_compat_case(
    monkeypatch,
    writer,
    pg_conn,
    schema: str,
    metrics_by_key: dict,
    expected_rows: int,
) -> None:
    """Run ``_require_native_attempt`` + cutover calibration step and verify resulting table rows."""
    handoff_by_field = {
        "schema_name": schema,
        "run_id": "run-1",
        "attempt_id": "att-1",
        "attempt_started_at": "2026-12-17T00:00:00Z",
        "source_contract_sha256": "a" * 64,
    }
    run_by_field = {
        "phase_detail": native_pub.HANDOFF_PHASE,
        "params": {},
        "metrics": {"address_handoff": handoff_by_field, **metrics_by_key},
    }
    monkeypatch.setattr(native_pub, "_locked_run", AsyncMock(return_value=run_by_field))
    monkeypatch.setattr(native_pub, "_source_contract", lambda *_args: "a" * 64)
    source_stats, is_fitted, captive_rows, is_captive_fitted = await native_pub._require_native_attempt(
        SimpleNamespace(), handoff_by_field
    )
    context_by_key = {
        "payer_source_stats": source_stats,
        "payer_source_stats_fitted": is_fitted,
        "payer_captive_buildings": captive_rows,
        "payer_captive_buildings_fitted": is_captive_fitted,
    }
    async with writer.transaction():
        await rust_runner.publish_context_source_stats(writer, schema, context_by_key)
    assert await pg_conn.fetchval(f"SELECT count(*) FROM {schema}.address_corroboration_source_stats") == expected_rows


async def _assert_v10_handoff_compat_cases(monkeypatch, writer, pg_conn, schema: str) -> None:
    """Exercise legacy empty, unfitted, fitted, and cleared stats handoff transitions."""
    fitted_captive_by_key = {"payer_captive_buildings": [], "payer_captive_buildings_fitted": True}
    cases = [
        ({"payer_source_stats": []}, 1),
        ({"payer_source_stats": None, "payer_source_stats_fitted": False}, 1),
        (
            {
                "payer_source_stats": _synthetic_v10_calibrated_entries()[:2],
                "payer_source_stats_fitted": True,
                **fitted_captive_by_key,
            },
            2,
        ),
        ({"payer_source_stats": [], "payer_source_stats_fitted": True, **fitted_captive_by_key}, 0),
    ]
    for context_by_key, expected_rows in cases:
        await _assert_handoff_compat_case(monkeypatch, writer, pg_conn, schema, context_by_key, expected_rows)


@pytest.mark.asyncio
async def test_v10_rust_unreadable_stats_and_handoff_compat_postgres(monkeypatch):
    """Verify Rust path fails closed on unreadable stats and legacy [] handoffs preserve live calibration."""
    avail_denied = SimpleNamespace(
        has_addr_canon_function=True,
        source_stats_exists=True,
        has_source_stats_table=False,
        has_global_logit_col=True,
        has_building_key_col=True,
    )
    monkeypatch.setattr(corr_phase, "_resolve_corroboration_availability", AsyncMock(return_value=avail_denied))
    monkeypatch.setattr(scoring, "resolve_rust_scorer_binary", lambda: "/bin/true")
    callbacks = SimpleNamespace(
        database=SimpleNamespace(_transaction_binding=lambda: None),
        is_env_enabled=lambda _k, default=True: default,
        env_int=lambda _k, default, minimum=1: max(minimum, default),
        has_table_column=AsyncMock(return_value=True),
        default_evidence_shards=1,
        default_evidence_concurrency=1,
    )
    request = corr_phase.PayerCorroborationRequest(
        db_schema="mrf",
        stage_table="offices",
        context_by_key={},
        available_by_name={},
        affected_group_table=None,
        run_id=None,
    )
    with pytest.raises(RuntimeError, match="cannot read"):
        await corr_phase.run_payer_corroboration_phase(request, callbacks)

    dsn, schema = _dsn(), f"v10_handoff_{uuid4().hex[:10]}"
    writer = database_for_dsn(dsn)
    pg_conn = await asyncpg.connect(dsn.replace("postgresql+asyncpg://", "postgresql://", 1))
    try:
        await _create_v10_schema_tables(pg_conn, schema)
        async with writer.transaction():
            await rust_runner.publish_source_stats(writer, schema, _synthetic_v10_calibrated_entries()[:1])
        await _assert_v10_handoff_compat_cases(monkeypatch, writer, pg_conn, schema)
    finally:
        await pg_conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await pg_conn.close()
        await writer.disconnect()
