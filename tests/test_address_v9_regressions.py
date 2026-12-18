# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Regression tests for Canon V9, Matcher V2, Building V4, Corroboration V9, and API score ownership."""

from __future__ import annotations

import asyncio
import importlib
import inspect
import json
import os
import re
from datetime import date
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import asyncpg
import pytest
from sqlalchemy import text
from sqlalchemy.dialects import postgresql

from api import npi_address_score_helpers as score_helpers
from api import provider_batch
from api import provider_geo_search as api_geo_search
from api.endpoint import npi as npi_endpoint
from process import address_corroboration_building_key as bkey
from process import address_corroboration_building_key_sql as bkey_sql
from process import address_corroboration_phase as corr_phase
from process import address_corroboration_rust_runner as rust_runner
from process import address_corroboration_scoring as scoring
from process import address_corroboration_v9 as v9
from process import address_evidence_alias_revoke as alias_revoke
from process import network_geo_search_loo as loo
from process import provider_geo_search
from process.ext import address_canon as canon
from process.ext import address_evidence_alias_sql as alias_sql
from process.ext import address_format as fmt
from process.ext import address_match as am


def _pg_dsn() -> str:
    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN") or os.getenv("HLTHPRT_PROVIDER_DIRECTORY_PROJECTION_POSTGRES_DSN")
    if not dsn:
        pytest.skip("requires a PostgreSQL test DSN")
    return dsn.replace("postgresql+asyncpg://", "postgresql://", 1)


def _match_record(first_line: str, second_line: str = "") -> am.AddressRecord:
    ak = canon.address_key_v1(first_line, second_line, "Schenectady", "NY", "12345", "US")
    pk = canon.key_from_identity(
        canon.premise_identity_key_v1(first_line, second_line, "Schenectady", "NY", "12345", "US")
    )
    return am.AddressRecord(
        npi="1234567893",
        first_line=first_line,
        second_line=second_line,
        city="Schenectady",
        state="NY",
        zip_code="12345",
        country="US",
        address_key=str(ak),
        premise_key=str(pk),
        is_healthporta_visible=True,
    )


def _is_site_equal(left: tuple[str, str], right: tuple[str, str], postal: str = "12345") -> bool:
    bka, siga = bkey.normalize_building_key_and_compat(left[0], postal, second_line=left[1])
    bkb, sigb = bkey.normalize_building_key_and_compat(right[0], postal, second_line=right[1])
    if bka != bkb:
        return False
    resolved = bkey.resolve_site_signatures([siga, sigb])
    if not resolved:
        return True
    return resolved.get(siga, siga) == resolved.get(sigb, sigb)


def test_canon_v9_preserves_patient_directions_pmb_highways_and_compounds():
    """V9 keeps Rooms, paired containers, PMB, TX RM highways, and non-leading numeric compounds."""
    place = ("Austin", "TX", "78701", "US")
    assert canon.unit_norm("100 Main St", "Room 405") == "rm405"
    assert canon.identity_key_v1("100 Main St", "Room 405", *place) != canon.identity_key_v1(
        "100 Main St", "Room 406", *place
    )
    assert canon.unit_norm("100 Main St", "Building A, Suite 200") == "bldga~ste200"
    assert canon.unit_norm("100 Main St", "Suite 200, Building A") == "bldga~ste200"
    assert canon.identity_key_v1("100 Main St", "Building A, Suite 200", *place) != canon.identity_key_v1(
        "100 Main St", "Building B, Suite 200", *place
    )
    assert canon.identity_key_v1("100 Main St", "Tower 1, Suite 10", *place) != canon.identity_key_v1(
        "100 Main St", "Tower 2, Suite 10", *place
    )
    assert canon.unit_norm("1200 RM 620", "") == ""
    assert canon.identity_key_v1("1200 RM 620", "", *place) != canon.identity_key_v1("1200 RM 2222", "", *place)
    assert canon.unit_norm("1200 RM 620 Ste 3", "") == "ste3"
    assert canon.unit_norm("100 Main St", "PMB #204") == "pmb204"
    assert canon.identity_key_v1("100 Main St", "PMB 204", *place) != canon.identity_key_v1("100 Main St", "", *place)
    assert canon.identity_key_v1("100 Main St 1 & 2", "", *place) != canon.identity_key_v1("100 Main St 12", "", *place)
    assert canon.identity_key_v1("100 Main St 10/12", "", *place) != canon.identity_key_v1(
        "100 Main St 1012", "", *place
    )
    assert canon.identity_key_v1("2845 US 2 & 41", "", *place) != canon.identity_key_v1("2845 US 241", "", *place)
    assert fmt.render_formatted_address_v2("100 Main St", "Building A, Suite 200", *place) == (
        "100 Main Street, Building A, Suite 200, Austin, TX 78701"
    )
    assert fmt.render_formatted_address_v2("100 Main St", "Room 405", *place) == (
        "100 Main Street, Room 405, Austin, TX 78701"
    )
    assert fmt.render_formatted_address_v2("100 Main St", "3rd Floor", *place) == ("100 Main Street, Austin, TX 78701")


def test_matcher_v2_blocks_compound_bare_units_pmb_and_room_synonyms():
    """Matcher V2 rejects unsafe bare-unit concatenations, PMB merges, and Room-to-Suite conflation."""
    blocked_pairs = (
        (("100 Main St 1 & 2", ""), ("100 Main St", "Ste 12")),
        (("100 Main St 10/12", ""), ("100 Main St", "Ste 1012")),
        (("100 Main St", "408, 409"), ("100 Main St", "Ste 408409")),
        (("100 Main St", "1-2"), ("100 Main St", "Ste 12")),
        (("100 Main St", "10 12"), ("100 Main St", "Ste 1012")),
        (("100 Main St", "Room 1"), ("100 Main St", "Suite 1")),
        (("100 Main St", "PMB 18"), ("100 Main St", "")),
        (("100 Main St", "Building A Suite 200"), ("100 Main St", "Building B Suite 200")),
        (("100 Main St", "Building A Suite 200"), ("100 Main St", "Suite 200")),
        (("100 Main St", "Tower 1 Suite 10"), ("100 Main St", "Tower 2 Suite 10")),
    )
    for left, right in blocked_pairs:
        fwd = am.compare_address_pair(_match_record(*left), _match_record(*right))
        rev = am.compare_address_pair(_match_record(*right), _match_record(*left))
        assert (fwd.classification if fwd else "none") != "exact", (left, right, fwd)
        assert (rev.classification if rev else "none") != "exact", (right, left, rev)


def test_building_v4_site_splitting_and_compatible_variants():
    """V4 keys and maximal-anchor site resolution split distinct streets without false directional splits."""
    distinct_pairs = (
        (("100 N Main St", ""), ("100 S Main St", "")),
        (("100 Main St", ""), ("100 Main Ave", "")),
        (("100A Main St", ""), ("100B Main St", "")),
        (("1300 Route 20", ""), ("1300 Route 44", "")),
        (("100 Lake Forest Dr", ""), ("100 Lake Park Dr", "")),
        (("100 E 1700 S", ""), ("100 E 1700 N", "")),
        (("12 34th St", ""), ("123 4th St", "")),
        (("12-34 Main St", ""), ("1234 Main St", "")),
        (("12 1/2 Main St", ""), ("1212 Main St", "")),
        (("100 N Main St", ""), ("100 Main St S", "")),
    )
    for left, right in distinct_pairs:
        assert not _is_site_equal(left, right), (left, right)

    # Compatible pre-only vs post-only same direction MUST NOT falsely split.
    assert _is_site_equal(("100 N Main St", ""), ("100 Main St N", ""))
    # Second-line fallback rescues streetless line1.
    bk_l2, sig_l2 = bkey.normalize_building_key_and_compat("Building A", "12345", second_line="100 N Main St")
    bk_l1, sig_l1 = bkey.normalize_building_key_and_compat("100 N Main St", "12345")
    assert (bk_l2, sig_l2) == (bk_l1, sig_l1)

    # Incomplete `100 N Main` attaches uniquely to `100 N Main St`; `100 Main St` stays unresolved under N/S conflict.
    _, sig_n_st = bkey.normalize_building_key_and_compat("100 N Main St", "12345")
    _, sig_s_st = bkey.normalize_building_key_and_compat("100 S Main St", "12345")
    _, sig_n_only = bkey.normalize_building_key_and_compat("100 N Main", "12345")
    _, sig_bare = bkey.normalize_building_key_and_compat("100 Main St", "12345")
    resolved = bkey.resolve_site_signatures([sig_n_st, sig_s_st, sig_n_only, sig_bare])
    assert resolved[sig_n_only] == sig_n_st
    assert resolved[sig_bare] == sig_bare
    assert resolved[sig_n_st] != resolved[sig_s_st]


def test_mailbox_detection_and_pyo3_prepare_payer_evidence_v3():
    """Standalone PO Box and PMB are mailboxes; dual addresses and street names containing POB are preserved."""
    assert v9.is_mailbox_canonical(canon.street_norm("PO Box 42", ""), canon.unit_norm("PO Box 42", "")) is True
    assert (
        v9.is_mailbox_canonical(canon.street_norm("100 Main St", "PMB 18"), canon.unit_norm("100 Main St", "PMB 18"))
        is True
    )
    assert (
        v9.is_mailbox_canonical(
            canon.street_norm("PO Box 42", "123 Main St"), canon.unit_norm("PO Box 42", "123 Main St")
        )
        is False
    )
    assert (
        v9.is_mailbox_canonical(canon.street_norm("100 PO Box Rd", ""), canon.unit_norm("100 PO Box Rd", "")) is False
    )
    assert (
        v9.is_mailbox_canonical(
            canon.street_norm("100 POB Medical Center Dr", ""), canon.unit_norm("100 POB Medical Center Dr", "")
        )
        is False
    )

    module = pytest.importorskip("ptg2_address_canon", exc_type=ModuleNotFoundError)
    evidence_inputs = [
        (1001, "1300 Route 20", None, "12345", None, "ak-r20", "Plan A", None, None),
        (1001, "1300 Route 44", None, "12345", None, "ak-r44", "Plan A", None, None),
        (1001, "PO Box 42", None, "12345", None, "ak-po", "Plan A", None, None),
        (1001, "100 Main St", "PMB 18", "12345", None, "ak-pmb", "Plan A", None, None),
        (1001, "Building A", "100 N Main St", "12345", None, "ak-l2", "Plan A", None, None),
    ]
    prepared_entries, parents, skipped, duplicates = module.prepare_payer_evidence_v3(evidence_inputs)
    assert (skipped, duplicates) == (2, 0)
    assert parents == [("Plan A", None, None)]
    assert sorted((entry[1], entry[2], entry[4]) for entry in prepared_entries) == [
        ("100|MAIN|12345", "|N||MAIN|ST", "ak-l2"),
        ("1300|RT_20|12345", "|||RT_20|", "ak-r20"),
        ("1300|RT_44|12345", "|||RT_44|", "ak-r44"),
    ]


def test_calendar_month_subtraction_leap_year_parity():
    """Exact calendar-month cutoff matches PostgreSQL (date - INTERVAL '24 months')::date."""
    assert v9.subtract_calendar_months(date(2024, 2, 29), 24) == date(2022, 2, 28)
    assert v9.subtract_calendar_months(date(2026, 2, 28), 24) == date(2024, 2, 28)
    assert v9.subtract_calendar_months(date(2026, 3, 31), 1) == date(2026, 2, 28)


def _write_rust_v9_fixture_files(tmp_path: Path) -> tuple[Path, Path, Path]:
    stage = tmp_path / "stage.tsv"
    fhir_src = tmp_path / "fhir_src.tsv"
    fhir = tmp_path / "fhir.tsv"
    ak_r20 = "00000000-0000-0000-0000-000000000010"
    ak_r44 = "00000000-0000-0000-0000-000000000011"
    ak_s101 = "00000000-0000-0000-0000-000000000021"
    ak_bare = "00000000-0000-0000-0000-000000000022"
    ak_s202 = "00000000-0000-0000-0000-000000000023"
    stage.write_text(
        "\n".join(
            [
                f"lk_r20\t1003000010\t1300 Route 20\t\t12345\t{ak_r20}\t{ak_r20}\tprimary\t1\t2026-06-01\tNY\t42.8\t-73.9\tstreet\tindividual",
                f"lk_r44\t1003000010\t1300 Route 44\t\t12345\t{ak_r44}\t{ak_r44}\tsecondary\t1\t2026-06-01\tNY\t42.8\t-73.9\tstreet\tindividual",
                f"lk_s101\t1003000020\t200 Oak St\tSuite 101\t12345\t{ak_bare}\t{ak_s101}\tprimary\t5\t2026-06-01\tNY\t42.8\t-73.9\tstreet\torganization",
                f"lk_bare\t1003000020\t200 Oak St\t\t12345\t{ak_bare}\t{ak_bare}\tpractice\t0\t\\N\tNY\t42.8\t-73.9\tstreet\torganization",
                f"lk_s202\t1003000020\t200 Oak St\tSuite 202\t12345\t{ak_bare}\t{ak_s202}\tpractice\t0\t\\N\tNY\t42.8\t-73.9\tstreet\torganization",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    fhir_src.write_text(
        "src_a\tAetna\thttps://aetna.example/fhir\t2026-11-01T00:00:00\tt\n"
        "src_b\tUnitedHealthcare\thttps://uhc.example/fhir\t2026-11-01T00:00:00\tt\n",
        encoding="utf-8",
    )
    fhir.write_text(
        f"1003000020\t200 Oak St\tSuite 101\t12345\t{ak_bare}\t{ak_s101}\tsrc_a\n"
        f"1003000020\t200 Oak St\tSuite 101\t12345\t{ak_bare}\t{ak_s101}\tsrc_b\n",
        encoding="utf-8",
    )
    return stage, fhir_src, fhir


@pytest.mark.asyncio
async def test_rust_v9_route_separation_suite_non_chaining_and_org_dampening(tmp_path: Path):
    """End-to-end Rust V9 scorer isolates Route 20/44, stops unitless chaining, and dampens org suite conflicts."""
    binary = scoring.resolve_rust_scorer_binary()
    if binary is None:
        pytest.skip("address_corroboration_score binary not built")
    stage, fhir_src, fhir = _write_rust_v9_fixture_files(tmp_path)
    scores_out = tmp_path / "scores.tsv"
    stats_out = tmp_path / "stats.json"
    cmd = rust_runner.build_rust_scorer_command(
        binary,
        rust_runner.RustScorerCommandConfig(
            stage_path=stage,
            work_dir=tmp_path / "work",
            scores_out=scores_out,
            fhir_path=fhir,
            fhir_sources_path=fhir_src,
            stats_out=stats_out,
            recent_cutoff="2024-12-07",
            shards=2,
            sample_mod=1,
            em_iters=4,
            threads=2,
        ),
    )
    await rust_runner._execute_rust_scorer(cmd)
    scores_by_key = {
        cols[0]: cols for line in scores_out.read_text(encoding="utf-8").splitlines() for cols in (line.split("\t"),)
    }
    assert scores_by_key["lk_r20"][1] == "1300|RT_20|12345"
    assert scores_by_key["lk_r44"][1] == "1300|RT_44|12345"
    assert int(scores_by_key["lk_r20"][10]) > int(scores_by_key["lk_r44"][10])
    assert int(scores_by_key["lk_r44"][10]) < 45
    assert int(scores_by_key["lk_s101"][10]) >= 85
    assert int(scores_by_key["lk_s202"][10]) < 45
    assert int(scores_by_key["lk_bare"][10]) >= int(scores_by_key["lk_s101"][10]) - 1


def _sample_npi_score_row_map() -> dict[str, object]:
    return {
        "location_key": "loc-npi-1",
        "address_key": "00000000-0000-0000-0000-000000000101",
        "type": "secondary",
        "entity_type": "npi",
        "_address_entity_type": "npi",
        "global_logit": -0.8473,
        "confidence_score": 30,
        "address_score": 30,
        "confidence_tier": 2,
        "distinct_payer_count": 1,
        "building_key": "100|MAIN|12345",
        "phone": "555-0100",
    }


def test_facility_merge_order_independence():
    """Calibrated NPI score beats facility_anchor in both orders; no fabricated tier or leaked internals."""
    npi_row_map = _sample_npi_score_row_map()
    fac_row_map = {
        "location_key": "loc-fac-1",
        "address_key": "00000000-0000-0000-0000-000000000101",
        "type": "site",
        "entity_type": "facility_anchor",
        "_address_entity_type": "facility_anchor",
        "global_logit": None,
        "confidence_score": 75,
        "address_score": 75,
        "confidence_tier": 4,
        "distinct_payer_count": 0,
        "building_key": "100|MAIN|12345",
        "phone": "555-0199",
    }
    fwd = npi_endpoint._dedupe_addresses_by_key([dict(npi_row_map), dict(fac_row_map)])[0]
    rev = npi_endpoint._dedupe_addresses_by_key([dict(fac_row_map), dict(npi_row_map)])[0]
    for merged in (fwd, rev):
        assert merged["address_score"] == 30
        assert merged["confidence_score"] == 30
        assert merged["address_score_tier"] == 2
        assert merged["distinct_payer_count"] == 1
        assert merged["phone"] == "555-0100"

    standalone = npi_endpoint._dedupe_addresses_by_key([dict(fac_row_map)])[0]
    assert standalone["address_score"] == 75
    assert standalone.get("address_score_tier") is None
    assert "_address_entity_type" in npi_endpoint.PUBLIC_ADDRESS_EXCLUDED_COLUMNS
    assert "_is_inferred_npi" in npi_endpoint.PUBLIC_ADDRESS_EXCLUDED_COLUMNS
    assert "_score_conflict" in npi_endpoint.PUBLIC_ADDRESS_EXCLUDED_COLUMNS
    assert "entity_type" not in npi_endpoint.PUBLIC_ADDRESS_EXCLUDED_COLUMNS


def test_multi_building_merge_order_independence():
    """Two calibrated rows sharing address_key with different buildings merge deterministically."""
    npi_row_map = _sample_npi_score_row_map()
    bldg_low_map = {
        **npi_row_map,
        "location_key": "loc-a",
        "building_key": "100|MAIN|12345",
        "confidence_score": 35,
        "address_score": 35,
        "distinct_payer_count": 1,
    }
    bldg_high_map = {
        **npi_row_map,
        "location_key": "loc-b",
        "building_key": "100|MAIN|12345#s:111111111111",
        "confidence_score": 88,
        "address_score": 88,
        "distinct_payer_count": 4,
        "global_logit": 2.0,
    }
    m1 = npi_endpoint._dedupe_addresses_by_key([dict(bldg_low_map), dict(bldg_high_map)])[0]
    m2 = npi_endpoint._dedupe_addresses_by_key([dict(bldg_high_map), dict(bldg_low_map)])[0]
    assert m1["address_score"] == m2["address_score"] == 88
    assert m1["distinct_payer_count"] == m2["distinct_payer_count"] == 4
    assert m1.get("_score_conflict") is True and m2.get("_score_conflict") is True


@pytest.mark.asyncio
async def test_provider_batch_filters_score_after_dedupe_matching_detail(monkeypatch):
    """Batch address fetch drops overlapped npi(30)+facility(75) under min_address_score=45 while keeping standalone facility."""
    overlap_key = "00000000-0000-0000-0000-000000000201"
    solo_key = "00000000-0000-0000-0000-000000000202"
    candidates_by_npi = {
        1234567893: [
            {
                "location_key": "loc-npi",
                "address_key": overlap_key,
                "first_line": "100 Main St",
                "address_precision": "street",
                "type": "secondary",
                "_address_entity_type": "npi",
                "global_logit": -0.8473,
                "confidence_score": 30,
                "address_score": 30,
                "distinct_payer_count": 1,
            },
            {
                "location_key": "loc-fac-overlap",
                "address_key": overlap_key,
                "first_line": "100 Main St",
                "address_precision": "street",
                "type": "site",
                "_address_entity_type": "facility_anchor",
                "global_logit": None,
                "confidence_score": 75,
                "address_score": 75,
                "distinct_payer_count": 0,
            },
            {
                "location_key": "loc-fac-solo",
                "address_key": solo_key,
                "first_line": "200 Oak St",
                "address_precision": "street",
                "type": "site",
                "_address_entity_type": "facility_anchor",
                "global_logit": None,
                "confidence_score": 75,
                "address_score": 75,
                "distinct_payer_count": 0,
            },
        ]
    }
    monkeypatch.setattr(npi_endpoint, "_fetch_npi_location_candidates_map", AsyncMock(return_value=candidates_by_npi))
    monkeypatch.setattr(npi_endpoint, "_fetch_provider_directory_address_overlay_map", AsyncMock(return_value={}))
    monkeypatch.setattr(npi_endpoint, "_apply_location_statuses", AsyncMock(return_value=None))
    ranked_by_npi = await provider_batch.rank_batch_addresses(
        [1234567893],
        session=SimpleNamespace(),
        filter_options=provider_batch.BatchAddressFilterOptions(
            score_filter=provider_batch.AddressScoreFilterOptions(
                min_address_score=45, is_explicit=True, is_strict=False
            )
        ),
    )
    keys = [addr_entry["address_key"] for addr_entry in ranked_by_npi[1234567893]]
    assert overlap_key not in keys
    assert keys == [solo_key]


async def _seed_nppes_date_preserve_tables(conn: asyncpg.Connection) -> None:
    await conn.execute(
        """
        CREATE TEMP TABLE prior_addr (
            npi bigint, type text, checksum text, address_key uuid,
            first_line text, second_line text, city_name text, state_name text, postal_code text, date_added date
        );
        CREATE TEMP TABLE staged_addr (
            npi bigint, type text, checksum text, address_key uuid,
            first_line text, second_line text, city_name text, state_name text, postal_code text, date_added date
        );
        """
    )
    ak_phone, ak_null, ak_spell = str(uuid4()), str(uuid4()), str(uuid4())
    ak_moved_old, ak_moved_new, ak_brand, ak_cityonly = str(uuid4()), str(uuid4()), str(uuid4()), str(uuid4())
    await conn.execute(
        """
        INSERT INTO prior_addr VALUES
            (1, 'primary', 'chk-phone',  $1::uuid, '100 Main St', '', 'Schenectady', 'NY', '12345', '2021-03-10'),
            (2, 'primary', 'chk-null',   $2::uuid, '200 Oak St',  '', 'Schenectady', 'NY', '12345', NULL),
            (3, 'primary', 'chk-old-sp', $3::uuid, '300 Pine St', '', 'Schenectady', 'NY', '12345', '2020-05-01'),
            (4, 'primary', 'chk-moved',  $4::uuid, '400 Elm St',  '', 'Schenectady', 'NY', '12345', '2019-01-01'),
            (6, 'primary', 'chk-cz-old', $5::uuid, '',            '', 'Schenectady', 'NY', '12345', '2018-01-01')
        """,
        ak_phone,
        ak_null,
        ak_spell,
        ak_moved_old,
        ak_cityonly,
    )
    await conn.execute(
        """
        INSERT INTO staged_addr VALUES
            (1, 'primary', 'chk-phone',  $1::uuid, '100 Main St',     '', 'Schenectady', 'NY', '12345', '2026-12-01'),
            (2, 'primary', 'chk-null',   $2::uuid, '200 Oak St',      '', 'Schenectady', 'NY', '12345', '2026-12-01'),
            (3, 'primary', 'chk-new-sp', $3::uuid, '300 Pine Street', '', 'Schenectady', 'NY', '12345', '2026-12-01'),
            (4, 'primary', 'chk-moved2', $4::uuid, '401 Elm St',      '', 'Schenectady', 'NY', '12345', '2026-12-01'),
            (5, 'primary', 'chk-brand',  $5::uuid, '500 Ash Rd',      '', 'Schenectady', 'NY', '12345', '2026-12-01'),
            (6, 'primary', 'chk-cz-new', $6::uuid, '',                '', 'Schenectady', 'NY', '12345', '2026-12-01')
        """,
        ak_phone,
        ak_null,
        ak_spell,
        ak_moved_new,
        ak_brand,
        ak_cityonly,
    )


@pytest.mark.asyncio
async def test_nppes_preserve_unchanged_dates_and_loo_pivotal_parent_postgres():
    """Verify NPPES date preservation (phone-only, NULL prior, spelling-only, moved, cold-start) and monotonic LOO."""
    conn = await asyncpg.connect(_pg_dsn())
    try:
        async with conn.transaction():
            await _seed_nppes_date_preserve_tables(conn)
            npi_process = importlib.import_module("process.npi")
            step1_sql, step2_sql = npi_process.preserve_unchanged_npi_address_dates_sql(
                "pg_temp",
                "staged_addr",
                "prior_addr",
                options=npi_process.PriorAddressDatePreserveOptions(
                    has_addr_canon_function=True,
                    canon_schema="mrf",
                ),
            )
            await conn.execute(step1_sql)
            assert step2_sql is not None
            await conn.execute(step2_sql)
            dates_by_npi = dict(await conn.fetch("SELECT npi, date_added FROM staged_addr ORDER BY npi"))
            assert dates_by_npi == {
                1: date(2021, 3, 10),
                2: None,
                3: date(2020, 5, 1),
                4: date(2026, 12, 1),
                5: date(2026, 12, 1),
                6: date(2026, 12, 1),
            }
        loo_expr = loo._loo_score_expr("c", has_inline_logits=True)
        assert "_suite_pivotal_parent" in loo_expr
        assert "LEAST(" in loo_expr
    finally:
        await conn.close()


def test_canon_v9_display_v2_edge_parity():
    """Verify Python/Rust parity on V9 numeric compounds, Unicode dash routes, and split RM display."""
    place = ("Austin", "TX", "78701", "US")
    assert canon.identity_key_v1("100 E1st Ave", "10/12", *place) != canon.identity_key_v1(
        "100 E1st Ave", "1012", *place
    )
    assert canon.identity_key_v1("100 Main St", "408, 409", *place) != canon.identity_key_v1(
        "100 Main St", "408409", *place
    )
    assert canon.identity_key_v1("100 Main St", "1+2", *place) != canon.identity_key_v1("100 Main St", "12", *place)
    assert canon.identity_key_v1("100 Main St", "10 12", *place) != canon.identity_key_v1("100 Main St", "1012", *place)
    assert canon.street_norm("100 Main St", "Suite 12 140") == "100mainstsuite12140"
    assert canon.unit_norm("100 Main St", "Suite 12 140") == ""
    assert fmt.render_formatted_address_v2("100", "RM 620", *place) == "100, RM 620, Austin, TX 78701"
    assert (
        fmt.render_formatted_address_v2("100 Main St", "RM 205", *place)
        == "100 Main Street, Room 205, Austin, TX 78701"
    )

    en_dash_fwd = am.compare_address_pair(_match_record("100 US 41\u2013441"), _match_record("100 US 41", "Ste 441"))
    en_dash_rev = am.compare_address_pair(_match_record("100 US 41", "Ste 441"), _match_record("100 US 41\u2013441"))
    assert (en_dash_fwd.classification if en_dash_fwd else "none") != "exact"
    assert (en_dash_rev.classification if en_dash_rev else "none") != "exact"

    module = pytest.importorskip("ptg2_address_canon", exc_type=ModuleNotFoundError)
    edge_inputs = [
        (line1, line2, *place)
        for line1, line2 in (
            ("100 E1st Ave", "10/12"),
            ("100 Route 20/41 Rd", "205"),
            ("100 Main St", "408, 409"),
            ("100 Main St", "10 12"),
            ("100", "RM 620"),
        )
    ]
    rust_canon_list = module.canonicalize_batch(edge_inputs)
    rust_fmt_list = module.format_address_batch(edge_inputs)
    for addr_tuple, rust_canon, (_, rust_fmt) in zip(edge_inputs, rust_canon_list, rust_fmt_list, strict=True):
        assert rust_canon["identity_key"] == canon.identity_key_v1(*addr_tuple)
        assert rust_canon["premise_identity_key"] == canon.premise_identity_key_v1(*addr_tuple)
        assert rust_fmt == fmt.render_formatted_address_v2(*addr_tuple)


def test_building_v4_compound_routes_compass_mailbox_and_hospital_alias():
    """Verify V4 compound route separation, dotted compass pairs, U.S.A. lookahead, PO Box PMB, and hospital alias."""
    assert bkey.normalize_building_key_and_compat("100 U.S.A. Blvd", "12345") == (
        "100|U|12345",
        "|||U_S_A|BLVD",
    )
    assert bkey.normalize_building_key_and_compat("100 U.S. 20", "12345") == (
        "100|US_20|12345",
        "|||US_20|",
    )
    assert not _is_site_equal(("1060 S US Hwy 27/441", ""), ("1060 S US Hwy 27, Ste 441", ""))
    assert not _is_site_equal(("1060 S US Hwy 27\u2013441", ""), ("1060 S US Hwy 27", "Ste 441"))
    assert _is_site_equal(("1060 S US Hwy 27 441", ""), ("1060 S US Hwy 27", "Ste 441"))
    assert not _is_site_equal(("100 N.W. Main St", ""), ("100 N.E. Main St", ""))

    _, sig_n = bkey.normalize_building_key_and_compat("100 N Main St", "12345")
    _, sig_post_n = bkey.normalize_building_key_and_compat("100 Main St N", "12345")
    _, sig_s = bkey.normalize_building_key_and_compat("100 S Main St", "12345")
    resolved_by_sig = bkey.resolve_site_signatures([sig_n, sig_post_n, sig_s])
    assert resolved_by_sig[sig_n] == resolved_by_sig[sig_post_n]
    assert resolved_by_sig[sig_n] != resolved_by_sig[sig_s]

    aliased_bad = bkey.alias_normalize_compat_sig("|S||MANE|AVE", "100|MANE|12345", "100|MAIN|12345")
    aliased_good = bkey.alias_normalize_compat_sig("|N||MANE|ST", "100|MANE|12345", "100|MAIN|12345")
    assert not bkey.is_compat_signature_match(aliased_bad, "|N||MAIN|ST")
    assert bkey.is_compat_signature_match(aliased_good, "|N||MAIN|ST")

    assert v9.is_po_box_street_norm("pobox42pmb18") is True
    assert v9.is_po_box_street_norm("pobox42123mainst") is False


def test_api_facility_redaction_and_winner_hydration():
    """Standalone facility keeps no fabricated tier after redaction; multi-building hydration preserves winner NULLs."""
    standalone_fac_map = {
        "address_key": "00000000-0000-0000-0000-000000000301",
        "address_score": 75,
        "confidence_score": 75,
        "_address_entity_type": "facility_anchor",
    }
    redacted_map = npi_endpoint._redact_internal_address_fields(dict(standalone_fac_map), derive_scores=False)
    assert redacted_map["address_score"] == 75
    assert "address_score_tier" not in redacted_map
    assert "confidence_tier" not in redacted_map

    winner_map = {
        "location_key": "loc-win",
        "address_key": "00000000-0000-0000-0000-000000000302",
        "confidence_score": 88,
        "address_score": 88,
        "global_logit": 2.0,
        "distinct_payer_count": 4,
        "min_payer_npi_location_count": None,
        "_base_row_identities": ["id-win", "id-lose"],
    }
    loser_hydrated_map = {
        **winner_map,
        "location_key": "loc-lose",
        "confidence_score": 30,
        "address_score": 30,
        "global_logit": -0.8,
        "distinct_payer_count": 1,
        "min_payer_npi_location_count": 99,
        "_base_row_identities": ["id-lose"],
    }
    merged_list = score_helpers._merge_hydrated_location_candidates([winner_map], [loser_hydrated_map])
    assert merged_list[0].get("min_payer_npi_location_count") is None


def test_api_debug_stripping_older_generations_and_geo_overlap_sql():
    """Default responses strip debug columns; older unified generations default cleanly; geo suppresses overlaps."""
    debug_addr_map = {
        "address_key": "00000000-0000-0000-0000-000000000303",
        "inference_method": "facility_match",
        "fhir_payer_credit": 1.5,
        "mrf_only_payer_credit": 0.5,
        "location_key": "loc-dbg",
        "source_record_ids": ["src:1"],
    }
    cleaned_map = npi_endpoint._finalize_public_provider_address(
        dict(debug_addr_map), include_sources=False, include_evidence=False
    )
    for stripped_key in (
        "inference_method",
        "fhir_payer_credit",
        "mrf_only_payer_credit",
        "location_key",
        "source_record_ids",
    ):
        assert stripped_key not in cleaned_map

    filter_sql = score_helpers._list_address_score_filter_sql(
        "c", 45, {}, has_score_column=True, explicit=True, address_table_sql="mrf.entity_address_unified"
    )
    assert "facility_anchor" in filter_sql and "NOT EXISTS" in filter_sql
    proj_sql, proj_cols = score_helpers._unified_list_candidate_projection(
        ("address_key", "global_logit", "building_key"), {"address_key"}
    )
    assert "NULL::real AS global_logit" in proj_sql
    assert "NULL::varchar(128) AS building_key" in proj_sql
    assert "NULL::text AS _address_entity_type" in proj_sql
    assert "_is_inferred_npi" in proj_cols
    assert "bool_or(COALESCE(a.entity_type, 'npi') = 'npi')" in provider_geo_search._projection_sql(
        "mrf", "load_tbl", "entity_address_unified"
    )


def test_alias_revoke_sql_and_direct_npi_source_count_contract():
    """Verify alias revocation binds shadow_run_id + live direct NPIs and source count requires direct NPIs."""
    revoke_sql = alias_revoke.invalid_evidence_aliases_sql(schema="mrf", include_single_npi=True)
    assert "origin_cand.run_id = a.shadow_run_id" in revoke_sql
    assert "live_witnesses" in revoke_sql
    assert "u.npi IS NOT NULL" in revoke_sql
    assert alias_revoke.address_alias_sql.EVIDENCE_ADDRESS_MATCH_ALIAS_KIND == "evidence_gated_address_match_v1"
    count_sql = alias_sql.evidence_source_count_sql(schema="mrf", archive="address_archive")
    assert "visible.npi IS NOT NULL" in count_sql


@pytest.mark.asyncio
async def test_nppes_preserve_unified_null_and_crc_collision_postgres():
    """Live NULL prior overrides snapshot date; checksum collisions and streetless units never transfer dates."""
    conn = await asyncpg.connect(_pg_dsn())
    try:
        async with conn.transaction():
            await conn.execute(
                "CREATE TEMP TABLE live_addr (npi bigint, type text, checksum text, address_key uuid,"
                " first_line text, second_line text, city_name text, state_name text, postal_code text, date_added date);"
                "CREATE TEMP TABLE snap_addr (LIKE live_addr); CREATE TEMP TABLE stg_addr (LIKE live_addr);"
            )
            ak_null, ak_crc_a, ak_crc_b, ak_unit = str(uuid4()), str(uuid4()), str(uuid4()), str(uuid4())
            await conn.execute(
                "INSERT INTO live_addr VALUES "
                "(10,'primary','chk-null',$1::uuid,'100 Main St','','Austin','TX','78701',NULL),"
                "(11,'primary','chk-collide',$2::uuid,'636734 OOYRNZ RD','','Austin','TX','78701','2020-01-01'),"
                "(12,'primary','chk-unit-old',$3::uuid,'Suite 3','','Austin','TX','78701','2020-02-02')",
                ak_null,
                ak_crc_a,
                ak_unit,
            )
            await conn.execute(
                "INSERT INTO snap_addr VALUES (10,'primary','chk-null',$1::uuid,'100 Main St','','Austin','TX','78701','2024-01-01')",
                ak_null,
            )
            await conn.execute(
                "INSERT INTO stg_addr VALUES "
                "(10,'primary','chk-null',$1::uuid,'100 Main St','','Austin','TX','78701','2026-12-01'),"
                "(11,'primary','chk-collide',$2::uuid,'141045 PRVNDT RD','','Austin','TX','78701','2026-12-01'),"
                "(12,'primary','chk-unit-new',$3::uuid,'Ste 3','','Austin','TX','78701','2026-12-01')",
                ak_null,
                ak_crc_b,
                ak_unit,
            )
            npi_process = importlib.import_module("process.npi")
            step1_sql, step2_sql = npi_process.preserve_unchanged_npi_address_dates_sql(
                "pg_temp",
                "stg_addr",
                "live_addr",
                options=npi_process.PriorAddressDatePreserveOptions(
                    has_addr_canon_function=True,
                    extra_prior_table="snap_addr",
                    canon_schema="mrf",
                ),
            )
            await conn.execute(step1_sql)
            assert step2_sql is not None
            await conn.execute(step2_sql)
            preserved_by_npi = dict(await conn.fetch("SELECT npi, date_added FROM stg_addr ORDER BY npi"))
            assert preserved_by_npi == {10: None, 11: date(2026, 12, 1), 12: date(2026, 12, 1)}
    finally:
        await conn.close()


@pytest.mark.asyncio
async def test_loo_clone_alias_map_filters_by_scoring_version_postgres():
    """V9 LOO clone lookup ignores stale V8 clone alias rows sharing the same source_stats table."""
    conn = await asyncpg.connect(_pg_dsn())
    try:
        async with conn.transaction():
            await conn.execute(
                """
                CREATE TEMP TABLE stats_ver (
                    scoring_version integer,
                    channel char(1),
                    parent_key text,
                    canonical_parent_key text
                );
                INSERT INTO stats_ver VALUES
                    (8, 'f', 'ParentA', 'ParentB'),
                    (9, 'f', 'ParentC', 'ParentD');
                """
            )
            v9_map = await loo._load_clone_alias_map(conn, "pg_temp.stats_ver", target_scoring_version=9)
            v8_map = await loo._load_clone_alias_map(conn, "pg_temp.stats_ver", target_scoring_version=8)
            assert v9_map == {"ParentC": "ParentD"}
            assert v8_map == {"ParentA": "ParentB"}
    finally:
        await conn.close()


@pytest.mark.asyncio
async def test_rust_v9_mailbox_reset_and_shared_uuid_suite_order_invariance(tmp_path: Path):
    """Rust V9 resets keyless PO Box/PMB rows to 0 and keeps shared-UUID multi-suite dampening order-independent."""
    binary = scoring.resolve_rust_scorer_binary()
    if binary is None:
        pytest.skip("address_corroboration_score binary not built")
    ak_x = "00000000-0000-0000-0000-000000000401"
    ak_y = "00000000-0000-0000-0000-000000000402"
    fwd_lines = [
        "lk_po_pmb\t1003000030\tPO Box 42\tPMB 18\t\t\\N\t\\N\tprimary\t1\t2026-06-01\tNY\t\\N\t\\N\tstreet\torganization",
        f"lk_x1\t1003000030\t300 Cedar St\tSuite 101\t12345\t{ak_x}\t{ak_x}\tprimary\t5\t2026-06-01\tNY\t42.8\t-73.9\tstreet\tindividual",
        f"lk_x2\t1003000030\t300 Cedar St\tSuite 202\t12345\t{ak_x}\t{ak_x}\tpractice\t0\t\\N\tNY\t42.8\t-73.9\tstreet\tindividual",
        f"lk_y\t1003000030\t300 Cedar St\tSuite 101\t12345\t{ak_y}\t{ak_y}\tpractice\t0\t\\N\tNY\t42.8\t-73.9\tstreet\tindividual",
    ]
    rev_lines = [fwd_lines[0], fwd_lines[2], fwd_lines[1], fwd_lines[3]]
    outputs_by_order: dict[str, dict[str, list[str]]] = {}
    for label, stage_lines in (("fwd", fwd_lines), ("rev", rev_lines)):
        stage_file = tmp_path / f"stage_{label}.tsv"
        stage_file.write_text("\n".join(stage_lines) + "\n", encoding="utf-8")
        scores_file = tmp_path / f"scores_{label}.tsv"
        cmd = rust_runner.build_rust_scorer_command(
            binary,
            rust_runner.RustScorerCommandConfig(
                stage_path=stage_file,
                work_dir=tmp_path / f"work_{label}",
                scores_out=scores_file,
                recent_cutoff="2024-12-07",
                shards=2,
                sample_mod=1,
                em_iters=4,
                threads=2,
            ),
        )
        await rust_runner._execute_rust_scorer(cmd)
        outputs_by_order[label] = {
            cols[0]: cols
            for line in scores_file.read_text(encoding="utf-8").splitlines()
            for cols in (line.split("\t"),)
        }
    assert outputs_by_order["fwd"]["lk_po_pmb"][1] == "\\N"
    assert int(outputs_by_order["fwd"]["lk_po_pmb"][10]) == 0
    assert int(outputs_by_order["fwd"]["lk_y"][10]) == int(outputs_by_order["rev"]["lk_y"][10])
    assert int(outputs_by_order["fwd"]["lk_y"][10]) < 45


def test_canon_matcher_display_and_building_unicode_parity():
    """Verify Unicode dashes, NBSP matcher parity, route repeats, compass dots, PMB+PO Box, and RM display."""
    place = ("Austin", "TX", "78701", "US")
    assert canon.identity_key_v1("100 Main St 10\u201112", "", *place) != canon.identity_key_v1(
        "100 Main St 1012", "", *place
    )
    assert canon.unit_norm("PO Box 42", "PMB # 18") == "pmb18"
    assert canon.unit_norm("100 Main St", "PMB 18-19") == "pmb18-19"
    assert v9.is_po_box_street_norm("pobox42box43") is True
    assert v9.is_po_box_street_norm("pobox42pobox43") is True
    assert fmt.render_formatted_address_v2("100", "RM 620 Room 3", *place) == "100, RM 620 Room 3, Austin, TX 78701"
    for blocked, target_l1 in (
        ("100 US 41/441", "100 US 41"),
        ("100 US 41\u2011441", "100 US 41"),
        ("100 US 41A/441", "100 US 41A"),
        ("100 US 41A\u2011441", "100 US 41A"),
    ):
        fwd = am.compare_address_pair(_match_record(blocked), _match_record(target_l1, "Ste 441"))
        rev = am.compare_address_pair(_match_record(target_l1, "Ste 441"), _match_record(blocked))
        assert (fwd.classification if fwd else "none") != "exact", blocked
        assert (rev.classification if rev else "none") != "exact", blocked
    assert canon.address_key_v1("100 US 41/441", "", *place) != canon.address_key_v1("100 US 41 441", "", *place)
    assert canon.address_key_v1("100 US 41\u2013441", "", *place) != canon.address_key_v1("100 US 41 441", "", *place)
    assert canon.address_key_v1("100 US 41A/441", "", *place) != canon.address_key_v1("100 US 41A, 441", "", *place)
    assert canon.address_key_v1("100 US 41A, 441", "", *place) != canon.address_key_v1("100 US 41A441", "", *place)
    nbsp_match = am.compare_address_pair(
        _match_record("100 Main St", "105\u00a0C"), _match_record("100 Main St", "Ste 105C")
    )
    assert nbsp_match is not None and nbsp_match.classification == "exact"
    assert bkey.normalize_building_key_and_compat("1060 S US Hwy 27 / US 441", "12345") == (
        "1060|US_27_441|12345",
        "|S||US_27_441|",
    )
    for compass in ("100 N. W. Main St", "100 N.W.Main St", "100 NW Main St"):
        assert bkey.normalize_building_key_and_compat(compass, "12345") == ("100|MAIN|12345", "|NW||MAIN|ST")


def test_pyo3_unicode_and_route_edge_parity():
    """Verify PyO3 Rust parity on Unicode dashes, compound routes, PMB+PO Box, RM display, and NBSP."""
    place = ("Austin", "TX", "78701", "US")
    module = pytest.importorskip("ptg2_address_canon", exc_type=ModuleNotFoundError)
    check_inputs = [
        ("10\u201112 Main St", "", *place),
        ("PO Box 42", "PMB # 18", *place),
        ("100", "RM 620 Room 3", *place),
        ("100 US 41/441", "", *place),
        ("100 US 41 441", "", *place),
        ("100 US 41A/441", "", *place),
        ("100 US 41A, 441", "", *place),
    ]
    for addr_tuple, rc, (is_handled, rf) in zip(
        check_inputs, module.canonicalize_batch(check_inputs), module.format_address_batch(check_inputs), strict=True
    ):
        assert rc["identity_key"] == canon.identity_key_v1(*addr_tuple)
        if addr_tuple[0].isascii():
            assert is_handled is True
            assert rf == fmt.render_formatted_address_v2(*addr_tuple)
    ev_entries, _, skipped, _ = module.prepare_payer_evidence_v3(
        [
            (1001, "1060 S US Hwy 27 / US 441", None, "12345", None, "ak-r", "Plan A", None, None),
            (1001, "100 N. W. Main St", None, "12345", None, "ak-nw", "Plan A", None, None),
            (1001, "PO Box 42", "PMB # 18", "12345", None, "ak-mb", "Plan A", None, None),
        ]
    )
    assert skipped == 1
    assert sorted((entry[1], entry[2]) for entry in ev_entries) == [
        ("100|MAIN|12345", "|NW||MAIN|ST"),
        ("1060|US_27_441|12345", "|S||US_27_441|"),
    ]


@pytest.mark.asyncio
async def test_sql_parity_subpremises_and_nbsp_whitespace_postgres():
    """Verify PostgreSQL parity for subpremise units, PO boxes, and NBSP whitespace handling."""
    conn = await asyncpg.connect(_pg_dsn())
    try:
        assert await conn.fetchval("SELECT mrf.addr_unit_norm_v1('PO Box 42', 'PMB # 18')") == "pmb18"
        assert await conn.fetchval("SELECT mrf.addr_unit_norm_v1('100 Main St', 'PMB 18-19')") == "pmb18-19"
        assert (
            await conn.fetchval(
                "SELECT mrf.addr_formatted_address_v2('100', 'RM 620 Room 3', 'Austin', 'TX', '78701', 'US')"
            )
            == "100, RM 620 Room 3, Austin, TX 78701"
        )
        for left_line, right_line in (
            ("100 Main St 10\u201112", "100 Main St 1012"),
            ("100 US 41/441", "100 US 41 441"),
            ("100 US 41A/441", "100 US 41A, 441"),
            ("100 US 41A, 441", "100 US 41A441"),
        ):
            is_distinct = await conn.fetchval(
                "SELECT mrf.addr_identity_key_v1($1,'','Austin','TX','78701','US') <> "
                "mrf.addr_identity_key_v1($2,'','Austin','TX','78701','US')",
                left_line,
                right_line,
            )
            assert is_distinct is True, (left_line, right_line)
        assert (
            await conn.fetchval(
                "SELECT COUNT(*) FROM mrf.addr_evidence_alias_match_v1("
                "'100 US 41A/441','','Schenectady','NY','12345','US','100 US 41A','Ste 441','Schenectady','NY','12345','US',$1::uuid)",
                str(uuid4()),
            )
            == 0
        )
        assert (
            await conn.fetchval(
                "SELECT COUNT(*) FROM mrf.addr_evidence_alias_match_v1("
                "'100 Main St','105\u00a0C','Schenectady','NY','12345','US','100 Main St','Ste 105C','Schenectady','NY','12345','US',$1::uuid)",
                str(uuid4()),
            )
            == 1
        )
    finally:
        await conn.close()


def _v9_probe_callbacks(conn: asyncpg.Connection) -> SimpleNamespace:
    """Return lightweight callbacks binding named SQL params onto an asyncpg connection."""

    async def _scalar(sql: str, **params: object):
        bound_sql = sql
        param_pairs = list(params.items())
        for idx, (param_name, _) in enumerate(param_pairs, start=1):
            bound_sql = bound_sql.replace(f":{param_name}", f"${idx}")
        return await conn.fetchval(bound_sql, *(val for _, val in param_pairs))

    return SimpleNamespace(
        database=SimpleNamespace(scalar=_scalar),
        is_env_enabled=lambda *_args, **_kwargs: True,
        has_table_column=AsyncMock(return_value=True),
        has_table=AsyncMock(return_value=False),
        env_int=lambda _name, default, **_kw: default,
        default_evidence_shards=4,
        default_evidence_concurrency=2,
        is_table_readable=AsyncMock(return_value=False),
    )


@pytest.mark.asyncio
async def test_v9_probe_fail_closed_and_canon_sql_postgres():
    """Verify V9 behavioral probe rejects mixed V8-street/V9-unit stubs, phase fails closed, and stage SQL matches."""
    conn = await asyncpg.connect(_pg_dsn())
    try:
        probe_callbacks = _v9_probe_callbacks(conn)
        assert await corr_phase._has_addr_canon_function("mrf", probe_callbacks) is True
        probe_schema = f"_t_v8_probe_{uuid4().hex[:8]}"
        tr = conn.transaction()
        await tr.start()
        try:
            await conn.execute(
                f"CREATE SCHEMA {probe_schema};"
                f"CREATE FUNCTION {probe_schema}.addr_street_norm_v1(text,text) RETURNS text "
                "LANGUAGE sql AS $$ SELECT CASE WHEN $1 = 'Post Office' AND $2 = 'Box #42' "
                "THEN 'postofficebox' ELSE mrf.addr_street_norm_v1($1, $2) END $$;"
                f"CREATE FUNCTION {probe_schema}.addr_unit_norm_v1(text,text) RETURNS text "
                "LANGUAGE sql AS $$ SELECT mrf.addr_unit_norm_v1($1, $2) $$;"
            )
            assert await corr_phase._has_addr_canon_function(probe_schema, probe_callbacks) is False
            req = corr_phase.PayerCorroborationRequest(probe_schema, "offices", {}, None, {}, None)
            with pytest.raises(RuntimeError, match="canonical V9 SQL functions"):
                await corr_phase.run_payer_corroboration_phase(req, probe_callbacks)
        finally:
            await tr.rollback()
        lateral_sql, unit_expr, mb_expr = v9.stage_canon_lateral_sql("mrf", "t.l1", "t.l2")
        probe_rows = await conn.fetch(
            f"SELECT t.tag, {unit_expr} AS u, {mb_expr} AS mb FROM (VALUES "
            "('ofc','100 Main St','Office 200','practice'),('hash','100 Main St','#100','practice'),"
            "('arm','100 A RM','','practice'),('pmbrd','100 PMB Rd','','practice'),"
            "('dual4th','PO Box 42','123 4th St','practice'),('dualbox','PO Box 42','Box 43','practice')"
            f") AS t(tag, l1, l2, type) {lateral_sql}"
        )
        assert {rec["tag"]: (rec["u"], rec["mb"]) for rec in probe_rows} == {
            "ofc": ("ste200", False),
            "hash": ("ste100", False),
            "arm": ("", False),
            "pmbrd": ("", False),
            "dual4th": ("", False),
            "dualbox": ("", True),
        }
    finally:
        await conn.close()


async def _seed_v9_crossing_tables(conn: asyncpg.Connection) -> None:
    await conn.execute(
        "CREATE TEMP TABLE live_npi (npi bigint, type text, checksum text, address_key uuid, "
        "first_line text, second_line text, city_name text, state_name text, postal_code text, date_added date);"
        "CREATE TEMP TABLE snap_npi (npi bigint, type text, checksum text, address_key uuid, "
        "first_line text, second_line text, city_name text, state_name text, postal_code text, "
        "file_seq integer, date_added date);"
        "CREATE TEMP TABLE stg_npi (LIKE live_npi);"
    )
    ak_bare = str(canon.address_key_v1("100 Main St", "", "Austin", "TX", "78701", "US"))
    ak_rm = str(canon.address_key_v1("100 Main St", "Room 405", "Austin", "TX", "78701", "US"))
    ak_a, ak_b = str(uuid4()), str(uuid4())
    await conn.execute(
        "INSERT INTO live_npi VALUES "
        "(1,'primary','c1',$1::uuid,'100 Main St','Room 405','Austin','TX','78701','2021-01-01'),"
        "(2,'primary','c2',$1::uuid,'100 Main St','Room 405','Austin','TX','78701','2021-01-01'),"
        "(3,'primary','c3',$1::uuid,'100 Main St','PMB 18','Austin','TX','78701','2021-01-01'),"
        "(4,'primary','ca',$2::uuid,'400 Oak St','','Austin','TX','78701','2020-01-01'),"
        "(5,'primary','ca',$2::uuid,'500 Pine St','','Austin','TX','78701','2020-01-01'),"
        "(6,'secondary','cx',$2::uuid,'600 Elm St','','Austin','TX','78701','2020-01-01'),"
        "(6,'secondary','cy',$3::uuid,'601 Elm St','','Austin','TX','78701','2020-02-02')",
        ak_bare,
        ak_a,
        ak_b,
    )
    await conn.execute(
        "INSERT INTO snap_npi VALUES "
        "(4,'primary','cb',$2::uuid,'499 Moved Rd','','Austin','TX','78701',1,'2025-05-05'),"
        "(5,'primary','ca2',$1::uuid,'500 Pine Street','','Austin','TX','78701',1,'2025-05-05'),"
        "(6,'secondary','cy',$2::uuid,'601 Elm St','','Austin','TX','78701',1,'2025-05-05')",
        ak_a,
        ak_b,
    )
    await conn.execute(
        "INSERT INTO stg_npi VALUES "
        "(1,'primary','c1-new',$2::uuid,'100 Main Street','Room 405','Austin','TX','78701','2026-12-01'),"
        "(2,'primary','c2-new',$1::uuid,'100 Main St','','Austin','TX','78701','2026-12-01'),"
        "(3,'primary','c3-new',$1::uuid,'100 Main St','','Austin','TX','78701','2026-12-01'),"
        "(4,'primary','ca',$3::uuid,'400 Oak St','','Austin','TX','78701','2026-12-01'),"
        "(5,'primary','ca',$3::uuid,'500 Pine St','','Austin','TX','78701','2026-12-01'),"
        "(6,'secondary','cx',$3::uuid,'600 Elm St','','Austin','TX','78701','2026-12-01'),"
        "(6,'secondary','cy',$4::uuid,'601 Elm St','','Austin','TX','78701','2026-12-01')",
        ak_bare,
        ak_rm,
        ak_a,
        ak_b,
    )


@pytest.mark.asyncio
async def test_nppes_v9_crossing_and_return_postgres():
    """Verify V8->V9 ruleset-safe canonical matching and chronological return-move guards for primary and secondary."""
    conn = await asyncpg.connect(_pg_dsn())
    try:
        async with conn.transaction():
            await _seed_v9_crossing_tables(conn)
            npi_process = importlib.import_module("process.npi")
            step1_sql, step2_sql = npi_process.preserve_unchanged_npi_address_dates_sql(
                "pg_temp",
                "stg_npi",
                "live_npi",
                options=npi_process.PriorAddressDatePreserveOptions(
                    has_addr_canon_function=True,
                    extra_prior_table="snap_npi",
                    has_extra_file_seq=True,
                    canon_schema="mrf",
                ),
            )
            await conn.execute(step1_sql)
            assert step2_sql is not None
            await conn.execute(step2_sql)
            dates_by_key = {
                (rec["npi"], rec["checksum"]): rec["date_added"]
                for rec in await conn.fetch("SELECT npi, checksum, date_added FROM stg_npi")
            }
            assert dates_by_key == {
                (1, "c1-new"): date(2021, 1, 1),
                (2, "c2-new"): date(2026, 12, 1),
                (3, "c3-new"): date(2026, 12, 1),
                (4, "ca"): date(2026, 12, 1),
                (5, "ca"): date(2020, 1, 1),
                (6, "cx"): date(2026, 12, 1),
                (6, "cy"): date(2020, 2, 2),
            }
    finally:
        await conn.close()


def test_api_ownership_alias_audit_and_loo_heap():
    """Verify layout-7/network geo ownership guard, alias unverifiable_witness + run lock, and LOO V8 heap fallback."""
    guard_sql = score_helpers._projection_facility_ownership_guard_sql(
        "g", "mrf.entity_address_unified", has_inferred_npi=True
    )
    assert "facility_anchor" in guard_sql and "NOT EXISTS" in guard_sql
    assert provider_geo_search.LAYOUT == 10
    assert provider_geo_search.LAYOUT_WITH_FACILITY_OWNERSHIP == 9
    assert provider_geo_search.LAYOUT_WITH_PRICING_INDEXES == 8
    proj_sql = provider_geo_search._projection_sql("mrf", "load_tbl", "entity_address_unified")
    assert "has_npi_practice_row" in proj_sql and "a.lat IS NOT NULL" in proj_sql and "a.long IS NOT NULL" in proj_sql

    revoke_sql = alias_revoke.invalid_evidence_aliases_sql(schema="mrf", include_single_npi=True)
    assert "'unverifiable_witness'" in revoke_sql
    assert "a.apply_run_id::text AS apply_run_id" in revoke_sql
    num_alias_revoke = importlib.import_module("process.address_numeric_grid_alias_revoke")
    stale_ctx = num_alias_revoke._RevokeContext(
        schema="mrf",
        source_key=str(uuid4()),
        target_key=str(uuid4()),
        reason="test",
        reviewer="rev",
        timeout="30s",
        run_id=str(uuid4()),
        alias_kind="evidence_gated_address_match_v1",
        ruleset_version=1,
        expected_apply_run_id=str(uuid4()),
        expected_shadow_run_id=str(uuid4()),
    )
    with pytest.raises(RuntimeError, match="apply_run_id differs"):
        num_alias_revoke._assert_expected_alias_runs(
            SimpleNamespace(apply_run_id=str(uuid4()), shadow_run_id=stale_ctx.expected_shadow_run_id), stale_ctx
        )

    provider_out_map: dict[str, object] = {"first_line": "Old", "address_score": 10}
    score_helpers._sync_root_winner_address_fields(
        provider_out_map, {"first_line": "100 Main St", "address_score": 88, "address_score_tier": 4}
    )
    assert provider_out_map["first_line"] == "100 Main St" and provider_out_map["address_score"] == 88


@pytest.mark.asyncio
async def test_linear_suite_conflict_rust_and_sql_parity(tmp_path: Path):
    """Verify O(N) inclusion-exclusion handles 500 suites/1 sole parent fast and matches SQL/Rust on conflict edges."""
    binary = scoring.resolve_rust_scorer_binary()
    if binary is None:
        pytest.skip("address_corroboration_score binary not built")
    stage_lines = [
        f"lk_{idx}\t1003000099\t400 Oak St\tSuite {idx}\t12345\t{uuid4()}\t{uuid4()}\tpractice\t0\t\\N\tNY\t42.8\t-73.9\tstreet\tindividual"
        for idx in range(1, 501)
    ]
    fhir_lines = [
        f"1003000099\t400 Oak St\tSuite {idx}\t12345\t{cols[5]}\t{cols[6]}\tsrc_only"
        for idx, line in enumerate(stage_lines, start=1)
        for cols in (line.split("\t"),)
    ]
    stage_file, fhir_file, src_file = tmp_path / "stage_lin.tsv", tmp_path / "fhir_lin.tsv", tmp_path / "src_lin.tsv"
    stage_file.write_text("\n".join(stage_lines) + "\n", encoding="utf-8")
    fhir_file.write_text("\n".join(fhir_lines) + "\n", encoding="utf-8")
    src_file.write_text("src_only\tOnlyPlan\thttps://only.example/fhir\t2026-11-01T00:00:00\tt\n", encoding="utf-8")
    scores_file = tmp_path / "scores_lin.tsv"
    cmd = rust_runner.build_rust_scorer_command(
        binary,
        rust_runner.RustScorerCommandConfig(
            stage_path=stage_file,
            work_dir=tmp_path / "work_lin",
            scores_out=scores_file,
            fhir_path=fhir_file,
            fhir_sources_path=src_file,
            recent_cutoff="2024-12-07",
            shards=2,
            sample_mod=1,
            em_iters=2,
            threads=2,
        ),
    )
    await rust_runner._execute_rust_scorer(cmd)
    out_lines = scores_file.read_text(encoding="utf-8").splitlines()
    assert len(out_lines) == 500
    assert all(int(line.split("\t")[10]) >= 0 for line in out_lines[:5])
    suite_sql = v9.suite_conflict_ctes_sql()
    assert "site_office_pair_marks" in suite_sql
    assert "site_office_windowed" in suite_sql
    assert "suite_conflict_decisions AS MATERIALIZED" in suite_sql
    # Note: Rust-vs-SQL score-value parity is verified on live Postgres in test_v9_mailbox_and_suite_conflict_scoring_postgres;
    # this test validates 500-suite Rust scorer scaling/output shape and linear SQL CTE structure.


def _walk_plan_nodes(node: dict) -> list[dict]:
    nodes = [node]
    for child in node.get("Plans") or ():
        nodes.extend(_walk_plan_nodes(child))
    return nodes


@pytest.mark.asyncio
async def test_canon_building_display_matcher_edges_postgres():
    """Verify canonical, building-key, display, and matcher whitespace parity across Python, Rust, and PostgreSQL."""
    place = ("Austin", "TX", "78701", "US")
    assert canon.address_key_v1("100 US41/441", "", *place) != canon.address_key_v1("100 US41 441", "", *place)
    assert canon.address_key_v1("100 US41.441", "", *place) != canon.address_key_v1("100 US41441", "", *place)
    assert canon.address_key_v1("100 Hwy 41/441A", "", *place) != canon.address_key_v1("100 Hwy 41 441A", "", *place)
    assert canon.address_key_v1("100 Main St", "10\u201112A", *place) != canon.address_key_v1(
        "100 Main St", "1012A", *place
    )
    assert canon.address_key_v1("100 Main St", "10\u201112A", *place) != canon.address_key_v1(
        "100 Main St", "10/12A", *place
    )
    assert canon.address_key_v1("100 Main St", "10-12", *place) != canon.address_key_v1("100 Main St", "10&12", *place)
    assert canon.address_key_v1("100 Main St", "10 12A", *place) != canon.address_key_v1(
        "100 Main St", "10,12A", *place
    )
    assert bkey.normalize_building_key_and_compat("100 US 27/US441", "34471")[0] == "100|US_27_441|34471"
    assert bkey.normalize_building_key_and_compat("100 US 27/US-441", "34471")[0] == "100|US_27_441|34471"
    assert bkey.normalize_building_key_and_compat("100 US 27/US HWY441", "34471")[0] == "100|US_27_441|34471"
    assert (
        bkey.normalize_building_key_and_compat("100 N.\xa0W. Main St", "78701")[1]
        != bkey.normalize_building_key_and_compat("100 N.\xa0E. Main St", "78701")[1]
    )
    assert (
        bkey.normalize_building_key_and_compat("100 N W. Main St", "78701")[1]
        != bkey.normalize_building_key_and_compat("100 N E. Main St", "78701")[1]
    )
    assert fmt.render_formatted_address_v2("100 N. W.", "RM 620", *place) == "100 NW, RM 620, Austin, TX 78701"
    assert fmt.render_formatted_address_v2("100 N. W.", "RM620", *place) == "100 NW, RM620, Austin, TX 78701"
    tgt = _match_record("100 Main St", "Ste 103")
    src_nbsp_colon = _match_record("100 Main St", "Suite\xa0:: 103")
    assert am.compare_address_pair(src_nbsp_colon, tgt).classification == "exact"
    src_nbsp_l2 = _match_record("100 Main St 103", "\xa0")
    nbsp_l2_match = am.compare_address_pair(src_nbsp_l2, tgt)
    assert nbsp_l2_match is None or nbsp_l2_match.classification != "exact"

    conn = await asyncpg.connect(_pg_dsn())
    try:
        pg_row = await conn.fetchrow(
            "SELECT "
            "mrf.addr_key_v1('100 US41/441','','Austin','TX','78701','US') AS k_slash, "
            "mrf.addr_key_v1('100 US41 441','','Austin','TX','78701','US') AS k_space, "
            "mrf.addr_key_v1('100 Main St','10\u201112A','Austin','TX','78701','US') AS k_dash, "
            "mrf.addr_key_v1('100 Main St','1012A','Austin','TX','78701','US') AS k_flat, "
            "mrf.addr_formatted_address_v2('100 N. W.','RM 620','Austin','TX','78701','US') AS disp_rm, "
            "EXISTS(SELECT 1 FROM mrf.addr_evidence_alias_match_v1("
            "'100 Main St','Suite\xa0:: 103','Schenectady','NY','12345','US',"
            "'100 Main St','Ste 103','Schenectady','NY','12345','US',$1::uuid)) AS m_nbsp_colon, "
            "EXISTS(SELECT 1 FROM mrf.addr_evidence_alias_match_v1("
            "'100 Main St 103','\xa0','Schenectady','NY','12345','US',"
            "'100 Main St','Ste 103','Schenectady','NY','12345','US',$1::uuid)) AS m_nbsp_l2",
            tgt.address_key,
        )
        assert pg_row["k_slash"] != pg_row["k_space"] and pg_row["k_dash"] != pg_row["k_flat"]
        assert str(pg_row["k_slash"]) == str(canon.address_key_v1("100 US41/441", "", *place))
        assert str(pg_row["k_dash"]) == str(canon.address_key_v1("100 Main St", "10\u201112A", *place))
        assert pg_row["disp_rm"] == "100 NW, RM 620, Austin, TX 78701"
        assert pg_row["m_nbsp_colon"] is True and pg_row["m_nbsp_l2"] is False
    finally:
        await conn.close()


async def _create_corroboration_scoring_tables(conn, suffix: str) -> tuple[str, str]:
    stg, corrob = f"tmp_v9_stg_{suffix}", f"tmp_v9_corrob_{suffix}"
    await conn.execute(
        f"""
        CREATE TABLE mrf.{stg} (
            location_key text, npi bigint, inferred_npi bigint, entity_type text, entity_subtype text,
            first_line text, second_line text, zip5 text, postal_code text, premise_key uuid, address_key uuid,
            type text, address_source_mask int, date_added date, state_name text, state_code text,
            lat float8, long float8, address_precision text, building_key text, distinct_payer_count int,
            distinct_fhir_payer_count int, distinct_mrf_only_payer_count int, fhir_payer_credit numeric,
            mrf_only_payer_credit numeric, is_hospital_facility boolean, min_payer_npi_location_count int,
            global_logit real, confidence_score smallint, confidence_tier smallint, payer_positive_logits jsonb
        );
        """
    )
    await conn.execute(scoring.prepare_payer_corroboration_table_sql("mrf", corrob, unlogged=False))
    return stg, corrob


async def _seed_mailbox_and_suite_conflict_cases(conn, stg: str, corrob: str) -> None:
    office_rows = [
        ("pmb", "100 Main St", "PMB A123", "practice"),
        ("pmb_dash", "101 Main St", "PMB A-123", "practice"),
        ("pob", "PO Box 42", "Box # 43", "practice"),
        ("pob_no", "PO Box No. 42", "", "practice"),
        ("pob_boxno", "PO Box 42", "Box No. 43", "practice"),
        ("ste_c", "200 Oak St", "Ste 105 C", "primary"),
        ("ste_d", "200 Oak St", "Ste 105\xa0D", "practice"),
        ("ste_t", "200 Oak St", "Ste 105\tE", "practice"),
        ("ste_s1", "210 Oak St", "Ste 105/107", "primary"),
        ("ste_s2", "210 Oak St", "Ste 105/108", "practice"),
        ("rm_a", "300 Pine St", "Room 105 A", "primary"),
        ("rm_b", "300 Pine St", "Room 105 B", "practice"),
    ]
    for lk, l1, l2, typ in office_rows:
        ak = canon.address_key_v1(l1, l2, "Austin", "TX", "78701", "US")
        pk = canon.key_from_identity(canon.premise_identity_key_v1(l1, l2, "Austin", "TX", "78701", "US"))
        await conn.execute(
            f"INSERT INTO mrf.{stg} (location_key, npi, entity_type, entity_subtype, first_line, second_line, "
            "zip5, postal_code, premise_key, address_key, type, address_source_mask, date_added, state_code, "
            "lat, long, address_precision) VALUES ($1, 1003000777, 'npi', 'individual', $2, $3, '78701', '78701', "
            "$4::uuid, $5::uuid, $6, 2, '2026-10-01', 'TX', 30.2, -97.7, 'street')",
            lk,
            l1,
            l2,
            pk,
            ak,
            typ,
        )
    for l1, l2 in [
        ("100 Main St", "PMB A123"),
        ("101 Main St", "PMB A-123"),
        ("PO Box 42", "Box # 43"),
        ("PO Box No. 42", ""),
        ("PO Box 42", "Box No. 43"),
        ("200 Oak St", "Ste 105 C"),
        ("210 Oak St", "Ste 105/107"),
        ("300 Pine St", "Room 105 A"),
    ]:
        bk, csig = bkey.normalize_building_key_and_compat(l1, "78701", second_line=l2)
        ak = canon.address_key_v1(l1, l2, "Austin", "TX", "78701", "US")
        await conn.execute(
            f"INSERT INTO mrf.{corrob} (shard, npi, building_key, compat_sig, channel, parent_key, address_key) "
            "VALUES (0, 1003000777, $1, $2, 'f', 'PLAN_ONE', $3::uuid)",
            bk or f"uuid:{ak}",
            csig,
            ak,
        )


@pytest.mark.asyncio
async def test_v9_mailbox_and_suite_conflict_scoring_postgres():
    """Verify V9 unit extraction, PO Box variant exclusion, and suite-conflict capping in shard SQL."""
    assert v9.is_po_box_street_norm(canon.street_norm("PO Box 42", "Box # 43")) is True
    assert v9.is_po_box_street_norm(canon.street_norm("PO Box No. 42", "")) is True
    assert v9.is_po_box_street_norm(canon.street_norm("PO Box 42", "Box No. 43")) is True
    conn = await asyncpg.connect(_pg_dsn())
    tr = conn.transaction()
    await tr.start()
    try:
        stg, corrob = await _create_corroboration_scoring_tables(conn, uuid4().hex[:8])
        await _seed_mailbox_and_suite_conflict_cases(conn, stg, corrob)
        cfg = scoring.ShardCorroborationSqlConfig(shards=1, shard=0, has_second_line_column=True)
        await conn.execute(scoring.apply_payer_corroboration_shard_sql("mrf", stg, corrob, config=cfg))
        scored_by_key = {
            score_row["location_key"]: int(score_row["confidence_score"])
            for score_row in await conn.fetch(f"SELECT location_key, confidence_score FROM mrf.{stg}")
        }
        for mb_key in ("pmb", "pmb_dash", "pob", "pob_no", "pob_boxno"):
            assert scored_by_key[mb_key] == 0, f"{mb_key}={scored_by_key[mb_key]}"
        for conflict_key in ("ste_d", "ste_t", "ste_s2", "rm_b"):
            assert scored_by_key[conflict_key] == 44, f"{conflict_key}={scored_by_key[conflict_key]}"
    finally:
        await tr.rollback()
        await conn.close()


@pytest.mark.asyncio
async def test_pg_explain_linear_integrated_1000_suites_postgres():
    """Verify integrated V9 scoring on 1,000 suites/1 sole payer executes linearly with 0 rejected join rows."""
    conn = await asyncpg.connect(_pg_dsn())
    tr = conn.transaction()
    await tr.start()
    try:
        stg, corrob = await _create_corroboration_scoring_tables(conn, uuid4().hex[:8])
        await conn.execute(
            f"""
            INSERT INTO mrf.{stg} (
                location_key, npi, entity_type, entity_subtype, first_line, second_line,
                zip5, postal_code, premise_key, address_key, type, address_source_mask,
                state_code, lat, long, address_precision
            )
            SELECT 'lk_' || g, 1003000999, 'npi', 'individual', '400 Oak St', 'Suite ' || g,
                   '78701', '78701', mrf.addr_premise_key_v1('400 Oak St', 'Suite ' || g, 'Austin', 'TX', '78701', 'US'),
                   mrf.addr_key_v1('400 Oak St', 'Suite ' || g, 'Austin', 'TX', '78701', 'US'),
                   'practice', 0, 'TX', 30.2, -97.7, 'street'
              FROM generate_series(1, 1000) AS g;
            INSERT INTO mrf.{corrob} (shard, npi, building_key, compat_sig, channel, parent_key, address_key)
            SELECT 0, npi, '400|OAK|78701', '|||OAK|ST', 'f', 'ONLY_PLAN', address_key FROM mrf.{stg};
            ANALYZE mrf.{stg};
            ANALYZE mrf.{corrob};
            """
        )
        cfg = scoring.ShardCorroborationSqlConfig(
            shards=1, shard=0, has_second_line_column=True, has_payer_logits_column=True
        )
        shard_sql = scoring.apply_payer_corroboration_shard_sql("mrf", stg, corrob, config=cfg)
        plan_json = json.loads(await conn.fetchval(f"EXPLAIN (ANALYZE, FORMAT JSON) {shard_sql}"))[0]
        nodes = _walk_plan_nodes(plan_json["Plan"])
        max_rejected = max(
            int(node.get("Rows Removed by Join Filter", 0)) * max(1, int(node.get("Actual Loops", 1))) for node in nodes
        )
        assert max_rejected <= 1000, f"Expected linear <=1000 total rejected join rows, got {max_rejected}"
        suite_nodes = [
            sub
            for node in nodes
            if node.get("Subplan Name") == "CTE suite_conflict_decisions"
            for sub in _walk_plan_nodes(node)
        ]
        assert suite_nodes, "Missing CTE suite_conflict_decisions in EXPLAIN plan"
        assert (
            max(
                int(node.get("Rows Removed by Join Filter", 0)) * max(1, int(node.get("Actual Loops", 1)))
                for node in suite_nodes
            )
            == 0
        )
    finally:
        await tr.rollback()
        await conn.close()


@pytest.mark.asyncio
async def test_nppes_blank_return_and_fail_closed_fallback_postgres():
    """Verify blank-primary return moves reset dates and unverified V9 fallback fails closed."""
    conn = await asyncpg.connect(_pg_dsn())
    try:
        async with conn.transaction():
            npi_process = importlib.import_module("process.npi")
            await conn.execute(
                """
                CREATE TEMP TABLE live_br (
                    npi bigint, type varchar(32), checksum bigint, address_key uuid,
                    first_line text, second_line text, city_name text, state_name text,
                    postal_code text, country_code text, date_added date
                );
                CREATE TEMP TABLE stg_nd (npi bigint);
                CREATE TEMP TABLE stg_br (LIKE live_br);
                CREATE TEMP TABLE snap_br (LIKE live_br, file_seq integer);
                """
            )
            ak_a = canon.address_key_v1("100 Main St", "", "Austin", "TX", "78701", "US")
            await conn.execute(
                "INSERT INTO live_br VALUES "
                "(1,'primary',101,$1::uuid,'100 Main St','','Austin','TX','78701','US','2021-01-01'),"
                "(2,'primary',101,$1::uuid,'100 Main St','','Austin','TX','78701','US',NULL),"
                "(3,'primary',101,$1::uuid,'100 Main St','','Austin','TX','78701','US','2020-06-01')",
                ak_a,
            )
            await conn.execute("INSERT INTO stg_nd VALUES (1), (2)")
            snap_sql, absence_sql = npi_process.snapshot_prior_npi_addresses_sql(
                "pg_temp", "snap_br", "stg_br", addr_types=("primary", "mail"), staged_npi_data_table="stg_nd"
            )
            assert absence_sql is not None
            for stmt in (snap_sql, absence_sql):
                await conn.execute(stmt.replace(":npis", "$1::bigint[]").replace(":file_seq", "$2::int"), [1, 2, 3], 1)
            await conn.execute(
                "INSERT INTO stg_br VALUES "
                "(1,'primary',101,$1::uuid,'100 Main St','','Austin','TX','78701','US','2026-11-15'),"
                "(2,'primary',101,$1::uuid,'100 Main St','','Austin','TX','78701','US','2026-11-15'),"
                "(3,'primary',101,$1::uuid,'100 Main St','','Austin','TX','78701','US','2026-11-15')",
                ak_a,
            )
            step1_no_v9, step2_no_v9 = npi_process.preserve_unchanged_npi_address_dates_sql(
                "pg_temp",
                "stg_br",
                "live_br",
                options=npi_process.PriorAddressDatePreserveOptions(
                    has_addr_canon_function=False, extra_prior_table="snap_br", has_extra_file_seq=True
                ),
            )
            assert step2_no_v9 is None
            await conn.execute(step1_no_v9)
            dates_by_npi = dict(await conn.fetch("SELECT npi, date_added FROM stg_br ORDER BY npi"))
            assert dates_by_npi == {1: date(2026, 11, 15), 2: date(2026, 11, 15), 3: date(2020, 6, 1)}
    finally:
        await conn.close()


@pytest.mark.asyncio
async def test_api_alias_and_mixed_heap_contracts_postgres():
    """Verify mixed V8/V9 heap clone fallback, layout-7 min_score=0 guard, alias audit ordering, and site_key sync."""
    geo_record = ("provider_geo_search_g1", 7, True, True, True, True, True, True)
    caps = api_geo_search._provider_geo_search_from_record("mrf", geo_record)
    assert caps is not None and caps.has_source_count is True and caps.has_address_score is True
    assert caps.has_facility_ownership is False
    assert api_geo_search.prepare_nearby_projection_filters(
        [],
        "mrf.entity_address_unified",
        caps,
        {"minimum": 0, "min_score": 0, "pre_extra_clause": "", "ilike_clause": "", "is_unified_geo": True},
        {"scoped_relation": lambda *_a: None, "has_network_source_count": lambda: False},
    ) == (False, True, 0)
    provider_fields_by_key: dict[str, object] = {"address_site_key": "old-site"}
    score_helpers._sync_root_winner_address_fields(provider_fields_by_key, {"address_site_key": "new-site"})
    assert provider_fields_by_key["address_site_key"] == "new-site"

    revoke_sql = alias_revoke.invalid_evidence_aliases_sql(
        schema="mrf", include_single_npi=True, include_unverifiable=False
    )
    assert "origin_cand.match_rule = 'unit_designator_punctuation'" in revoke_sql
    assert "COALESCE(origin_cand.evidence_npi_count, 0) < 1" in revoke_sql
    assert "ORDER BY (" in revoke_sql and "'unverifiable_witness') ASC" in revoke_sql
    assert "revoke_unverifiable" in inspect.signature(alias_revoke.revoke_invalid_evidence_aliases).parameters

    direct_guard = score_helpers._optional_projection_ownership_guard_sql(
        is_unified_geo=True,
        has_network_projection=False,
        has_provider_projection=False,
        has_facility_ownership=False,
        score_predicate=None,
        address_table_sql="mrf.entity_address_unified",
        unified_columns=set(),
    )
    assert direct_guard is not None and "facility_anchor" in direct_guard

    conn = await asyncpg.connect(_pg_dsn())
    try:
        async with conn.transaction():
            await conn.execute(
                """
                CREATE TEMP TABLE stats_mixed (scoring_version int, channel char(1), parent_key text, canonical_parent_key text);
                INSERT INTO stats_mixed VALUES
                    (8, 'f', 'LegacyClone', 'CanonicalParent'),
                    (9, 'f', 'SomeV9Payer', NULL);
                CREATE TEMP TABLE heap_mixed (building_key text, payer_positive_logits jsonb);
                INSERT INTO heap_mixed VALUES
                    ('100|MAIN|78701#s:abcdef012345', '{"LegacyClone": 1.2}'::jsonb),
                    ('200|OAK|78701', '{"CanonicalParent": 2.0}'::jsonb);
                """
            )
            resolved = await loo._resolve_heap_clone_alias_map(
                conn, "pg_temp.stats_mixed", ["pg_temp.heap_mixed"], has_inline_logits=True
            )
            assert resolved == {"LegacyClone": "CanonicalParent"}
    finally:
        await conn.close()


@pytest.mark.asyncio
async def test_building_display_and_matcher_edges_postgres():
    """Verify compound route keys, Unicode whitespace display formatting, RM highway guards, and matcher edges."""
    place = ("Austin", "TX", "78701", "US")
    assert bkey.normalize_building_key_and_compat("100 Main St N W.", "78701") != (
        bkey.normalize_building_key_and_compat("100 Main St N E.", "78701")
    )
    assert bkey.normalize_building_key_and_compat("100 US 27/State Road 441", "34471") == (
        bkey.normalize_building_key_and_compat("100 US 27/441", "34471")
    )
    assert bkey.normalize_building_key_and_compat("100 US 27/County Road 42", "34471") == (
        bkey.normalize_building_key_and_compat("100 US 27/42", "34471")
    )
    assert bkey.normalize_building_key_and_compat("100 N. W.", "78701", second_line="RM620") != (
        bkey.normalize_building_key_and_compat("100 N. W.", "78701", second_line="RM2222")
    )
    assert fmt.render_formatted_address_v2("100\u3000Main\u205fSt", "Ste\u1680200", *place) == (
        "100 Main Street, Suite 200, Austin, TX 78701"
    )
    assert fmt.render_formatted_address_v2("100 N. W.\t", "RM620", *place) == "100 NW, RM620, Austin, TX 78701"
    tgt_e, tgt_plain = _match_record("100 Main St", "Ste 105E"), _match_record("100 Main St", "Ste 105")
    assert am.compare_address_pair(_match_record("100 Main St 105\u00c9"), tgt_e).classification == "exact"
    assert am.compare_address_pair(_match_record("100 Main St 105\u00c9"), tgt_plain) is None
    omega_match = am.compare_address_pair(_match_record("100 Main St 105\u03a9"), tgt_plain)
    assert omega_match is None or omega_match.classification != "exact"
    assert "direction_relocation" in alias_sql.evidence_candidate_insert_sql(
        schema="mrf", archive="mrf.address_archive_v2"
    )

    conn = await asyncpg.connect(_pg_dsn())
    try:
        pg_row = await conn.fetchrow(
            "SELECT "
            "mrf.addr_formatted_address_v2('100\u3000Main\u205fSt','Ste\u1680200','Austin','TX','78701','US') AS disp_sp, "
            "mrf.addr_formatted_address_v2('100 N. W.\t','RM620','Austin','TX','78701','US') AS disp_rm_tab, "
            "EXISTS(SELECT 1 FROM mrf.addr_evidence_alias_match_v1("
            "'100 Main St 105\u00c9','','Schenectady','NY','12345','US',"
            "'100 Main St','Ste 105E','Schenectady','NY','12345','US',$1::uuid)) AS m_e, "
            "EXISTS(SELECT 1 FROM mrf.addr_evidence_alias_match_v1("
            "'100 Main St 105\u00c9','','Schenectady','NY','12345','US',"
            "'100 Main St','Ste 105','Schenectady','NY','12345','US',$2::uuid)) AS m_plain, "
            "EXISTS(SELECT 1 FROM mrf.addr_evidence_alias_match_v1("
            "'100 Main St 105\u03a9','','Schenectady','NY','12345','US',"
            "'100 Main St','Ste 105','Schenectady','NY','12345','US',$2::uuid)) AS m_omega",
            tgt_e.address_key,
            tgt_plain.address_key,
        )
        assert pg_row["disp_sp"] == "100 Main Street, Suite 200, Austin, TX 78701"
        assert pg_row["disp_rm_tab"] == "100 NW, RM620, Austin, TX 78701"
        assert pg_row["m_e"] is True and pg_row["m_plain"] is False and pg_row["m_omega"] is False
    finally:
        await conn.close()


@pytest.mark.asyncio
async def test_v9_mailbox_and_loo_cross_channel_postgres():
    """Verify V9 mailbox detection, cross-channel LOO credits, and zero bind params in V9 stage SQL."""
    from sqlalchemy import text as sa_text

    lateral_sql, unit_expr, mb_expr = v9.stage_canon_lateral_sql("mrf", "t.l1", "t.l2")
    assert len(sa_text(f"SELECT {unit_expr}, {mb_expr} FROM x t {lateral_sql}").compile().params) == 0

    conn = await asyncpg.connect(_pg_dsn())
    try:
        probe_rows = await conn.fetch(
            f"SELECT t.tag, {unit_expr} AS u, {mb_expr} AS mb "
            "FROM (VALUES "
            "('c1','100 Main St','Ste 105A/107','practice'),('c2','100 Main St','Ste 105A/108','practice'),"
            "('no','100 Main St','Ste No. 42','practice'),('comma','100 Main St','Ste 105, 107','practice'),"
            "('stem','100 Stem Rd','','practice'),('pmb','100 Main St','PMB No. 18','practice'),"
            "('pob_hy','PO Box No. 4-5','','practice'),('pob_sp','P . O . B. 42','','practice'),"
            "('dual_hy','PO Box 42','100-10 Main St','practice')"
            f") AS t(tag, l1, l2, type) {lateral_sql}"
        )
        by_tag = {rec["tag"]: (rec["u"], rec["mb"]) for rec in probe_rows}
        assert by_tag["c1"][0] != by_tag["c2"][0] and by_tag["c1"][0] == "ste105a-107"
        assert by_tag["no"] == ("ste42", False) and by_tag["comma"] == ("", False)
        assert by_tag["stem"] == ("", False) and by_tag["pmb"] == ("pmb18", True)
        assert by_tag["pob_hy"][1] is True and by_tag["pob_sp"][1] is True and by_tag["dual_hy"][1] is False

        async with conn.transaction():
            ver = scoring.SCORING_VERSION
            await conn.execute(
                "CREATE TEMP TABLE stats_v9_only (scoring_version int, channel char(1), parent_key text, canonical_parent_key text);"
                "INSERT INTO stats_v9_only VALUES "
                f"({ver},'f','ChanP',NULL),({ver},'m','ChanP','MrfTarget'),"
                f"({ver - 1},'f','ChainX','ChainY'),({ver},'f','ChainY','ChainZ');"
            )
            auth, legacy = await loo._load_layered_clone_alias_maps(
                conn, "pg_temp.stats_v9_only", has_inline_logits=True
            )
            assert "ChanP" not in auth and "ChanP" not in legacy
            assert auth == {"ChainY": "ChainZ"} and legacy == {"ChainX": "ChainZ"}
    finally:
        await conn.close()


def test_alias_revalidation_freshness_revocation_and_nppes_tz():
    """Verify alias raw revalidation, version freshness checks, revocation policy, and NPPES date handling."""
    from process import npi_address_dates as npi_dates
    from process.ext import address_alias_sql as core_alias_sql

    num_revoke = importlib.import_module("process.address_numeric_grid_alias_revoke")
    unified_mod = importlib.import_module("process.entity_address_unified")

    assert "+canon-v9" in unified_mod.BASE_ADDRESS_VERSION
    assert "+canon-v9+" in alias_sql.evidence_input_stale_count_sql(schema="mrf")
    assert "is_raw_revalidated" in core_alias_sql.existing_address_aliases_sql(
        schema="mrf", keyed_table="pg_temp.k", archive="mrf.address_archive_v2"
    )
    assert "addr_evidence_alias_match_v1" in core_alias_sql.unified_archive_alias_join_sql(
        schema="mrf",
        archive_table="address_archive_v2",
        computed_address_key="r.address_key",
        source_identity_key="mrf.addr_identity_key_v1(r.first_line, r.second_line, r.city_name, r.state_name, r.postal_code, COALESCE(r.country_code, 'US'))",
        should_trust_source_key=False,
        is_address_canon_available=True,
    )
    assert "addr_evidence_alias_match_v1" in core_alias_sql.residual_alias_source_count_sql(
        schema="mrf", stage_relation="mrf.s", archive_relation="mrf.address_archive_v2"
    )
    revoke_sql = alias_revoke.invalid_evidence_aliases_sql(schema="mrf", include_single_npi=True)
    assert "origin_cand.match_rule IS NULL" not in revoke_sql.split("'single_npi_witness'")[0].split("WHEN (")[1]
    assert "recheck_in_tx" in num_revoke.ExpectedAliasRunIds.__dataclass_fields__
    npi_src = (Path(__file__).resolve().parents[1] / "process" / "npi.py").read_text(encoding="utf-8")
    assert "file_seq integer NOT NULL DEFAULT 0, date_added date)" in npi_src
    _, absence_sql = npi_dates.snapshot_prior_npi_addresses_sql(
        "mrf", "snap", "stg", addr_types=("primary",), staged_npi_data_table="stg_nd"
    )
    assert absence_sql is not None and "NULL::date" in absence_sql and "timestamptz" not in absence_sql


def test_api_ownership_merge_phone_match_and_singleton():
    """Verify facility ownership merge, phone match candidates, and singleton score gating."""
    from api import provider_list_sql

    direct_row_map = {"entity_type": "npi", "type": "primary", "first_line": "100 Main St", "address_score": None}
    fac_row_map = {
        "entity_type": "facility_anchor",
        "type": "site",
        "first_line": "100 Main St",
        "address_score": 75,
        "confidence_score": 75,
        "confidence_tier": 3,
    }
    merged_a_map = dict(direct_row_map)
    score_helpers._merge_address_score_fields(merged_a_map, fac_row_map)
    merged_b_map = dict(fac_row_map)
    score_helpers._merge_address_score_fields(merged_b_map, direct_row_map)
    assert merged_a_map.get("address_score") is None and merged_b_map.get("address_score") is None
    assert merged_b_map.get("confidence_tier") is None

    singleton_fac_map = dict(fac_row_map)
    score_helpers._attach_public_address_score(singleton_fac_map, singleton_fac_map)
    assert singleton_fac_map["address_score"] == 75
    assert "address_score_tier" not in singleton_fac_map and "confidence_tier" not in singleton_fac_map

    phone_cte = provider_list_sql._build_address_phone_candidates_cte(
        "mrf.entity_address_unified",
        provider_list_sql._PhoneCandidatesOptions(min_address_score=45, has_entity_type=True, has_inferred_npi=True),
    )
    assert phone_cte is not None and "facility_anchor" in phone_cte and "NOT EXISTS" in phone_cte
    match_sql, _ = npi_endpoint._match_candidate_query(
        {"postal_code": "78701", "limit": 10, "min_address_score": 45, "min_address_score_explicit": True},
        "mrf.entity_address_unified",
        0,
    )
    assert "facility_anchor" in str(match_sql)

    score_helpers.record_observed_table_columns("test_scope.entity_address_unified", {"npi", "address_key"})
    resolved = score_helpers.resolve_cached_table_columns(
        "test_scope.entity_address_unified",
        None,
        lambda _s, _k: None,
        {"npi", "address_key", "global_logit"},
    )
    assert "global_logit" not in resolved


@pytest.mark.asyncio
async def test_matcher_non_ascii_routes_canon_and_vtab_postgres():
    """Verify non-ASCII tails, compound routes, V9 stage units, mailbox detection, and vertical-tab parity."""
    ptg2_address_canon = pytest.importorskip("ptg2_address_canon")

    tgt_200 = _match_record("100 Main St", "Ste 200")
    for bad_src in ("100 Main St \uff12200", "100 Main St \u03a9200"):
        match = am.compare_address_pair(_match_record(bad_src), tgt_200)
        assert match is None or match.classification != "exact"
    assert bkey.normalize_building_key_and_compat("100 US 27/Farm to Market Road 441", "78701") != (
        bkey.normalize_building_key_and_compat("100 US 27/Farm to Market Road 442", "78701")
    )
    assert (
        bkey.normalize_building_key_and_compat("100 US 27/Farm to Market Road 441", "78701")[0] == "100|US_27_441|78701"
    )
    assert canon.unit_norm("100 Main St", "Room\x0b405") == "rm405"
    assert canon.unit_norm("100 Main St", "PMB\x0b18") == "pmb18"
    rust_vtab = ptg2_address_canon.canonicalize_batch(
        [
            ("100 Main St", "Room\x0b405", "Austin", "TX", "78701", "US"),
            ("100 Main St", "PMB\x0b18", "Austin", "TX", "78701", "US"),
        ]
    )
    assert rust_vtab[0]["identity_key"] == canon.identity_key_v1(
        "100 Main St", "Room\x0b405", "Austin", "TX", "78701", "US"
    )
    assert rust_vtab[1]["identity_key"] == canon.identity_key_v1(
        "100 Main St", "PMB\x0b18", "Austin", "TX", "78701", "US"
    )

    lateral_sql, unit_expr, mb_expr = v9.stage_canon_lateral_sql("mrf", "t.l1", "t.l2")
    conn = await asyncpg.connect(_pg_dsn())
    try:
        pg_row = await conn.fetchrow(
            "SELECT "
            "EXISTS(SELECT 1 FROM mrf.addr_evidence_alias_match_v1("
            "'100 Main St \uff12200','','Schenectady','NY','12345','US',"
            "'100 Main St','Ste 200','Schenectady','NY','12345','US',$1::uuid)) AS m_fw, "
            "EXISTS(SELECT 1 FROM mrf.addr_evidence_alias_match_v1("
            "'100 Main St \u03a9200','','Schenectady','NY','12345','US',"
            "'100 Main St','Ste 200','Schenectady','NY','12345','US',$1::uuid)) AS m_om",
            tgt_200.address_key,
        )
        assert pg_row["m_fw"] is False and pg_row["m_om"] is False
        probe_rows = await conn.fetch(
            f"SELECT t.tag, {unit_expr} AS u, {mb_expr} AS mb "
            "FROM (VALUES ('s12','100 Main St','Suite 12 140','practice'),"
            "('pmb_list','100 Main St','PMB 18, 19','practice'),"
            "('pmb_ok','100 Main St','PMB 18','practice')) AS t(tag, l1, l2, type) "
            f"{lateral_sql}"
        )
        by_tag = {rec["tag"]: (rec["u"], rec["mb"]) for rec in probe_rows}
        assert by_tag == {"s12": ("", False), "pmb_list": ("", False), "pmb_ok": ("pmb18", True)}
    finally:
        await conn.close()


@pytest.mark.asyncio
async def test_loo_null_version_and_two_hop_intermediate_postgres():
    """Verify two-hop intermediate parent LOO exclusion and NULL base-address-version ordering."""
    conn = await asyncpg.connect(_pg_dsn())
    try:
        async with conn.transaction():
            ver = scoring.SCORING_VERSION
            await conn.execute(
                "CREATE TEMP TABLE stats_legacy_clone (scoring_version int, channel char(1), parent_key text, canonical_parent_key text);"
                "INSERT INTO stats_legacy_clone VALUES "
                f"(NULL, 'f', 'NullVsV9', NULL), ({ver}, 'f', 'NullVsV9', 'V9Target'),"
                f"({ver - 1}, 'f', 'HopX', 'HopY'), ({ver}, 'f', 'HopY', 'HopZ');"
            )
            v9_map, leg_resolved, leg_raw = await loo._load_layered_clone_alias_details(
                conn, "pg_temp.stats_legacy_clone", has_inline_logits=True
            )
            assert v9_map["NullVsV9"] == "V9Target"
            assert v9_map["HopY"] == "HopZ" and leg_resolved["HopX"] == "HopZ" and leg_raw["HopX"] == "HopY"
            direct_by_p, fallback_by_p = loo._split_direct_and_fallback_networks(
                {101: "HopX"}, leg_resolved, legacy_raw_aliases=leg_raw, raw_parent_by_net={101: "HopX"}
            )
            assert direct_by_p == {"HopX": (101,)}
            assert fallback_by_p["HopY"] == (101,) and fallback_by_p["HopZ"] == (101,)
            # End-to-end SQL LOO score: retained V8 office carrying HopY credit (+3.4) with global_logit=1.0 -> drops 73 -> 8!
            await conn.execute(
                "CREATE TEMP TABLE heap_legacy_clone (npi bigint, address_key uuid, building_key text, "
                "canonical_network_ids integer[], confidence_score smallint, address_precision text, "
                "address_source_mask bigint, type text, distinct_payer_count integer, "
                "global_logit float8, payer_positive_logits jsonb);"
                "INSERT INTO heap_legacy_clone VALUES (1, '00000000-0000-0000-0000-000000000001', '100|MAIN|78701', "
                "ARRAY[101], 73, 'street', 1, 'primary', 1, 1.0, '{\"HopY\": 3.4}'::jsonb);"
            )
            values_sql, _ = loo._parent_nets_cte_and_all_ids(direct_by_p, fallback_networks_by_parent=fallback_by_p)
            loo_sub = loo._loo_lateral_subquery_sql(None, has_inline_logits=True, has_priority_column=True)
            loo_score = await conn.fetchval(
                f"WITH parent_nets(parent_key, net_ids, match_priority) AS (VALUES {values_sql}) "
                f"SELECT loo.max_score FROM heap_legacy_clone AS g JOIN heap_legacy_clone AS a ON a.npi = g.npi "
                f"CROSS JOIN LATERAL {loo_sub} AS loo"
            )
            assert loo_score == 8
    finally:
        await conn.close()


def test_alias_revocation_and_api_column_contracts():
    """Verify raw alias revalidation, revocation witness rules, cache hits, and direct-only column guards."""
    from process.ext import address_alias_sql as core_alias_sql

    insert_sql = alias_sql.evidence_candidate_insert_sql(schema="mrf", archive="mrf.address_archive_v2")
    assert "raw_first_line" in insert_sql and "raw_matched.match_rule = matched.match_rule" in insert_sql
    assert "source.raw_first_line IS NULL" not in insert_sql
    revoke_sql = alias_revoke.invalid_evidence_aliases_sql(schema="mrf", include_single_npi=True)
    assert "u.first_line IS NULL OR EXISTS" not in revoke_sql
    assert "has_unreconstructable_source_rows" in revoke_sql
    assert "raw_matched.match_rule = origin_cand.match_rule" in revoke_sql
    assert "NOT live_witnesses.has_unified_rows" in revoke_sql
    assert "alias_kind <> 'evidence_gated_address_match_v1'" in core_alias_sql.overlay_alias_rewrite_sql(
        schema="mrf", stage_ref="s", aliases="a", archive="t", assignments="x=1", has_evidence_match_fn=False
    )
    assert "alias_kind <> 'evidence_gated_address_match_v1'" in core_alias_sql.existing_address_aliases_sql(
        schema="mrf", keyed_table="k", archive="t", has_evidence_match_fn=False
    )
    assert "alias_kind <> 'evidence_gated_address_match_v1'" in core_alias_sql.unified_archive_alias_join_sql(
        schema="mrf",
        archive_table="address_archive_v2",
        computed_address_key="r.address_key",
        source_identity_key="r.identity_key",
        should_trust_source_key=True,
        is_address_canon_available=True,
        has_evidence_alias_match=False,
    )
    session_stub = SimpleNamespace(info={"api_reader_verified": True})
    hit_cols = score_helpers.resolve_cached_table_columns(
        "guarded_schema.entity_address_unified",
        session_stub,
        lambda _s, _ns, _k: (True, frozenset({"npi", "address_key"})),
        {"npi", "address_key", "entity_type", "inferred_npi"},
    )
    assert hit_cols == {"npi", "address_key"}
    assert score_helpers.get_observed_table_columns("guarded_schema.entity_address_unified") == {"npi", "address_key"}
    match_sql, _ = npi_endpoint._match_candidate_query(
        {"postal_code": "78701", "limit": 10, "_has_inferred_npi": False, "_has_entity_type": False},
        "mrf.entity_address_unified",
        0,
    )
    assert "inferred_npi" not in str(match_sql)


def test_compact_base_score_and_v8_rm_display_contracts():
    """Verify compact physical-base score gating, snapshot cleanup helpers, and V8 vs V9 RM display parity."""
    compact_cols = score_helpers._compact_layout_effective_columns(
        {"npi", "address_key", "global_logit"},
        SimpleNamespace(has_geo_search_address_scores=True),
        {"npi"},
        require_physical_base_scores=True,
    )
    assert "global_logit" not in compact_cols
    npi_src = (Path(__file__).resolve().parents[1] / "process" / "npi.py").read_text(encoding="utf-8")
    assert "_drop_owned_prior_dates_snapshot" in npi_src
    import importlib.util

    disp_path = (
        Path(__file__).resolve().parents[1] / "alembic" / "versions" / "20260815010000_address_formatted_display_v2.py"
    )
    disp_spec = importlib.util.spec_from_file_location("_disp_v2_mod", disp_path)
    assert disp_spec is not None and disp_spec.loader is not None
    disp_mig = importlib.util.module_from_spec(disp_spec)
    disp_spec.loader.exec_module(disp_mig)
    v8_humanizer_sql = disp_mig._humanize_component_function_sql("mrf", ruleset_version=8)
    v9_humanizer_sql = disp_mig._humanize_component_function_sql("mrf", ruleset_version=9)
    assert "'RM'" not in v8_humanizer_sql.split("upper_token = ANY")[-1]
    assert "'PSC', 'RM'" not in v8_humanizer_sql
    assert "'RM'" in v9_humanizer_sql.split("upper_token = ANY")[-1]
    assert "'PSC', 'RM'" in v9_humanizer_sql


def test_compound_routes_pobox_and_fail_closed_enrichment():
    """Verify repeated route separators, cross-line PO Box/mail-stop parity, and fail-closed enrichment."""
    eau = importlib.import_module("process.entity_address_unified")
    bk_441, sig_441 = bkey.normalize_building_key_and_compat("100 US 27/Farm to Market Rd. 441", "78701")
    bk_442, sig_442 = bkey.normalize_building_key_and_compat("100 US 27/Farm to Market Rd. 442", "78701")
    assert bk_441 == "100|US_27_441|78701" and bk_442 == "100|US_27_442|78701" and sig_441 != sig_442
    bk_h441, sig_h441 = bkey.normalize_building_key_and_compat("100 US 27/US Hwy #441", "78701")
    bk_h442, sig_h442 = bkey.normalize_building_key_and_compat("100 US 27/US Hwy #442", "78701")
    assert bk_h441 == "100|US_27_441|78701" and bk_h442 == "100|US_27_442|78701" and sig_h441 != sig_h442
    assert canon.street_norm("Post Office", "Box #42") == "pobox42"
    assert canon.unit_norm("Post Office", "Box #42") == ""
    assert canon.street_norm("Post Office Box", "#42") == "pobox42"
    assert canon.unit_norm("Post Office Box", "#42") == ""
    assert canon.street_norm("100 Main St M/", "S 42") == "100mainst"
    assert canon.unit_norm("100 Main St M/", "S 42") == ""
    assert v9.is_po_box_street_norm(canon.street_norm("Post Office", "Box #42")) is True
    assert v9.is_po_box_street_norm(canon.street_norm("PO Box 42", "PMB Box 43")) is True
    assert v9.is_po_box_street_norm(canon.street_norm("P-O-B 42", None)) is True
    no_canon_enrich = eau._enrich_raw_stage_sql("mrf", "raw_tbl", is_address_canon_available=False)
    assert "base_address_version = NULL::varchar" in no_canon_enrich
    assert "+canon-v9+" not in no_canon_enrich
    assert "addr_identity_key_v1" not in no_canon_enrich
    eau_src = (Path(__file__).resolve().parents[1] / "process" / "entity_address_unified.py").read_text(
        encoding="utf-8"
    )
    assert "SET base_address_version = NULL::varchar;" in eau_src


@pytest.mark.asyncio
async def test_direct_only_shortcuts_pricing_and_scoped_capabilities(monkeypatch):
    """Verify direct-only SQL shortcuts and layout 8 pricing compatibility."""
    from api import plan_pricing_shared_providers as shared_providers
    from api import provider_geo_search as api_geo_search
    from api import provider_list_sql
    from api.endpoint import npi_match_candidates_sql
    from db.models import EntityAddressUnified

    assert "inferred_npi" not in npi_match_candidates_sql.build_matched_npis_address_from_sql(
        "mrf.entity_address_unified", "a.type = 'primary'", has_inferred_npi=False
    )
    prefix_wrap = provider_list_sql._provider_plan_network_prefix_page(
        "mrf.entity_address_unified",
        {"plan_network": "x"},
        ["c.type = 'primary'", "c.plans_network_array @@ '1'::query_int"],
        20,
        is_plain=True,
        has_inferred_npi=False,
    )
    assert prefix_wrap is not None and "inferred_npi" not in prefix_wrap("SELECT 1")
    reg_cte = provider_list_sql._provider_registry_page_cte(
        "b.npi",
        "b.entity_type_code = :entity_type_code AND b.name LIKE :name_like_0",
        {"entity_type_code": 2, "name_like_0": "%a%"},
        {"zip_code": "78701", "city": "Austin", "state": "TX"},
        ["c.type = 'primary'"],
        zip_table="mrf.entity_address_unified",
        has_additional_constraints=False,
        has_inferred_npi=False,
    )
    assert "inferred_npi" not in reg_cte
    total_stmt = provider_list_sql._provider_list_total_statement(EntityAddressUnified, has_inferred_npi=False)
    assert "inferred_npi" not in str(total_stmt)
    for layout_val, expected_ok in ((7, False), (8, True), (9, True)):
        proj = api_geo_search.ProviderGeoSearch(
            '"mrf".provider_geo_search_g8',
            layout=layout_val,
            has_entity_type_code=True,
            has_address_score=True,
            has_zip_index=layout_val >= 8,
            has_state_index=layout_val >= 8,
        )
        monkeypatch.setattr(api_geo_search, "current_provider_geo_search", AsyncMock(return_value=proj))
        got = await shared_providers.shared_geo_search(SimpleNamespace())
        assert (got is not None) is expected_ok

    # Compact dictionary subquery must not use alias `d` (mistaken for provider table by _PROVIDER_COLUMN).


def test_compact_alias_covering_index_and_cms_overlay():
    """Verify compact dict alias avoids provider join, covering index columns, and CMS overlay guard."""
    from api import network_compact_address, provider_geo_sql
    from api import npi_address_score_helpers as score_helpers
    from db.models import EntityAddressUnified
    from process import provider_directory_cms_overlay_projection as cms_overlay
    from process.network_compact_layout import CompactAddressRelation, CompactEdgeArtifact, CompactNetworkLayout

    compact = CompactNetworkLayout(
        CompactAddressRelation("network_candidate_" + "a" * 32, "network_slice_ref"),
        CompactAddressRelation("mrf", "entity_address_unified"),
        (CompactEdgeArtifact("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", "network_candidate_" + "a" * 32),),
    )
    object.__setattr__(compact, "_slice_contract_version", 2)
    object.__setattr__(compact, "_has_dict_network_ids", True)
    compact_sql = network_compact_address.compact_address_relation_sql(compact, network_ids=(42,), location_lookup=True)
    guard_sql = score_helpers._projection_facility_ownership_guard_sql("a", compact_sql)
    assert provider_geo_sql._PROVIDER_COLUMN.search(guard_sql) is None

    scored_idx = next(
        idx for idx in EntityAddressUnified.__my_additional_indexes__ if idx["name"] == "service_scored_npi"
    )
    assert {"entity_type", "address_key"} <= set(scored_idx["include"])

    fhir_mod = importlib.import_module("process.provider_directory_fhir")
    ctes_no_matcher = cms_overlay._alias_ctes(fhir_mod, "mrf", has_evidence_alias_match=False)
    assert "addr_evidence_alias_match_v1" not in "\n".join(ctes_no_matcher)


@pytest.mark.asyncio
async def test_pinned_manifest_column_capabilities_for_flat_and_mixed_compact():
    """Verify pinned flat and mixed legacy-checksum compact manifests preserve physical column capabilities."""
    from api import npi_address_score_helpers as score_helpers
    from process.network_compact_layout import CompactAddressRelation, CompactEdgeArtifact, CompactNetworkLayout
    from process.network_serving_read import PinnedNetworkServingManifest

    flat_manifest = PinnedNetworkServingManifest(
        1,
        "00000000-0000-0000-0000-000000000001",
        "network_candidate_" + "b" * 32,
        1,
        {},
        0,
        "a" * 64,
        CompactAddressRelation("network_candidate_" + "b" * 32, "entity_address_unified"),
    )
    object.__setattr__(flat_manifest, "_address_columns", frozenset({"location_key", "npi", "address_key", "type"}))
    flat_scope = SimpleNamespace(manifest=flat_manifest, network_ids=(42,), legacy_checksums=None)
    flat_cols = await score_helpers.resolve_scoped_unified_columns_async(
        flat_scope, None, {"location_key", "npi", "global_logit", "building_key", "inferred_npi"}, AsyncMock()
    )
    assert flat_cols == {"location_key", "npi", "address_key", "type"}

    compact = CompactNetworkLayout(
        CompactAddressRelation("network_candidate_" + "a" * 32, "network_slice_ref"),
        CompactAddressRelation("mrf", "entity_address_unified"),
        (CompactEdgeArtifact("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", "network_candidate_" + "a" * 32),),
    )
    object.__setattr__(
        compact, "_geo_search", CompactAddressRelation("network_candidate_" + "a" * 32, "network_geo_search")
    )
    object.__setattr__(compact, "_geo_search_has_address_scores", True)
    assert compact.has_geo_search_address_scores is True
    mixed_manifest = PinnedNetworkServingManifest(
        2,
        "00000000-0000-0000-0000-000000000002",
        "network_candidate_" + "a" * 32,
        1,
        {},
        0,
        "b" * 64,
        compact.base,
    )
    object.__setattr__(mixed_manifest, "_compact_layout", compact)
    object.__setattr__(mixed_manifest, "_address_columns", frozenset({"location_key", "npi", "address_key", "type"}))
    mixed_scope = SimpleNamespace(manifest=mixed_manifest, network_ids=(42,), legacy_checksums=(999,))
    mixed_cols = await score_helpers.resolve_scoped_unified_columns_async(
        mixed_scope, None, {"location_key", "npi", "global_logit"}, AsyncMock()
    )
    assert "global_logit" not in (mixed_cols or set())


@pytest.mark.asyncio
async def test_npi_snapshot_lease_isolation_and_cancellation_safety(monkeypatch):
    """Verify failed leases leave snapshots intact, owned drops use lease connection, and cancellation releases lease."""
    process_npi = importlib.import_module("process.npi")
    dropped_sql_list: list[str] = []

    async def _fake_execute(sql: str):
        dropped_sql_list.append(sql)
        return "DROP TABLE"

    lease_conn = SimpleNamespace(execute=_fake_execute)
    fake_lease = process_npi._NpiImportLease(manager=object(), connection=lease_conn, backend_pid=12345)
    release_mock = AsyncMock()
    monkeypatch.setattr(process_npi, "_release_npi_import_lease", release_mock)

    @process_npi._release_lease_after_process_failure
    async def _failed_lease_attempt(ctx, task=None):
        raise process_npi.NPIPrerequisiteError("Another NPI import is already active")

    with pytest.raises(process_npi.NPIPrerequisiteError):
        await _failed_lease_attempt({"import_date": "20261217", "context": {}})
    assert dropped_sql_list == []

    monkeypatch.setattr(process_npi, "_assert_npi_import_lease", AsyncMock())

    @process_npi._release_lease_after_shutdown
    async def _failed_shutdown(ctx):
        raise RuntimeError("pre-publish failure")

    owned_context_by_key = {
        "context": {
            process_npi._NPI_IMPORT_LEASE_KEY: fake_lease,
            process_npi._NPI_PRIOR_DATES_SNAPSHOT_KEY: ("mrf", "npi_addr_prior_dates_20261217_abcdef012345"),
        }
    }
    with pytest.raises(RuntimeError, match="pre-publish failure"):
        await _failed_shutdown(owned_context_by_key)
    assert dropped_sql_list == ["DROP TABLE IF EXISTS mrf.npi_addr_prior_dates_20261217_abcdef012345;"]
    assert process_npi._NPI_PRIOR_DATES_SNAPSHOT_KEY not in owned_context_by_key["context"]
    assert release_mock.await_count >= 1

    # CancelledError during snapshot drop still releases the lease and preserves ownership marker.
    release_mock.reset_mock()

    async def _cancel_execute(_sql: str):
        raise asyncio.CancelledError()

    cancel_lease = process_npi._NpiImportLease(
        manager=object(), connection=SimpleNamespace(execute=_cancel_execute), backend_pid=12345
    )
    cancel_context_by_key = {
        "context": {
            process_npi._NPI_IMPORT_LEASE_KEY: cancel_lease,
            process_npi._NPI_PRIOR_DATES_SNAPSHOT_KEY: ("mrf", "npi_addr_prior_dates_20261217_999999999999"),
        }
    }
    with pytest.raises(asyncio.CancelledError):
        await _failed_shutdown(cancel_context_by_key)
    assert release_mock.await_count == 1
    assert process_npi._NPI_PRIOR_DATES_SNAPSHOT_KEY in cancel_context_by_key["context"]


@pytest.mark.asyncio
async def test_geo_mismatch_and_vtab_matcher_parity_postgres():
    """Verify cross-line PO Box/mail-stop, hash-prefixed routes, raw geo gating, and vertical-tab parity."""
    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN") or os.getenv("HLTHPRT_PROVIDER_DIRECTORY_PROJECTION_POSTGRES_DSN")
    if not dsn:
        pytest.skip("requires NETWORK_REGISTRY_TEST_DSN")
    conn = await asyncpg.connect(dsn.replace("postgresql+asyncpg://", "postgresql://", 1))
    try:
        row_canon = await conn.fetchrow(
            "SELECT mrf.addr_street_norm_v1('Post Office Box', '#42') AS s_bare, "
            "mrf.addr_unit_norm_v1('Post Office Box', '#42') AS u_bare, "
            "mrf.addr_street_norm_v1('100 Main St M/', 'S 42') AS s_ms, "
            "mrf.addr_unit_norm_v1('100 Main St M/', 'S 42') AS u_ms"
        )
        assert (row_canon["s_bare"], row_canon["u_bare"]) == ("pobox42", "")
        assert (row_canon["s_ms"], row_canon["u_ms"]) == ("100mainst", "")

        bk_joins: list[str] = []
        bk_col, sig_col = bkey_sql.building_key_and_compat_sql(
            "v.l1", "v.zip", "NULL::text", lateral_joins=bk_joins, alias_prefix="bk"
        )
        bk_join = " ".join(bk_joins)
        bk_sql_441, sig_sql_441 = await conn.fetchrow(
            f"SELECT {bk_col}, {sig_col} FROM (VALUES ('100 US 27/US Hwy #441', '78701')) AS v(l1, zip) {bk_join}"
        )
        bk_sql_442, sig_sql_442 = await conn.fetchrow(
            f"SELECT {bk_col}, {sig_col} FROM (VALUES ('100 US 27/US Hwy #442', '78701')) AS v(l1, zip) {bk_join}"
        )
        assert (
            bk_sql_441 == "100|US_27_441|78701" and bk_sql_442 == "100|US_27_442|78701" and sig_sql_441 != sig_sql_442
        )

        tgt_ny = await conn.fetchval("SELECT mrf.addr_key_v1('100 Main St', 'Ste 200', 'Albany', 'NY', '12345', 'US')")
        geo_bad = await conn.fetch(
            "SELECT * FROM mrf.addr_evidence_alias_match_v1("
            "'100 Main St', 'Unit 200', 'Newark', 'NJ', '07001', 'US', "
            "'100 Main St', 'Ste 200', 'Albany', 'NY', '12345', 'US', $1)",
            tgt_ny,
        )
        assert geo_bad == []
        v_lit_bad = await conn.fetch(
            "SELECT * FROM mrf.addr_evidence_alias_match_v1("
            "'100 Main St Suite:v: 200', '', 'Albany', 'NY', '12345', 'US', "
            "'100 Main St', 'Ste 200', 'Albany', 'NY', '12345', 'US', $1)",
            tgt_ny,
        )
        assert v_lit_bad == []
        vt_ok = await conn.fetch(
            "SELECT match_rule FROM mrf.addr_evidence_alias_match_v1("
            "'100 Main St Suite:' || chr(11) || ': 200', '', 'Albany', 'NY', '12345', 'US', "
            "'100 Main St', 'Ste 200', 'Albany', 'NY', '12345', 'US', $1)",
            tgt_ny,
        )
        assert [match_row["match_rule"] for match_row in vt_ok] == ["unit_designator_punctuation"]
    finally:
        await conn.close()


async def _assert_zero_subplan_plans(conn: asyncpg.Connection) -> None:
    """Assert zero SubPlans and zero SQLAlchemy bind params across shard, FHIR, MRF, and alias V9 queries."""
    suffix = uuid4().hex[:8]
    stg, corrob = await _create_corroboration_scoring_tables(conn, suffix)
    hosp_tbl, alias_tbl, ov_tbl = f"_t_hosp_{suffix}", f"_t_alias_{suffix}", f"_t_ov_{suffix}"
    await conn.execute(
        f"CREATE TABLE mrf.{hosp_tbl} (building_key text, compat_sig text);"
        f"CREATE TABLE mrf.{alias_tbl} (npi bigint, building_key text, legacy_key text);"
        f"CREATE TABLE mrf.{ov_tbl} (npi bigint, first_line text, second_line text, "
        "postal_code text, source_id text, premise_key uuid, address_key uuid);"
        "CREATE TABLE IF NOT EXISTS mrf.mrf_address_evidence (npi bigint, first_line text, second_line text, "
        "postal_code text, type text, issuer_id int, issuer_name text, source_url text, address_key uuid);"
    )
    stmts = (
        scoring.apply_payer_corroboration_shard_sql(
            "mrf",
            stg,
            corrob,
            config=scoring.ShardCorroborationSqlConfig(
                shards=1, shard=0, hospital_table=hosp_tbl, alias_table=alias_tbl, has_second_line_column=True
            ),
        ),
        scoring.load_fhir_payer_corroboration_sql(
            "mrf",
            corrob,
            config=scoring.FhirCorroborationSqlConfig(
                shards=1,
                has_source_table=False,
                has_dataset_table=False,
                overlay_table=ov_tbl,
                alias_table=alias_tbl,
                has_second_line_column=True,
            ),
        ),
        scoring.load_mrf_payer_corroboration_sql(
            "mrf", corrob, shards=1, has_registry_tables=False, has_year_column=False
        ),
        scoring.score_aliases_sql(
            "mrf",
            stg,
            config=scoring.AliasSqlConfig(
                overlay_table=ov_tbl, has_stage_second_line=True, has_overlay_second_line=True
            ),
        ),
    )
    for idx, stmt in enumerate(stmts):
        assert text(stmt).compile(dialect=postgresql.dialect()).params == {}
        plan_text = "\n".join(plan_row[0] for plan_row in await conn.fetch("EXPLAIN (COSTS OFF) " + stmt))
        if idx < 3:
            assert "SubPlan" not in plan_text
        else:
            assert "EXISTS(SubPlan" not in plan_text
            hashed_ids = set(re.findall(r"hashed SubPlan (\d+)", plan_text))
            for plan_line in plan_text.splitlines():
                if "SubPlan" not in plan_line or "hashed SubPlan" in plan_line:
                    continue
                header_match = re.fullmatch(r"\s*SubPlan (\d+)\s*", plan_line)
                assert header_match is not None and header_match.group(1) in hashed_ids, plan_line
            assert "addr_unit_norm_v1" in plan_text and "addr_street_norm_v1" in plan_text


@pytest.mark.asyncio
async def test_v9_pmb_exclusion_and_zero_subplan_scoring_postgres():
    """Verify V9 PMB exclusion and zero-SubPlan plans across shard, FHIR, MRF, and alias SQL."""
    conn = await asyncpg.connect(_pg_dsn())
    try:
        pmb_guard = v9.payer_not_mailbox_sql("mrf", "v.l1", "v.l2")
        stage_lat, stage_u, stage_mb = v9.stage_canon_lateral_sql("mrf", "t.first_line", "t.second_line")
        payer_rows = await conn.fetch(
            f"SELECT v.label, ({pmb_guard}) AS kept FROM (VALUES "
            "('pmb18', '100 Main St', 'PMB 18'), ('pmb18_19', '100 Main St', 'PMB 18 / 19'), "
            "('pmb12ab', '100 Main St', 'PMB 12AB'), ('pmb_bad', '100 Main St', 'PMB 18 - A, 19'), "
            "('ste200', '100 Main St', 'Ste 200')) AS v(label, l1, l2)"
        )
        assert {payer_row["label"]: payer_row["kept"] for payer_row in payer_rows} == {
            "pmb18": False,
            "pmb18_19": False,
            "pmb12ab": False,
            "pmb_bad": True,
            "ste200": True,
        }
        stage_rows = await conn.fetch(
            f"SELECT t.label, {stage_u} AS unit_norm, {stage_mb} AS is_mb FROM (VALUES "
            "('pmb12ab', 'primary', '100 Main St', 'PMB 12AB'), "
            "('pmb_bad', 'primary', '100 Main St', 'PMB 18 - A, 19')) AS t(label, type, first_line, second_line) "
            f"{stage_lat}"
        )
        assert {stage_row["label"]: (stage_row["unit_norm"], stage_row["is_mb"]) for stage_row in stage_rows} == {
            "pmb12ab": ("pmb12ab", True),
            "pmb_bad": ("", False),
        }
        tr = conn.transaction()
        await tr.start()
        try:
            await _assert_zero_subplan_plans(conn)
        finally:
            await tr.rollback()
    finally:
        await conn.close()


def test_alias_fail_closed_guards_contracts():
    """Verify unaliased identity guard, strict raw geo gating, missing raw column rejection, and revocation geo checks."""
    from process.ext import address_alias_sql as core_alias_sql

    archive_join = core_alias_sql.unified_archive_alias_join_sql(
        schema="mrf",
        archive_table="address_archive_v2",
        computed_address_key="r.address_key",
        source_identity_key="r.identity_key",
        should_trust_source_key=True,
        is_address_canon_available=True,
    )
    assert "IS NULL OR" not in archive_join and "r.identity_key IS NOT NULL AND" in archive_join

    cand_sql = alias_sql.evidence_candidate_insert_sql(
        schema="mrf", archive="address_archive_v2", has_unified_raw_fields=True
    )
    target_block = cand_sql.split("target_addresses AS MATERIALIZED (", 1)[1].split(
        "pair_matches AS MATERIALIZED (", 1
    )[0]
    assert "addr_state_code_v1(raw_state_name)" in target_block
    assert "addr_zip5_norm_v1(raw_postal_code)" in target_block
    assert "COALESCE(raw_state_name" not in target_block and "COALESCE(source.raw_state_name" not in cand_sql
    with pytest.raises(ValueError, match="evidence_alias_requires_unified_raw_fields"):
        alias_sql.evidence_candidate_insert_sql(
            schema="mrf", archive="address_archive_v2", has_unified_raw_fields=False
        )

    revoke_sql = alias_revoke.invalid_evidence_aliases_sql(schema="mrf", include_single_npi=True)
    assert 'u.npi IS NOT NULL AND "mrf".public_evidence_npi_valid(u.npi::text)' in revoke_sql
    assert '"mrf".addr_state_code_v1(u.state_name) = t.state_code' in revoke_sql
    assert '"mrf".addr_zip5_norm_v1(tgt_u.postal_code) = t.zip5' in revoke_sql
    assert "COALESCE(u.state_name, s.state_name)" not in revoke_sql
    assert "has_any_source_rows" in revoke_sql and "addr_state_code_v1(u.state_name) IS NULL" in revoke_sql


def test_direct_taxonomy_and_list_nearby_score_contracts():
    """Verify direct-only taxonomy gating, list/nearby unscored geo-search parity, and pinned column SQL."""
    from api.endpoint import npi_match_candidates_sql
    from process import network_serving_read

    tax_no_entity = npi_match_candidates_sql.build_match_candidate_taxonomy_filter_sql(
        {"taxonomy_exact": ["207Q00000X"]},
        {},
        taxonomy_table_sql="mrf.npi_taxonomy",
        nucc_table_sql="mrf.nucc_taxonomy",
        use_taxonomy_array=True,
        has_entity_type=False,
    )
    assert "a.taxonomy_array" in tax_no_entity and "entity_type" not in tax_no_entity
    tax_with_entity = npi_match_candidates_sql.build_match_candidate_taxonomy_filter_sql(
        {"taxonomy_exact": ["207Q00000X"]},
        {},
        taxonomy_table_sql="mrf.npi_taxonomy",
        nucc_table_sql="mrf.nucc_taxonomy",
        use_taxonomy_array=True,
        has_entity_type=True,
    )
    assert "a.entity_type = 'facility_anchor'" in tax_with_entity
    match_sql, _ = npi_endpoint._match_candidate_query(
        {
            "postal_code": "78701",
            "taxonomy_exact": ["207Q00000X"],
            "limit": 10,
            "_has_inferred_npi": False,
            "_has_entity_type": False,
            "_has_taxonomy_array": True,
        },
        "mrf.entity_address_unified",
        0,
    )
    assert "a.entity_type" not in str(match_sql) and "inferred_npi" not in str(match_sql)

    unscored_scope = SimpleNamespace(
        network_ids=(42,),
        legacy_checksums=None,
        manifest=SimpleNamespace(
            compact_layout=SimpleNamespace(geo_search=object(), has_geo_search_address_scores=False)
        ),
    )
    scored_scope = SimpleNamespace(
        network_ids=(42,),
        legacy_checksums=None,
        manifest=SimpleNamespace(
            compact_layout=SimpleNamespace(geo_search=object(), has_geo_search_address_scores=True)
        ),
    )
    assert score_helpers.has_list_implicit_v5_scores(True, {"global_logit"}, unscored_scope) is False
    assert score_helpers.has_list_implicit_v5_scores(True, {"global_logit"}, scored_scope) is True
    assert score_helpers.has_list_implicit_v5_scores(True, set(), scored_scope) is True
    assert score_helpers.has_list_implicit_v5_scores(True, {"global_logit"}, None) is True
    col_sql = network_serving_read._pinned_address_columns_sql()
    assert "address_artifact,revision}'='2'" in col_sql and "_retained_" in col_sql and "to_hex" in col_sql


def test_hwy_dot_county_rd_and_split_mailstop_parity():
    """Verify Hwy./Co./RM Rd. hash routes, street Rd #unit stripping, and cross-line Mail/Stop parity."""
    place = ("Austin", "TX", "78701", "US")
    for route_a, route_b, exp_a, exp_b in (
        ("100 US 27/US Hwy. #441", "100 US 27/US Hwy. #442", "100|US_27_441|78701", "100|US_27_442|78701"),
        ("100 US 27/County Rd #441", "100 US 27/County Rd #442", "100|US_27_441|78701", "100|US_27_442|78701"),
        ("100 US 27/Co. Rd. #441", "100 US 27/Co. Rd. #442", "100|US_27_441|78701", "100|US_27_442|78701"),
        ("100 US 27/Co.Rd.#441", "100 US 27/Co.Rd.#442", "100|US_27_441|78701", "100|US_27_442|78701"),
        ("100 US 27/St.Rd.#441", "100 US 27/St.Rd.#442", "100|US_27_441|78701", "100|US_27_442|78701"),
        ("100 US 27/RM Rd. #441", "100 US 27/RM Rd. #442", "100|US_27_441|78701", "100|US_27_442|78701"),
        ("100 RR Rd. #441", "100 RR Rd. #442", "100|RR_441|78701", "100|RR_442|78701"),
    ):
        bk_a, sig_a = bkey.normalize_building_key_and_compat(route_a, "78701")
        bk_b, sig_b = bkey.normalize_building_key_and_compat(route_b, "78701")
        assert bk_a == exp_a and bk_b == exp_b and sig_a != sig_b
    assert bkey.normalize_building_key_and_compat("100 Main Rd #200", "78701") == ("100|MAIN|78701", "|||MAIN|RD")
    for stop_l2 in ("Stop 42", "Stop No42"):
        assert (canon.street_norm("100 Main St Mail", stop_l2), canon.unit_norm("100 Main St Mail", stop_l2)) == (
            "100mainst",
            "",
        )
    assert canon.street_norm("100 Main St Mail", "Stop North 42") != "100mainst"
    module = pytest.importorskip("ptg2_address_canon", exc_type=ModuleNotFoundError)
    rust_ms = module.canonicalize_batch(
        [
            ("100 Main St Mail", "Stop 42", *place),
            ("100 Main St Mail", "Stop No42", *place),
            ("100 Main St Mail", "Stop North 42", *place),
        ]
    )
    assert rust_ms[0]["identity_key"] == canon.identity_key_v1("100 Main St", "", *place)
    assert rust_ms[1]["identity_key"] == canon.identity_key_v1("100 Main St", "", *place)
    assert rust_ms[2]["identity_key"] == canon.identity_key_v1("100 Main St Mail", "Stop North 42", *place)
    ev_entries, _, _, _ = module.prepare_payer_evidence_v3(
        [
            (1001, "100 US 27/US Hwy. #441", None, "78701", None, "ak-1", "Plan A", None, None),
            (1001, "100 US 27/Co.Rd.#442", None, "78701", None, "ak-2", "Plan A", None, None),
            (1001, "100 US 27/St.Rd.#443", None, "78701", None, "ak-3", "Plan A", None, None),
            (1001, "100 RR Rd. #444", None, "78701", None, "ak-4", "Plan A", None, None),
            (1001, "100 Main Rd #200", None, "78701", None, "ak-5", "Plan A", None, None),
        ]
    )
    assert sorted((entry[1], entry[2]) for entry in ev_entries) == [
        ("100|MAIN|78701", "|||MAIN|RD"),
        ("100|RR_444|78701", "|||RR_444|"),
        ("100|US_27_441|78701", "|||US_27_441|"),
        ("100|US_27_442|78701", "|||US_27_442|"),
        ("100|US_27_443|78701", "|||US_27_443|"),
    ]


@pytest.mark.asyncio
async def test_display_vtab_and_v9_pmb_grammar_postgres():
    """Verify Display VT chr(11), split Mail/Stop SQL, route SQL, and V9 PMB alpha/compound grammar."""
    conn = await asyncpg.connect(_pg_dsn())
    try:
        disp_row = await conn.fetchrow(
            "SELECT mrf.addr_formatted_address_v2('100 Main St', 'v200v', 'Austin', 'TX', '78701', 'US') AS keep_v, "
            "mrf.addr_formatted_address_v2(chr(11) || '100 Main St' || chr(11), chr(11) || 'Ste 200' || chr(11), "
            "'Austin', 'TX', '78701', 'US') AS trim_vt, "
            "mrf.addr_street_norm_v1('100 Main St Mail', 'Stop No42') AS ms_street, "
            "mrf.addr_unit_norm_v1('100 Main St Mail', 'Stop No42') AS ms_unit"
        )
        assert disp_row["keep_v"] == fmt.render_formatted_address_v2(
            "100 Main St", "v200v", "Austin", "TX", "78701", "US"
        )
        assert "v200v" in disp_row["keep_v"].lower()
        assert disp_row["trim_vt"] == "100 Main Street, Suite 200, Austin, TX 78701"
        assert (disp_row["ms_street"], disp_row["ms_unit"]) == ("100mainst", "")

        bk_joins: list[str] = []
        bk_col, sig_col = bkey_sql.building_key_and_compat_sql(
            "v.l1", "v.zip", "NULL::text", lateral_joins=bk_joins, alias_prefix="bk"
        )
        bk_rows = await conn.fetch(
            f"SELECT v.tag, {bk_col} AS bk, {sig_col} AS sig FROM (VALUES "
            "('hwy441', '100 US 27/US Hwy. #441', '78701'), ('co442', '100 US 27/Co.Rd.#442', '78701'), "
            "('st443', '100 US 27/St.Rd.#443', '78701'), ('rr444', '100 RR Rd. #444', '78701'), "
            f"('mainrd', '100 Main Rd #200', '78701')) AS v(tag, l1, zip) {' '.join(bk_joins)}"
        )
        assert {bk_row["tag"]: (bk_row["bk"], bk_row["sig"]) for bk_row in bk_rows} == {
            "hwy441": ("100|US_27_441|78701", "|||US_27_441|"),
            "co442": ("100|US_27_442|78701", "|||US_27_442|"),
            "st443": ("100|US_27_443|78701", "|||US_27_443|"),
            "rr444": ("100|RR_444|78701", "|||RR_444|"),
            "mainrd": ("100|MAIN|78701", "|||MAIN|RD"),
        }

        pmb_guard = v9.payer_not_mailbox_sql("mrf", "v.l1", "v.l2")
        pmb_rows = await conn.fetch(
            f"SELECT v.tag, ({pmb_guard}) AS kept FROM (VALUES "
            "('ab123', '100 Main St', 'PMB AB123'), ('hy_alnum', '100 Main St', 'PMB AB-123A/124'), "
            "('tr_hy', '100 Main St', 'PMB 18-'), ('sp_cd', '100 Main St', 'PMB AB-123A/124 - CD-125B'), "
            "('tri_sl', '100 Main St', 'PMB AB-123A/124/125'), ('sp_ltr', '100 Main St', 'PMB 12 A'), "
            "('space', '100 Main St', 'PMB A 123')) AS v(tag, l1, l2)"
        )
        assert {pmb_row["tag"]: pmb_row["kept"] for pmb_row in pmb_rows} == {
            "ab123": False,
            "hy_alnum": False,
            "tr_hy": False,
            "sp_cd": True,
            "tri_sl": True,
            "sp_ltr": True,
            "space": True,
        }
    finally:
        await conn.close()


@pytest.mark.asyncio
async def test_hospital_resolved_sig_isolation_postgres():
    """Verify SQL hospital attribution separates compatible vs incompatible rows sharing one building_key."""
    conn = await asyncpg.connect(_pg_dsn())
    tr = conn.transaction()
    await tr.start()
    try:
        suffix = uuid4().hex[:8]
        stg, corrob = await _create_corroboration_scoring_tables(conn, suffix)
        hosp_tbl = f"tmp_hosp_sig_{suffix}"
        await conn.execute(f"CREATE TABLE mrf.{hosp_tbl} (building_key text, compat_sig text)")
        await conn.execute(f"INSERT INTO mrf.{hosp_tbl} VALUES ('100|MAIN|78701', '|N||MAIN|ST')")
        for lk, l1 in (("dirless", "100 Main St"), ("south", "100 S Main St")):
            ak = canon.address_key_v1(l1, "", "Austin", "TX", "78701", "US")
            pk = canon.key_from_identity(canon.premise_identity_key_v1(l1, "", "Austin", "TX", "78701", "US"))
            await conn.execute(
                f"INSERT INTO mrf.{stg} (location_key, npi, entity_type, entity_subtype, first_line, second_line, "
                "zip5, postal_code, premise_key, address_key, type, address_source_mask, date_added, state_code, "
                "lat, long, address_precision) VALUES ($1, 1003000888, 'npi', 'individual', $2, '', '78701', "
                "'78701', $3::uuid, $4::uuid, 'primary', 2, '2026-10-01', 'TX', 30.2, -97.7, 'street')",
                lk,
                l1,
                pk,
                ak,
            )
        cfg = scoring.ShardCorroborationSqlConfig(shards=1, shard=0, hospital_table=hosp_tbl)
        await conn.execute(scoring.apply_payer_corroboration_shard_sql("mrf", stg, corrob, config=cfg))
        rows_out = await conn.fetch(f"SELECT location_key, building_key, is_hospital_facility FROM mrf.{stg}")
        assert {out_row["location_key"]: out_row["building_key"] for out_row in rows_out} == {
            "dirless": "100|MAIN|78701",
            "south": "100|MAIN|78701",
        }
        assert {out_row["location_key"]: bool(out_row["is_hospital_facility"]) for out_row in rows_out} == {
            "dirless": True,
            "south": False,
        }
    finally:
        await tr.rollback()
        await conn.close()


def _compact_pin_payload(schema_name: str, artifact_map: dict[str, object]) -> str:
    return json.dumps(
        {
            "address_source": {"schema_name": schema_name, "table_name": "entity_address_unified"},
            "serving_readiness": {"component": "compact_network_serving", "address_artifact": artifact_map},
        }
    )


@pytest.mark.asyncio
async def test_pinned_address_columns_sql_retained_heaps_postgres():
    """Verify _pinned_address_columns_sql matches _rotated_base_name for OID, rev2 retained, and rev1 live heaps."""
    from process import network_serving_read

    conn = await asyncpg.connect(_pg_dsn())
    tr = conn.transaction()
    await tr.start()
    try:
        sch = f"_t_pin_col_{uuid4().hex[:8]}"
        await conn.execute(
            f"CREATE SCHEMA {sch};"
            f"CREATE TABLE {sch}.entity_address_unified (npi bigint, global_logit real);"
            f"CREATE TABLE {sch}.entity_address_unified_retained_1a (npi bigint, legacy_only text);"
            f"CREATE TABLE {sch}.entity_address_unified_retained_rev2 (npi bigint, rev2_only text);"
            f"CREATE TABLE {sch}.entity_address_unified_retained_rev1 (npi bigint, rev1_only text);"
        )
        pin_col_sql = network_serving_read._pinned_address_columns_sql()
        payloads = [
            _compact_pin_payload(
                sch, {"namespace": {"name": sch}, "table": {"name": "entity_address_unified", "oid": 26}}
            ),
            _compact_pin_payload(
                sch,
                {
                    "contract": "network_address_artifact.postgres.v1",
                    "revision": 2,
                    "namespace": {"name": sch},
                    "table": {"table_name": "entity_address_unified"},
                    "retained_table": {"schema_name": sch, "table_name": "entity_address_unified_retained_rev2"},
                },
            ),
            _compact_pin_payload(
                sch,
                {
                    "contract": "network_address_artifact.postgres.v1",
                    "revision": 1,
                    "namespace": {"name": sch},
                    "table": {"table_name": "entity_address_unified"},
                    "retained_table": {"schema_name": sch, "table_name": "entity_address_unified_retained_rev1"},
                },
            ),
            _compact_pin_payload(
                sch, {"namespace": {"name": sch}, "table": {"name": "entity_address_unified", "oid": 999}}
            ),
        ]
        pin_rows = await conn.fetch(
            f"SELECT candidate.tag, {pin_col_sql} AS cols FROM (VALUES "
            f"('oid_ret', '{sch}', $1::jsonb), ('rev2_ret', '{sch}', $2::jsonb), "
            f"('rev1_live', '{sch}', $3::jsonb), ('live_base', '{sch}', $4::jsonb)"
            ") AS candidate(tag, schema_name, validation_json)",
            *payloads,
        )
        cols_by_tag = {pin_row["tag"]: set(pin_row["cols"] or ()) for pin_row in pin_rows}
        assert cols_by_tag["oid_ret"] == {"npi", "legacy_only"}
        assert cols_by_tag["rev2_ret"] == {"npi", "rev2_only"}
        assert cols_by_tag["rev1_live"] == {"npi", "global_logit"}
        assert cols_by_tag["live_base"] == {"npi", "global_logit"}
    finally:
        await tr.rollback()
        await conn.close()


async def _setup_punctuation_revocation_schema(conn: asyncpg.Connection, sch: str) -> tuple[str, str]:
    await conn.execute(
        f"CREATE SCHEMA {sch};"
        f"CREATE FUNCTION {sch}.public_evidence_npi_valid(text) RETURNS boolean LANGUAGE sql AS $$ SELECT mrf.public_evidence_npi_valid($1) $$;"
        f"CREATE FUNCTION {sch}.addr_unit_norm_v1(text,text) RETURNS text LANGUAGE sql AS $$ SELECT mrf.addr_unit_norm_v1($1,$2) $$;"
        f"CREATE FUNCTION {sch}.addr_country_code_v1(text) RETURNS text LANGUAGE sql AS $$ SELECT mrf.addr_country_code_v1($1) $$;"
        f"CREATE FUNCTION {sch}.addr_state_code_v1(text) RETURNS text LANGUAGE sql AS $$ SELECT mrf.addr_state_code_v1($1) $$;"
        f"CREATE FUNCTION {sch}.addr_zip5_norm_v1(text) RETURNS text LANGUAGE sql AS $$ SELECT mrf.addr_zip5_norm_v1($1) $$;"
        f"CREATE FUNCTION {sch}.addr_identity_key_v1(text,text,text,text,text,text) RETURNS text LANGUAGE sql AS $$ "
        "SELECT mrf.addr_identity_key_v1($1,$2,$3,$4,$5,$6) $$;"
        f"CREATE FUNCTION {sch}.addr_evidence_alias_match_v1(text,text,text,text,text,text,text,text,text,text,text,text,uuid) "
        f"RETURNS TABLE(match_rule text, effective_source_first_line text, street_relation text) LANGUAGE sql AS $$ "
        "SELECT match_rule, effective_source_first_line, street_relation "
        "FROM mrf.addr_evidence_alias_match_v1($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13) $$;"
        f"CREATE TABLE {sch}.address_archive_v2 (address_key uuid, first_line text, second_line text, city_name text, state_name text, state_code text, postal_code text, zip5 text, country_code text);"
        f"CREATE TABLE {sch}.address_alias_v1 (source_address_key uuid, target_address_key uuid, alias_kind text, apply_run_id uuid, shadow_run_id uuid, revoked_at timestamptz);"
        f"CREATE TABLE {sch}.address_alias_candidate_v1 (run_id uuid, source_address_key uuid, target_address_key uuid, match_rule text, evidence_npi_count int);"
        f"CREATE TABLE {sch}.entity_address_unified (npi bigint, address_key uuid, type text, first_line text, second_line text, city_name text, state_name text, postal_code text, country_code text);"
    )
    run_id = str(uuid4())
    ak_src = str(canon.address_key_v1("100 Main St", "Suite:: 200", "Austin", "TX", "78701", "US"))
    ak_tgt = str(canon.address_key_v1("100 Main St", "Ste 200", "Austin", "TX", "78701", "US"))
    assert ak_src != ak_tgt
    await conn.execute(
        f"INSERT INTO {sch}.address_archive_v2 VALUES "
        f"('{ak_src}'::uuid,'100 Main St','Suite:: 200','Austin','TX','TX','78701','78701','US'),"
        f"('{ak_tgt}'::uuid,'100 Main St','Ste 200','Austin','TX','TX','78701','78701','US');"
        f"INSERT INTO {sch}.address_alias_v1 VALUES ('{ak_src}'::uuid,'{ak_tgt}'::uuid,'evidence_gated_address_match_v1','{run_id}'::uuid,'{run_id}'::uuid,NULL);"
        f"INSERT INTO {sch}.address_alias_candidate_v1 VALUES ('{run_id}'::uuid,'{ak_src}'::uuid,'{ak_tgt}'::uuid,'unit_designator_punctuation',1);"
        f"INSERT INTO {sch}.entity_address_unified VALUES "
        f"(1234567893,'{ak_tgt}'::uuid,'primary','100 Main St','Ste 200','Austin','TX','78701','US'),"
        f"(1234567893,'{ak_src}'::uuid,'primary','100 Main St','Suite:: 200','Austin',NULL,'78701','US');"
    )
    return ak_src, ak_tgt


@pytest.mark.asyncio
async def test_v9_pmb_stage_and_punctuation_revocation_postgres():
    """Verify V9 stage PMB normalization and punctuation alias revocation under missing or mismatched raw state."""
    conn = await asyncpg.connect(_pg_dsn())
    tr = conn.transaction()
    await tr.start()
    try:
        stage_lat, stage_u, stage_mb = v9.stage_canon_lateral_sql("mrf", "t.first_line", "t.second_line")
        stage_rows = await conn.fetch(
            f"SELECT t.tag, {stage_u} AS u, {stage_mb} AS mb FROM (VALUES "
            "('trail_hy', 'primary', '100 Main St', 'PMB 18-'), "
            "('trail_hy2', 'primary', '100 Main St', 'PMB 18-19-'), "
            "('hy_comp', 'primary', '100 Main St', 'PMB AB-123/124'), "
            "('hy_alnum', 'primary', '100 Main St', 'PMB AB-123A/124'), "
            "('sp_hy', 'primary', '100 Main St', 'PMB AB123 - 124'), "
            "('sp_cd', 'primary', '100 Main St', 'PMB AB-123A/124 - CD-125B'), "
            "('tri_sl', 'primary', '100 Main St', 'PMB AB-123A/124/125'), "
            "('ste_3seg', 'primary', '100 Main St', 'Ste 105-A-107'), "
            "('ste_hy', 'primary', '100 Main St', 'Ste 105A-107')) AS t(tag, type, first_line, second_line) "
            f"{stage_lat}"
        )
        assert {sr["tag"]: (sr["u"], sr["mb"]) for sr in stage_rows} == {
            "trail_hy": ("pmb18", True),
            "trail_hy2": ("pmb18-19", True),
            "hy_comp": ("pmbab123-124", True),
            "hy_alnum": ("pmbab-123a-124", True),
            "sp_hy": ("", False),
            "sp_cd": ("", False),
            "tri_sl": ("", False),
            "ste_3seg": ("ste105-a-107", False),
            "ste_hy": ("ste105a-107", False),
        }

        sch = f"_t_rev_punc_{uuid4().hex[:8]}"
        ak_src, _ = await _setup_punctuation_revocation_schema(conn, sch)
        inv_sql = (
            alias_revoke.invalid_evidence_aliases_sql(
                schema=sch, include_single_npi=True, include_unverifiable=True, archive_table="address_archive_v2"
            )
            .replace(":alias_kind", "$1")
            .replace(":max_rows", "$2")
        )
        assert [inv["invalid_reason"] for inv in await conn.fetch(inv_sql, "evidence_gated_address_match_v1", 10)] == [
            "unverifiable_witness"
        ]
        await conn.execute(
            f"UPDATE {sch}.entity_address_unified SET state_name = 'NJ' WHERE address_key = '{ak_src}'::uuid"
        )
        assert [inv["invalid_reason"] for inv in await conn.fetch(inv_sql, "evidence_gated_address_match_v1", 10)] == [
            "single_npi_witness"
        ]
        await conn.execute(f"DELETE FROM {sch}.entity_address_unified WHERE address_key = '{ak_src}'::uuid")
        assert [inv["invalid_reason"] for inv in await conn.fetch(inv_sql, "evidence_gated_address_match_v1", 10)] == [
            "unverifiable_witness"
        ]
    finally:
        await tr.rollback()
        await conn.close()


_V9_PMB_EDGE_CASES: tuple[tuple[str, str], ...] = (
    ("100 Main St", "PMB 18-"),
    ("100 Main St", "PMB 18-19-"),
    ("100 Main St", "PMB 18-/19"),
    ("100 Main St", "PMB 18-/-19"),
    ("100 Main St", "PMB 18-/-"),
    ("100 Main St", "PMB 18-&-"),
    ("100 Main St", "PMB 18-/ -"),
    ("100 Main St", "PMB 18-/"),
    ("100 Main St", "PMB 18/"),
    ("100 Main St", "PMB 18&"),
    ("100 Main St", "PMB 18/19/"),
    ("100 Main St", "Ste 18//19"),
    ("100 Main St", "PMB 18-, 19"),
    ("100 Main St", "PMB 18 -, 19"),
    ("100 Main St", "PMB 18-, A"),
    ("100 Main St", "PMB 18- West"),
    ("100 Main St", "PMB 18 North"),
    ("100 Main St", "PMB 105-North"),
    ("100 Main St", "Ste 18 NW"),
    ("100 Main St", "Ste 105-North"),
    ("100 Main St", "Ste 105-A-107"),
    ("100 Main St", "Ste AB-001/-002"),
    ("100 Main St", "Ste AB001/-002"),
    ("100 Main St", "PMB A-08/19"),
    ("100 Main St", "PMB A-08/B-09"),
    ("100 Main St", "Ste A-0105/B-0107"),
    ("100 Main St", "PMB 18/A-019"),
    ("100 Main St", "PMB A0018"),
    ("100 Main St", "Ste A0018"),
    ("100 Main St", "PMB 000"),
    ("100 Main St", "Ste 000"),
    ("100 Main St", "PMB 0018AB"),
    ("100 Main St", "PMB A/B"),
    ("100 Main St", "Ste A/B"),
    ("100 Main St", "PMB A-B/C"),
    ("100 Main St", "PMB A"),
    ("100 Main St", "PMB E"),
    ("100 Main St", "Ste E"),
    ("100 Main St", "PMB AB123/124"),
    ("100 Main St", "PMB 12A3"),
    ("100 Main St", "PMB AB-123A/124/-125"),
    ("100 Main St", "PMB 18/A"),
    ("100 Main St", "PMB A/18"),
    ("100 Main St PMB 18-", "Ste 200"),
    ("100 Main St PMB 18 -", "Ste 200"),
    ("100 Main St", "PMB 18 - Ste 200"),
    ("100 Main St PMB 18//19", "Ste 200"),
    ("100 Main St Ste 200", "3rd Floor"),
    ("100 Main St", "FL 33101"),
    ("1200 RM 620", ""),
    ("1200 Main St", "RM 620"),
    ("PO Box", "#100"),
    ("PO Box 42", "#100"),
    ("100 Main St", "PMB 18 Example Clinic"),
    ("100 Main St PMB 18", "Mail Stop 23"),
    ("100 Main St Ste 200 Mail Stop 42", ""),
    ("100 Main St Ste 200 M/S 42", ""),
    ("100 Main St Ste 200 #MS 42", ""),
    ("100 Main St PMB 18", "03rd Floor"),
    ("100 Main St Ste 200", "250th Floor"),
    ("100 Main St Ste 200", "FL 300, 400"),
    ("100 Main St PMB #E", "Ste 200"),
    ("100 MS / #18", ""),
    ("100 RM / #18", ""),
    ("100 RM - Bldg A", ""),
    ("100 US 27 Ste 200 MS 18", ""),
    ("100 US 27 Ste 200 East Wing", ""),
    ("100 US 27 Ste 200 Rear PMB 18", ""),
    ("PMB 18", "100 Main St"),
    ("100 Main St", "PMB 18 Medical Center"),
    ("100 Main St", "100 Main St, PMB 18, Rear"),
    ("Building A", "100 Main St Ste 200"),
    ("PO Box 42", "100-A Main St"),
    ("PO Box 42", "N 100 Main St"),
    ("PO Box 42", "A100 Main St"),
    ("P/O/B 42", ""),
    ("_P/O/B 42", ""),
    ("P_O_B 42", ""),
    ("P.O. B/O/X 42", ""),
    ("P.O.B/O/X 42", ""),
    ("P.O. B/O/X42", ""),
    ("P.O. B.O.X. 42", ""),
    ("P.O. B-O-X 42", ""),
    ("P.O. B O X 42", ""),
    ("P.O. B/O/X #42", ""),
    ("Post Office", "Box #42"),
    ("Post Office", "B/O/X 42"),
    ("Post Office", "B/O/X #42"),
    ("P.O. B/", "O/X 42"),
    ("P.O. B", "O/X 42"),
    ("P.O. B/O", "/X 42"),
    ("P.O. B/O/", "X 42"),
    ("P.O. B/", "O/X #42"),
    ("P.O. B/", "O/X42"),
    ("PO Box #OX42", ""),
    ("PO Box", "#OX42"),
)

_EXPECTED_PUNCTUATED_MAILBOX_STREETS: dict[tuple[str, str], str] = {
    ("P/O/B 42", ""): "pob42",
    ("_P/O/B 42", ""): "pob42",
    ("P_O_B 42", ""): "pob42",
    ("P.O. B/O/X 42", ""): "pobox42",
    ("P.O.B/O/X 42", ""): "pobox42",
    ("P.O. B/O/X42", ""): "pobox42",
    ("P.O. B.O.X. 42", ""): "pobox42",
    ("P.O. B-O-X 42", ""): "pobox42",
    ("P.O. B O X 42", ""): "pobox42",
    ("P.O. B/O/X #42", ""): "pobox42",
    ("Post Office", "Box #42"): "pobox42",
    ("Post Office", "B/O/X 42"): "pobox42",
    ("Post Office", "B/O/X #42"): "pobox42",
    ("P.O. B/", "O/X 42"): "pobox42",
    ("P.O. B", "O/X 42"): "pobox42",
    ("P.O. B/O", "/X 42"): "pobox42",
    ("P.O. B/O/", "X 42"): "pobox42",
    ("P.O. B/", "O/X #42"): "pobox42",
    ("P.O. B/", "O/X42"): "pobox42",
}


def _v9_pmb_parity_cases() -> list[tuple[str, str]]:
    """Return a deduplicated V9 stage/payer mailbox and unit matrix covering separator, line-pair, and edge cases."""
    pair_cases = [
        ("100 Main St", f"PMB 18{sep_a}{sep_b}19") for sep_a in ("-", "/", "&", " ") for sep_b in ("-", "/", "&", " ")
    ]
    triple_cases = [
        ("100 Main St", f"PMB 18{sep_a}19{sep_b}20")
        for sep_a in ("/", "&", "-/", "-&")
        for sep_b in ("/", "&", "-/", "-&")
    ]
    return list(dict.fromkeys(pair_cases + triple_cases + list(_V9_PMB_EDGE_CASES)))


@pytest.mark.asyncio
async def test_v9_stage_and_payer_mailbox_matrix_postgres():
    """Verify V9 stage lateral and payer mailbox SQL match Python and PostgreSQL canonical V9 in exact order."""
    cases = _v9_pmb_parity_cases()
    assert len(cases) == len(set(cases))
    stage_lat, stage_u, stage_mb = v9.stage_canon_lateral_sql("mrf", "t.l1", "t.l2")
    pmb_guard = v9.payer_not_mailbox_sql("mrf", "t.l1", "t.l2")
    query_sql = (
        f"SELECT t.l1, t.l2, mrf.addr_unit_norm_v1(t.l1, t.l2) AS cu, mrf.addr_street_norm_v1(t.l1, t.l2) AS cs, "
        f"{stage_u} AS fu, {stage_mb} AS fmb, ({pmb_guard}) AS kept "
        "FROM unnest($1::text[], $2::text[]) WITH ORDINALITY AS raw(l1, l2, ord) "
        f"CROSS JOIN LATERAL (SELECT 'primary'::text AS type, raw.l1, raw.l2) AS t {stage_lat}"
    )
    compiled = text(query_sql.replace("$1", "ARRAY['']::text[]").replace("$2", "ARRAY['']::text[]")).compile(
        dialect=postgresql.dialect()
    )
    assert compiled.params == {}

    conn = await asyncpg.connect(_pg_dsn())
    try:
        matrix_rows = await conn.fetch(query_sql, [pair[0] for pair in cases], [pair[1] for pair in cases])
        assert len(matrix_rows) == len(cases)
        for row_out in matrix_rows:
            py_unit = canon.unit_norm(row_out["l1"], row_out["l2"])
            py_street = canon.street_norm(row_out["l1"], row_out["l2"])
            is_canon_mb = v9.is_mailbox_canonical(py_street, py_unit)
            pair_key = (row_out["l1"], row_out["l2"])
            if pair_key in _EXPECTED_PUNCTUATED_MAILBOX_STREETS:
                assert py_street == _EXPECTED_PUNCTUATED_MAILBOX_STREETS[pair_key], pair_key
                assert is_canon_mb is True, pair_key
            if pair_key in {("PO Box #OX42", ""), ("PO Box", "#OX42")}:
                assert py_street == "poboxox42" and row_out["cs"] == "poboxox42"
                assert canon.address_key_v1(
                    pair_key[0], pair_key[1], "Austin", "TX", "78701", "US"
                ) != canon.address_key_v1("PO Box #42", "", "Austin", "TX", "78701", "US")
            assert (row_out["fu"], row_out["cu"], row_out["cs"], row_out["fmb"], row_out["kept"]) == (
                py_unit,
                py_unit,
                py_street,
                is_canon_mb,
                not is_canon_mb,
            ), dict(row_out)
    finally:
        await conn.close()


def test_flat_scoped_statement_preserves_whole_table_columns():
    """Verify flat network scope narrowing preserves all columns on whole-table selects while narrowing column selects."""
    from sqlalchemy import select as sa_select

    from api import network_address_scope as scope_mod
    from db.models import EntityAddressUnified

    original = EntityAddressUnified.__table__
    flat_table = original.alias("flat_phys")
    full_subquery = sa_select(flat_table).where(flat_table.c.npi > 0).subquery("entity_address_unified")
    fake_scope = SimpleNamespace(
        flat_physical_table=flat_table,
        flat_physical_predicate=flat_table.c.npi > 0,
        address_relation=full_subquery,
    )
    token = scope_mod._SCOPE.set(fake_scope)
    try:
        whole_table_stmt = scope_mod.scoped_address_statement(sa_select(original).order_by(original.c.location_key))
        whole_model_stmt = scope_mod.scoped_address_statement(
            sa_select(EntityAddressUnified).order_by(EntityAddressUnified.location_key)
        )
        narrow_stmt = scope_mod.scoped_address_statement(sa_select(original.c.npi).order_by(original.c.location_key))
        assert len(list(whole_table_stmt.selected_columns)) == len(original.c)
        assert len(list(whole_model_stmt.selected_columns)) == len(original.c)
        assert len(list(narrow_stmt.selected_columns)) == 1
        assert "npi" in str(narrow_stmt) and "first_line" not in str(narrow_stmt)
        for rewritten in (whole_table_stmt, whole_model_stmt, narrow_stmt):
            rendered = str(rewritten)
            assert "flat_phys" in rendered
            assert "flat_phys.npi >" in rendered
    finally:
        scope_mod._SCOPE.reset(token)


def _statewide_ownership_ddls(schema: str) -> tuple[str, ...]:
    """Return minimal statewide-pricing DDL statements including entity_type and inferred_npi."""
    return (
        f'CREATE SCHEMA "{schema}"',
        (
            f'CREATE TABLE "{schema}".entity_address_unified ('
            "npi bigint, inferred_npi bigint, entity_type text, address_key uuid, location_key text, "
            "type text, first_line text, second_line text, city_name text, state_name text, state_code text, "
            "zip5 text, postal_code text, country_code text, county_fips text, address_precision text, "
            "address_sources text[], address_source_mask int, source_mask int, source_count int, "
            "source_record_ids text[], multi_source_confirmed bool, location_confidence_id int, "
            "lat float8, long float8, confidence_score int2, checksum bigint, premise_key text, "
            "telephone_number text, phone_number text, phone_extension text, fax_number text, "
            "fax_number_digits text, fax_extension text)"
        ),
        (
            f'CREATE TABLE "{schema}".npi (npi bigint, entity_type_code int, provider_organization_name text, '
            "provider_first_name text, provider_middle_name text, provider_last_name text, "
            "provider_credential_text text, provider_sex_code text)"
        ),
        (
            f'CREATE TABLE "{schema}".npi_taxonomy (npi bigint, healthcare_provider_taxonomy_code text, '
            "healthcare_provider_primary_taxonomy_switch text, checksum bigint)"
        ),
        f'CREATE TABLE "{schema}".nucc_taxonomy (code text, display_name text, classification text, specialization text)',
        (
            f'CREATE TABLE "{schema}".plan_pricing_provider_state '
            "(projection_id text, state text, npi bigint, provider_fragment bytea)"
        ),
    )


def _pinned_flat_table_ddl(schema: str, *, include_entity_type: bool) -> str:
    """Return DDL for a pinned network_candidate entity_address_unified table."""
    optional_cols = "inferred_npi bigint, entity_type text, " if include_entity_type else ""
    return (
        f'CREATE TABLE "{schema}".entity_address_unified ('
        f"npi bigint, {optional_cols}address_key uuid, location_key text, row_origin text, "
        "canonical_network_ids int[], type text, first_line text, second_line text, city_name text, "
        "state_name text, state_code text, zip5 text, postal_code text, country_code text, county_fips text, "
        "address_precision text, address_sources text[], address_source_mask int, source_mask int, "
        "source_count int, source_record_ids text[], multi_source_confirmed bool, location_confidence_id int, "
        "lat float8, long float8, confidence_score int2, checksum bigint, premise_key text, "
        "telephone_number text, phone_number text, phone_extension text, fax_number text, "
        "fax_number_digits text, fax_extension text)"
    )


def _patch_statewide_pricing_env(monkeypatch, schema: str) -> None:
    """Patch serving helpers so statewide pricing tests execute against an ephemeral schema."""
    from api import plan_pricing_projection_contract as pricing_contract
    from api import plan_pricing_projection_source as pricing_source
    from api import ptg2_serving as serving

    monkeypatch.setattr(pricing_contract, "SCHEMA", schema)
    monkeypatch.setattr(serving, "_ptg2_geo_evidence_level_sql", lambda _alias: "'nppes_registry_address'::text")
    monkeypatch.setattr(
        serving,
        "_ptg2_geo_assured_address_sql",
        lambda _alias: "TRUE",
    )
    monkeypatch.setattr(
        serving,
        "_provider_taxonomy_summary_lateral_sql",
        lambda npi_sql, alias="tax", **_: pricing_source.provider_taxonomy_summary_lateral_sql(
            npi_sql, alias, schema=f'"{schema}"'
        ),
    )
    monkeypatch.setattr(serving, "_hydrate_address_provenance", AsyncMock(return_value="available"))
    monkeypatch.setattr(serving, "_is_relation_available", AsyncMock(return_value=True))


@pytest.mark.asyncio
async def test_statewide_pricing_blocks_overlapping_facility_anchor_postgres(monkeypatch):
    """Verify statewide pagination and hydration reject overlapping facility anchors before LIMIT."""
    from sqlalchemy.ext.asyncio import create_async_engine

    from api import plan_pricing_projection_source as pricing_source
    from api import plan_pricing_state_scan as state_scan

    schema = f"_t_st_own_{uuid4().hex[:8]}"
    engine = create_async_engine(_pg_dsn().replace("postgresql://", "postgresql+asyncpg://", 1))
    _patch_statewide_pricing_env(monkeypatch, schema)
    try:
        async with engine.begin() as conn:
            for ddl_stmt in _statewide_ownership_ddls(schema):
                await conn.execute(text(ddl_stmt))
            ak_overlap, ak_valid = str(uuid4()), str(uuid4())
            await conn.execute(
                text(
                    f'INSERT INTO "{schema}".npi VALUES '
                    "(301,1,NULL,'Overlap',NULL,'Doc','MD','U'),(302,1,NULL,'Valid',NULL,'Doc','MD','U')"
                )
            )
            await conn.execute(
                text(
                    f'INSERT INTO "{schema}".entity_address_unified '
                    "(npi,entity_type,address_key,location_key,type,first_line,city_name,state_code,postal_code,"
                    "source_count,checksum,confidence_score) VALUES "
                    f"(301,'npi','{ak_overlap}'::uuid,'lk-npi-low','practice','100 Main St','City','MI','48104',2,1,30),"
                    f"(301,'facility_anchor','{ak_overlap}'::uuid,'lk-fac-hi','practice','100 Main St','City','MI','48104',2,2,75),"
                    f"(302,'npi','{ak_valid}'::uuid,'lk-npi-ok','practice','200 Oak St','City','MI','48105',2,3,60)"
                )
            )
            await conn.execute(
                text(
                    f'INSERT INTO "{schema}".plan_pricing_provider_state VALUES '
                    "('p1','MI',301,:frag_overlap),('p1','MI',302,:frag_valid)"
                ),
                {
                    "frag_overlap": b'{"provider":{"npi":301}}',
                    "frag_valid": b'{"provider":{"npi":302}}',
                },
            )
            ranked_by_npi = await pricing_source.projection_provider_rows_for_npis(
                conn, [301, 302], address_state="MI", min_address_score=45
            )
            assert 301 not in ranked_by_npi
            assert [rec["location_hash"] for rec in ranked_by_npi[302]] == ["entity_address_unified:lk-npi-ok"]
            selected_npis, fragments_by_npi, has_more = await state_scan._read_state_npis(
                conn, "p1", "MI", 0, 1, min_address_sources=1, minimum_score=45
            )
            assert selected_npis == (302,) and not has_more
            assert set(fragments_by_npi) == {302}
            await conn.rollback()
    finally:
        await engine.dispose()


async def _seed_pinned_scope_ownership_fixture(
    conn, live_schema: str, pin_legacy: str, pin_typed: str, ak_shared: str
) -> None:
    """Seed live and pinned flat address schemas for pinned-scope ownership isolation tests."""
    for ddl_stmt in _statewide_ownership_ddls(live_schema):
        await conn.execute(text(ddl_stmt))
    await conn.execute(text(f'CREATE SCHEMA "{pin_legacy}"'))
    await conn.execute(text(_pinned_flat_table_ddl(pin_legacy, include_entity_type=False)))
    await conn.execute(text(f'CREATE SCHEMA "{pin_typed}"'))
    await conn.execute(text(_pinned_flat_table_ddl(pin_typed, include_entity_type=True)))
    await conn.execute(
        text(
            f'INSERT INTO "{live_schema}".npi VALUES '
            "(401,1,NULL,'LegacyPin',NULL,'Doc','MD','U'),(402,1,NULL,'TypedPin',NULL,'Doc','MD','U')"
        )
    )
    await conn.execute(
        text(
            f'INSERT INTO "{live_schema}".entity_address_unified '
            "(npi,entity_type,address_key,location_key,type,first_line,city_name,state_code,postal_code,"
            "source_count,checksum,confidence_score) VALUES "
            f"(402,'npi','{ak_shared}'::uuid,'lk-live-npi','practice','100 Main St','City','MI','48104',2,1,20)"
        )
    )
    await conn.execute(
        text(
            f'INSERT INTO "{pin_legacy}".entity_address_unified '
            "(npi,address_key,location_key,row_origin,canonical_network_ids,type,first_line,city_name,"
            "state_code,postal_code,source_count,checksum,confidence_score) VALUES "
            f"(401,'{ak_shared}'::uuid,'lk-pin-legacy','base',ARRAY[7],'practice','100 Main St','City',"
            "'MI','48104',2,2,80)"
        )
    )
    await conn.execute(
        text(
            f'INSERT INTO "{pin_typed}".entity_address_unified '
            "(npi,entity_type,address_key,location_key,row_origin,canonical_network_ids,type,first_line,"
            "city_name,state_code,postal_code,source_count,checksum,confidence_score) VALUES "
            f"(402,'facility_anchor','{ak_shared}'::uuid,'lk-pin-fac','base',ARRAY[7],'practice',"
            "'100 Main St','City','MI','48104',2,3,80)"
        )
    )


async def _assert_pinned_scope_pricing_case(
    conn, pin_id, pin_schema: str, npi_id: int, expected_loc: str, *, check_shared_cells: bool = False
) -> None:
    """Assert pinned-scope pricing projection and optional shared-cell reads against one manifest."""
    from api import network_address_scope as scope_mod
    from api import plan_pricing_projection_source as pricing_source
    from api import plan_pricing_shared_providers as shared_providers
    from process.network_compact_layout import CompactAddressRelation
    from process.network_serving_read import PinnedNetworkServingManifest

    manifest = PinnedNetworkServingManifest(
        generation_id=1,
        candidate_id=str(pin_id),
        schema_name=pin_schema,
        schema_revision=1,
        source_generations={},
        approved_custom_revision=0,
        manifest_sha256="a" * 64,
        address_relation=CompactAddressRelation(pin_schema, "entity_address_unified"),
    )
    with scope_mod.network_address_read_scope(manifest, (7,)):
        assert await shared_providers.shared_geo_search(conn) is None
        rows_by_npi = await pricing_source.projection_provider_rows_for_npis(conn, [npi_id], min_address_sources=1)
        if check_shared_cells:
            assured = await shared_providers._assured_cells(
                conn, {npi_id: 1}, {"48104": 1}, {"min_address_score": "45"}
            )
            assert assured == {npi_id: 1}
    assert [rec["location_hash"] for rec in rows_by_npi[npi_id]] == [expected_loc]


@pytest.mark.asyncio
async def test_pinned_scope_pricing_ownership_isolation_and_capabilities_postgres(monkeypatch):
    """Verify scoped pricing checks pinned generation columns and isolates ownership from live tables."""
    from sqlalchemy.ext.asyncio import create_async_engine

    live_schema = f"_t_live_own_{uuid4().hex[:8]}"
    pin_id_legacy, pin_id_typed = uuid4(), uuid4()
    pin_legacy = f"network_candidate_{pin_id_legacy.hex}"
    pin_typed = f"network_candidate_{pin_id_typed.hex}"
    engine = create_async_engine(_pg_dsn().replace("postgresql://", "postgresql+asyncpg://", 1))
    _patch_statewide_pricing_env(monkeypatch, live_schema)
    try:
        async with engine.begin() as conn:
            await _seed_pinned_scope_ownership_fixture(conn, live_schema, pin_legacy, pin_typed, str(uuid4()))
            await _assert_pinned_scope_pricing_case(
                conn, pin_id_legacy, pin_legacy, 401, "entity_address_unified:lk-pin-legacy"
            )
            await _assert_pinned_scope_pricing_case(
                conn, pin_id_typed, pin_typed, 402, "entity_address_unified:lk-pin-fac", check_shared_cells=True
            )
            await conn.rollback()
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_pinned_scope_rejects_distance_order_card_requests():
    """Verify scoped network reads reject unsupported distance-ordered card requests instead of sorting by price."""
    from api import network_address_scope as scope_mod
    from api import plan_pricing_geographic_cards as geo_cards
    from api import plan_pricing_projection_read as proj_read
    from api.plan_pricing_projection_contract import FACTOR_CONTRACT, PlanPricingProjectionUnsupported
    from process.network_compact_layout import CompactAddressRelation
    from process.network_serving_read import PinnedNetworkServingManifest

    pin_id = uuid4()
    pin_schema = f"network_candidate_{pin_id.hex}"
    manifest = PinnedNetworkServingManifest(
        generation_id=1,
        candidate_id=str(pin_id),
        schema_name=pin_schema,
        schema_revision=1,
        source_generations={},
        approved_custom_revision=0,
        manifest_sha256="a" * 64,
        address_relation=CompactAddressRelation(pin_schema, "entity_address_unified"),
    )
    query_by_name = {
        "view": "card",
        "code_system": "CPT",
        "code": "27447",
        "order_by": "distance",
        "radius_miles": "5",
    }
    selection = SimpleNamespace(pricing_projection_contract=FACTOR_CONTRACT, pricing_projection_id="a" * 64)
    with scope_mod.network_address_read_scope(manifest, (7,)):
        with pytest.raises(PlanPricingProjectionUnsupported, match="order_by"):
            proj_read._validated_projection_request(selection, query_by_name)
        with pytest.raises(PlanPricingProjectionUnsupported, match="distance order"):
            await geo_cards.geographic_cards(object(), selection, ("CPT", "27447"), ["48104"], (0,), query_by_name, 1)


async def _attach_nppes_provenance(_session, rows, **_kwargs):
    """Attach valid NPPES provenance JSON to state-witness rows in pricing tests."""
    for row_item in rows:
        payload = json.loads(row_item["address_payload"])
        payload["geo_evidence_level"] = "nppes_registry_address"
        payload["address_provenance"] = [
            {
                "source_id": 1,
                "dataset_id": 1,
                "source_record_id": "rec-1",
                "record_version_id": 1,
                "retrieved_at": "2026-12-01T00:00:00Z",
            }
        ]
        row_item["address_payload"] = json.dumps(payload)
    return "available"


async def _seed_layout8_shared_state_fixture(conn, schema: str) -> None:
    """Seed Layout 8 geo_l8 and unified tables with an overlapping facility and a valid provider."""
    for ddl_stmt in _statewide_ownership_ddls(schema):
        await conn.execute(text(ddl_stmt))
    await conn.execute(
        text(
            f'CREATE TABLE "{schema}".geo_l8 '
            "(npi bigint, address_key uuid, location_key text, pricing_state text, "
            "address_score int2, entity_type_code int)"
        )
    )
    ak_overlap, ak_valid = str(uuid4()), str(uuid4())
    await conn.execute(
        text(
            f'INSERT INTO "{schema}".npi VALUES '
            "(301,1,NULL,'Overlap',NULL,'Doc','MD','U'),(302,1,NULL,'Valid',NULL,'Doc','MD','U')"
        )
    )
    await conn.execute(
        text(
            f'INSERT INTO "{schema}".entity_address_unified '
            "(npi,entity_type,address_key,location_key,type,first_line,city_name,state_code,postal_code,"
            "address_sources,address_source_mask,source_mask,source_count,source_record_ids,"
            "multi_source_confirmed,location_confidence_id,checksum,confidence_score) VALUES "
            f"(301,'npi','{ak_overlap}'::uuid,'lk-npi-low','practice','100 Main St','City','MI','48104',"
            "ARRAY['nppes'],1,1,1,ARRAY['r1'],FALSE,1,1,30),"
            f"(301,'facility_anchor','{ak_overlap}'::uuid,'lk-fac-hi','practice','100 Main St','City','MI','48104',"
            "ARRAY['nppes'],1,1,1,ARRAY['r2'],FALSE,1,2,75),"
            f"(302,'npi','{ak_valid}'::uuid,'lk-npi-ok','practice','200 Oak St','City','MI','48105',"
            "ARRAY['nppes'],1,1,1,ARRAY['r3'],FALSE,1,3,60)"
        )
    )
    await conn.execute(
        text(
            f'INSERT INTO "{schema}".geo_l8 VALUES '
            f"(301,'{ak_overlap}'::uuid,'lk-npi-low','MI',30,1),"
            f"(301,'{ak_overlap}'::uuid,'lk-fac-hi','MI',75,1),"
            f"(302,'{ak_valid}'::uuid,'lk-npi-ok','MI',60,1)"
        )
    )


@pytest.mark.asyncio
async def test_shared_state_layout8_excludes_overlapping_facility_before_limit_postgres(monkeypatch):
    """Verify Layout 8 shared_state_page filters overlapping facilities and nearest admission enforces floor."""
    import numpy as np
    from sqlalchemy.ext.asyncio import create_async_engine

    from api import plan_pricing_shared_providers as shared_providers
    from api import plan_pricing_shared_state as shared_state
    from api import ptg2_serving as serving
    from api.provider_geo_search import ProviderGeoSearch

    schema = f"_t_sh_l8_{uuid4().hex[:8]}"
    engine = create_async_engine(_pg_dsn().replace("postgresql://", "postgresql+asyncpg://", 1))
    _patch_statewide_pricing_env(monkeypatch, schema)
    monkeypatch.setattr(serving, "_hydrate_address_provenance", _attach_nppes_provenance)
    monkeypatch.setattr(
        shared_state, "_binding_members", AsyncMock(return_value=np.asarray([301, 302], dtype=np.int64))
    )
    try:
        async with engine.begin() as conn:
            await _seed_layout8_shared_state_fixture(conn, schema)
            search = ProviderGeoSearch(f'"{schema}".geo_l8', layout=8, has_address_score=True, has_state_index=True)
            page_npis, fragments_by_npi, has_more, _pos = await shared_state.shared_state_page(
                conn, search, "p1", (0,), "MI", 0, 1, {"min_address_score": "45"}
            )
            assert page_npis == (302,) and set(fragments_by_npi) == {302} and not has_more
            selected_by_npi: dict[int, object] = {}
            candidates = [
                SimpleNamespace(npi=301, location_key="lk-npi-low"),
                SimpleNamespace(npi=301, location_key="lk-fac-hi"),
                SimpleNamespace(npi=302, location_key="lk-npi-ok"),
            ]
            await shared_providers._admit_priced_offices(
                conn, candidates, SimpleNamespace(minimum_by_npi={301: 10, 302: 20}), selected_by_npi, floor=45
            )
            assert set(selected_by_npi) == {302} and selected_by_npi[302].location_key == "lk-npi-ok"
            await conn.rollback()
    finally:
        await engine.dispose()


def test_pobox_rm_hash_and_split_route_building_keys():
    """Verify PO Box 2-letter exclusions, RM/#620 guards, mile-road normalization, and split-route building keys."""
    from process import address_corroboration_building_key as bk
    from process import address_corroboration_v9 as corrob_v9
    from process.ext import address_canon as canon

    assert corrob_v9.is_mailbox_canonical("poboxox42", "") is True
    for non_box in (
        "poboxmedicalctr123",
        "poboxrd123",
        "poboxrte12",
        "poblanosrte1",
        "poblarrd12",
        "poboxih35",
        "poboxrr12",
        "poboxhl123",
        "poboxht123",
        "poboxlk123",
    ):
        assert corrob_v9.is_mailbox_canonical(non_box, "") is False, non_box
    assert (canon.street_norm("100", "RM #620"), canon.unit_norm("100", "RM #620")) == ("100rm620", "")
    assert (canon.street_norm("100 RM", "#620"), canon.unit_norm("100 RM", "#620")) == ("100rm620", "")
    assert (canon.street_norm("100_RM", "#620"), canon.unit_norm("100_RM", "#620")) == ("100rm620", "")
    assert (canon.street_norm("100 RM#620", None), canon.unit_norm("100 RM#620", None)) == ("100rm620", "")
    assert (canon.street_norm("100,\t", "RM 620"), canon.unit_norm("100,\t", "RM 620")) == ("100", "rm620")
    assert (
        canon.street_norm("100 Route 12 Twenty Five Mile Rd", None),
        canon.unit_norm("100 Route 12 Twenty Five Mile Rd", None),
    ) == ("100rte1225milerd", "")
    assert bk.normalize_building_key("100 I #35", "75001", None) == "100|I_35|75001"
    assert bk.normalize_building_key_and_compat("100 RM", "75001", second_line="#620")[0] == "100|RM_620|75001"
    assert bk.normalize_building_key_and_compat("100 RM", "75001", second_line="#2222")[0] == "100|RM_2222|75001"
    assert (
        bk.normalize_building_key_and_compat("100 Ranch To Market", "75001", second_line="#620")[0]
        == "100|RM_620|75001"
    )
    assert bk.normalize_building_key_and_compat("100 US", "75001", second_line="#27/US_441")[0] == "100|US_27_441|75001"


def test_multi_unit_matcher_leading_zero_and_whitespace_conflict():
    """Verify multi-unit inline conflict checks normalize leading zeros and handle whitespace-only second lines."""
    from process.ext import address_match as matcher

    src_conflict = matcher.AddressRecord(
        npi="1234567893", first_line="100 Main St 99", second_line=None, city="Austin", state="TX", zip_code="78701"
    )
    src_tab_conflict = matcher.AddressRecord(
        npi="1234567893",
        first_line="100 Main St 99",
        second_line="\t\u00a0",
        city="Austin",
        state="TX",
        zip_code="78701",
    )
    src_zero_padded = matcher.AddressRecord(
        npi="1234567893", first_line="100 Main St 010", second_line=None, city="Austin", state="TX", zip_code="78701"
    )
    tgt_base = matcher.AddressRecord(
        npi="1234567893",
        first_line="100 Main St",
        second_line="Bldg 2 Ste 010",
        city="Austin",
        state="TX",
        zip_code="78701",
    )
    tgt_rec = matcher.AddressRecord(
        npi="1234567893",
        first_line="100 Main St",
        second_line="Bldg 2 Ste 010",
        city="Austin",
        state="TX",
        zip_code="78701",
        address_key=matcher._computed_address_key(tgt_base),
        is_healthporta_visible=True,
    )
    tgt_glued = matcher.AddressRecord(
        npi="1234567893",
        first_line="100 Main St",
        second_line="Bldg2 Ste010",
        city="Austin",
        state="TX",
        zip_code="78701",
        address_key=matcher._computed_address_key(tgt_base),
        is_healthporta_visible=True,
    )
    assert matcher._has_conflicting_inline_unit(src_conflict, tgt_rec) is True
    assert matcher._has_conflicting_inline_unit(src_tab_conflict, tgt_rec) is True
    assert matcher._has_conflicting_inline_unit(src_tab_conflict, tgt_glued) is True
    assert matcher._has_conflicting_inline_unit(src_zero_padded, tgt_rec) is False
    assert matcher.match_address_candidates(src_conflict, [tgt_rec]) is None
    assert matcher.match_address_candidates(src_tab_conflict, [tgt_glued]) is None


def test_score_winner_identity_and_sitemap_projection():
    """Verify multi-duplicate winner tie-breaks and narrow Pharmacy sitemap projection."""
    from api.npi_address_score_helpers import _merge_address_score_fields, _project_sitemap_provider_rows

    winner_by_field = {"type": "practice", "location_key": "lk-b", "address_score": 80, "_address_entity_type": "npi"}
    _merge_address_score_fields(
        winner_by_field, {"type": "primary", "location_key": "lk-a", "address_score": 80, "_address_entity_type": "npi"}
    )
    assert winner_by_field["_score_winner_identity"] == "location:lk-a"
    assert winner_by_field["_score_winner_type_rank"] == 0
    _merge_address_score_fields(
        winner_by_field,
        {"type": "secondary", "location_key": "lk-0", "address_score": 80, "_address_entity_type": "npi"},
    )
    assert winner_by_field["_score_winner_identity"] == "location:lk-a"
    projected_rows = _project_sitemap_provider_rows(
        [
            {
                "npi": 123,
                "postal_code": "48104",
                "formatted_address": "100 Main St",
                "do_business_as": ["X"],
                "address_list": [{}],
            }
        ]
    )
    assert projected_rows == [
        {
            "npi": 123,
            "provider_organization_name": None,
            "provider_other_organization_name": None,
            "last_update_date": None,
            "date_added": None,
            "postal_code": "48104",
            "formatted_address": "100 Main St",
            "do_business_as": [],
            "procedures_array": [],
            "medications_array": [],
        }
    ]


def test_zero_score_match_and_legacy_geo_ownership():
    """Verify zero-score match/phone ownership guards, alias target identity SQL, and legacy geo staging."""
    from api.endpoint.npi import _match_candidate_query
    from api.provider_list_sql import _phone_address_qualifier_sql, resolve_phone_candidates_filter
    from process import address_evidence_alias_revoke as alias_revoke
    from process import provider_geo_search as geo_mod
    from process.ext import address_evidence_alias_sql as alias_sql

    zero_score_query, _ = _match_candidate_query(
        {
            "address_site_key": None,
            "address_key": None,
            "lat": None,
            "lon": None,
            "radius_km": None,
            "state": "TX",
            "city": "Austin",
            "postal_code": None,
            "specialty_filter": None,
            "limit": 5,
            "min_address_score": 0,
            "min_address_score_explicit": True,
            "_has_entity_type": True,
        },
        "mrf.entity_address_unified",
    )
    assert "COALESCE(a.entity_type, 'npi') <> 'facility_anchor'" in str(zero_score_query)
    zero_phone_qual = _phone_address_qualifier_sql(
        "candidate_address",
        0,
        0,
        True,
        address_table_sql="mrf.entity_address_unified",
        has_entity_type=True,
    )
    assert "COALESCE(candidate_address.entity_type, 'npi') <> 'facility_anchor'" in zero_phone_qual
    zero_opts_by_name = {
        "has_entity_type": True,
        "has_inferred_npi": True,
        "min_address_sources": 0,
        "min_address_score": 0,
        "min_address_score_explicit": True,
    }
    _, zero_phone_join, _ = resolve_phone_candidates_filter("mrf.entity_address_unified", zero_opts_by_name)
    assert "COALESCE(c.entity_type, 'npi') <> 'facility_anchor'" in zero_phone_join
    _, scored_phone_join, _ = resolve_phone_candidates_filter(
        "mrf.entity_address_unified", {**zero_opts_by_name, "min_address_score": 45}
    )
    assert "facility_anchor" not in scored_phone_join
    cand_sql = alias_sql.evidence_candidate_insert_sql(schema="mrf", archive="mrf.address_archive_v2")
    assert "raw_first_line," in cand_sql.split("target_addresses AS MATERIALIZED", 1)[1].split("pair_matches", 1)[0]
    assert "addr_identity_key_v1(" in alias_revoke._raw_witness_predicates('"mrf"')[1]
    legacy_plans = geo_mod._copy_plans("mrf", "stage_geo", has_entity_type=True, uses_service_locations=False)
    assert "'practice', 'site'" in legacy_plans[0][2]
    legacy_proj = geo_mod._projection_sql("mrf", "stage_geo", "entity_address_unified", uses_service_locations=False)
    assert "a.type IN ('primary', 'secondary')" in legacy_proj


def test_migration_quoting_and_hospital_line2_sql():
    """Verify V9 migration regclass/regprocedure quoting and hospital second-line SQL export."""
    from process import address_corroboration_scoring as corr_scoring

    mig_path = (
        Path(__file__).resolve().parents[1]
        / "alembic"
        / "versions"
        / "20261217120000_replay_address_canon_v9_and_evidence_match_v2.py"
    )
    mig_spec = importlib.util.spec_from_file_location("_replay_v9_mod", mig_path)
    assert mig_spec and mig_spec.loader
    migration = importlib.util.module_from_spec(mig_spec)
    mig_spec.loader.exec_module(migration)
    assert migration._reg_sql_literal("AddressData", "addr_street_norm_v1(text,text)") == (
        "'\"AddressData\".addr_street_norm_v1(text,text)'"
    )
    hosp_sql = corr_scoring.load_hospital_buildings_table_sql(
        "mrf", "hosp_stage", has_archive_table=False, has_second_line_column=True
    )
    assert "h.address_line_2" in hosp_sql


def test_v9_migration_guards_alias_generation_update_privilege():
    """Verify V9 replay checks table existence and UPDATE privilege before bumping alias generation."""
    mig_path = (
        Path(__file__).resolve().parents[1]
        / "alembic"
        / "versions"
        / "20261217120000_replay_address_canon_v9_and_evidence_match_v2.py"
    )
    mig_spec = importlib.util.spec_from_file_location("_replay_v9_priv_mod", mig_path)
    assert mig_spec and mig_spec.loader
    migration = importlib.util.module_from_spec(mig_spec)
    mig_spec.loader.exec_module(migration)

    class _ScalarResult:
        def __init__(self, value):
            self._value = value

        def scalar(self):
            return self._value

    class _RecordingBind:
        def __init__(self, responses):
            self._responses = iter(responses)
            self.statements: list[str] = []

        def exec_driver_sql(self, statement: str):
            self.statements.append(statement)
            return _ScalarResult(next(self._responses, None))

    missing_bind = _RecordingBind([False])
    migration._advance_alias_generation_if_present(missing_bind, "mrf")
    assert len(missing_bind.statements) == 1
    assert "to_regclass('\"mrf\".address_alias_state_v1') IS NOT NULL" in missing_bind.statements[0]

    readonly_bind = _RecordingBind([True, False])
    migration._advance_alias_generation_if_present(readonly_bind, "mrf")
    assert len(readonly_bind.statements) == 2
    assert (
        "has_table_privilege(current_user, to_regclass('\"mrf\".address_alias_state_v1'), 'UPDATE')"
        in readonly_bind.statements[1]
    )

    writable_bind = _RecordingBind([True, True, None])
    migration._advance_alias_generation_if_present(writable_bind, "mrf")
    assert len(writable_bind.statements) == 3
    assert writable_bind.statements[2] == (
        'UPDATE "mrf".address_alias_state_v1 SET generation = generation + 1, updated_at = NOW() WHERE singleton = true;'
    )


@pytest.mark.asyncio
async def test_sql_parity_for_rm_hash_mile_road_and_interstate_hash_postgres():
    """Verify SQL parity for RM/#620, Mile Rd, PO Box prefix exclusions, and split-line building keys."""
    from process import address_corroboration_scoring as corr_scoring
    from process import address_corroboration_v9 as corrob_v9

    conn = await asyncpg.connect(_pg_dsn())
    try:
        checks = [
            ("100", "RM #620", ("100rm620", "")),
            ("100 RM", "#620", ("100rm620", "")),
            ("100_RM", "#620", ("100rm620", "")),
            ("100 RM#620", None, ("100rm620", "")),
            ("100,\t", "RM 620", ("100", "rm620")),
            ("100 Route 12 Twenty Five Mile Rd", None, ("100rte1225milerd", "")),
        ]
        for first, second, expected in checks:
            canon_row = await conn.fetchrow(
                "SELECT mrf.addr_street_norm_v1($1, $2), mrf.addr_unit_norm_v1($1, $2)", first, second
            )
            assert tuple(canon_row) == expected
        assert await conn.fetchval("SELECT $1 ~ $2", "poboxox42", corrob_v9.PO_BOX_STREET_NORM_SQL_REGEX) is True
        for non_box in (
            "poboxmedicalctr123",
            "poboxrd123",
            "poboxrte12",
            "poblanosrte1",
            "poboxih35",
            "poboxrr12",
            "poboxhl123",
            "poboxlk123",
        ):
            assert await conn.fetchval("SELECT $1 ~ $2", non_box, corrob_v9.PO_BOX_STREET_NORM_SQL_REGEX) is False
        for l1, l2, expected_bk in (
            ("100 I #35", None, "100|I_35|75001"),
            ("100 RM", "#620", "100|RM_620|75001"),
            ("100 RM", "#2222", "100|RM_2222|75001"),
            ("100 Ranch To Market", "#620", "100|RM_620|75001"),
            ("100 US", "#27/US_441", "100|US_27_441|75001"),
            ("100 US", "#27/US_442", "100|US_27_442|75001"),
        ):
            joins_list: list[str] = []
            bk_expr = corr_scoring.building_key_sql(
                "v.l1", "v.z", "NULL::text", second_line_expr="v.l2", lateral_joins=joins_list
            )
            bk_value = await conn.fetchval(
                f"SELECT {bk_expr} FROM (VALUES ($1::text, $2::text, $3::text)) AS v(l1, l2, z) {' '.join(joins_list)}",
                l1,
                l2,
                "75001",
            )
            assert bk_value == expected_bk
    finally:
        await conn.close()


@pytest.mark.asyncio
async def test_alias_revocation_rejects_mismatched_raw_target_unit_postgres():
    """Verify live alias revocation rejects a second witness whose raw target unit diverges in the same ZIP5."""
    conn = await asyncpg.connect(_pg_dsn())
    tr = conn.transaction()
    await tr.start()
    try:
        sch = f"_t_rev_tgt_{uuid4().hex[:8]}"
        _, ak_tgt = await _setup_punctuation_revocation_schema(conn, sch)
        ak_bare = str(canon.address_key_v1("100 Main St 200", "", "Austin", "TX", "78701", "US"))
        run_id = str(uuid4())
        await conn.execute(
            f"DELETE FROM {sch}.address_alias_v1; DELETE FROM {sch}.address_alias_candidate_v1;"
            f"DELETE FROM {sch}.entity_address_unified;"
            f"INSERT INTO {sch}.address_archive_v2 VALUES "
            f"('{ak_bare}'::uuid,'100 Main St 200','','Austin','TX','TX','78701','78701','US');"
            f"INSERT INTO {sch}.address_alias_v1 VALUES "
            f"('{ak_bare}'::uuid,'{ak_tgt}'::uuid,'evidence_gated_address_match_v1','{run_id}'::uuid,'{run_id}'::uuid,NULL);"
            f"INSERT INTO {sch}.address_alias_candidate_v1 VALUES "
            f"('{run_id}'::uuid,'{ak_bare}'::uuid,'{ak_tgt}'::uuid,'candidate_confirmed_bare_unit',2);"
            f"INSERT INTO {sch}.entity_address_unified VALUES "
            f"(1234567893,'{ak_bare}'::uuid,'primary','100 Main St 200','','Austin','TX','78701','US'),"
            f"(1234567893,'{ak_tgt}'::uuid,'primary','100 Main St','Ste 200','Austin','TX','78701','US'),"
            f"(1003000126,'{ak_bare}'::uuid,'primary','100 Main St 200','','Austin','TX','78701','US'),"
            f"(1003000126,'{ak_tgt}'::uuid,'primary','100 Main St','Ste 999','Austin','TX','78701','US');"
        )
        inv_sql = (
            alias_revoke.invalid_evidence_aliases_sql(
                schema=sch, include_single_npi=True, include_unverifiable=True, archive_table="address_archive_v2"
            )
            .replace(":alias_kind", "$1")
            .replace(":max_rows", "$2")
        )
        assert [inv["invalid_reason"] for inv in await conn.fetch(inv_sql, "evidence_gated_address_match_v1", 10)] == [
            "single_npi_witness"
        ]
        await conn.execute(
            f"UPDATE {sch}.entity_address_unified SET second_line = 'Suite 200' "
            f"WHERE npi = 1003000126 AND address_key = '{ak_tgt}'::uuid;"
        )
        assert await conn.fetch(inv_sql, "evidence_gated_address_match_v1", 10) == []
    finally:
        await tr.rollback()
        await conn.close()


@pytest.mark.asyncio
async def test_stale_partial_calibration_guard_and_prior_dates_reclaim_postgres(monkeypatch):
    """Verify partial refresh rejects stale source_stats versions and NPPES reclaims abandoned prior_dates tables."""
    from sqlalchemy.ext.asyncio import create_async_engine

    from process import address_corroboration_phase as corr_phase
    from process import address_corroboration_scoring as corr_scoring

    npi_process = importlib.import_module("process.npi")

    engine = create_async_engine(_pg_dsn().replace("postgresql://", "postgresql+asyncpg://", 1))
    schema = f"_t_grd_{uuid4().hex[:8]}"
    try:
        async with engine.begin() as conn:
            await conn.execute(text(f'CREATE SCHEMA "{schema}"'))
            await conn.execute(
                text(f'CREATE TABLE "{schema}".address_corroboration_source_stats (scoring_version smallint)')
            )
            await conn.execute(text(f'INSERT INTO "{schema}".address_corroboration_source_stats VALUES (8)'))

            async def _scalar(sql, **params_by_name):
                return (await conn.execute(text(sql), params_by_name)).scalar_one()

            stale_cb = SimpleNamespace(database=SimpleNamespace(scalar=_scalar))
            assert await corr_phase._has_stale_source_stats_version(schema, stale_cb) is True
            await conn.execute(
                text(f'INSERT INTO "{schema}".address_corroboration_source_stats VALUES (:ver)'),
                {"ver": corr_scoring.SCORING_VERSION},
            )
            # Mixed stale + current rows must still fail closed.
            assert await corr_phase._has_stale_source_stats_version(schema, stale_cb) is True
            await conn.execute(
                text(f'DELETE FROM "{schema}".address_corroboration_source_stats WHERE scoring_version <> :ver'),
                {"ver": corr_scoring.SCORING_VERSION},
            )
            assert await corr_phase._has_stale_source_stats_version(schema, stale_cb) is False

            await conn.execute(text(f'CREATE TABLE "{schema}".npi_addr_prior_dates_20261217_abcdef012345 (npi bigint)'))
            await conn.execute(text(f'CREATE TABLE "{schema}".npi_addr_prior_dates_backup (npi bigint)'))
            raw_conn = await conn.get_raw_connection()
            driver_conn = raw_conn.driver_connection
            fake_lease = npi_process._NpiImportLease(manager=object(), connection=driver_conn, backend_pid=1)
            monkeypatch.setattr(npi_process, "_assert_npi_import_lease", AsyncMock())
            await npi_process._reclaim_abandoned_prior_dates_snapshots(
                schema, {npi_process._NPI_IMPORT_LEASE_KEY: fake_lease}
            )
            dropped_reg = (
                await conn.execute(text(f"SELECT to_regclass('{schema}.npi_addr_prior_dates_20261217_abcdef012345')"))
            ).scalar_one()
            kept_reg = (
                await conn.execute(text(f"SELECT to_regclass('{schema}.npi_addr_prior_dates_backup')"))
            ).scalar_one()
            assert dropped_reg is None and kept_reg is not None
            await conn.rollback()
    finally:
        await engine.dispose()


def test_expanded_route_hash_canon_bk_and_glued_unit_order_independence():
    """Verify expanded route hash guards, hyphen/underscore building keys, and glued-unit matcher order."""
    from process import address_corroboration_building_key as bk
    from process.ext import address_match as matcher

    canon_cases = [
        ("100 Ranch To Market", "#620", "100rnchtomarket620", ""),
        ("100 Ranch To Market", "#2222", "100rnchtomarket2222", ""),
        ("100 Ranch-to-Market #620", None, "100rnchtomarket620", ""),
        ("100 Ranch-to-Market #2222", None, "100rnchtomarket2222", ""),
        ("100 Farm_to_Market #1960", None, "100farmtomarket1960", ""),
        ("100 Ranch Road #12", None, "100rnchrd12", ""),
        ("100 County Rd #5", None, "100countyrd5", ""),
        ("100 U.S. #75", None, "100us75", ""),
        ("100 US 27/US Hwy #441", None, "100us27ushwy441", ""),
        ("100 US 27/US Hwy #442", None, "100us27ushwy442", ""),
        ("100 Lincoln Hwy #100", None, "100lincolnhwy", "ste100"),
        ("100 Old County Rd #100", None, "100oldcountyrd", "ste100"),
    ]
    for first, second, exp_street, exp_unit in canon_cases:
        assert (canon.street_norm(first, second), canon.unit_norm(first, second)) == (exp_street, exp_unit)
    for first, second, exp_bk in (
        ("100 Ranch-to-Market #620", None, "100|RM_620|75001"),
        ("100 Ranch-to-Market #2222", None, "100|RM_2222|75001"),
        ("100 Ranch-to-Market", "#620", "100|RM_620|75001"),
        ("100 Farm-to-Market #1960", None, "100|FM_1960|75001"),
        ("100 Farm_to_Market #1960", None, "100|FM_1960|75001"),
    ):
        assert bk.normalize_building_key_and_compat(first, "75001", second_line=second)[0] == exp_bk
    src = matcher.AddressRecord(
        npi="1234567893", first_line="100 Main St 010", second_line=None, city="Austin", state="TX", zip_code="78701"
    )

    def _cand(line2: str) -> matcher.AddressRecord:
        base = matcher.AddressRecord(
            npi="1234567893", first_line="100 Main St", second_line=line2, city="Austin", state="TX", zip_code="78701"
        )
        return matcher.AddressRecord(
            npi="1234567893",
            first_line="100 Main St",
            second_line=line2,
            city="Austin",
            state="TX",
            zip_code="78701",
            address_key=matcher._computed_address_key(base),
            is_healthporta_visible=True,
        )

    c_ste, c_glued, c_unit = _cand("Ste 010"), _cand("Ste010"), _cand("Unit 010")
    assert matcher.match_address_candidates(src, [c_ste, c_glued, c_unit]) is None
    assert matcher.match_address_candidates(src, [c_glued, c_ste, c_unit]) is None
    matched = matcher.match_address_candidates(src, [c_glued])
    assert matched is not None and matched.target_address_key == c_glued.address_key


@pytest.mark.asyncio
async def test_expanded_route_hash_and_glued_unit_sql_parity_postgres():
    """Verify PostgreSQL SQL parity for expanded route hash guards, hyphenated building keys, and glued units."""
    from process import address_corroboration_scoring as corr_scoring

    conn = await asyncpg.connect(_pg_dsn())
    try:
        for first, second, exp in (
            ("100 Ranch To Market", "#620", ("100rnchtomarket620", "")),
            ("100 Ranch To Market", "#2222", ("100rnchtomarket2222", "")),
            ("100 Ranch-to-Market #620", None, ("100rnchtomarket620", "")),
            ("100 Farm_to_Market #1960", None, ("100farmtomarket1960", "")),
            ("100 US 27/US Hwy #441", None, ("100us27ushwy441", "")),
            ("100 Lincoln Hwy #100", None, ("100lincolnhwy", "ste100")),
        ):
            canon_row = await conn.fetchrow(
                "SELECT mrf.addr_street_norm_v1($1, $2), mrf.addr_unit_norm_v1($1, $2)", first, second
            )
            assert tuple(canon_row) == exp
        for l1, l2, exp_bk in (
            ("100 Ranch-to-Market #620", None, "100|RM_620|75001"),
            ("100 Ranch-to-Market #2222", None, "100|RM_2222|75001"),
            ("100 Ranch-to-Market", "#620", "100|RM_620|75001"),
            ("100 Farm-to-Market #1960", None, "100|FM_1960|75001"),
            ("100 Farm_to_Market #1960", None, "100|FM_1960|75001"),
        ):
            joins_list: list[str] = []
            bk_expr = corr_scoring.building_key_sql(
                "v.l1", "v.z", "NULL::text", second_line_expr="v.l2", lateral_joins=joins_list
            )
            bk_value = await conn.fetchval(
                f"SELECT {bk_expr} FROM (VALUES ($1::text, $2::text, $3::text)) AS v(l1, l2, z) {' '.join(joins_list)}",
                l1,
                l2,
                "75001",
            )
            assert bk_value == exp_bk
        glued_key = canon.address_key_v1("100 Main St", "Ste010", "Austin", "TX", "78701", "US")
        alias_row = await conn.fetchrow(
            "SELECT match_rule FROM mrf.addr_evidence_alias_match_v1("
            "'100 Main St 010', '', 'Austin', 'TX', '78701', 'US', "
            "'100 Main St', 'Ste010', 'Austin', 'TX', '78701', 'US', $1::uuid)",
            glued_key,
        )
        assert alias_row is not None and alias_row["match_rule"] == "candidate_confirmed_bare_unit"
    finally:
        await conn.close()


@pytest.mark.asyncio
async def test_split_route_matcher_and_display_v2_sql_parity_postgres():
    """Verify SQL parity for split compound routes, route matcher guards, and Display V2."""
    from process import address_corroboration_scoring as corr_scoring

    conn = await asyncpg.connect(_pg_dsn())
    try:
        for src_l1, src_l2, tgt_l1, tgt_l2 in (
            ("100 Ranch-to-Market 620", "", "100 Ranch-to-Market", "Ste620"),
            ("100 Ranch-to-Market #620", "", "100 Ranch-to-Market", "Unit620"),
            ("100 Ranch-to-Market #\u00a0620", "", "100 Ranch-to-Market", "Unit620"),
            ("100 County Rd", "#5", "100 County Rd", "Unit5"),
            ("100 County Rd #", "5", "100 County Rd", "Unit5"),
            ("100 US 27/", "441", "100 US 27", "Ste 441"),
            ("100 US183/", "620", "100 US183", "Ste 620"),
        ):
            tgt_ak = canon.address_key_v1(tgt_l1, tgt_l2, "Austin", "TX", "78701", "US")
            blocked = await conn.fetchrow(
                "SELECT match_rule FROM mrf.addr_evidence_alias_match_v1("
                "$1, $2, 'Austin', 'TX', '78701', 'US', $3, $4, 'Austin', 'TX', '78701', 'US', $5::uuid)",
                src_l1,
                src_l2,
                tgt_l1,
                tgt_l2,
                tgt_ak,
            )
            assert blocked is None
        for l1, l2, exp_disp in (
            ("100 Ranch-to-Market", "#620", "100 Ranch-To-Market, #620, Austin, TX 78701"),
            ("100 US 183/RM #620", None, "100 US 183/RM #620, Austin, TX 78701"),
            ("100 US 183/", "RM #620", "100 US 183/, RM #620, Austin, TX 78701"),
            ("100 US183/", "RM #620", "100 US183/, RM #620, Austin, TX 78701"),
            ("100 US 183", "/RM #620", "100 US 183, /RM #620, Austin, TX 78701"),
            ("100 US 183", "/RM #2222", "100 US 183, /RM #2222, Austin, TX 78701"),
        ):
            rendered = await conn.fetchval(
                "SELECT mrf.addr_formatted_address_v2($1, $2, 'Austin', 'TX', '78701', 'US')", l1, l2
            )
            assert rendered == exp_disp
        for l1, l2, exp_bk in (
            ("100 US 183", "/RM #620", "100|US_183_620|78701"),
            ("100 US 183", "/RM #2222", "100|US_183_2222|78701"),
            ("100 US183/", "RM #620", "100|US_183_620|78701"),
        ):
            joins_list: list[str] = []
            bk_expr = corr_scoring.building_key_sql(
                "v.l1", "v.z", "NULL::text", second_line_expr="v.l2", lateral_joins=joins_list
            )
            bk_value = await conn.fetchval(
                f"SELECT {bk_expr} FROM (VALUES ($1::text, $2::text, $3::text)) AS v(l1, l2, z) {' '.join(joins_list)}",
                l1,
                l2,
                "78701",
            )
            assert bk_value == exp_bk
    finally:
        await conn.close()


def test_split_compound_routes_and_display_v2():
    """Verify split-route canonicalization, building keys, and Display V2 rendering."""
    from process import address_corroboration_building_key as bk
    from process.ext import address_format as af

    assert (canon.street_norm("100 Ranch", "To Market #620"), canon.unit_norm("100 Ranch", "To Market #620")) == (
        "100rnchtomarket620",
        "",
    )
    assert (canon.street_norm("100 US 27/", "US Hwy #441"), canon.unit_norm("100 US 27/", "US Hwy #441")) == (
        "100us27ushwy441",
        "",
    )
    assert (canon.street_norm("100 US 183/RM #620", None), canon.unit_norm("100 US 183/RM #620", None)) == (
        "100us183rm620",
        "",
    )
    assert (
        bk.normalize_building_key_and_compat("100 US 27/US Hwy", "78701", second_line="#441")[0]
        == "100|US_27_441|78701"
    )
    assert (
        bk.normalize_building_key_and_compat("100 US 27/US Hwy", "78701", second_line="#442")[0]
        == "100|US_27_442|78701"
    )
    assert (
        bk.normalize_building_key_and_compat("100 US 27/", "78701", second_line="US Hwy #441")[0]
        == "100|US_27_441|78701"
    )
    assert af.render_formatted_address_v2("100 Ranch-to-Market", "#620", "Austin", "TX", "78701", "US") == (
        "100 Ranch-To-Market, #620, Austin, TX 78701"
    )
    assert af.render_formatted_address_v2("100 US 183/RM #620", None, "Austin", "TX", "78701", "US") == (
        "100 US 183/RM #620, Austin, TX 78701"
    )


def test_route_matcher_guards_block_split_and_nbsp_routes():
    """Verify Matcher V2 rejects route numbers (including NBSP and incomplete slashes) as units."""
    from process.ext import address_match as matcher

    for src_l1, src_l2, tgt_l1, tgt_l2 in (
        ("100 Ranch-to-Market 620", "", "100 Ranch-to-Market", "Ste620"),
        ("100 Ranch-to-Market #620", "", "100 Ranch-to-Market", "Unit620"),
        ("100 Ranch-to-Market #\u00a0620", "", "100 Ranch-to-Market", "Unit620"),
        ("100 County Rd", "#5", "100 County Rd", "Unit5"),
        ("100 County Rd #", "5", "100 County Rd", "Unit5"),
        ("100 US 27/", "441", "100 US 27", "Ste 441"),
        ("100 US183/", "620", "100 US183", "Ste 620"),
    ):
        src_rec = matcher.AddressRecord(
            npi="1234567893", first_line=src_l1, second_line=src_l2, city="Austin", state="TX", zip_code="78701"
        )
        tgt_base = matcher.AddressRecord(
            npi="1234567893", first_line=tgt_l1, second_line=tgt_l2, city="Austin", state="TX", zip_code="78701"
        )
        tgt_rec = matcher.AddressRecord(
            npi="1234567893",
            first_line=tgt_l1,
            second_line=tgt_l2,
            city="Austin",
            state="TX",
            zip_code="78701",
            address_key=matcher._computed_address_key(tgt_base),
            is_healthporta_visible=True,
        )
        assert matcher.match_address_candidates(src_rec, [tgt_rec]) is None


def _load_alembic_module(rel_path: str, module_name: str):
    """Load an Alembic migration file by relative repository path for verification tests."""
    path = Path(__file__).resolve().parents[1] / rel_path
    spec = importlib.util.spec_from_file_location(module_name, path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_compact_route_line2_slash_and_historical_v7_replay_isolation():
    """Verify compact route prefixes, leading line-2 route slashes, and V7 replay SQL isolation."""
    from process import address_corroboration_building_key as bk
    from process.ext import address_format as af

    assert (canon.street_norm("100 US183/", "RM #620"), canon.unit_norm("100 US183/", "RM #620")) == (
        "100us183rm620",
        "",
    )
    assert canon.address_key_v1("100 US183/", "RM #620", "Austin", "TX", "78701", "US") != canon.address_key_v1(
        "100 US183", "Room 620", "Austin", "TX", "78701", "US"
    )
    assert bk.normalize_building_key_and_compat("100 US 183", "78701", second_line="/RM #620") == (
        "100|US_183_620|78701",
        "|||US_183_620|",
    )
    assert bk.normalize_building_key_and_compat("100 US 183", "78701", second_line="/RM #2222") == (
        "100|US_183_2222|78701",
        "|||US_183_2222|",
    )
    assert af.render_formatted_address_v2("100 US183/", "RM #620", "Austin", "TX", "78701", "US") == (
        "100 US183/, RM #620, Austin, TX 78701"
    )
    assert af.render_formatted_address_v2("100 US 183", "/RM #620", "Austin", "TX", "78701", "US") == (
        "100 US 183, /RM #620, Austin, TX 78701"
    )
    assert af.render_formatted_address_v2("100 US 183", "/RM #2222", "Austin", "TX", "78701", "US") == (
        "100 US 183, /RM #2222, Austin, TX 78701"
    )
    foundation = _load_alembic_module(
        "alembic/versions/20260611100000_address_canonical_foundation.py",
        "_test_foundation_v7_vs_v8_mod",
    )
    v7_sql = foundation._create_functions_sql("mrf", ruleset_version=7)
    v8_sql = foundation._create_functions_sql("mrf", ruleset_version=8)
    v9_sql = foundation._create_functions_sql("mrf", ruleset_version=9)
    assert v7_sql != v8_sql and v8_sql != v9_sql
    repo_root = Path(__file__).resolve().parents[1]
    assert "ruleset_version=7" in (
        repo_root / "alembic/versions/20261213020000_replay_address_canon_v7_and_evidence_alias_rules.py"
    ).read_text(encoding="utf-8")
    assert "ruleset_version=7" in (
        repo_root / "alembic/versions/20261215120000_replay_address_canon_v7_compound_units.py"
    ).read_text(encoding="utf-8")


_HISTORICAL_V7_REPLAY_CASES = (
    ("100 Main St", "Floor 3", "100mainst", "fl3", "v2|100mainst|fl3||TX|78701|US|street"),
    ("100 Main St", "3rd Fl", "100mainst", "fl3", "v2|100mainst|fl3||TX|78701|US|street"),
    ("100 Main St", "Office 200", "100mainst", "ofc200", "v2|100mainst|ofc200||TX|78701|US|street"),
    ("100 Main St", "Office 200 A", "100mainstoffice200a", "", "v2|100mainstoffice200a|||TX|78701|US|street"),
    ("100 Main St", "Office 200A", "100mainst", "ofc200a", "v2|100mainst|ofc200a||TX|78701|US|street"),
    ("100 Main St", "#/620", "100mainst620", "", "v2|100mainst620|||TX|78701|US|street"),
    ("100 Main St", "#620", "100mainst", "ste620", "v2|100mainst|ste620||TX|78701|US|street"),
    (
        "100 Main St",
        "Pharmacy 2 Floors",
        "100mainstpharmacy2floors",
        "",
        "v2|100mainstpharmacy2floors|||TX|78701|US|street",
    ),
    ("100 Main St", "East Wing", "100mainst", "", "v2|100mainst|||TX|78701|US|street"),
    ("100 Main St", "East Wing Ste 100", "100mainst", "ste100", "v2|100mainst|ste100||TX|78701|US|street"),
    ("100 Main St", "9th & 12th Floor", "100mainst9", "fl12", "v2|100mainst9|fl12||TX|78701|US|street"),
    ("100 Main St", "PMB 123", "100mainst", "", "v2|100mainst|||TX|78701|US|street"),
    (
        "100 Main St Bldg A Fl 2 Dept 3 Rm 4 Ste 5 Apt 6",
        "",
        "100mainstbldga",
        "fl2apt6dept3rm4ste5",
        "v2|100mainstbldga|fl2apt6dept3rm4ste5||TX|78701|US|street",
    ),
)


@pytest.mark.asyncio
async def test_historical_v7_replay_preserves_floor_and_office_postgres():
    """Verify V7 canonical SQL preserves Floor/Office while V8 strips Floor and maps Office to Suite."""
    conn = await asyncpg.connect(_pg_dsn())
    foundation = _load_alembic_module(
        "alembic/versions/20260611100000_address_canonical_foundation.py",
        "_test_foundation_v7_pg_mod",
    )
    temp_schema = f"v7_hist_{uuid4().hex[:8]}"
    try:
        await conn.execute(f'CREATE SCHEMA "{temp_schema}"')
        await conn.execute(foundation._create_functions_sql(temp_schema, ruleset_version=7))

        async def _v7_id(l1: str, l2: str) -> tuple[str, str, str]:
            row = await conn.fetchrow(
                f'SELECT "{temp_schema}".addr_street_norm_v1($1, $2) AS st, '
                f'"{temp_schema}".addr_unit_norm_v1($1, $2) AS u, '
                f'"{temp_schema}".addr_identity_key_v1($1, $2, $3, $4, $5, $6) AS ik',
                l1,
                l2,
                "Austin",
                "TX",
                "78701",
                "US",
            )
            return row["st"], row["u"], row["ik"]

        for line1, line2, exp_street, exp_unit, exp_ik in _HISTORICAL_V7_REPLAY_CASES:
            assert await _v7_id(line1, line2) == (exp_street, exp_unit, exp_ik)
        await conn.execute(foundation._create_functions_sql(temp_schema, ruleset_version=8))
        assert await conn.fetchval(f'SELECT "{temp_schema}".addr_unit_norm_v1($1, $2)', "100 Main St", "Floor 3") == ""
        assert (
            await conn.fetchval(f'SELECT "{temp_schema}".addr_unit_norm_v1($1, $2)', "100 Main St", "Office 200")
            == "ste200"
        )
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{temp_schema}" CASCADE')
        await conn.close()


@pytest.mark.asyncio
async def test_v7_replay_display_mixed_case_schema_postgres():
    """Verify 20261213020000 quotes schema names for to_regprocedure and refreshes both display renderers."""
    from sqlalchemy.ext.asyncio import create_async_engine

    dsn = _pg_dsn()
    async_url = (
        dsn if dsn.startswith("postgresql+asyncpg://") else dsn.replace("postgresql://", "postgresql+asyncpg://", 1)
    )
    engine = create_async_engine(async_url)
    mixed_schema = f"AddressData_{uuid4().hex[:6]}"
    v7_replay = _load_alembic_module(
        "alembic/versions/20261213020000_replay_address_canon_v7_and_evidence_alias_rules.py",
        "_test_v7_replay_mixed_mod",
    )
    foundation = _load_alembic_module(
        "alembic/versions/20260611100000_address_canonical_foundation.py",
        "_test_foundation_mixed_mod",
    )
    display_v2 = _load_alembic_module(
        "alembic/versions/20260815010000_address_formatted_display_v2.py",
        "_test_display_mixed_mod",
    )

    def _run_sync(sync_conn) -> None:
        try:
            sync_conn.exec_driver_sql(f'CREATE SCHEMA "{mixed_schema}"')
            foundation._exec_sql_batch(sync_conn, foundation._create_functions_sql(mixed_schema, ruleset_version=9))
            sync_conn.exec_driver_sql(
                display_v2._humanize_component_function_sql(
                    mixed_schema, compound_units=True, subpremise_cleanup=True, ruleset_version=9
                )
            )
            sync_conn.exec_driver_sql(
                display_v2._formatted_address_function_sql(
                    mixed_schema, compound_units=True, subpremise_cleanup=True, ruleset_version=9
                )
            )
            assert not v7_replay._is_v7_display_current(sync_conn, foundation, mixed_schema)
            sync_conn.exec_driver_sql(
                display_v2._humanize_component_function_sql(
                    mixed_schema, compound_units=False, subpremise_cleanup=False, ruleset_version=7
                )
            )
            assert not v7_replay._is_v7_display_current(sync_conn, foundation, mixed_schema)
            v7_replay._refresh_v7_display_functions(sync_conn, display_v2, mixed_schema)
            assert v7_replay._is_v7_display_current(sync_conn, foundation, mixed_schema)
            rendered = sync_conn.exec_driver_sql(
                f'SELECT "{mixed_schema}".addr_formatted_address_v2('
                "'100 Main St', 'Floor 3', 'Austin', 'TX', '78701-1234', 'US')"
            ).scalar()
            assert rendered == "100 Main Street, Floor 3, Austin, TX 78701-1234"
        finally:
            sync_conn.exec_driver_sql(f'DROP SCHEMA IF EXISTS "{mixed_schema}" CASCADE')

    try:
        async with engine.begin() as conn:
            await conn.run_sync(_run_sync)
    finally:
        await engine.dispose()


def test_interstate_and_slash_spaced_unit_and_nbsp_building_key_guards():
    """Verify Interstate I-35/ and U S/ guards, E 1700 S/ non-route, 2-token slash unit rejection, and NBSP parity."""
    from process.address_corroboration_building_key import normalize_building_key_and_compat
    from process.ext import address_canon as ac
    from process.ext import address_format as af
    from process.ext.address_match import AddressRecord, compare_address_pair

    assert ac.unit_norm("100 I-35/", "RM #620") == ""
    assert ac.unit_norm("100 U S 27/", "RM #620") == ""
    assert ac.unit_norm("100 E 1700 S/", "RM #620") == ac.unit_norm("100 E 1700 South/", "RM #620") == "rm620"
    assert af.render_formatted_address_v2("100 I-35/", "RM #620", "Austin", "TX", "78701", "US") == (
        "100 I-35/, RM #620, Austin, TX 78701"
    )

    def _rec(first_line: str, second_line: str) -> AddressRecord:
        return AddressRecord(
            npi="1234567893",
            first_line=first_line,
            second_line=second_line,
            city="Austin",
            state="TX",
            zip_code="78701",
            country="US",
            address_key=str(ac.address_key_v1(first_line, second_line, "Austin", "TX", "78701", "US")),
            is_healthporta_visible=True,
        )

    assert compare_address_pair(_rec("100 I-35/", "620"), _rec("100 I-35/", "Ste 620")) is None
    assert compare_address_pair(_rec("100 U S 27/", "620"), _rec("100 U S 27/", "Ste 620")) is None
    for bad_second in ("/620 A", "&620 A", "/620-A", ",620 A"):
        assert compare_address_pair(_rec("100 US 183", bad_second), _rec("100 US 183", "Ste 620A")) is None
    pos_match = compare_address_pair(_rec("100 Main St", "620 A"), _rec("100 Main St", "Ste 620A"))
    assert pos_match is not None and pos_match.rule == "candidate_confirmed_spaced_unit"
    assert normalize_building_key_and_compat("100 US 183", "78701", second_line="\u00a0/RM #620") == (
        normalize_building_key_and_compat("100 US 183", "78701", second_line="/RM #620")
    )
    repo_root = Path(__file__).resolve().parents[1]
    v7_replay_src = (
        repo_root / "alembic/versions/20261213020000_replay_address_canon_v7_and_evidence_alias_rules.py"
    ).read_text(encoding="utf-8")
    assert "_formatted_address_function_sql" in v7_replay_src
