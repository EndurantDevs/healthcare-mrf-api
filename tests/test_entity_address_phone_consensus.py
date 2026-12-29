# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit and PostgreSQL execution tests for within-role phone consensus and cross-role reconciliation."""

from __future__ import annotations

import datetime as dt
import importlib
import os
from contextlib import asynccontextmanager
from uuid import uuid4

import asyncpg
import pytest

from process import entity_address_phone_consensus as phone_consensus
from process import entity_address_post_stage_fast as post_stage_fast

entity_address_unified = importlib.import_module("process.entity_address_unified")


@asynccontextmanager
async def _local_pg_schema():
    dsn = (
        os.environ.get("TEST_DATABASE_URL")
        or os.environ.get("HLTHPRT_TEST_DB_URL")
        or "postgresql://localhost:5432/postgres"
    )
    try:
        conn = await asyncpg.connect(dsn, timeout=2.0)
    except Exception:
        pytest.skip("Local PostgreSQL is unavailable for phone consensus SQL verification")
    schema_name = f"tmp_phone_consensus_{uuid4().hex[:12]}"
    await conn.execute(f"CREATE SCHEMA {schema_name}")
    try:
        yield conn, schema_name
    finally:
        await conn.execute(f"DROP SCHEMA IF EXISTS {schema_name} CASCADE")
        await conn.close()


def _ts(day: int) -> dt.datetime:
    return dt.datetime(2026, 12, day, 0, 0, 0)


def _ak(index: int) -> str:
    return f"00000000-0000-4000-8000-{index:012d}"


_RAW_CONTACT_SEED_ENTRIES: list[tuple] = [
    # 2 FHIR payers beat 1 MRF central line with ext; atomic no ext leakage
    (
        "g_multi_fhir",
        "mrf",
        "mrf:1:practice:1",
        "821-414-6194 ext 204",
        "8214146194",
        "204",
        None,
        None,
        None,
        _ts(1),
    ),
    (
        "g_multi_fhir",
        "provider_directory_fhir",
        "provider_directory_fhir:practitioner_role:payer_a:r1:l1",
        "821-496-0108",
        "8214960108",
        None,
        None,
        None,
        None,
        _ts(2),
    ),
    (
        "g_multi_fhir",
        "provider_directory_fhir",
        "provider_directory_fhir:practitioner_role:payer_b:r2:l2",
        "(821) 496-0108",
        "8214960108",
        None,
        None,
        None,
        None,
        _ts(3),
    ),
    # 1 chatty FHIR payer with duplicate roles loses to 2 distinct FHIR payers
    (
        "g_dedupe_payer",
        "provider_directory_fhir",
        "provider_directory_fhir:practitioner_role:chatty:r1:l1",
        "821-414-6194",
        "8214146194",
        None,
        None,
        None,
        None,
        _ts(5),
    ),
    (
        "g_dedupe_payer",
        "provider_directory_fhir",
        "provider_directory_fhir:practitioner_role:chatty:r2:l1",
        "821-414-6194",
        "8214146194",
        None,
        None,
        None,
        None,
        _ts(5),
    ),
    (
        "g_dedupe_payer",
        "provider_directory_fhir",
        "provider_directory_fhir:practitioner_role:chatty:r3:l1",
        "821-414-6194",
        "8214146194",
        None,
        None,
        None,
        None,
        _ts(5),
    ),
    (
        "g_dedupe_payer",
        "provider_directory_fhir",
        "provider_directory_fhir:practitioner_role:payer_a:r1:l1",
        "821-496-0108",
        "8214960108",
        None,
        None,
        None,
        None,
        _ts(2),
    ),
    (
        "g_dedupe_payer",
        "provider_directory_fhir",
        "provider_directory_fhir:practitioner_role:payer_b:r1:l1",
        "821-496-0108",
        "8214960108",
        None,
        None,
        None,
        None,
        _ts(2),
    ),
    # 1-vs-1 tie between FHIR and MRF -> FHIR wins contact_priority (1 < 6)
    ("g_fhir_vs_mrf", "mrf", "mrf:1:practice:2", "821-414-6194", "8214146194", None, None, None, None, _ts(10)),
    (
        "g_fhir_vs_mrf",
        "provider_directory_fhir",
        "provider_directory_fhir:practitioner_role:payer_a:r1:l1",
        "821-496-0108",
        "8214960108",
        None,
        None,
        None,
        None,
        _ts(1),
    ),
    # cms_npd + fhir cms-npd count as 1 voter, losing to 2 FHIR payers
    ("g_cms_npd_dedupe", "cms_npd", "cms_npd:1:h1", "821-414-6194", "8214146194", None, None, None, None, _ts(5)),
    (
        "g_cms_npd_dedupe",
        "provider_directory_fhir",
        "provider_directory_fhir:cms_typed:cms-npd:r1",
        "821-414-6194",
        "8214146194",
        None,
        None,
        None,
        None,
        _ts(5),
    ),
    (
        "g_cms_npd_dedupe",
        "provider_directory_fhir",
        "provider_directory_fhir:practitioner_role:payer_a:r1:l1",
        "821-496-0108",
        "8214960108",
        None,
        None,
        None,
        None,
        _ts(1),
    ),
    (
        "g_cms_npd_dedupe",
        "provider_directory_fhir",
        "provider_directory_fhir:practitioner_role:payer_b:r1:l1",
        "821-496-0108",
        "8214960108",
        None,
        None,
        None,
        None,
        _ts(1),
    ),
    # Self-contradictory FHIR payer abstains; steady FHIR payer beats MRF
    (
        "g_abstain",
        "provider_directory_fhir",
        "provider_directory_fhir:practitioner_role:flip:r1:l1",
        "821-414-6194",
        "8214146194",
        None,
        None,
        None,
        None,
        _ts(5),
    ),
    (
        "g_abstain",
        "provider_directory_fhir",
        "provider_directory_fhir:practitioner_role:flip:r2:l1",
        "821-496-0108",
        "8214960108",
        None,
        None,
        None,
        None,
        _ts(5),
    ),
    ("g_abstain", "mrf", "mrf:1:practice:3", "821-414-6194", "8214146194", None, None, None, None, _ts(6)),
    (
        "g_abstain",
        "provider_directory_fhir",
        "provider_directory_fhir:practitioner_role:steady:r1:l1",
        "821-496-0108",
        "8214960108",
        None,
        None,
        None,
        None,
        _ts(1),
    ),
    # Unparseable telephone_number beats NULL higher-priority cms_doctors
    ("g_unparseable", "cms_doctors", "cms_doctors:1", None, None, None, None, None, None, _ts(5)),
    ("g_unparseable", "mrf", "mrf:1:practice:4", "CALL-CLINIC", None, None, None, None, None, _ts(1)),
    # All NULL survives cleanly
    ("g_all_null", "cms_doctors", "cms_doctors:2", None, None, None, None, None, None, _ts(5)),
]


_RECONCILE_STAGE_SEED_ENTRIES: list[tuple] = [
    # 1. Digit-shift typo (2149601088 -> 8214960108) repaired
    (
        "p_shift",
        "npi",
        "1001",
        1001,
        "primary",
        _ak(1),
        "214-960-1088",
        "2149601088",
        "99",
        None,
        None,
        None,
        1,
        1,
        0,
        ["nppes"],
    ),
    (
        "d_shift",
        "npi",
        "1001",
        1001,
        "practice",
        _ak(1),
        "821-496-0108",
        "8214960108",
        None,
        None,
        None,
        None,
        128,
        3,
        2,
        ["provider_directory_fhir"],
    ),
    # 2. Same 6-digit PBX DID block preserved
    (
        "p_pbx",
        "npi",
        "1002",
        1002,
        "primary",
        _ak(2),
        "821-496-0109",
        "8214960109",
        None,
        None,
        None,
        None,
        1,
        1,
        0,
        ["nppes"],
    ),
    (
        "d_pbx",
        "npi",
        "1002",
        1002,
        "practice",
        _ak(2),
        "821-496-0108",
        "8214960108",
        None,
        None,
        None,
        None,
        128,
        3,
        3,
        ["provider_directory_fhir"],
    ),
    # 3. Legitimate distinct direct desk phone preserved
    (
        "p_direct",
        "npi",
        "1003",
        1003,
        "primary",
        _ak(3),
        "312-777-4321",
        "3127774321",
        None,
        None,
        None,
        None,
        1,
        1,
        0,
        ["nppes"],
    ),
    (
        "d_direct",
        "npi",
        "1003",
        1003,
        "practice",
        _ak(3),
        "821-496-0108",
        "8214960108",
        None,
        None,
        None,
        None,
        128,
        4,
        4,
        ["provider_directory_fhir"],
    ),
    # 4. Structurally invalid US NANPA repaired
    (
        "p_invalid",
        "npi",
        "1004",
        1004,
        "primary",
        _ak(4),
        "124-960-1088",
        "1249601088",
        None,
        None,
        None,
        None,
        1,
        1,
        0,
        ["nppes"],
    ),
    (
        "d_invalid",
        "npi",
        "1004",
        1004,
        "practice",
        _ak(4),
        "821-496-0108",
        "8214960108",
        None,
        None,
        None,
        None,
        128,
        2,
        1,
        ["provider_directory_fhir"],
    ),
    # 5. Fax-in-phone swap repaired when multi-source donor confirms voice vs fax and target has no distinct fax
    (
        "p_faxswap",
        "npi",
        "1005",
        1005,
        "primary",
        _ak(5),
        "821-496-9999",
        "8214969999",
        None,
        "821-496-9999",
        "8214969999",
        None,
        1,
        1,
        0,
        ["nppes"],
    ),
    (
        "d_faxswap",
        "npi",
        "1005",
        1005,
        "practice",
        _ak(5),
        "821-496-0108",
        "8214960108",
        None,
        "821-496-9999",
        "8214969999",
        None,
        384,
        2,
        2,
        ["cms_npd", "provider_directory_fhir"],
    ),
    # 6. Toll-free donor blocked for non-NULL primary
    (
        "p_tollfree",
        "npi",
        "1006",
        1006,
        "primary",
        _ak(6),
        "124-960-1088",
        "1249601088",
        None,
        None,
        None,
        None,
        1,
        1,
        0,
        ["nppes"],
    ),
    (
        "d_tollfree",
        "npi",
        "1006",
        1006,
        "practice",
        _ak(6),
        "800-496-0108",
        "8004960108",
        None,
        None,
        None,
        None,
        128,
        3,
        2,
        ["provider_directory_fhir"],
    ),
    # 7. MRF-only donor blocked for non-NULL primary
    (
        "p_mrfonly",
        "npi",
        "1007",
        1007,
        "primary",
        _ak(7),
        "214-960-1088",
        "2149601088",
        None,
        None,
        None,
        None,
        1,
        1,
        0,
        ["nppes"],
    ),
    (
        "d_mrfonly",
        "npi",
        "1007",
        1007,
        "practice",
        _ak(7),
        "821-496-0108",
        "8214960108",
        None,
        None,
        None,
        None,
        2,
        1,
        1,
        ["mrf"],
    ),
    # 8. Mail role never touched
    (
        "p_mail",
        "npi",
        "1008",
        1008,
        "mail",
        _ak(8),
        "214-960-1088",
        "2149601088",
        None,
        None,
        None,
        None,
        1,
        1,
        0,
        ["nppes"],
    ),
    (
        "d_mail",
        "npi",
        "1008",
        1008,
        "practice",
        _ak(8),
        "821-496-0108",
        "8214960108",
        None,
        None,
        None,
        None,
        128,
        3,
        2,
        ["provider_directory_fhir"],
    ),
    # 9. Missing primary phone_number with unparseable telephone_number repaired atomically
    (
        "p_missing",
        "npi",
        "1009",
        1009,
        "primary",
        _ak(9),
        "821-496-01",
        None,
        None,
        None,
        None,
        None,
        1,
        1,
        0,
        ["nppes"],
    ),
    (
        "d_missing",
        "npi",
        "1009",
        1009,
        "practice",
        _ak(9),
        "821-496-0108 x12",
        "8214960108",
        "12",
        None,
        None,
        None,
        128,
        2,
        1,
        ["provider_directory_fhir"],
    ),
    # 10. 1-digit substitution / overlay area code (Hamming=1) preserved
    (
        "p_subst",
        "npi",
        "1010",
        1010,
        "primary",
        _ak(10),
        "312-234-5678",
        "3122345678",
        None,
        None,
        None,
        None,
        1,
        1,
        0,
        ["nppes"],
    ),
    (
        "d_subst",
        "npi",
        "1010",
        1010,
        "practice",
        _ak(10),
        "312-834-5678",
        "3128345678",
        None,
        None,
        None,
        None,
        128,
        4,
        4,
        ["provider_directory_fhir"],
    ),
    # 11. 2-digit transposition (Hamming=2) preserved
    (
        "p_transp",
        "npi",
        "1011",
        1011,
        "primary",
        _ak(11),
        "312-436-2200",
        "3124362200",
        None,
        None,
        None,
        None,
        1,
        1,
        0,
        ["nppes"],
    ),
    (
        "d_transp",
        "npi",
        "1011",
        1011,
        "practice",
        _ak(11),
        "312-463-2200",
        "3124632200",
        None,
        None,
        None,
        None,
        128,
        4,
        4,
        ["provider_directory_fhir"],
    ),
    # 12. Fax-swap blocked when primary already has its own distinct fax line
    (
        "p_distinct_fax",
        "npi",
        "1012",
        1012,
        "primary",
        _ak(12),
        "312-710-2001",
        "3127102001",
        None,
        "312-710-2002",
        "3127102002",
        None,
        1,
        1,
        0,
        ["nppes"],
    ),
    (
        "d_distinct_fax",
        "npi",
        "1012",
        1012,
        "practice",
        _ak(12),
        "312-860-3000",
        "3128603000",
        None,
        "312-710-2001",
        "3127102001",
        None,
        128,
        4,
        3,
        ["provider_directory_fhir"],
    ),
    # 13. Fax-swap blocked when donor differs only by area code on identical 7-digit subscriber
    (
        "p_ac_faxswap",
        "npi",
        "1013",
        1013,
        "primary",
        _ak(13),
        "614-234-5678",
        "6142345678",
        None,
        "614-234-5678",
        "6142345678",
        None,
        1,
        1,
        0,
        ["nppes"],
    ),
    (
        "d_ac_faxswap",
        "npi",
        "1013",
        1013,
        "practice",
        _ak(13),
        "641-234-5678",
        "6412345678",
        None,
        "614-234-5678",
        "6142345678",
        None,
        128,
        4,
        4,
        ["provider_directory_fhir"],
    ),
    # 14. Single-source digit-shift donor blocked without multi-source consensus
    (
        "p_single_shift",
        "npi",
        "1014",
        1014,
        "primary",
        _ak(14),
        "214-960-1088",
        "2149601088",
        None,
        None,
        None,
        None,
        1,
        1,
        0,
        ["nppes"],
    ),
    (
        "d_single_shift",
        "npi",
        "1014",
        1014,
        "practice",
        _ak(14),
        "821-496-0108",
        "8214960108",
        None,
        None,
        None,
        None,
        128,
        1,
        0,
        ["provider_directory_fhir"],
    ),
    # 15. Digit-shift blocked when target phone matches target fax exchange
    (
        "p_fax_corrob",
        "npi",
        "1015",
        1015,
        "primary",
        _ak(15),
        "214-960-1088",
        "2149601088",
        None,
        "214-960-9999",
        "2149609999",
        None,
        1,
        1,
        0,
        ["nppes"],
    ),
    (
        "d_fax_corrob",
        "npi",
        "1015",
        1015,
        "practice",
        _ak(15),
        "821-496-0108",
        "8214960108",
        None,
        None,
        None,
        None,
        128,
        4,
        4,
        ["provider_directory_fhir"],
    ),
    # 16. Address has FHIR + CMS NPD (address-level multi-source) but ONLY 1 voter supplied the phone -> BLOCKED
    (
        "p_addr_only",
        "npi",
        "1016",
        1016,
        "primary",
        _ak(16),
        "214-960-1088",
        "2149601088",
        None,
        None,
        None,
        None,
        1,
        1,
        0,
        ["nppes"],
    ),
    (
        "d_addr_only",
        "npi",
        "1016",
        1016,
        "practice",
        _ak(16),
        "821-496-0108",
        "8214960108",
        None,
        None,
        None,
        None,
        384,
        3,
        3,
        ["cms_npd", "mrf", "provider_directory_fhir"],
    ),
    # 17. Digit-shift area-code-only rotation (2342345678 vs 4232345678) -> BLOCKED
    (
        "p_ac_shift",
        "npi",
        "1017",
        1017,
        "primary",
        _ak(17),
        "234-234-5678",
        "2342345678",
        None,
        None,
        None,
        None,
        1,
        1,
        0,
        ["nppes"],
    ),
    (
        "d_ac_shift",
        "npi",
        "1017",
        1017,
        "practice",
        _ak(17),
        "423-234-5678",
        "4232345678",
        None,
        None,
        None,
        None,
        128,
        4,
        4,
        ["provider_directory_fhir"],
    ),
]


_RECONCILE_RAW_VOTER_ENTRIES: list[tuple[str, str, str, str | None]] = [
    ("d_shift", "provider_directory_fhir", "provider_directory_fhir:practitioner_role:p1:r1:l1", "8214960108"),
    ("d_shift", "provider_directory_fhir", "provider_directory_fhir:practitioner_role:p2:r2:l1", "8214960108"),
    ("d_pbx", "provider_directory_fhir", "provider_directory_fhir:practitioner_role:p1:r1:l1", "8214960108"),
    ("d_pbx", "provider_directory_fhir", "provider_directory_fhir:practitioner_role:p2:r2:l1", "8214960108"),
    ("d_direct", "provider_directory_fhir", "provider_directory_fhir:practitioner_role:p1:r1:l1", "8214960108"),
    ("d_direct", "provider_directory_fhir", "provider_directory_fhir:practitioner_role:p2:r2:l1", "8214960108"),
    ("d_invalid", "provider_directory_fhir", "provider_directory_fhir:practitioner_role:p1:r1:l1", "8214960108"),
    ("d_faxswap", "provider_directory_fhir", "provider_directory_fhir:practitioner_role:p1:r1:l1", "8214960108"),
    ("d_faxswap", "cms_npd", "cms_npd:1005:h1", "8214960108"),
    ("d_tollfree", "provider_directory_fhir", "provider_directory_fhir:practitioner_role:p1:r1:l1", "8004960108"),
    ("d_tollfree", "provider_directory_fhir", "provider_directory_fhir:practitioner_role:p2:r2:l1", "8004960108"),
    ("d_mrfonly", "mrf", "mrf:1007:practice:1", "8214960108"),
    ("d_mrfonly", "mrf", "mrf:1007:practice:2", "8214960108"),
    ("d_mail", "provider_directory_fhir", "provider_directory_fhir:practitioner_role:p1:r1:l1", "8214960108"),
    ("d_mail", "provider_directory_fhir", "provider_directory_fhir:practitioner_role:p2:r2:l1", "8214960108"),
    ("d_subst", "provider_directory_fhir", "provider_directory_fhir:practitioner_role:p1:r1:l1", "3122345679"),
    ("d_subst", "provider_directory_fhir", "provider_directory_fhir:practitioner_role:p2:r2:l1", "3122345679"),
    ("d_transp", "provider_directory_fhir", "provider_directory_fhir:practitioner_role:p1:r1:l1", "3124632200"),
    ("d_transp", "provider_directory_fhir", "provider_directory_fhir:practitioner_role:p2:r2:l1", "3124632200"),
    ("d_distinct_fax", "provider_directory_fhir", "provider_directory_fhir:practitioner_role:p1:r1:l1", "3127102000"),
    ("d_distinct_fax", "provider_directory_fhir", "provider_directory_fhir:practitioner_role:p2:r2:l1", "3127102000"),
    ("d_ac_faxswap", "provider_directory_fhir", "provider_directory_fhir:practitioner_role:p1:r1:l1", "3122345678"),
    ("d_ac_faxswap", "provider_directory_fhir", "provider_directory_fhir:practitioner_role:p2:r2:l1", "3122345678"),
    ("d_single_shift", "provider_directory_fhir", "provider_directory_fhir:practitioner_role:p1:r1:l1", "8214960108"),
    ("d_fax_corrob", "provider_directory_fhir", "provider_directory_fhir:practitioner_role:p1:r1:l1", "8214960108"),
    ("d_fax_corrob", "provider_directory_fhir", "provider_directory_fhir:practitioner_role:p2:r2:l1", "8214960108"),
    # d_addr_only: FHIR supplies 8214960108, MRF supplies a DIFFERENT phone, CMS NPD supplies NULL phone -> 1 voter only!
    ("d_addr_only", "provider_directory_fhir", "provider_directory_fhir:practitioner_role:p1:r1:l1", "8214960108"),
    ("d_addr_only", "mrf", "mrf:1016:practice:1", "2149601088"),
    ("d_addr_only", "cms_npd", "cms_npd:1016:h1", None),
    # d_ac_shift: 2 FHIR payers agree on 4232345678, but area-code-only guard blocks overwriting 2342345678
    ("d_ac_shift", "provider_directory_fhir", "provider_directory_fhir:practitioner_role:p1:r1:l1", "4232345678"),
    ("d_ac_shift", "provider_directory_fhir", "provider_directory_fhir:practitioner_role:p2:r2:l1", "4232345678"),
]


def test_phone_consensus_sql_structure_and_inline_evidence_splicing(monkeypatch):
    for split_arrays in (False, True):
        monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_SPLIT_ARRAY_AGGREGATES", "1" if split_arrays else "0")
        for inline_evidence in (False, True):
            sql = entity_address_unified._materialize_from_raw_sql(
                "mrf",
                "entity_address_unified_stage_test",
                "entity_address_unified_raw_test",
                inline_source_evidence=inline_evidence,
            )
            assert "phone_voter_pairs" in sql
            assert "ordered_phone_candidates" in sql
            assert "consistent_votes AS" in sql
            assert "AS consensus_phone ON (aggregated.phone_voter_pairs IS NOT NULL)" in sql
            if inline_evidence:
                assert sql.index("LEFT JOIN evidence e") < sql.index("AS consensus_phone ON")

    direct_sql = entity_address_unified._materialize_sql(
        "mrf",
        "entity_address_unified_stage_test",
        ["SELECT * FROM entity_address_source_test"],
    )
    assert "AS consensus_phone ON (aggregated.phone_voter_pairs IS NOT NULL)" in direct_sql

    fast_sql = post_stage_fast.same_provider_delta_sql(entity_address_unified, "mrf", "stage_test", "delta_test")
    assert "WHEN target_row.phone_number = grouped_fields.phone_number" in fast_sql

    reconcile_sql = phone_consensus.cross_role_phone_reconciliation_sql("mrf", "stage_test", raw_table="raw_test")
    assert "practice_donors AS MATERIALIZED" in reconcile_sql
    assert "donor_phone_votes AS MATERIALIZED" in reconcile_sql
    assert "left(t.phone_number, 6) <> left(d.phone_number, 6)" in reconcile_sql
    with pytest.raises(ValueError):
        phone_consensus.cross_role_phone_reconciliation_sql("mrf; DROP TABLE x", "stage_test")


@pytest.mark.asyncio
async def test_postgres_within_role_phone_consensus_and_atomicity():
    """Verify distinct-voter consensus, CMS NPD unification, abstention, and tuple atomicity on PostgreSQL."""
    async with _local_pg_schema() as (conn, schema_name):
        await conn.execute(
            f"""
            CREATE TABLE {schema_name}.raw_contacts (
                grp text NOT NULL, address_source varchar NOT NULL, source_record_id varchar NOT NULL,
                telephone_number varchar, phone_number varchar(15), phone_extension varchar(16),
                fax_number varchar, fax_number_digits varchar(15), fax_extension varchar(16), updated_at timestamp
            );
            """
        )
        await conn.executemany(
            f"INSERT INTO {schema_name}.raw_contacts VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)",
            _RAW_CONTACT_SEED_ENTRIES,
        )
        contact_cols = phone_consensus.aggregated_contact_columns_sql().rstrip(",")
        query = f"""
            WITH aggregated AS (
                SELECT grp,
{contact_cols}
                  FROM {schema_name}.raw_contacts
                 GROUP BY grp
            )
            SELECT aggregated.grp,
                   {phone_consensus.consensus_phone_select_columns_sql("aggregated")}
              FROM aggregated
              {phone_consensus.consensus_phone_lateral_join_sql("aggregated")}
             ORDER BY aggregated.grp
        """
        by_group = {rec["grp"]: dict(rec) for rec in await conn.fetch(query)}

        assert (by_group["g_multi_fhir"]["phone_number"], by_group["g_multi_fhir"]["phone_extension"]) == (
            "8214960108",
            None,
        )
        assert by_group["g_dedupe_payer"]["phone_number"] == "8214960108"
        assert by_group["g_fhir_vs_mrf"]["phone_number"] == "8214960108"
        assert by_group["g_cms_npd_dedupe"]["phone_number"] == "8214960108"
        assert by_group["g_abstain"]["phone_number"] == "8214960108"
        assert (by_group["g_unparseable"]["telephone_number"], by_group["g_unparseable"]["phone_number"]) == (
            "CALL-CLINIC",
            None,
        )
        assert (by_group["g_all_null"]["telephone_number"], by_group["g_all_null"]["phone_number"]) == (None, None)


_RECONCILE_EXPECTED_BY_LOC: dict[str, tuple[str, str, str | None]] = {
    "p_shift": ("821-496-0108", "8214960108", None),
    "p_pbx": ("821-496-0109", "8214960109", None),
    "p_direct": ("312-777-4321", "3127774321", None),
    "p_invalid": ("821-496-0108", "8214960108", None),
    "p_faxswap": ("821-496-0108", "8214960108", None),
    "p_tollfree": ("124-960-1088", "1249601088", None),
    "p_mrfonly": ("214-960-1088", "2149601088", None),
    "p_mail": ("214-960-1088", "2149601088", None),
    "p_missing": ("821-496-0108 x12", "8214960108", "12"),
    "p_subst": ("312-234-5678", "3122345678", None),
    "p_transp": ("312-436-2200", "3124362200", None),
    "p_distinct_fax": ("312-710-2001", "3127102001", None),
    "p_ac_faxswap": ("614-234-5678", "6142345678", None),
    "p_single_shift": ("214-960-1088", "2149601088", None),
    "p_fax_corrob": ("214-960-1088", "2149601088", None),
    "p_addr_only": ("214-960-1088", "2149601088", None),
    "p_ac_shift": ("234-234-5678", "2342345678", None),
}


@pytest.mark.asyncio
async def test_postgres_cross_role_reconciliation_and_atomic_backfill():
    """Verify cross-role typo/invalid/fax-swap repair and PBX/direct-line preservation on PostgreSQL."""
    async with _local_pg_schema() as (conn, schema_name):
        stage_table = "stage_reconcile"
        raw_table = "raw_reconcile"
        await conn.execute(
            f"""
            CREATE TABLE {schema_name}.{stage_table} (
                location_key varchar(64) PRIMARY KEY, entity_type varchar(64) NOT NULL, entity_id varchar(128) NOT NULL,
                npi bigint, inferred_npi bigint, type varchar(32) NOT NULL, row_origin varchar(32) DEFAULT 'base',
                address_key uuid, country_code varchar(8) DEFAULT 'US',
                telephone_number varchar, phone_number varchar(15), phone_extension varchar(16),
                fax_number varchar, fax_number_digits varchar(15), fax_extension varchar(16),
                lat numeric, long numeric, source_mask bigint DEFAULT 0, source_count int DEFAULT 1,
                distinct_payer_count int DEFAULT 0, address_sources varchar[] DEFAULT ARRAY[]::varchar[],
                updated_at timestamp DEFAULT NOW()
            );
            CREATE TABLE {schema_name}.{raw_table} (
                location_key varchar(64) NOT NULL, address_source varchar NOT NULL,
                source_record_id varchar NOT NULL, phone_number varchar(15)
            );
            """
        )
        await conn.executemany(
            f"""
            INSERT INTO {schema_name}.{stage_table} (
                location_key, entity_type, entity_id, npi, type, address_key,
                telephone_number, phone_number, phone_extension,
                fax_number, fax_number_digits, fax_extension,
                source_mask, source_count, distinct_payer_count, address_sources
            ) VALUES ($1,$2,$3,$4,$5,$6::uuid,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16)
            """,
            _RECONCILE_STAGE_SEED_ENTRIES,
        )
        await conn.executemany(
            f"INSERT INTO {schema_name}.{raw_table} VALUES ($1,$2,$3,$4)",
            _RECONCILE_RAW_VOTER_ENTRIES,
        )
        await conn.execute(
            phone_consensus.cross_role_phone_reconciliation_sql(schema_name, stage_table, raw_table=raw_table)
        )
        await conn.execute(entity_address_unified._backfill_same_provider_address_fields_sql(schema_name, stage_table))

        by_loc = {
            rec["location_key"]: (rec["telephone_number"], rec["phone_number"], rec["phone_extension"])
            for rec in await conn.fetch(
                f"SELECT location_key, telephone_number, phone_number, phone_extension FROM {schema_name}.{stage_table}"
            )
        }
        for loc_key, expected_tuple in _RECONCILE_EXPECTED_BY_LOC.items():
            assert by_loc[loc_key] == expected_tuple, f"{loc_key}: {by_loc[loc_key]} != {expected_tuple}"
