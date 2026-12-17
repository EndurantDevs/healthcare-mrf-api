# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit and anti-false-merge tests for V7 canonical address rules."""

from __future__ import annotations

import pytest

from process import network_fhir_typed_contract
from process.ext import address_canon as canon


def _id_key(
    line1: str, line2: str = "", city: str = "Austin", state: str = "TX", zip_code: str = "78701"
) -> str | None:
    return canon.identity_key_v1(line1, line2, city, state, zip_code, "US")


def _prem_key(
    line1: str, line2: str = "", city: str = "Austin", state: str = "TX", zip_code: str = "78701"
) -> str | None:
    return canon.premise_identity_key_v1(line1, line2, city, state, zip_code, "US")


@pytest.mark.parametrize(
    ("left", "right"),
    [
        # PO Box variants and hash sign normalization
        (("PO Box #10200", ""), ("PO Box 10200", "")),
        (("P.O. Box #10200", ""), ("Post Office Box 10200", "")),
        (("P.O.B. 10200", ""), ("PO Box 10200", "")),
        (("POB 10200", ""), ("PO Box 10200", "")),
        # Compound multi-unit extraction and canonical outer->inner ordering
        (("200 NE Pine St Fl 4", "Bldg 2"), ("200 NE Pine St Bldg 2 Flr 4", "")),
        (("100 Main St Ste 200 Bldg A", ""), ("100 Main St", "Bldg A, Ste 200")),
        (("100 Main St 3rd Fl Ste A", ""), ("100 Main St", "Fl 3 Ste A")),
        (("100 Main St 4th Floor Bldg C", ""), ("100 Main St Bldg C 4th Fl", "")),
        # Unit punctuation, No/Num/Number, glued hash, leading zeros, directional unit suffixes
        (("300 N Cedar Rd Suite: 141A", ""), ("300 N Cedar Rd", "Ste 141A")),
        (("100 Main St Ste-C", ""), ("100 Main St", "Ste C")),
        (("100 Main St (Suite 105)", ""), ("100 Main St", "Ste 105")),
        (("100 Main St", "Suite No. 700"), ("100 Main St", "Ste 700")),
        (("100 Main St", "Suite Number 700"), ("100 Main St", "Ste 700")),
        (("100 Main St", "Ste 0200"), ("100 Main St", "Ste 200")),
        (("100 Main St", "Ste D 310"), ("100 Main St", "Ste D310")),
        (("100 Main St", "Apt 14 K"), ("100 Main St", "Apt 14K")),
        (("100 Main St", "Suite East"), ("100 Main St", "Ste E")),
        (("100 Main St", "Suite 300 West"), ("100 Main St", "Ste 300W")),
        (("100 Main St", "Suite North"), ("100 Main St", "Ste N")),
        (("100 Main St", "Ste 331&332"), ("100 Main St", "Ste 331-332")),
        (("100 Main St", "Ste A/B"), ("100 Main St", "Ste A-B")),
        (("100 Main St#41", ""), ("100 Main St", "#41")),
        (("100 Main St", "Ground Floor"), ("100 Main St", "Fl G")),
        (("100 Main St", "Gnd Flr"), ("100 Main St", "Fl G")),
        # PMB preserved on line 1 and line 2 under V9 (normalized with or without #)
        (("100 Main St PMB 204", ""), ("100 Main St", "PMB #204")),
        (("100 Main St Ste 110 PMB 204", ""), ("100 Main St", "Ste 110 PMB 204")),
        # Latin-1 diacritics, Unicode dashes/quotes, route alias RT
        (("500 N La Cañada Dr", ""), ("500 N La Canada Dr", "")),
        (("100 Main St – Ste 200", ""), ("100 Main St - Ste 200", "")),
        (("400 Rt 100", "Ste 105"), ("400 Route 100", "Ste 105")),
        # Compound spelled ordinals, mile roads, glued direction+ordinal
        (("100 Twenty Second Ave", ""), ("100 22nd Ave", "")),
        (("100 Twenty One Mile Rd", ""), ("100 21 Mile Rd", "")),
        (("100 NW12TH AVE", ""), ("100 NW 12th Ave", "")),
        # Duplicate line1==line2 and repeated trailing directional
        (("100 Main St", "100 Main St"), ("100 Main St", "")),
        (("100 Main St North", "North"), ("100 Main St North", "")),
        # Word-boundary guard preventing false prefix split of business names
        (("100 Oak Rd", "PHARMACY"), ("100 Oak Rd", "")),
        (("100 Main St", "FLOYD CLINIC"), ("100 Main St", "")),
        (("100 Main St", "STERLING HEALTH"), ("100 Main St", "")),
        (("100 Main St", "PHILLIPS MEDICAL"), ("100 Main St", "")),
        (("100 Main St", "FLATBUSH CLINIC"), ("100 Main St", "")),
    ],
)
def test_canon_v7_unifies_equivalent_identities(left, right):
    assert _id_key(*left) == _id_key(*right)


@pytest.mark.parametrize(
    ("left", "right"),
    [
        # Leading-zero municipal grid house numbers remain distinct
        (("0100 SW Maple St", ""), ("100 SW Maple St", "")),
        # Rural route / HC / PSC boxes on line 1 must never be stripped
        (("RR 2 Box 100", ""), ("RR 2 Box 101", "")),
        (("HC 1 Box 100", ""), ("HC 1 Box 200", "")),
        (("PSC 2 Box 100", ""), ("PSC 2 Box 200", "")),
        # Farm To Market Road and Country Rd route numbers must not become inline premise units
        (("1200 Farm To Market Road 500", ""), ("1200 Farm To Market Road 600", "")),
        (("300 Country Rd 12a", ""), ("300 Country Rd 14a", "")),
        # Street names starting with unit prefixes must never split
        (("100 Florecita Way", ""), ("100 Florissant Way", "")),
        (("100 Flatbush Ave", ""), ("100 Main Ave", "")),
        (("100 Phillips Blvd", ""), ("100 Main Blvd", "")),
        # 4+ digit postal code after FL must not parse as a floor
        (("100 Main St", "FL 33101"), ("100 Main St", "FL 33102")),
        # Punctuated PO Box absorbs box number into premise key
        (("P.O. Box. #10200", ""), ("P.O. Box. #10201", "")),
    ],
)
def test_canon_v7_preserves_distinct_premises(left, right):
    assert _prem_key(*left) != _prem_key(*right)
    assert _id_key(*left) != _id_key(*right)


def test_canon_v7_review_edge_cases():
    assert canon.unit_norm("P.O. Box. #10200", "") == ""
    assert canon.street_norm("P.O. Box. #10200", "") == "pobox10200"
    assert canon.unit_norm("123 Main St #10200", "") == "ste10200"
    assert _prem_key("123 Main St 14D") == _prem_key("123 Main St", "Suite 14D")
    assert canon.street_norm("123 3D St", "") == "1233st"
    assert canon.unit_norm("123 Main St", "Suite 2 NE") == "ste2ne"
    assert canon.unit_norm("123 Main St", "Suite 2 Northeast") == "ste2ne"
    assert canon.unit_norm("123 Main St", "Ste2 NE") == "ste2ne"
    assert canon.unit_norm("123 Main St", "Floor 1000th") == ""
    assert canon.unit_norm("123 Main St", "Floor 0002nd") == ""
    assert canon.street_norm("123 Main St", "Floor 0002nd") == "123mainst"
    assert _prem_key("100 W 0th S 42") != _prem_key("100 W 0th S", "Ste 42")
    assert _prem_key("100 W 1st S 42") == _prem_key("100 W 1st S", "Ste 42")
    assert canon.unit_norm("123 Main St", "Clinic Apt No #5") == "apt5"
    assert canon.unit_norm("123 Main St", "Apt No #5") == "apt5"
    assert canon.unit_norm("123 Main St", "#5") == "ste5"
    assert canon.street_norm("123 \u212aing St", "") == "123ingst"


def test_canon_v8_strips_floor_and_penthouse_subpremises_on_street_addresses():
    assert canon.unit_norm("100 Main St", "Ground Floor") == ""
    assert canon.unit_norm("100 Main St", "1st Floor") == ""
    assert canon.unit_norm("100 Main St", "PH A") == ""
    assert canon.street_norm("100 Main St", "Ground Floor") == "100mainst"
    assert canon.street_norm("100 Main St", "1st Floor") == "100mainst"
    assert canon.street_norm("100 Main St", "PH A") == "100mainst"
    assert _id_key("100 Main St", "Ground Floor") == _id_key("100 Main St", "")
    assert _id_key("100 Main St", "1st Floor") == _id_key("100 Main St", "")
    assert _id_key("100 Main St", "PH A") == _id_key("100 Main St", "")


def test_canon_v7_numeric_grid_and_named_turnpike_inline_premise_units():
    assert _prem_key("2500 W 3000 S 200") == _prem_key("2500 W 3000 S", "Ste 200")
    assert _prem_key("100 Example Tpke 300") == _prem_key("100 Example Tpke", "Ste 300")
    assert _prem_key("100 Example Byp 205") == _prem_key("100 Example Byp", "Ste 205")


def test_canon_v7_city_norm_folds_diacritics():
    assert canon.city_norm("Cañon City") == "canoncity"
    assert canon.city_norm("San José") == "sanjose"


def test_network_capture_contract_recaptures_all_sources_under_v9():
    assert canon.CURRENT_ADDRESS_CANON_RULESET_VERSION == 9
    assert network_fhir_typed_contract.KEPT_ADDRESS_RULESET_SOURCE_IDS == frozenset()


@pytest.mark.parametrize(
    ("left_unit", "right_unit", "expected_unit"),
    [
        # Compound range/multi-unit separator equivalences (&, /, -)
        ("Ste 1 & 2", "Ste 1-2", "ste1-2"),
        ("Ste 1/2", "Ste 01 & 02", "ste1-2"),
        ("Ste 10/12", "Ste 10-12", "ste10-12"),
        ("Ste 10 & 12", "Ste 10& 12", "ste10-12"),
        ("Ste 10 &12", "Ste 10-12", "ste10-12"),
        ("Ste 331&332", "Ste 331-332", "ste331-332"),
        ("Ste 331/332", "Ste 331-332", "ste331-332"),
        ("Ste A & B", "Ste A-B", "stea-b"),
        ("Ste A/B", "Ste A-B", "stea-b"),
        ("Ste 1A-2B", "Ste 1A & 2B", "ste1a-2b"),
        ("Ste 1-A & 2-B", "Ste 1A/2B", "ste1a-2b"),
        ("Ste 10-12 North", "Ste 10/12 N", "ste10-12n"),
        ("Ste 10 & 12 N", "Ste 10-12 North", "ste10-12n"),
        # Single-unit opposite-class hyphen / space equivalences remain unified
        ("Ste 1-A", "Ste 1A", "ste1a"),
        ("Ste 1 A", "Ste 1A", "ste1a"),
        ("Ste A-1", "Ste A1", "stea1"),
        ("Ste A 1", "Ste A1", "stea1"),
        ("Ste B-200", "Ste B200", "steb200"),
        ("Ste B 200", "Ste B200", "steb200"),
        ("Ste 200-AB", "Ste 200AB", "ste200ab"),
        ("Ste AB-012", "Ste AB12", "steab12"),
        ("Ste 100-North", "Ste 100N", "ste100n"),
        ("Ste 0100-A", "Ste 100A", "ste100a"),
    ],
)
def test_canon_v7_compound_unit_positive_equivalences(left_unit, right_unit, expected_unit):
    """Equivalent compound separators and single-unit letter-digit hyphens unify canonically."""
    assert canon.unit_norm("100 Main St", left_unit) == expected_unit
    assert canon.unit_norm("100 Main St", right_unit) == expected_unit
    assert _id_key("100 Main St", left_unit) == _id_key("100 Main St", right_unit)


@pytest.mark.parametrize(
    ("left_unit", "right_unit"),
    [
        # Separated compound ranges must never merge with concatenated single units
        ("Ste 1 & 2", "Ste 12"),
        ("Ste 1/2", "Ste 12"),
        ("Ste 1-2", "Ste 12"),
        ("Ste 10/12", "Ste 1012"),
        ("Ste 10-12", "Ste 1012"),
        ("Ste 10 & 12", "Ste 1012"),
        ("Ste A & B", "Ste AB"),
        ("Ste A/B", "Ste AB"),
        ("Ste A-B", "Ste AB"),
        ("Ste 1A-2B", "Ste 1A2B"),
        ("Ste 100A-100B", "Ste 100A100B"),
        ("Ste 10-12 North", "Ste 1012 North"),
        ("Ste 0-100", "Ste 100"),
        ("Ste 2-8/2-9", "Ste 2829"),
        # Space-separated digits must never concatenate into one unit number
        ("Ste 1 2", "Ste 12"),
        ("Fl 1 2", "Fl 12"),
        ("Bldg 3 4", "Bldg 34"),
        ("Apt 3 5", "Apt 35"),
        ("Medical Plaza Bldg 3 4", "Medical Plaza Bldg 34"),
    ],
)
def test_canon_v7_compound_unit_negative_non_merges(left_unit, right_unit):
    """Compound units and space-separated digits never false-merge with concatenated unit numbers."""
    assert _id_key("100 Main St", left_unit) != _id_key("100 Main St", right_unit)


COMPOUND_UNIT_PARITY_CASES = (
    ("100 Main St", "Ste 1 & 2"),
    ("100 Main St", "Ste 1/2"),
    ("100 Main St", "Ste 1-2"),
    ("100 Main St", "Ste 01 & 02"),
    ("100 Main St", "Ste 12"),
    ("100 Main St", "Ste 10/12"),
    ("100 Main St", "Ste 10-12"),
    ("100 Main St", "Ste 10& 12"),
    ("100 Main St", "Ste 1012"),
    ("100 Main St", "Ste A & B"),
    ("100 Main St", "Ste A/B"),
    ("100 Main St", "Ste A-B"),
    ("100 Main St", "Ste AB"),
    ("100 Main St", "Ste 1A-2B"),
    ("100 Main St", "Ste 1-A & 2-B"),
    ("100 Main St", "Ste 1A2B"),
    ("100 Main St", "Ste 10-12 North"),
    ("100 Main St", "Ste 10/12 N"),
    ("100 Main St", "Ste 10 & 12 N"),
    ("100 Main St", "Ste 1012 North"),
    ("100 Main St", "Ste 1-A"),
    ("100 Main St", "Ste 1A"),
    ("100 Main St", "Ste 1 A"),
    ("100 Main St", "Ste B-200"),
    ("100 Main St", "Ste B200"),
    ("100 Main St", "Ste B 200"),
    ("100 Main St", "Ste 200-AB"),
    ("100 Main St", "Ste 100-North"),
    ("100 Main St", "Rm 14-106"),
    ("100 Main St", "Rm 14106"),
    ("100 Main St", "Ste 2-8/2-9"),
    ("100 Main St", "Ste 1 2"),
    ("100 Main St", "Fl 1 2"),
    ("100 Main St", "Fl 12"),
    ("100 Main St", "Fl 1 & 2"),
    ("100 Main St", "Fl 1/2"),
    ("100 Main St", "Fl 1-2"),
    ("100 Main St", "Fl 10 & 20"),
    ("100 Main St", "Bldg 3 4"),
    ("100 Main St", "Bldg 34"),
    ("100 Main St", "Apt 3 5"),
    ("100 Main St", "Apt 35"),
    ("100 Main St Ste 1 & 2", ""),
    ("100 Main St Ste 10/12", ""),
    ("100 Main St", "Medical Plaza Ste 1 & 2"),
)


@pytest.mark.asyncio
async def test_canon_v7_compound_units_python_sql_parity_in_postgres(monkeypatch):
    """PostgreSQL canonical functions match Python byte-for-byte on compound-unit positive and negative cases."""
    from tests.provider_directory_profile_delta_test_support import _delta_database
    from tests.test_provider_directory_practitioner_address_overlay_db import _install_canonical_functions

    async with _delta_database(monkeypatch) as (database, schema):
        await _install_canonical_functions(database, schema)
        for line1, line2 in COMPOUND_UNIT_PARITY_CASES:
            sql_entry = await database.first(
                f"SELECT {schema}.addr_unit_norm_v1(:l1, :l2), "
                f"{schema}.addr_identity_key_v1(:l1, :l2, 'Austin', 'TX', '78701', 'US')",
                l1=line1,
                l2=line2,
            )
            assert sql_entry is not None
            assert sql_entry[0] == canon.unit_norm(line1, line2), f"unit_norm mismatch for {(line1, line2)}"
            assert sql_entry[1] == _id_key(line1, line2), f"identity_key mismatch for {(line1, line2)}"


@pytest.mark.asyncio
async def test_replay_compound_units_migration_verifies_sql_functions_in_postgres(monkeypatch):
    """Replay migration upgrades canonical SQL functions and passes its post-replay check."""
    import importlib.util
    from pathlib import Path

    from alembic import op
    from tests.provider_directory_profile_delta_test_support import _delta_database

    migration_path = (
        Path(__file__).resolve().parents[1]
        / "alembic"
        / "versions"
        / "20261215120000_replay_address_canon_v7_compound_units.py"
    )
    spec = importlib.util.spec_from_file_location("_test_replay_v7_compound_units", migration_path)
    assert spec is not None and spec.loader is not None
    migration = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(migration)
    foundation = migration._migration_module(
        "20260611100000_address_canonical_foundation.py",
        "_test_replay_foundation_v7_compound",
    )
    async with _delta_database(monkeypatch) as (database, schema):
        monkeypatch.setenv("DB_SCHEMA", schema)
        async with database.engine.begin() as conn:

            def _run_upgrade(sync_conn):
                monkeypatch.setattr(op, "get_bind", lambda: sync_conn)
                migration.upgrade()
                assert migration._is_compound_unit_fix_current(sync_conn, foundation, schema) is True

            await conn.run_sync(_run_upgrade)
        assert migration.downgrade() is None


@pytest.mark.parametrize(
    ("left", "right"),
    [
        # Floor, floor list/range, room, wing, mail stop, PMB, positional markers stripped
        (("100 Main St", "Floor 3"), ("100 Main St", "")),
        (("100 Main St, 5th Floor", ""), ("100 Main St", "")),
        (("100 Main St", "9th & 12th Floor"), ("100 Main St", "")),
        (("100 Main St", "6th, 7th and 8th Floors"), ("100 Main St", "")),
        (("100 Main St", "Floors 1 and 2"), ("100 Main St", "")),
        (("100 Main St", "Fl 2-4"), ("100 Main St", "")),
        (("100 Main St, 2nd Floor East Wing Suite 208", ""), ("100 Main St", "Suite 208")),
        (("100 Main St", "5th Flr D Wing"), ("100 Main St", "")),
        (("100 Main St, East Wing", ""), ("100 Main St", "")),
        (("100 Main St, Room 405", ""), ("100 Main St", "Rm 405")),
        (("100 Main St, Dept 12", ""), ("100 Main St", "")),
        (("100 Main St, Lobby", ""), ("100 Main St", "")),
        (("100 Main St, Basement, Suite 10", ""), ("100 Main St", "Suite 10")),
        (("100 Main St, Hangar 4", ""), ("100 Main St", "")),
        (("100 Main St, Hanger 4", ""), ("100 Main St", "")),
        # Valued Office maps to Suite; bare Office is stripped
        (("100 Main St, Office 200", ""), ("100 Main St", "Suite 200")),
        (("100 Main St", "Ofc 200"), ("100 Main St", "Ste 200")),
        (("100 Main St, Office", ""), ("100 Main St", "")),
        # V9 preserves container (Building/Tower/Pavilion) paired with tenant unit in order-independent form
        (("100 Main St, Building A, Suite 200", ""), ("100 Main St", "Building A, Suite 200")),
        (("100 Main St, Building A", "Suite 200"), ("100 Main St", "Suite 200, Building A")),
        (("100 Main St, Suite 200", "Building A"), ("100 Main St, Building A", "Suite 200")),
        (("100 Main St, Tower 1 Apt 1407", ""), ("100 Main St", "Tower 1, Apt 1407")),
        (("100 Main St, Pavilion B, Suite 300", ""), ("100 Main St", "Pavilion B, Suite 300")),
        # Standalone container preserved when unpaired with tenant unit
        (("100 Main St, Building A", "Floor 3"), ("100 Main St", "Building A")),
        # Mail Stop variants stripped; PMB preserved and normalized under V9
        (("100 Main St, Mail Stop 196", ""), ("100 Main St", "")),
        (("100 Main St, Mailstop 2012", ""), ("100 Main St", "")),
        (("100 Main St, MS 4017", ""), ("100 Main St", "")),
        (("100 Main St", "MS 40"), ("100 Main St", "")),
        (("100 Main St, Ste 200 MS 40", ""), ("100 Main St", "Suite 200")),
        (("100 Main St, M/S 123", ""), ("100 Main St", "")),
        (("100 Main St, # MS 8414", ""), ("100 Main St", "")),
        (("100 Main St, PMB # 84", ""), ("100 Main St", "PMB 84")),
        (("100 Main St", "PMB 5"), ("100 Main St PMB #5", "")),
        (("100 Main St, Ste 320 PMB 236", ""), ("100 Main St", "Suite 320, PMB 236")),
        # Full-line MS highway and PO Box + PMB match inline forms
        (("334-A", "MS 15"), ("334-A MS 15", "")),
        (("PO Box 10200", "PMB 5"), ("PO Box 10200 PMB 5", "")),
    ],
)
def test_canon_v8_subpremise_cleanup_unifications(left, right):
    """V8 strips noise subpremises and paired containers while unifying valued Office with Suite."""
    assert _id_key(*left) == _id_key(*right)


@pytest.mark.parametrize(
    ("left", "right"),
    [
        # Standalone containers remain distinct from bare street and from each other
        (("100 Main St", "Building A"), ("100 Main St", "")),
        (("100 Main St", "Building A"), ("100 Main St", "Building B")),
        (("100 Main St", "Tower 1"), ("100 Main St", "")),
        (("100 Main St", "Pavilion B"), ("100 Main St", "")),
        # Mississippi highway 'MS 15' must never be peeled as Mail Stop (inline or line 2)
        (("334-A MS 15 S", ""), ("334-A MS 16 S", "")),
        (("334-A MS 15 S", ""), ("334-A", "")),
        (("334-A", "MS 15"), ("334-A", "MS 16")),
        (("334-A", "MS 15"), ("334-A", "")),
        # PO Box + PMB identifiers must remain distinct (inline or line 2)
        (("PO Box 10200", "PMB 5"), ("PO Box 10200", "PMB 6")),
        (("PO Box 10200", "PMB 5"), ("PO Box 10200", "")),
        # Street nouns containing unit words must never be stripped
        (("100 Red Wing Rd", ""), ("100 Blue Wing Rd", "")),
        (("100 Wing Ave", ""), ("100 Main Ave", "")),
        (("100 East Wing", ""), ("100 West Wing", "")),
        (("100 Ocean Front, Ste 200", ""), ("100 Ocean, Ste 200", "")),
        (("100 Lake Front, Ste 200", ""), ("100 Lake, Ste 200", "")),
        (("100 Office Park Dr", ""), ("100 Park Dr", "")),
        (("100 Post Office Rd", ""), ("100 Post Rd", "")),
        (("100 Stop 11 Rd", ""), ("100 Rd", "")),
        (("100 Front St", ""), ("100 St", "")),
        # Streetless city_zip lockboxes retain their unit identifiers
        (("DEPARTMENT 1234", ""), ("DEPARTMENT 5678", "")),
        # Distinct tenant units remain distinct
        (("100 Main St", "Suite 200"), ("100 Main St", "Suite 201")),
        (("100 Main St", "Office 200"), ("100 Main St", "Office 201")),
    ],
)
def test_canon_v8_preserves_distinct_containers_highways_street_nouns_and_lockboxes(left, right):
    """V8 never over-merges standalone containers, state highways, street nouns, or lockboxes."""
    assert _id_key(*left) != _id_key(*right)


V8_REPLAY_PARITY_CASES = (
    ("100 Main St", "Floor 3", "Austin", "TX", "78701-1234", "US"),
    ("100 Main St", "9th & 12th Floor", "Austin", "TX", "787011234", "US"),
    ("100 Main St, 2nd Floor East Wing Suite 208", None, "Austin", "TX", "78701", "US"),
    ("100 Main St, Building A", "Suite 200", "Austin", "TX", "78701-0001", "US"),
    ("100 Main St, Building A", "Floor 2", "Austin", "TX", "78701", "US"),
    ("100 Main St, Office 200", None, "Austin", "TX", "78701", "US"),
    ("100 Main St, Mail Stop 196", None, "Austin", "TX", "78701", "US"),
    ("100 Main St, M/S 123", None, "Austin", "TX", "78701", "US"),
    ("100 Main St, # MS 8414", None, "Austin", "TX", "78701", "US"),
    ("334-A MS 15 S", None, "Laurel", "MS", "39440", "US"),
    ("334-A", "MS 15", "Laurel", "MS", "39440", "US"),
    ("100 Main St", "MS 15", "Austin", "TX", "78701", "US"),
    ("PO Box 10200", "PMB 5", "Austin", "TX", "78701", "US"),
    ("100 Lake Front, Ste 200", None, "Austin", "TX", "78701", "US"),
    ("100 Main St, PMB # 84", None, "Austin", "TX", "78701", "US"),
    (None, "PMB # 84", "Austin", "TX", "78701", "US"),
    ("PMB # 84, Suite 200", None, "Austin", "TX", "78701", "US"),
    ("DEPARTMENT 1234", "", "Knoxville", "TN", "37995", "US"),
)


def _load_v8_replay_modules():
    """Load the V8 replay, foundation, and V2 display Alembic migration modules."""
    import importlib.util
    from pathlib import Path

    versions = Path(__file__).resolve().parents[1] / "alembic" / "versions"
    migration_path = versions / "20261216120000_replay_address_canon_v8_subpremise_cleanup.py"
    spec = importlib.util.spec_from_file_location("_test_replay_v8_cleanup", migration_path)
    assert spec is not None and spec.loader is not None
    migration = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(migration)
    foundation = migration._migration_module(
        "20260611100000_address_canonical_foundation.py",
        "_test_replay_foundation_v8_cleanup",
    )
    display_v2 = migration._migration_module(
        "20260815010000_address_formatted_display_v2.py",
        "_test_replay_display_v8_cleanup",
    )
    return migration, foundation, display_v2


@pytest.mark.asyncio
async def test_replay_v8_subpremise_cleanup_migration_verifies_sql_functions_in_postgres(monkeypatch):
    """V8 replay migration updates canonical + display SQL functions and verifies parity."""
    from alembic import op
    from process.ext.address_format import render_formatted_address_v2
    from tests.provider_directory_profile_delta_test_support import _delta_database

    migration, foundation, display_v2 = _load_v8_replay_modules()
    async with _delta_database(monkeypatch) as (database, schema):
        monkeypatch.setenv("DB_SCHEMA", schema)
        monkeypatch.setenv("HLTHPRT_DB_SCHEMA", schema)
        async with database.engine.begin() as conn:

            def _run_upgrade(sync_conn):
                monkeypatch.setattr(op, "get_bind", lambda: sync_conn)
                foundation._exec_sql_batch(sync_conn, foundation._create_functions_sql(schema))
                sync_conn.exec_driver_sql(
                    display_v2._humanize_component_function_sql(
                        schema, compound_units=True, subpremise_cleanup=False
                    ).strip()
                )
                assert migration._is_v8_subpremise_cleanup_current(sync_conn, foundation, schema) is False
                sync_conn.exec_driver_sql(
                    display_v2._formatted_address_function_sql(
                        schema, compound_units=True, subpremise_cleanup=False
                    ).strip()
                )
                migration.upgrade()
                assert migration._is_v8_subpremise_cleanup_current(sync_conn, foundation, schema) is True
                v9_migration = migration._migration_module(
                    "20261217120000_replay_address_canon_v9_and_evidence_match_v2.py",
                    "_test_replay_v9_after_v8_cleanup",
                )
                v9_migration.upgrade()
                assert v9_migration._is_v9_replay_current(sync_conn, foundation, schema) is True

            await conn.run_sync(_run_upgrade)
        for first_line, second_line, city_name, state_name, postal_code, country_code in V8_REPLAY_PARITY_CASES:
            sql_pair = await database.first(
                f"SELECT {schema}.addr_identity_key_v1(:first_line, :second_line, :city_name, :state_name, :postal_code, :country_code), "
                f"{schema}.addr_formatted_address_v2(:first_line, :second_line, :city_name, :state_name, :postal_code, :country_code)",
                first_line=first_line,
                second_line=second_line,
                city_name=city_name,
                state_name=state_name,
                postal_code=postal_code,
                country_code=country_code,
            )
            assert sql_pair is not None
            assert sql_pair[0] == canon.identity_key_v1(
                first_line, second_line, city_name, state_name, postal_code, country_code
            )
            assert sql_pair[1] == render_formatted_address_v2(
                first_line, second_line, city_name, state_name, postal_code, country_code
            )
