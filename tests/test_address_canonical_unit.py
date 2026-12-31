# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

import asyncio
import importlib
import importlib.util
import inspect
import json
from contextlib import asynccontextmanager
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from db.connection import Database
from db.models import EntityAddressUnified, MRFAddress
from process.ext.address_pub28 import (
    PUB28_DIRECTIONAL_MAP,
    PUB28_STREET_SUFFIX_MAP,
    PUB28_UNIT_DESIGNATOR_MAP,
)

address_canon = importlib.import_module("process.ext.address_canon")
entity_address_unified = importlib.import_module("process.entity_address_unified")
utils = importlib.import_module("process.ext.utils")
FIXTURE_DIR = Path(__file__).resolve().parent / "fixtures"
MIGRATIONS_DIR = Path(__file__).resolve().parents[1] / "alembic" / "versions"


def _golden_cases():
    payload = json.loads((FIXTURE_DIR / "address_canonical_golden.json").read_text())
    return list(payload["explicit_cases"])


def _load_migration(filename: str):
    path = MIGRATIONS_DIR / filename
    spec = importlib.util.spec_from_file_location(path.stem, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _entity_address_unified_private(name: str):
    return getattr(entity_address_unified, name)


def test_suite_variants_share_one_address_key():
    variants = [
        ("123 MAIN STREET", "SUITE 200", "Miami", "FL", "33156-2814", "US"),
        ("123 Main St.", "Ste 200", "Miami", "Florida", "33156", ""),
        ("123 MAIN ST STE 200", "", "MIAMI", "FL", "33156", "USA"),
        ("123 Main St", "#200", "Miami", "FL", "33156", "United States"),
    ]

    identities = {address_canon.identity_key_v1(*variant) for variant in variants}
    keys = {address_canon.address_key_v1(*variant) for variant in variants}

    assert identities == {"v2|123mainst|ste200||FL|33156|US|street"}
    assert len(keys) == 1


def test_address_canonical_current_rekey_migration_uses_single_current_format():
    migration = _load_migration("20260618100000_address_canonical_current_rekey.py")

    candidate_sql = migration._create_rekey_candidates_sql("mrf")
    map_sql = migration._create_rewrite_map_sql()
    archive_sql = migration._create_rekeyed_archive_sql()
    checksum_sql = migration._create_rekeyed_checksums_sql("mrf")

    combined = "\n".join([candidate_sql, map_sql, archive_sql, checksum_sql])
    assert "'v2|'" in combined
    assert "2::smallint AS identity_version" in combined
    assert "address_archive_rewrite_map" in combined
    assert "city_norm" in candidate_sql
    assert "city_norm" in archive_sql
    assert "pg_temp.address_archive_rekey_candidates" in candidate_sql
    assert "{checksum_map}" not in combined
    assert "'v1|'" not in combined
    source = inspect.getsource(migration._rekey_source_tables)
    assert "archive_identity_version = 'v2'" in source
    assert "entity_address_evidence" in migration._foundation_module().ADDRESS_KEY_TABLES
    defaults_source = inspect.getsource(migration._set_current_archive_identity_defaults)
    assert "ALTER COLUMN archive_identity_version SET DEFAULT 'v2'" in defaults_source


def test_sql_street_alias_helpers_keep_original_next_token_context():
    migration = _load_migration("20260611100000_address_canonical_foundation.py")
    sql = migration._create_functions_sql("mrf")
    suffixless_sql = sql.split('CREATE OR REPLACE FUNCTION "mrf".addr_street_suffixless_norm_v1', 1)[1].split(
        'CREATE OR REPLACE FUNCTION "mrf".addr_street_direction_index_v1',
        1,
    )[0]
    completion_sql = sql.split('CREATE OR REPLACE FUNCTION "mrf".addr_street_completion_norm_v1', 1)[1].split(
        'CREATE OR REPLACE FUNCTION "mrf".addr_city_norm_v1',
        1,
    )[0]

    assert "lead(token) OVER (ORDER BY ord) AS next_token" in suffixless_sql
    assert "SELECT token, ord, next_token\n          FROM counted" in suffixless_sql
    assert "lead(parts.token) OVER (ORDER BY parts.ord) AS next_token" in completion_sql
    assert "SELECT token, ord, next_token\n          FROM marked" in completion_sql


def test_archive_resolver_has_no_unreviewed_completion_alias_path():
    source = inspect.getsource(address_canon.resolve_into_archive)

    assert "_completion_alias_sql" not in source
    assert "address_completion_aliases" not in source
    assert "_apply_persisted_address_aliases" in source
    assert source.index("_has_rust_materialized_keys") < source.index("_apply_persisted_address_aliases")


def test_unit_is_delivery_point_not_premise_identity():
    ste_200 = ("123 Main Street", "Suite 200", "Miami", "FL", "33156", "US")
    ste_310 = ("123 Main Street", "Suite 310", "Miami", "FL", "33156", "US")

    assert address_canon.address_key_v1(*ste_200) != address_canon.address_key_v1(*ste_310)
    assert address_canon.premise_identity_key_v1(*ste_200) == address_canon.premise_identity_key_v1(*ste_310)


def test_unit_keyword_does_not_steal_street_suffix():
    address = ("4 Odd Unit Road", "Desk near lobby", "Austin", "TX", "78701", "US")

    assert address_canon.unit_norm(address[0], address[1]) == ""
    assert address_canon.street_norm(address[0], address[1]) == "4oddunitrd"


def _assert_inline_unit_identity() -> None:
    assert address_canon.street_norm("100 Florida Ave Fl 2", "") == "100floridaave"
    assert address_canon.street_norm("100 Fleet St Fl 2", "") == "100fleetst"
    assert address_canon.address_key_v1("100 Florida Ave Fl 2", "", "Austin", "TX", "78701", "US") != (
        address_canon.address_key_v1("100 Fleet St Fl 2", "", "Austin", "TX", "78701", "US")
    )

    ste_200_apt_5 = address_canon.identity_key_v1(
        "123 Main St Ste 200",
        "Apt 5",
        "Austin",
        "TX",
        "78701",
        "US",
    )
    ste_300_apt_5 = address_canon.identity_key_v1(
        "123 Main St Ste 300",
        "Apt 5",
        "Austin",
        "TX",
        "78701",
        "US",
    )
    assert ste_200_apt_5 == "v2|123mainst|apt5~ste200||TX|78701|US|street"
    assert ste_300_apt_5 == "v2|123mainst|apt5~ste300||TX|78701|US|street"
    assert address_canon.key_from_identity(ste_200_apt_5) != address_canon.key_from_identity(ste_300_apt_5)


def _assert_duplicate_suite_unit_identity() -> None:
    duplicate_suite = address_canon.identity_key_v1(
        "123 Main St Suite 100",
        "Suite 100",
        "Austin",
        "TX",
        "78701",
        "US",
    )
    line2_suite = address_canon.identity_key_v1(
        "123 Main St",
        "Suite 100",
        "Austin",
        "TX",
        "78701",
        "US",
    )
    inline_suite = address_canon.identity_key_v1(
        "123 Main St Ste 100",
        "",
        "Austin",
        "TX",
        "78701",
        "US",
    )
    assert duplicate_suite == "v2|123mainst|ste100||TX|78701|US|street"
    assert duplicate_suite == line2_suite == inline_suite
    assert address_canon.street_norm("123 Main St Suite 100", "Suite 100") == "123mainst"
    assert address_canon.unit_norm("123 Main St Suite 100", "Suite 100") == "ste100"
    assert (
        address_canon.identity_key_v1("123 Main St 1st Fl", "1st Floor", "Austin", "TX", "78701", "US")
        == "v2|123mainst|||TX|78701|US|street"
    )


def _assert_compound_unit_identity() -> None:
    assert address_canon.identity_key_v1(
        "7281 E EARLL DR STE 1 BLDG A",
        "Ste 1 Bldg A",
        "Austin",
        "TX",
        "78701",
        "US",
    ) == address_canon.identity_key_v1(
        "7281 E EARLL DR STE 1 BLDG A",
        "",
        "Austin",
        "TX",
        "78701",
        "US",
    )
    assert address_canon.street_norm("7281 E EARLL DR STE 1 BLDG A", "Ste 1 Bldg A") == "7281eearlldr"
    assert address_canon.unit_norm("7281 E EARLL DR STE 1 BLDG A", "Ste 1 Bldg A") == "bldga~ste1"
    assert address_canon.identity_key_v1(
        "1623 3rd Ave Ste 201 Ofc 5",
        "Ste 201 Ofc 5",
        "Austin",
        "TX",
        "78701",
        "US",
    ) == address_canon.identity_key_v1(
        "1623 3rd Ave Ste 201 Ofc 5",
        "",
        "Austin",
        "TX",
        "78701",
        "US",
    )
    assert address_canon.street_norm("1623 3rd Ave Ste 201 Ofc 5", "Ste 201 Ofc 5") == "16233ave"
    assert address_canon.unit_norm("1623 3rd Ave Ste 201 Ofc 5", "Ste 201 Ofc 5") == "ste201~ste5"


def _assert_unit_identity_edge_cases() -> None:
    assert (
        address_canon.identity_key_v1(
            "123 Main St Ste 200",
            "Suite",
            "Austin",
            "TX",
            "78701",
            "US",
        )
        == "v2|123mainst|ste200||TX|78701|US|street"
    )
    assert address_canon.identity_key_v1(
        "123 Main St Ste 200",
        "West Wing",
        "Austin",
        "TX",
        "78701",
        "US",
    ) == address_canon.identity_key_v1(
        "123 Main St",
        "Ste 200",
        "Austin",
        "TX",
        "78701",
        "US",
    )
    assert address_canon.identity_key_v1(
        "123 Main St Ste 200.",
        "",
        "Austin",
        "TX",
        "78701",
        "US",
    ) == address_canon.identity_key_v1(
        "123 Main St Ste 200",
        "",
        "Austin",
        "TX",
        "78701",
        "US",
    )
    assert (
        address_canon.identity_key_v1("27 Dr Mellichamp Dr\xa0Ste 100", "", "BLUFFTON", "SC", "29910", "US")
        == "v2|27drmellichampdr|ste100||SC|29910|US|street"
    )
    assert (
        str(address_canon.address_key_v1("27 Dr Mellichamp Dr\xa0Ste 100", "", "BLUFFTON", "SC", "29910", "US"))
        == "3e3ea29f-8c26-17ba-dcc8-74424e66fd32"
    )


def test_unit_extraction_uses_one_decision_for_street_and_unit():
    """Street and unit normalization share one deterministic line decision."""
    _assert_inline_unit_identity()
    _assert_duplicate_suite_unit_identity()
    _assert_compound_unit_identity()
    _assert_unit_identity_edge_cases()


def test_unit_extraction_handles_high_confidence_free_text_variants():
    assert address_canon.unit_norm("123 Main St", "Suite E") == "stee"
    assert address_canon.street_norm("123 Main St", "Suite E") == "123mainst"
    assert address_canon.unit_norm("123 Main St STE W", "") == "stew"
    assert address_canon.street_norm("123 Main St STE W", "") == "123mainst"
    assert address_canon.unit_norm("123 Main St", "Unit N") == "unitn"
    assert address_canon.street_norm("123 Main St", "Unit N") == "123mainst"

    assert address_canon.unit_norm("123 Main St", "Suite 200 A") == "ste200a"
    assert address_canon.street_norm("123 Main St", "Suite 200 A") == "123mainst"
    assert address_canon.unit_norm("123 Main St STE 310 D", "") == "ste310d"
    assert address_canon.street_norm("123 Main St STE 310 D", "") == "123mainst"

    assert address_canon.unit_norm("123 Main St", "2nd Floor") == ""
    assert address_canon.unit_norm("123 Main St", "Second Fl") == ""
    assert address_canon.street_norm("123 Main St", "Second Fl") == "123mainst"
    assert address_canon.unit_norm("123 Main St 1st Fl", "") == ""
    assert address_canon.street_norm("123 Main St 1st Fl", "") == "123mainst"

    assert address_canon.unit_norm("123 Main St", "Suite Road") == ""
    assert address_canon.unit_norm("123 Main St", "Floor Road") == ""
    assert address_canon.unit_norm("123 Main St", "Unit 200 A") == "unit200a"
    assert address_canon.unit_norm("123 Main St", "Dept 200 A") == ""


def test_non_us_addresses_are_not_keyed():
    assert address_canon.country_code("canada") == "CANADA"
    assert address_canon.country_code("Usa") == "US"
    assert (
        address_canon.identity_key_v1(
            "1 Burrard Street",
            "",
            "Vancouver",
            "British Columbia",
            "V6B 2W9",
            "canada",
        )
        is None
    )
    assert (
        address_canon.address_key_v1(
            "1 Burrard Street",
            "",
            "Vancouver",
            "British Columbia",
            "V6B 2W9",
            "canada",
        )
        is None
    )


def test_python_address_canonical_golden_corpus_matches_frozen_expected_values():
    keys_by_group: dict[str, tuple[str | None, str | None]] = {}
    cases = _golden_cases()
    assert len(cases) >= 270
    for case in cases:
        values = [case.get(key) for key in ("first_line", "second_line", "city", "state", "zip", "country")]
        identity = address_canon.identity_key_v1(*values)
        address_key = address_canon.address_key_v1(*values)
        premise_identity = address_canon.premise_identity_key_v1(*values)
        premise_key = address_canon.key_from_identity(premise_identity)

        assert identity == case["expected_identity_key"], case["id"]
        assert (str(address_key) if address_key else None) == case["expected_address_key"], case["id"]
        assert premise_identity == case["expected_premise_identity_key"], case["id"]
        assert (str(premise_key) if premise_key else None) == case["expected_premise_key"], case["id"]

        if group := case.get("equivalence_group"):
            current = (case["expected_identity_key"], case["expected_address_key"])
            keys_by_group.setdefault(group, current)
            assert keys_by_group[group] == current, case["id"]


def test_address_fast_python_fallback_matches_reference(monkeypatch):
    address_fast = importlib.import_module("process.ext.address_fast")
    monkeypatch.setattr(address_fast, "_fast_module", lambda: None)

    canonical_address = address_fast.canonicalize_batch(
        [
            ("123 Main St", "Suite 200", "Austin", "TX", "78701-1234", "US"),
        ]
    )[0]

    assert canonical_address["identity_key"] == address_canon.identity_key_v1(
        "123 Main St",
        "Suite 200",
        "Austin",
        "TX",
        "78701-1234",
        "US",
    )
    assert canonical_address["address_key"] == str(
        address_canon.address_key_v1(
            "123 Main St",
            "Suite 200",
            "Austin",
            "TX",
            "78701-1234",
            "US",
        )
    )
    assert canonical_address["zip4"] == "1234"
    assert canonical_address["country_code"] == "US"


def test_rust_canon_version_match_requires_ruleset_version():
    current = address_canon.current_canon_version()

    assert address_canon._is_canon_version_match(current)
    assert not address_canon._is_canon_version_match(
        {
            **current,
            "ruleset_version": current["ruleset_version"] - 1,
        }
    )


@pytest.mark.asyncio
async def test_rust_materialize_default_on_falls_back_when_binary_missing(monkeypatch):
    monkeypatch.delenv(address_canon.ADDRESS_CANON_RUST_MATERIALIZE_ENV, raising=False)
    monkeypatch.setattr(address_canon, "_ptg2_rust_scanner_binary", lambda: None)

    assert (
        await address_canon._has_rust_materialized_keys(
            None,
            keyed_table='"address_archive_resolve_keyed"',
            keyed_table_name="address_archive_resolve_keyed",
            raw_copy_sql="SELECT 1",
        )
        is False
    )


@pytest.mark.asyncio
async def test_rust_materialize_falls_back_on_version_mismatch(monkeypatch, tmp_path):
    async def _is_not_current(_binary):
        return False

    monkeypatch.delenv(address_canon.ADDRESS_CANON_RUST_MATERIALIZE_ENV, raising=False)
    monkeypatch.setattr(address_canon, "_ptg2_rust_scanner_binary", lambda: tmp_path / "ptg2_scanner")
    monkeypatch.setattr(
        address_canon,
        "_is_rust_canon_version_current",
        _is_not_current,
    )

    assert (
        await address_canon._has_rust_materialized_keys(
            None,
            keyed_table='"address_archive_resolve_keyed"',
            keyed_table_name="address_archive_resolve_keyed",
            raw_copy_sql="SELECT 1",
        )
        is False
    )


def test_equivalence_group_cases_are_mirrored_into_explicit_cases():
    payload = json.loads((FIXTURE_DIR / "address_canonical_golden.json").read_text())
    explicit_values = {
        tuple(case.get(key) for key in ("first_line", "second_line", "city", "state", "zip", "country"))
        for case in payload["explicit_cases"]
    }

    for group in payload["equivalence_groups"]:
        for case in group["cases"]:
            values = tuple(case.get(key) for key in ("first_line", "second_line", "city", "state", "zip", "country"))
            assert values in explicit_values, f"{group['group']}: {values!r}"


def test_pub28_suffix_directional_and_unit_tables_are_used():
    assert (
        address_canon.street_norm(
            "10 NorthEast Mountain Expressway",
            "",
        )
        == "10nemtnexpy"
    )
    assert (
        address_canon.street_norm(
            "11 Noreste Turnpike",
            "",
        )
        == "11netpke"
    )
    assert (
        address_canon.street_norm(
            "12 County Underpass",
            "",
        )
        == "12countyupas"
    )
    assert address_canon.unit_norm("100 Main Street Basement", "") == ""
    assert address_canon.street_norm("100 Main Street Basement", "") == "100mainst"
    assert address_canon.unit_norm("100 Main Street", "Penthouse") == ""
    assert address_canon.unit_norm("100 Main Street", "Office") == ""
    assert address_canon.unit_norm("100 Main Street", "Suite Road") == ""


def test_pub28_raw_maps_are_single_application_idempotent():
    mapping_by_type = {
        "suffix": PUB28_STREET_SUFFIX_MAP,
        "directional": PUB28_DIRECTIONAL_MAP,
        "unit": PUB28_UNIT_DESIGNATOR_MAP,
    }

    for map_name, mapping in mapping_by_type.items():
        for source, mapped in mapping.items():
            assert mapping.get(mapped, mapped) == mapped, f"{map_name}: {source!r} -> {mapped!r}"


def test_ordinal_and_saint_street_tokens_are_canonicalized_safely():
    assert address_canon.street_norm(
        "200 14 St",
        "",
    ) == address_canon.street_norm("200 14th St", "")
    assert address_canon.street_norm(
        "200 14h St",
        "",
    ) == address_canon.street_norm("200 14th St", "")
    assert address_canon.street_norm(
        "200 First Ave",
        "",
    ) == address_canon.street_norm("200 1st Ave", "")
    assert address_canon.street_norm("1200 First Street, NE", "") == address_canon.street_norm("1200 1ST ST NE", "")
    assert address_canon.street_norm(
        "200 Saint Clair Ave",
        "",
    ) == address_canon.street_norm("200 St Clair Ave", "")

    assert address_canon.street_norm("14H Main St", "") != address_canon.street_norm("14 Main St", "")
    assert address_canon.street_norm("200 First National Way", "") != address_canon.street_norm(
        "200 1 National Way",
        "",
    )


def test_suffixless_street_helpers_only_drop_recognized_trailing_suffixes():
    assert address_canon.street_suffix_token("10 Holcombe Blvd", "") == "blvd"
    assert address_canon.street_suffixless_norm("10 Holcombe Blvd", "") == "10holcombe"
    assert address_canon.street_suffix_token("10 Holcombe", "") is None
    assert address_canon.street_suffixless_norm("10 Holcombe", "") == "10holcombe"
    assert address_canon.street_suffixless_norm("200 First Ave", "") == "2001"
    assert address_canon.street_suffixless_norm("14H Main St", "") == "14hmain"


def test_directionless_and_completion_helpers_keep_ambiguous_cases_visible():
    assert address_canon.street_direction_token("10 N Main St", "") == "n"
    assert address_canon.street_directionless_norm("10 N Main St", "") == "10mainst"
    assert address_canon.street_direction_token("10 Main St N", "") == "n"
    assert address_canon.street_directionless_norm("10 Main St N", "") == "10mainst"
    assert address_canon.street_completion_norm("10 N First Ave", "") == "101"
    assert address_canon.street_completion_norm("10 First", "") == "10first"


def test_current_identity_key_drops_city_only_for_street_precision():
    new_york = address_canon.identity_key_v1("100 1st Ave", "", "New York", "NY", "10009", "US")
    new_york_city = address_canon.identity_key_v1("100 First Avenue", "", "New York City", "NY", "10009", "US")
    city_zip = address_canon.identity_key_v1("", "", "New York", "NY", "10009", "US")

    assert new_york == "v2|1001ave|||NY|10009|US|street"
    assert new_york_city == new_york
    assert city_zip == "v2|||newyork|NY|10009|US|city_zip"
    assert address_canon.address_key_v1("100 Saint Clair Ave", "", "Cleveland", "OH", "44114", "US") == (
        address_canon.address_key_v1("100 St Clair Ave", "", "Cleveland Heights", "OH", "44114", "US")
    )
    assert address_canon.address_key_v1("1200 First Street, NE", "", "Washington", "DC", "20002", "US") == (
        address_canon.address_key_v1("1200 1ST ST NE", "", "Washington", "DC", "20002-3361", "US")
    )


def test_pub28_state_possession_and_military_codes_are_used():
    assert address_canon.state_code("Puerto Rico") == "PR"
    assert address_canon.state_code("Northern Mariana Islands") == "MP"
    assert address_canon.state_code("Armed Forces Pacific") == "AP"
    assert address_canon.state_code("Federated States of Micronesia") == "FM"
    assert address_canon.state_code("calif") is None


def test_zip5_norm_left_pads_short_us_zips():
    assert address_canon.zip5_norm("2138") == "02138"
    assert address_canon.zip5_norm("501") == "00501"
    assert address_canon.zip5_norm("38") is None


def test_foundation_migration_qualifies_postgis_probe():
    migration_sql = (
        Path(__file__).resolve().parents[1] / "alembic" / "versions" / "20260611100000_address_canonical_foundation.py"
    ).read_text()

    assert "to_regtype('public.geography')" in migration_sql
    assert "to_regprocedure('public.st_makepoint(double precision, double precision)')" in migration_sql
    assert "public.Geography(public.ST_MakePoint" in migration_sql


def test_city_zip_precision_does_not_merge_with_street_precision():
    street = address_canon.identity_key_v1("1 Main St", "", "Austin", "TX", "78701", "US")
    city_zip = address_canon.identity_key_v1("", "", "Austin", "TX", "78701", "US")

    assert street == "v2|1mainst|||TX|78701|US|street"
    assert city_zip == "v2|||austin|TX|78701|US|city_zip"
    assert address_canon.key_from_identity(street) != address_canon.key_from_identity(city_zip)


def test_city_zip_precision_preserves_unit_like_lockbox_values():
    dept_1234 = address_canon.identity_key_v1("DEPARTMENT 1234", "", "Knoxville", "TN", "37995", "US")
    dept_5678 = address_canon.identity_key_v1("DEPARTMENT 5678", "", "Knoxville", "TN", "37995", "US")

    assert address_canon.street_norm("DEPARTMENT 1234", "") is None
    assert address_canon.unit_norm("DEPARTMENT 1234", "") == "dept1234"
    assert dept_1234 == "v2||dept1234|knoxville|TN|37995|US|city_zip"
    assert dept_5678 == "v2||dept5678|knoxville|TN|37995|US|city_zip"
    assert address_canon.key_from_identity(dept_1234) != address_canon.key_from_identity(dept_5678)


def test_unkeyable_rows_return_none():
    assert address_canon.identity_key_v1("1 Main St", "", "Austin", "", "78701", "US") is None
    assert address_canon.identity_key_v1("1 Main St", "", "Austin", "TX", "", "US") is None
    assert address_canon.identity_key_v1("", "", "", "TX", "78701", "US") is None


def test_source_enabled_requires_explicit_allow_list(monkeypatch):
    monkeypatch.delenv("HLTHPRT_ADDRESS_CANON_SOURCES", raising=False)
    assert not address_canon.source_enabled("cms_doctors")

    monkeypatch.setenv("HLTHPRT_ADDRESS_CANON_SOURCES", "nppes,cms_doctors")
    assert address_canon.source_enabled("cms_doctors")
    assert not address_canon.source_enabled("mrf")

    monkeypatch.setenv("HLTHPRT_ADDRESS_CANON_SOURCES", "all")
    assert address_canon.source_enabled("mrf")


@pytest.mark.asyncio
async def test_stamp_address_keys_honors_env_shard_override(monkeypatch):
    calls = []
    events = []

    class _FakeDB:
        async def status(self, sql, **kwargs):
            calls.append((sql, kwargs))
            return 1

    monkeypatch.setenv("HLTHPRT_ADDRESS_CANON_STAMP_SHARDS", "3")
    monkeypatch.setattr(address_canon, "db", _FakeDB())
    monkeypatch.setattr(address_canon, "enqueue_live_progress", lambda **payload: events.append(payload))

    stamped = await address_canon.stamp_address_keys(
        "address_stage",
        {
            "first_line": "first_line",
            "second_line": "second_line",
            "city": "city_name",
            "state": "state_name",
            "zip": "postal_code",
            "country": "'US'",
        },
        schema="mrf",
        shards=8,
    )

    assert stamped == 3
    assert [kwargs["shard"] for _sql, kwargs in calls] == [0, 1, 2]
    assert {kwargs["shards"] for _sql, kwargs in calls} == {3}
    shard_filter = "mod(abs(hashtext(ctid::text)::bigint), :shards) = :shard"
    assert all(shard_filter in sql for sql, _kwargs in calls)
    assert all("WITH stamped AS" in sql for sql, _kwargs in calls)
    assert all("target.address_key IS DISTINCT FROM stamped.computed_address_key" in sql for sql, _kwargs in calls)
    assert [event["done"] for event in events] == [0, 1, 2, 3]
    assert {event["total"] for event in events} == {3}
    assert events[-1]["pct"] == 100.0


@pytest.mark.asyncio
async def test_stamp_address_keys_can_be_limited_to_null_rows(monkeypatch):
    calls = []

    class _FakeDB:
        async def scalar(self, sql):
            assert "WHERE address_key IS NULL" in sql
            assert "addr_key_v1(" in sql
            has_null_address_keys = True
            return has_null_address_keys

        async def status(self, sql, **kwargs):
            calls.append((sql, kwargs))
            return 1

    monkeypatch.setenv("HLTHPRT_ADDRESS_CANON_STAMP_SHARDS", "1")
    monkeypatch.setattr(address_canon, "db", _FakeDB())
    monkeypatch.setattr(address_canon, "enqueue_live_progress", lambda **_payload: None)

    stamped = await address_canon.stamp_address_keys(
        "address_stage",
        {
            "first_line": "first_line",
            "second_line": "second_line",
            "city": "city_name",
            "state": "state_name",
            "zip": "postal_code",
            "country": "'US'",
        },
        schema="mrf",
        update_existing=False,
    )

    assert stamped == 1
    assert len(calls) == 1
    assert "WHERE address_key IS NULL" in calls[0][0]
    assert "target.address_key IS NULL" in calls[0][0]
    assert "target.address_key IS DISTINCT FROM" not in calls[0][0]


@pytest.mark.asyncio
async def test_stamp_address_keys_skips_null_only_work_when_already_keyed(monkeypatch):
    calls = []
    events = []

    class _FakeDB:
        async def scalar(self, sql):
            calls.append(("scalar", sql))
            assert "WHERE address_key IS NULL" in sql
            assert "addr_key_v1(" in sql
            has_null_address_keys = False
            return has_null_address_keys

        async def status(self, sql, **kwargs):
            calls.append(("status", sql, kwargs))
            return 1

    monkeypatch.setenv("HLTHPRT_ADDRESS_CANON_STAMP_SHARDS", "8")
    monkeypatch.setattr(address_canon, "db", _FakeDB())
    monkeypatch.setattr(address_canon, "enqueue_live_progress", lambda **payload: events.append(payload))

    stamped = await address_canon.stamp_address_keys(
        "address_stage",
        {
            "first_line": "first_line",
            "second_line": "second_line",
            "city": "city_name",
            "state": "state_name",
            "zip": "postal_code",
            "country": "'US'",
        },
        schema="mrf",
        update_existing=False,
    )

    assert stamped == 0
    assert [call[0] for call in calls] == ["scalar"]
    assert events[-1]["message"] == "no keyable address rows need stamping"
    assert events[-1]["done"] == 8
    assert events[-1]["pct"] == 100


@pytest.mark.asyncio
@pytest.mark.parametrize("override", ["0", "-2", "not-an-int"])
async def test_stamp_address_keys_rejects_invalid_env_shard_override(monkeypatch, override):
    monkeypatch.setenv("HLTHPRT_ADDRESS_CANON_STAMP_SHARDS", override)

    with pytest.raises(ValueError):
        await address_canon.stamp_address_keys(
            "address_stage",
            {
                "first_line": "first_line",
                "second_line": "second_line",
                "city": "city_name",
                "state": "state_name",
                "zip": "postal_code",
                "country": "'US'",
            },
            schema="mrf",
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("operation", ["stamp", "restore", "propagate"])
@pytest.mark.parametrize("failure", [None, RuntimeError, asyncio.CancelledError])
async def test_address_shards_preserve_transaction_owner(monkeypatch, operation, failure):
    """Each write stays on its transaction owner and stops after failure or cancellation."""
    database = Database(session_factory=AsyncSession)
    calls = []
    owner = asyncio.current_task()

    async def work(shard, **options):
        assert asyncio.current_task() is owner
        assert database._transaction_binding().session is session
        calls.append(shard)
        await asyncio.sleep(0)
        if failure is not None and shard == 1:
            raise failure()
        if "progress_by_metric" in options:
            options["progress_by_metric"]["updated"] += 2
            options["progress_by_metric"]["completed"] += 1
        return 2

    monkeypatch.setattr(address_canon, "db", database)
    monkeypatch.setattr(address_canon, "enqueue_live_progress", lambda **_payload: None)
    monkeypatch.setattr(address_canon, "_prepare_address_key_stamp", AsyncMock(return_value=("mrf", 3, 3)))
    monkeypatch.setattr(
        address_canon, "_prepare_zip_restore", AsyncMock(return_value=("mrf", "zip", 3, 3, "lat", "long", True))
    )
    monkeypatch.setattr(address_canon, "_stamp_address_key_shard", work)
    monkeypatch.setattr(address_canon, "_restore_missing_zip_shard", work)
    monkeypatch.setattr(address_canon, "_propagate_child_address_key_shard", work)
    monkeypatch.setenv("HLTHPRT_ADDRESS_CANON_STAMP_SHARDS", "3")
    functions_by_operation = {
        "stamp": address_canon.stamp_address_keys,
        "restore": address_canon.restore_missing_zip_from_tiger_zcta,
        "propagate": address_canon.propagate_child_address_keys,
    }
    async with database.transaction() as session:
        arguments = ("child", "parent") if operation == "propagate" else ("stage", {})
        if failure is None:
            assert await functions_by_operation[operation](*arguments, schema="mrf") == 6
        else:
            with pytest.raises(failure):
                await functions_by_operation[operation](*arguments, schema="mrf")
    assert calls == ([0, 1, 2] if failure is None else [0, 1])
    assert database._transaction_binding() is None


@pytest.mark.asyncio
async def test_stamp_address_keys_can_run_shards_concurrently(monkeypatch):
    calls = []
    concurrency_by_metric = {"active": 0, "max_active": 0}

    class _FakeDB:
        async def status(self, sql, **kwargs):
            calls.append((sql, kwargs))
            concurrency_by_metric["active"] += 1
            concurrency_by_metric["max_active"] = max(
                concurrency_by_metric["max_active"],
                concurrency_by_metric["active"],
            )
            await asyncio.sleep(0.01)
            concurrency_by_metric["active"] -= 1
            return 1

    monkeypatch.setenv("HLTHPRT_ADDRESS_CANON_STAMP_SHARDS", "4")
    monkeypatch.setenv("HLTHPRT_ADDRESS_CANON_STAMP_CONCURRENCY", "2")
    monkeypatch.setenv("HLTHPRT_DB_POOL_MAX_SIZE", "10")
    monkeypatch.setattr(address_canon, "db", _FakeDB())
    monkeypatch.setattr(address_canon, "enqueue_live_progress", lambda **_payload: None)

    stamped = await address_canon.stamp_address_keys(
        "address_stage",
        {
            "first_line": "first_line",
            "second_line": "second_line",
            "city": "city_name",
            "state": "state_name",
            "zip": "postal_code",
            "country": "'US'",
        },
        schema="mrf",
    )

    assert stamped == 4
    assert len(calls) == 4
    assert concurrency_by_metric["max_active"] == 2


@pytest.mark.asyncio
async def test_stamp_address_keys_clamps_concurrency_to_db_pool(monkeypatch):
    calls = []
    concurrency_by_metric = {"active": 0, "max_active": 0}

    class _FakeDB:
        async def status(self, sql, **kwargs):
            calls.append((sql, kwargs))
            concurrency_by_metric["active"] += 1
            concurrency_by_metric["max_active"] = max(
                concurrency_by_metric["max_active"],
                concurrency_by_metric["active"],
            )
            await asyncio.sleep(0.01)
            concurrency_by_metric["active"] -= 1
            return 1

    monkeypatch.setenv("HLTHPRT_ADDRESS_CANON_STAMP_SHARDS", "4")
    monkeypatch.setenv("HLTHPRT_ADDRESS_CANON_STAMP_CONCURRENCY", "4")
    monkeypatch.setenv("HLTHPRT_DB_POOL_MAX_SIZE", "2")
    monkeypatch.setattr(address_canon, "db", _FakeDB())
    monkeypatch.setattr(address_canon, "enqueue_live_progress", lambda **_payload: None)

    stamped = await address_canon.stamp_address_keys(
        "address_stage",
        {
            "first_line": "first_line",
            "second_line": "second_line",
            "city": "city_name",
            "state": "state_name",
            "zip": "postal_code",
            "country": "'US'",
        },
        schema="mrf",
    )

    assert stamped == 4
    assert len(calls) == 4
    assert concurrency_by_metric["max_active"] == 2


async def _assert_tiger_restore_state_contract(concurrency_by_metric, progress, statements):
    """Assert tiger restore state contract."""
    restored = await address_canon.restore_missing_zip_from_tiger_zcta(
        "address_stage",
        {
            "state": "state_name",
            "zip": "postal_code",
            "country": "'US'",
        },
        schema="mrf",
        shards=4,
        concurrency=2,
    )

    assert restored == 8
    assert len(statements) == 4
    assert concurrency_by_metric["max_active"] == 2
    sql = statements[0][0]
    assert 'UPDATE "mrf"."address_stage" AS target' in sql
    assert 'SET "postal_code" = unique_matches.zip5' in sql
    assert "public.ST_Covers(" in sql
    assert "public.ST_SetSRID(public.ST_Point(" in sql
    assert "JOIN tiger.zcta5 AS z" in sql
    assert 'JOIN "mrf".geo_zip_lookup AS zip_lookup' in sql
    assert "zip_lookup.state = normalized.state_code" in sql
    assert "HAVING count(DISTINCT zip5) = 1" in sql
    assert "s.address_key IS NULL" in sql
    assert "target.address_key IS NULL" in sql
    assert sorted(kwargs["shard"] for _sql, kwargs in statements) == [0, 1, 2, 3]
    assert progress[-1]["phase"] == "address ZIP restore"
    assert progress[-1]["pct"] == 100.0


@pytest.mark.asyncio
async def test_tiger_zip_restore_checks_state(monkeypatch):
    """Coordinate ZIP restoration requires one state-consistent ZCTA match."""
    statements = []
    progress = []
    concurrency_by_metric = {"active": 0, "max_active": 0}

    class _FakeResult:
        def __init__(self, value=None):
            self._value = value

        def scalar(self):
            return self._value

    class _FakeSession:
        async def execute(self, sql, params=None):
            sql_text = str(sql)
            if "to_regclass" in sql_text:
                return _FakeResult(True)
            if "information_schema.columns" in sql_text:
                column = (params or {}).get("column")
                return _FakeResult(column in {"postal_code", "lat", "long", "address_key"})
            return _FakeResult()

    class _FakeTransaction:
        async def __aenter__(self):
            return _FakeSession()

        async def __aexit__(self, exc_type, exc, tb):
            return bool(0)

    class _FakeDB:
        def transaction(self):
            return _FakeTransaction()

        async def status(self, sql, **kwargs):
            statements.append((sql, kwargs))
            concurrency_by_metric["active"] += 1
            concurrency_by_metric["max_active"] = max(
                concurrency_by_metric["max_active"],
                concurrency_by_metric["active"],
            )
            await asyncio.sleep(0.01)
            concurrency_by_metric["active"] -= 1
            return 2

    monkeypatch.setattr(address_canon, "db", _FakeDB())
    monkeypatch.setattr(address_canon, "enqueue_live_progress", lambda **payload: progress.append(payload))

    await _assert_tiger_restore_state_contract(concurrency_by_metric, progress, statements)


@pytest.mark.asyncio
async def test_restore_missing_zip_skips_unsafe_zip_expression(monkeypatch):
    calls = []

    class _FakeDB:
        def transaction(self):
            calls.append("transaction")
            raise AssertionError("unsafe ZIP expression should skip before DB access")

    monkeypatch.setattr(address_canon, "db", _FakeDB())

    restored = await address_canon.restore_missing_zip_from_tiger_zcta(
        "address_stage",
        {
            "state": "state_name",
            "zip": "NULL",
            "country": "'US'",
        },
        schema="mrf",
    )

    assert restored == 0
    assert calls == []


@pytest.mark.asyncio
@pytest.mark.parametrize("override", ["0", "-2", "not-an-int"])
async def test_stamp_address_keys_rejects_invalid_env_concurrency(monkeypatch, override):
    monkeypatch.setenv("HLTHPRT_ADDRESS_CANON_STAMP_CONCURRENCY", override)

    with pytest.raises(ValueError):
        await address_canon.stamp_address_keys(
            "address_stage",
            {
                "first_line": "first_line",
                "second_line": "second_line",
                "city": "city_name",
                "state": "state_name",
                "zip": "postal_code",
                "country": "'US'",
            },
            schema="mrf",
        )


def _assert_child_address_propagation_contract(calls, clear_sql, create_sql, events, propagate_sql):
    """Assert child address propagation contract."""
    assert 'FROM "mrf"."mrf_address_evidence_20260612" AS child' in create_sql
    assert 'JOIN "mrf"."mrf_address_20260612" AS parent' in create_sql
    assert "UNION ALL" in create_sql
    assert "AND NOT (" in create_sql
    assert "child.npi = parent.npi" in create_sql
    assert "child.type = parent.type" in create_sql
    assert "child.checksum = parent.checksum" in create_sql
    assert "child.first_line IS NOT DISTINCT FROM parent.first_line" in create_sql
    assert "child.ctid::text" in create_sql
    assert "SET address_key = NULL" in clear_sql
    assert "SET address_key = pending.address_key" in propagate_sql
    assert "child.ctid = pending.child_ctid" in propagate_sql
    assert sorted(kwargs["shard"] for _sql, kwargs in calls if "shard" in kwargs) == [0, 1, 2, 3]
    assert events[-1]["phase"] == "address key propagation"
    assert events[-1]["pct"] == 100.0


@pytest.mark.asyncio
async def test_propagate_child_address_keys_uses_parent_join_and_concurrency(monkeypatch):
    """Child-key propagation uses parent identity joins across bounded shards."""
    calls = []
    concurrency_by_metric = {"active": 0, "max_active": 0}
    events = []

    class _FakeResult:
        def __init__(self, value=None):
            self._value = value

        def scalar(self):
            return self._value

    class _FakeSession:
        async def execute(self, sql, params=None):
            sql_text = str(sql)
            calls.append((sql_text, params or {}))
            concurrency_by_metric["active"] += 1
            concurrency_by_metric["max_active"] = max(
                concurrency_by_metric["max_active"],
                concurrency_by_metric["active"],
            )
            await asyncio.sleep(0.01)
            concurrency_by_metric["active"] -= 1
            if "WITH cleared AS" in sql_text or "WITH propagated AS" in sql_text:
                return _FakeResult(2)
            return _FakeResult()

    class _FakeTransaction:
        async def __aenter__(self):
            return _FakeSession()

        async def __aexit__(self, exc_type, exc, tb):
            return False

    class _FakeDB:
        def transaction(self):
            return _FakeTransaction()

    monkeypatch.setenv("HLTHPRT_ADDRESS_CANON_STAMP_SHARDS", "4")
    monkeypatch.setenv("HLTHPRT_ADDRESS_CANON_STAMP_CONCURRENCY", "2")
    monkeypatch.setattr(address_canon, "db", _FakeDB())
    monkeypatch.setattr(address_canon, "enqueue_live_progress", lambda **payload: events.append(payload))

    propagated = await address_canon.propagate_child_address_keys(
        "mrf_address_evidence_20260612",
        "mrf_address_20260612",
        schema="mrf",
    )

    assert propagated == 16
    assert len(calls) == 20
    assert concurrency_by_metric["max_active"] == 2
    create_sql = next(sql for sql, _kwargs in calls if "CREATE TEMP TABLE" in sql)
    clear_sql = next(sql for sql, _kwargs in calls if "WITH cleared AS" in sql)
    propagate_sql = next(sql for sql, _kwargs in calls if "WITH propagated AS" in sql)
    assert '"address_key_propagation_pending"' in create_sql
    _assert_child_address_propagation_contract(calls, clear_sql, create_sql, events, propagate_sql)


@pytest.mark.asyncio
async def test_propagate_child_address_keys_can_skip_when_child_already_keyed(monkeypatch):
    calls = []
    events = []

    class _FakeDB:
        async def scalar(self, sql):
            calls.append(("scalar", sql))
            assert 'FROM "mrf"."mrf_address_evidence_20260612"' in sql
            assert 'JOIN "mrf"."mrf_address_20260612" AS parent' in sql
            assert "WHERE child.address_key IS NULL" in sql
            assert "parent.address_key IS NOT NULL" in sql
            assert "child.first_line IS NOT DISTINCT FROM parent.first_line" in sql
            has_unkeyed_child_rows = False
            return has_unkeyed_child_rows

        def transaction(self):
            raise AssertionError("propagation transaction should not start")

    monkeypatch.setenv("HLTHPRT_ADDRESS_CANON_STAMP_SHARDS", "4")
    monkeypatch.setenv("HLTHPRT_ADDRESS_CANON_STAMP_CONCURRENCY", "2")
    monkeypatch.setattr(address_canon, "db", _FakeDB())
    monkeypatch.setattr(address_canon, "enqueue_live_progress", lambda **payload: events.append(payload))

    propagated = await address_canon.propagate_child_address_keys(
        "mrf_address_evidence_20260612",
        "mrf_address_20260612",
        schema="mrf",
        skip_when_child_fully_keyed=True,
    )

    assert propagated == 0
    assert [call[0] for call in calls] == ["scalar"]
    assert events[-1]["message"] == "no child canonical address keys need propagation"
    assert events[-1]["done"] == 4
    assert events[-1]["pct"] == 100


def test_entity_address_unified_defaults_to_production_sized_publish_gate():
    assert entity_address_unified.DEFAULT_MIN_ROWS == 1_000_000
    assert entity_address_unified.DEFAULT_COMPACT_SOURCE_RECORD_IDS is True


def test_entity_address_unified_inline_source_evidence_guard_defaults_off(monkeypatch):
    monkeypatch.delenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_REQUIRE_INLINE_SOURCE_EVIDENCE", raising=False)
    assert entity_address_unified._should_require_inline_evidence() is False

    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_REQUIRE_INLINE_SOURCE_EVIDENCE", "true")
    assert entity_address_unified._should_require_inline_evidence() is True


def test_entity_address_unified_publish_decision_defaults_to_stage_only_for_test(monkeypatch):
    assert entity_address_unified._is_publish_requested({}, test_mode=True) is False
    assert entity_address_unified._is_publish_requested({}, test_mode=False) is True
    assert entity_address_unified._is_publish_requested({"limit_per_source": 100}, test_mode=False) is False
    assert entity_address_unified._is_publish_requested({"limit_per_source": 0}, test_mode=False) is True
    assert (
        entity_address_unified._is_publish_requested(
            {"publish": True},
            test_mode=True,
        )
        is True
    )
    assert (
        entity_address_unified._is_publish_requested(
            {"skip_publish": True},
            test_mode=False,
        )
        is False
    )


def test_entity_address_unified_publish_decision_ignores_retired_env(monkeypatch):
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_PUBLISH", "true")
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_SKIP_PUBLISH", "true")

    assert entity_address_unified._is_publish_requested({}, test_mode=True) is False
    assert entity_address_unified._is_publish_requested({}, test_mode=False) is True


def test_entity_address_unified_refresh_mode_aliases_obsolete_ptg_to_full(monkeypatch):
    monkeypatch.delenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_PTG_SOURCE_KEY", raising=False)

    assert entity_address_unified._entity_address_refresh_mode({}) == "full"
    assert entity_address_unified._entity_address_refresh_mode({"refresh_mode": "ptg-partial"}) == "full"
    assert entity_address_unified._entity_address_refresh_mode({"mode": "partial-ptg"}) == "full"
    assert (
        entity_address_unified._entity_address_refresh_mode({"refresh_mode": "provider-directory-partial"})
        == "provider-directory-partial"
    )
    assert (
        entity_address_unified._entity_address_refresh_mode({"mode": "provider-directory-fhir"})
        == "provider-directory-partial"
    )

    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_REFRESH_MODE", "provider-directory-partial")
    assert entity_address_unified._entity_address_refresh_mode({}) == "full"

    with pytest.raises(ValueError, match="Unsupported entity-address-unified refresh_mode"):
        entity_address_unified._entity_address_refresh_mode({"refresh_mode": "fastish"})


def test_provider_directory_partial_sql_uses_live_and_current_fhir_groups():
    source_selects = entity_address_unified._source_selects(
        "mrf",
        {
            "provider_directory_practitioner": True,
            "provider_directory_organization": True,
            "provider_directory_location": True,
            "provider_directory_location.address_key": True,
            "provider_directory_practitioner_role": True,
            "provider_directory_organization_affiliation": True,
            "npi_address": False,
            "address_archive_v2": False,
        },
    )

    sql = entity_address_unified._prepare_partial_affected_groups_sql(
        "mrf",
        "entity_address_unified_pd_groups",
        source_selects,
    )
    filtered = entity_address_unified._provider_directory_partial_source_selects(
        "mrf",
        ["SELECT * FROM mrf.npi_address AS a", *source_selects],
        affected_group_table="entity_address_unified_pd_groups",
    )

    assert "CREATE UNLOGGED TABLE mrf.entity_address_unified_pd_groups AS" in sql
    assert "@> ARRAY['provider_directory_fhir']::varchar[]" in sql
    assert "COALESCE(live.address_sources" not in sql
    assert "provider_directory_practitioner_role AS role" in sql
    assert "practitioner.npi BETWEEN 1000000000 AND 9999999999" in sql
    assert "provider_directory_organization_affiliation AS affiliation" in sql
    assert "organization.npi BETWEEN 1000000000 AND 9999999999" in sql
    assert "provider_directory_organization AS organization" in sql
    assert "provider_directory_organization_addresses" in sql
    assert (
        "mrf.addr_key_v1(pd.first_line, pd.second_line, pd.city_name, "
        "pd.state_name, pd.postal_code, pd.country_code) AS address_key"
    ) in sql
    assert "src.entity_id::varchar AS entity_id" in sql
    assert "END AS entity_npi" in sql
    index_sql = entity_address_unified._index_partial_affected_groups_sql(
        "mrf",
        "entity_address_unified_pd_groups",
    )
    assert "entity_npi," in index_sql
    assert index_sql.count("CREATE INDEX") == 1
    assert "src.address_key::uuid AS address_key" in sql
    assert filtered[0].startswith("\n    SELECT src.*")
    assert "SELECT DISTINCT entity_npi" in filtered[0]
    assert "affected_npi.entity_npi = a.npi" in filtered[0]
    assert "entity_address_unified_pd_groups AS affected" in filtered[0]
    assert "WHERE src.npi IS NOT NULL" in filtered[0]
    assert "affected.entity_npi = src.npi" in filtered[0]
    assert "affected.entity_type = src.entity_type" not in filtered[0]
    assert any("provider_directory_practitioner_role AS role" in source_select for source_select in filtered)


def test_provider_directory_organization_address_sql_can_skip_address_key_without_canon():
    source_selects = entity_address_unified._source_selects(
        "mrf",
        {
            "provider_directory_practitioner": False,
            "provider_directory_organization": True,
            "provider_directory_location": False,
            "provider_directory_practitioner_role": False,
            "provider_directory_organization_affiliation": False,
            "npi_address": False,
            "address_archive_v2": False,
        },
        is_address_canon_available=False,
    )

    sql = "\n".join(source_selects)

    assert "provider_directory_fhir:organization_address:" in sql
    assert "NULL::uuid AS address_key" in sql
    assert "addr_key_v1(" not in sql


def test_provider_directory_partial_sql_can_scope_live_groups_by_source_id():
    source_selects = entity_address_unified._source_selects(
        "mrf",
        {
            "provider_directory_practitioner": True,
            "provider_directory_organization": True,
            "provider_directory_location": True,
            "provider_directory_location.address_key": True,
            "provider_directory_practitioner_role": True,
            "provider_directory_organization_affiliation": True,
            "npi_address": False,
            "address_archive_v2": False,
        },
        provider_directory_source_ids=["source_a"],
        provider_directory_run_id="run_123",
    )

    sql = entity_address_unified._prepare_partial_affected_groups_sql(
        "mrf",
        "entity_address_unified_pd_groups",
        source_selects,
        source_ids=["source_a"],
    )

    assert "provider_directory_practitioner_role AS role" in sql
    assert "role.source_id = ANY(ARRAY['source_a']::varchar[])" in sql
    assert "role.last_seen_run_id = 'run_123'" in sql
    assert "provider_directory_organization_affiliation AS affiliation" in sql
    assert "affiliation.source_id = ANY(ARRAY['source_a']::varchar[])" in sql
    assert "provider_directory_organization AS organization" in sql
    assert "organization.source_id = ANY(ARRAY['source_a']::varchar[])" in sql
    assert "organization.last_seen_run_id = 'run_123'" in sql
    assert "JOIN mrf.provider_directory_source AS sibling_source" in sql
    assert "sibling_source.source_id = split_part(pd_rid.rid, ':', 3)" in sql
    assert "FROM mrf.provider_directory_source AS selected_source" in sql
    assert "selected_source.source_id = ANY(ARRAY['source_a']::varchar[])" in sql
    assert "selected_source.endpoint_id = sibling_source.endpoint_id" in sql
    assert "OR NOT EXISTS (" not in sql


def test_latest_provider_directory_partial_scope_sql_uses_current_published_datasets():
    sql = entity_address_unified._latest_provider_directory_partial_scope_sql("mrf")

    assert "requested_sources AS MATERIALIZED" in sql
    assert "FROM mrf.provider_directory_source AS source" in sql
    assert "endpoint_aliases AS MATERIALIZED" in sql
    assert "selected_endpoint.endpoint_id = sibling.endpoint_id" in sql
    assert "FROM mrf.provider_directory_endpoint_dataset AS dataset" in sql
    assert "dataset.is_current IS TRUE" in sql
    assert "dataset.status = 'published'" in sql
    assert "dataset.published_at IS NOT NULL" in sql
    assert "dataset.superseded_at IS NULL" in sql
    assert "HAVING COUNT(*) = 1" in sql
    assert "COALESCE(dataset.acquisition_root_run_id, dataset.import_run_id)::varchar AS run_id" in sql
    assert "overlay.last_seen_run_id = dataset.run_id" in sql
    assert "mrf.provider_directory_dataset_resource AS dataset_resource" in sql
    assert "dataset_resource.dataset_id = dataset.dataset_id" in sql
    assert "dataset_resource.resource_type = overlay.resource_type" in sql
    assert "dataset_resource.resource_id = overlay.resource_id OFFSET 0)" in sql
    assert "overlay.member_record_ids IS NOT NULL AND EXISTS (" in sql
    assert "dataset_resource.resource_id = ANY(ARRAY(" in sql
    assert "ARRAY['current_overlay']::varchar[] AS scope_sources" in sql
    assert "provider_directory_source_resource" not in sql


@pytest.mark.asyncio
async def test_latest_provider_directory_partial_scope_returns_scope_sources(monkeypatch):
    first_mock = AsyncMock(
        return_value={
            "run_id": "run_123",
            "source_ids": ["pdfhir_a", "pdfhir_b"],
            "scope_sources": ["resource_rows"],
        }
    )
    monkeypatch.setattr(
        entity_address_unified,
        "_has_table",
        AsyncMock(return_value=True),
    )
    monkeypatch.setattr(entity_address_unified.db, "first", first_mock)

    run_id, source_ids, scope_sources = await entity_address_unified._latest_provider_directory_partial_scope("mrf")

    assert run_id == "run_123"
    assert source_ids == ["pdfhir_a", "pdfhir_b"]
    assert scope_sources == ["resource_rows"]


def test_stage_index_name_hash_safety():
    first = entity_address_unified._stage_index_name(
        "provider_location_codex_member_partial_smokefull_member_coverage",
        "npi",
    )
    second = entity_address_unified._stage_index_name(
        "provider_location_codex_member_partial_smokefull_member_coverage",
        "shard_npi",
    )

    assert first != second
    assert len(first) <= 63
    assert len(second) <= 63
    assert first.endswith("_npi")
    assert second.endswith("_shard_npi")


def test_ffs_parent_source_is_not_a_unified_address_source():
    selects = entity_address_unified._source_selects(
        "mrf",
        {
            "provider_enrollment_ffs": True,
            "provider_enrollment_ffs_address": True,
            "npi": False,
            "npi_address": False,
            "geo_zip_lookup": False,
        },
    )
    child_source = next(
        sql_text for sql_text in selects if "'provider_enrollment_ffs_address'::varchar AS address_source" in sql_text
    )

    assert not any("'provider_enrollment_ffs'::varchar AS address_source" in sql_text for sql_text in selects)
    assert "NULL::varchar AS first_line" in child_source
    assert "NULL::varchar AS second_line" in child_source


def test_ffs_address_source_filters_unkeyable_practice_locations():
    selects = entity_address_unified._source_selects(
        "mrf",
        {
            "provider_enrollment_ffs": True,
            "provider_enrollment_ffs_address": True,
            "npi": False,
            "npi_address": False,
            "geo_zip_lookup": False,
        },
    )

    child_source = next(
        sql_text for sql_text in selects if "'provider_enrollment_ffs_address'::varchar AS address_source" in sql_text
    )
    assert "WHERE f.npi IS NOT NULL" in child_source
    assert "NULLIF(BTRIM(COALESCE(fa.state, '')), '') IS NOT NULL" in child_source
    assert "NOT IN ('NULL', 'NONE', 'NA', 'NAN', 'UN', 'UNKNOWN', 'UNSPECIFIED', 'XX', 'ZZ')" in child_source
    assert (
        "NULLIF(LEFT(regexp_replace(COALESCE(fa.zip_code, ''), '[^0-9]', '', 'g'), 5), '') IS NOT NULL" in child_source
    )
    assert "NOT IN ('00000', '99999')" in child_source
    assert "NULLIF(BTRIM(COALESCE(fa.city, '')), '') IS NOT NULL" in child_source
    assert "'provider_enrollment_ffs'::varchar AS address_source" not in child_source


def test_entity_address_unified_registers_mrf_address_source():
    selects = entity_address_unified._source_selects(
        "mrf",
        {
            "mrf_address": True,
            "npi": False,
            "npi_address": False,
            "geo_zip_lookup": False,
        },
    )

    mrf_source = next(sql_text for sql_text in selects if "'mrf'::varchar AS address_source" in sql_text)
    assert "FROM mrf.mrf_address AS a" in mrf_source
    assert "a.first_line::varchar AS first_line" in mrf_source
    assert "a.postal_code::varchar AS postal_code" in mrf_source
    assert "a.taxonomy_array" not in mrf_source
    assert "ARRAY[0]::int[] AS taxonomy_array" in mrf_source


def test_entity_address_unified_mrf_source_filters_placeholder_addresses():
    selects = entity_address_unified._source_selects(
        "mrf",
        {
            "mrf_address": True,
            "npi": False,
            "npi_address": False,
            "geo_zip_lookup": False,
        },
    )

    mrf_source = next(sql_text for sql_text in selects if "'mrf'::varchar AS address_source" in sql_text)
    assert "WHERE a.npi IS NOT NULL" in mrf_source
    assert "NULLIF(BTRIM(COALESCE(a.state_name, '')), '') IS NOT NULL" in mrf_source
    assert "NOT IN ('NULL', 'NONE', 'NA', 'NAN', 'UN', 'UNKNOWN', 'UNSPECIFIED', 'XX', 'ZZ')" in mrf_source
    assert (
        "NULLIF(LEFT(regexp_replace(COALESCE(a.postal_code, ''), '[^0-9]', '', 'g'), 5), '') IS NOT NULL" in mrf_source
    )
    assert "NOT IN ('00000', '99999')" in mrf_source
    assert "BTRIM(COALESCE(a.country_code, ''))" in mrf_source
    assert "UNITEDSTATESOFAMERICA" in mrf_source
    assert "NULLIF(BTRIM(COALESCE(a.first_line, '')), '') IS NOT NULL" in mrf_source
    assert "OR NULLIF(BTRIM(COALESCE(a.city_name, '')), '') IS NOT NULL" in mrf_source


def test_entity_address_unified_mrf_source_borrows_arrays_from_primary_npi_address():
    selects = entity_address_unified._source_selects(
        "mrf",
        {
            "mrf_address": True,
            "npi": False,
            "npi_address": True,
            "geo_zip_lookup": False,
        },
    )

    mrf_source = next(sql_text for sql_text in selects if "'mrf'::varchar AS address_source" in sql_text)
    assert "FROM mrf.mrf_address AS a" in mrf_source
    assert "FROM mrf.npi_address AS pa WHERE pa.npi = a.npi AND pa.type = 'primary'" in mrf_source
    assert "COALESCE(pa.taxonomy_array, ARRAY[0]::int[])::int[] AS taxonomy_array" in mrf_source
    assert "COALESCE(a.taxonomy_array" not in mrf_source
    assert "a.address_key::uuid AS address_key" in mrf_source


def test_nppes_missing_zip_stays_missing():
    selects = entity_address_unified._source_selects(
        "mrf",
        {
            "npi": True,
            "npi_address": True,
            "address_archive_v2": True,
        },
    )

    nppes_source = next(s for s in selects if "'nppes'::varchar AS address_source" in s)
    assert "a.postal_code::varchar AS postal_code" in nppes_source
    assert "nppes_zip_restore" not in nppes_source
    assert "addr_street_norm_v1(a.first_line, a.second_line)" not in nppes_source


def test_entity_address_unified_can_range_shard_large_source_selects():
    selects = entity_address_unified._source_selects(
        "mrf",
        {
            "npi_address": True,
            "mrf_address": True,
            "doctor_clinician_address": True,
            "provider_enrollment_ffs": True,
            "provider_enrollment_ffs_address": True,
            "npi": False,
            "geo_zip_lookup": False,
        },
    )

    sharded = entity_address_unified._shard_source_selects(
        "mrf",
        selects,
        npi_address_ranges=[(100, 200), (200, 300)],
        mrf_address_ranges=[(300, 400), (400, 500)],
        doctor_clinician_address_ranges=[(500, 600), (600, 700)],
        provider_enrollment_ffs_ranges=[(700, 800), (800, 900)],
    )

    assert len(sharded) == 8
    assert any("FROM mrf.npi_address AS a" in sql and "AND a.npi >= 100" in sql for sql in sharded)
    assert any("FROM mrf.npi_address AS a" in sql and "AND a.npi < 300" in sql for sql in sharded)
    assert any("FROM mrf.mrf_address AS a" in sql and "AND a.npi >= 300" in sql for sql in sharded)
    assert any("FROM mrf.mrf_address AS a" in sql and "AND a.npi < 500" in sql for sql in sharded)
    assert any("FROM mrf.doctor_clinician_address AS d" in sql and "AND d.npi >= 500" in sql for sql in sharded)
    assert any("FROM mrf.doctor_clinician_address AS d" in sql and "AND d.npi < 700" in sql for sql in sharded)
    assert not any("'provider_enrollment_ffs'::varchar AS address_source" in sql for sql in sharded)
    assert any("FROM mrf.provider_enrollment_ffs_address AS fa" in sql and "AND f.npi >= 700" in sql for sql in sharded)
    assert any("FROM mrf.provider_enrollment_ffs_address AS fa" in sql and "AND f.npi < 900" in sql for sql in sharded)


def test_entity_address_unified_integer_ranges_are_half_open():
    assert entity_address_unified._integer_ranges(10, 19, 3) == [(10, 14), (14, 18), (18, 20)]
    assert entity_address_unified._integer_ranges(None, 19, 3) == []
    assert entity_address_unified._integer_ranges(20, 19, 3) == []


def _assert_unified_address_sql_contract(enrich_sql, insert_sql, materialize_sql, monkeypatch):
    """Assert unified address sql contract."""
    sharded_enrich_sql = entity_address_unified._enrich_raw_stage_sql(
        "mrf",
        "entity_address_unified_raw",
        evidence_shards=24,
    )
    assert "evidence_shard =" in sharded_enrich_sql
    assert "COALESCE(k.entity_type" in sharded_enrich_sql
    assert "% 24) + 24) % 24)::int" in sharded_enrich_sql
    assert "location_key = encode(sha256(convert_to" in enrich_sql
    assert "address_key::uuid AS address_key" in insert_sql
    assert "ptg_plan_array," in insert_sql
    assert "COALESCE(ptg_plan_array, ARRAY[]::varchar[])::varchar[] AS ptg_plan_array" in insert_sql
    assert "address_key," in materialize_sql
    assert "location_key," in materialize_sql
    assert "archive_identity_version," in materialize_sql
    assert "confidence_score," in materialize_sql
    assert "ARRAY_AGG(lat ORDER BY (lat IS NULL), source_priority ASC" in materialize_sql
    assert "ARRAY_AGG(long ORDER BY (long IS NULL), source_priority ASC" in materialize_sql

    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_KEY_V2", "1")
    flagged_sql = entity_address_unified._materialize_from_raw_sql(
        "mrf",
        "entity_address_unified_stage",
        "entity_address_unified_raw",
    )
    assert "GROUP BY entity_type, entity_id, type, location_key" in flagged_sql
    sharded_sql = entity_address_unified._materialize_from_raw_sql(
        "mrf",
        "entity_address_unified_stage",
        "entity_address_unified_raw",
        checksum_modulo=24,
        checksum_remainder=7,
    )
    assert "hashtext(location_key)" in sharded_sql
    assert "% 24 + 24) % 24) = 7" in sharded_sql
    sharded_index_sql = entity_address_unified._raw_aggregate_group_index_sql(
        "mrf",
        "entity_address_unified_raw",
        aggregate_shards=24,
    )
    assert "entity_address_unified_raw_idx_aggregate_shard_group" in sharded_index_sql
    assert "((hashtext(location_key) % 24 + 24) % 24)" in sharded_index_sql
    assert "entity_type, entity_id, type, location_key" in sharded_index_sql
    unsharded_index_sql = entity_address_unified._raw_aggregate_group_index_sql(
        "mrf",
        "entity_address_unified_raw",
        aggregate_shards=1,
    )
    assert "entity_address_unified_raw_idx_group_key" in unsharded_index_sql
    assert "idx_aggregate_shard_group" not in unsharded_index_sql


def test_entity_address_unified_sql_carries_address_key(monkeypatch):
    """Unified address projection preserves the canonical address key."""
    raw_sql = entity_address_unified._prepare_raw_stage_sql("mrf", "entity_address_unified_raw")
    enrich_sql = entity_address_unified._enrich_raw_stage_sql("mrf", "entity_address_unified_raw")
    insert_sql = entity_address_unified._insert_raw_from_source_sql(
        "mrf",
        "entity_address_unified_raw",
        """
        SELECT 'npi'::varchar AS entity_type, '1'::varchar AS entity_id, 1::bigint AS npi,
               NULL::bigint AS inferred_npi, NULL::float8 AS inference_confidence,
               NULL::varchar AS inference_method, NULL::varchar AS entity_name,
               NULL::varchar AS entity_subtype, 'primary'::varchar AS type,
               ARRAY[0]::int[] AS taxonomy_array, ARRAY[0]::int[] AS plans_network_array,
               ARRAY[0]::int[] AS procedures_array, ARRAY[0]::int[] AS medications_array,
               ARRAY[]::varchar[] AS aca_plan_array, ARRAY[]::varchar[] AS aca_network_array,
               ARRAY[]::varchar[] AS ptg_plan_array, ARRAY[]::varchar[] AS ptg_source_array,
               ARRAY[]::varchar[] AS group_plan_array, 'v1'::varchar AS base_address_version,
               '1 Main St'::varchar AS first_line, NULL::varchar AS second_line,
               'Austin'::varchar AS city_name, 'TX'::varchar AS state_name,
               '78701'::varchar AS postal_code, 'US'::varchar AS country_code,
               NULL::varchar AS telephone_number, NULL::varchar AS fax_number,
               NULL::varchar AS formatted_address, NULL::numeric AS lat, NULL::numeric AS long,
               NULL::date AS date_added, NULL::varchar AS place_id, NULL::uuid AS address_key,
               NOW()::timestamp AS updated_at,
               'nppes'::varchar AS address_source, 'nppes:1'::varchar AS source_record_id
        """,
    )
    materialize_sql = entity_address_unified._materialize_from_raw_sql(
        "mrf",
        "entity_address_unified_stage",
        "entity_address_unified_raw",
    )

    assert "address_key uuid" in raw_sql
    assert "location_key varchar(64)" in raw_sql
    assert "archive_identity_version varchar(16)" in raw_sql
    assert "ptg_plan_array varchar[]" in raw_sql
    assert "LEFT JOIN mrf.address_alias_v1 AS active_alias" in enrich_sql
    assert "LEFT JOIN LATERAL" in enrich_sql
    assert "active_alias.target_address_key" in enrich_sql
    assert (
        "mrf.addr_key_v1(r.first_line, r.second_line, r.city_name, r.state_name, r.postal_code, r.country_code)"
        in enrich_sql
    )
    assert "JOIN mrf.address_archive_v2 AS archive_row" in enrich_sql
    assert "ORDER BY candidate.priority" in enrich_sql
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_TRUST_SOURCE_ADDRESS_KEY", "0")
    legacy_enrich_sql = entity_address_unified._enrich_raw_stage_sql("mrf", "entity_address_unified_raw")
    assert "ORDER BY candidate.priority" in legacy_enrich_sql
    assert "SET address_key = k.address_key" in enrich_sql
    assert "premise_key = k.premise_key" in enrich_sql
    assert "archive_formatted_address" not in enrich_sql
    assert "lat = COALESCE(k.archive_lat, r.lat)" in enrich_sql
    assert "long = COALESCE(k.archive_long, r.long)" in enrich_sql
    assert "place_id = COALESCE(k.archive_place_id, r.place_id)" in enrich_sql
    assert "evidence_shard =" not in enrich_sql
    _assert_unified_address_sql_contract(enrich_sql, insert_sql, materialize_sql, monkeypatch)


def test_entity_address_unified_prefers_canonical_rows_over_aliased_rows():
    """Aliased raw rows lose display-field tie-breaks to non-aliased canonical rows."""
    raw_sql = entity_address_unified._prepare_raw_stage_sql("mrf", "entity_address_unified_raw")
    enrich_sql = entity_address_unified._enrich_raw_stage_sql("mrf", "entity_address_unified_raw")
    unavailable_fields = entity_address_unified._unavailable_archive_fields_sql()
    keyed_no_archive = entity_address_unified._enriched_raw_keyed_cte_sql(archive_available=False)
    materialize_sql = entity_address_unified._materialize_from_raw_sql(
        "mrf",
        "entity_address_unified_stage",
        "entity_address_unified_raw",
    )
    direct_sql = entity_address_unified._direct_materialize_aggregated_cte_sql(
        "checksum",
        "ARRAY[]::varchar[] AS source_record_ids",
    )

    assert "address_is_aliased boolean NOT NULL DEFAULT false" in raw_sql
    assert "active_alias.source_address_key IS NOT NULL" in enrich_sql
    assert "IS DISTINCT FROM archive_row.address_key" in enrich_sql
    assert ") AS address_is_aliased" in enrich_sql
    assert "COALESCE(a.address_is_aliased, false) AS address_is_aliased" in enrich_sql
    assert "address_is_aliased = k.address_is_aliased" in enrich_sql
    assert "false AS address_is_aliased" in unavailable_fields
    assert "false AS address_is_aliased" in keyed_no_archive
    for field in ("checksum", "first_line", "second_line", "city_name", "state_name", "postal_code", "country_code"):
        assert f"ARRAY_AGG({field} ORDER BY address_is_aliased ASC, source_priority ASC" in materialize_sql
    assert "address_is_aliased" not in direct_sql


def test_entity_address_unified_can_inline_source_evidence():
    inline_sql = entity_address_unified._materialize_from_raw_sql(
        "mrf",
        "entity_address_unified_stage",
        "entity_address_unified_raw",
        inline_source_evidence=True,
    )

    assert "evidence AS (" in inline_sql
    assert "FROM aggregated AS agg" in inline_sql
    assert "COALESCE(e.evidence_sources, address_sources" in inline_sql
    assert "COALESCE(e.evidence_record_ids, source_record_ids" in inline_sql
    assert "LEFT JOIN evidence e" in inline_sql
    assert "WHERE COALESCE(LOWER(agg.type), '') <> 'mail'" in inline_sql
    assert "ON COALESCE(LOWER(aggregated.type), '') <> 'mail'" in inline_sql


def test_entity_address_unified_excludes_mail_rows_from_multi_source_evidence():
    """Mailing rows participate in modality voting without donating or inheriting source corroboration."""
    evidence_table = entity_address_unified._evidence_stage_table_name("entity_address_unified_stage")
    load_sql = entity_address_unified._load_multi_source_evidence_base_sql(
        "mrf",
        "entity_address_unified_stage",
        evidence_table,
        evidence_shards=8,
    )
    insert_sql = entity_address_unified._insert_multi_source_evidence_shard_sql(
        "mrf",
        "entity_address_unified_stage",
        evidence_table,
        evidence_shards=8,
        evidence_shard=0,
    )
    apply_sql = entity_address_unified._apply_multi_source_evidence_sql(
        "mrf",
        "entity_address_unified_stage",
        evidence_table,
        evidence_shard=0,
    )
    assert "(COALESCE(LOWER(t.type), '') = 'mail')::boolean AS is_mail_type" in load_sql
    assert "FILTER (WHERE NOT k.is_mail_type)" in insert_sql
    assert "WHEN e.is_mail_type THEN t.address_sources" in apply_sql
    assert "WHEN e.is_mail_type THEN t.source_record_ids" in apply_sql


def test_entity_address_unified_retains_provider_directory_record_ids_when_aggregation_disabled(monkeypatch):
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_AGGREGATE_SOURCE_RECORD_IDS", "0")

    raw_sql = entity_address_unified._materialize_from_raw_sql(
        "mrf",
        "entity_address_unified_stage",
        "entity_address_unified_raw",
        inline_source_evidence=True,
    )
    direct_sql = entity_address_unified._materialize_sql(
        "mrf",
        "entity_address_unified_stage",
        [
            """
            SELECT 'npi'::varchar AS entity_type, '1'::varchar AS entity_id, 1::bigint AS npi,
                   NULL::bigint AS inferred_npi, NULL::float8 AS inference_confidence,
                   NULL::varchar AS inference_method, NULL::varchar AS entity_name,
                   NULL::varchar AS entity_subtype, 'primary'::varchar AS type,
                   ARRAY[0]::int[] AS taxonomy_array, ARRAY[0]::int[] AS plans_network_array,
                   ARRAY[0]::int[] AS procedures_array, ARRAY[0]::int[] AS medications_array,
                   '1 Main St'::varchar AS first_line, NULL::varchar AS second_line,
                   'Austin'::varchar AS city_name, 'TX'::varchar AS state_name,
                   '78701'::varchar AS postal_code, 'US'::varchar AS country_code,
                   NULL::varchar AS telephone_number, NULL::varchar AS fax_number,
                   NULL::varchar AS formatted_address, NULL::numeric AS lat, NULL::numeric AS long,
                   NULL::date AS date_added, NULL::varchar AS place_id, NULL::uuid AS address_key,
                   NOW()::timestamp AS updated_at,
                   'nppes'::varchar AS address_source, 'nppes:1'::varchar AS source_record_id
            """
        ],
    )

    assert "addr_formatted_address_v2(" in direct_sql
    assert "formatted_address_version" in direct_sql
    assert "formatted_address_source" in direct_sql

    assert "FILTER (WHERE source_record_id LIKE 'provider_directory_fhir:%')" in raw_sql
    assert "FILTER (WHERE source_record_id LIKE 'provider_directory_fhir:%')" in direct_sql
    assert "ARRAY[]::varchar[])::varchar[] AS source_record_ids" in raw_sql
    assert "ARRAY[]::varchar[])::varchar[] AS source_record_ids" in direct_sql
    assert "ARRAY[]::varchar[] AS source_record_ids" not in raw_sql
    assert "ARRAY[]::varchar[] AS source_record_ids" not in direct_sql
    assert "COALESCE(e.evidence_record_ids, source_record_ids" in raw_sql


def test_entity_address_unified_can_split_array_aggregates(monkeypatch):
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_SPLIT_ARRAY_AGGREGATES", "1")

    split_sql = entity_address_unified._materialize_from_raw_sql(
        "mrf",
        "entity_address_unified_stage",
        "entity_address_unified_raw",
    )
    split_inline_sql = entity_address_unified._materialize_from_raw_sql(
        "mrf",
        "entity_address_unified_stage",
        "entity_address_unified_raw",
        inline_source_evidence=True,
    )
    split_sharded_inline_sql = entity_address_unified._materialize_from_raw_sql(
        "mrf",
        "entity_address_unified_stage",
        "entity_address_unified_raw",
        checksum_modulo=24,
        checksum_remainder=7,
        inline_source_evidence=True,
    )

    assert "array_aggregates AS (" in split_sql
    assert "CROSS JOIN LATERAL" in split_sql
    assert "array_value.kind = 'ptg_source'" in split_sql
    assert "COALESCE(CARDINALITY(ptg_source_array), 0) > 0" in split_sql
    assert "LEFT JOIN LATERAL unnest(COALESCE(ptg_source_array" not in split_sql
    assert "arr.aggregate_key IS NOT DISTINCT FROM aggregated.location_key" in split_sql
    assert "LEFT JOIN array_aggregates arr" in split_sql
    assert "FROM aggregated\n      LEFT JOIN array_aggregates arr" in split_sql
    assert "LEFT JOIN evidence e" in split_inline_sql
    assert "LEFT JOIN array_aggregates arr" in split_inline_sql
    assert split_inline_sql.rfind("LEFT JOIN evidence e") < split_inline_sql.rfind("LEFT JOIN array_aggregates arr")
    assert "WHERE evidence_shard = 7 AND (" in split_sharded_inline_sql
    assert "COALESCE(CARDINALITY(group_plan_array), 0) > 0" in split_sharded_inline_sql


def test_entity_address_unified_inline_source_evidence_shards_by_evidence_group(monkeypatch):
    sharded_sql = entity_address_unified._materialize_from_raw_sql(
        "mrf",
        "entity_address_unified_stage",
        "entity_address_unified_raw",
        checksum_modulo=24,
        checksum_remainder=7,
        inline_source_evidence=True,
    )
    sharded_index_sql = entity_address_unified._raw_aggregate_group_index_sql(
        "mrf",
        "entity_address_unified_raw",
        aggregate_shards=24,
        inline_source_evidence=True,
    )

    assert "WHERE evidence_shard = 7" in sharded_sql
    assert "hashtext(location_key)" not in sharded_sql
    assert "entity_address_unified_raw_idx_evidence_shard_group" in sharded_index_sql
    assert "((evidence_shard), entity_type, entity_id, type, location_key)" in sharded_index_sql
    assert "entity_type, entity_id, type, location_key" in sharded_index_sql

    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_RAW_GROUP_INDEX_PROFILE", "shard")
    shard_only_index_sql = entity_address_unified._raw_aggregate_group_index_sql(
        "mrf",
        "entity_address_unified_raw",
        aggregate_shards=24,
        inline_source_evidence=True,
    )
    assert "entity_address_unified_raw_idx_evidence_shard" in shard_only_index_sql
    assert "CREATE INDEX IF NOT EXISTS" in shard_only_index_sql
    assert "ON mrf.entity_address_unified_raw (evidence_shard)" in shard_only_index_sql
    assert "entity_type, entity_id, type, location_key" not in shard_only_index_sql


def test_entity_address_unified_raw_enrichment_can_skip_archive():
    enrich_sql = entity_address_unified._enrich_raw_stage_sql(
        "mrf",
        "entity_address_unified_raw",
        archive_available=False,
    )

    assert "JOIN mrf.address_archive_v2" not in enrich_sql
    assert "'v2'::varchar AS archive_identity_version" in enrich_sql
    assert "CASE WHEN r.address_key IS NULL THEN 'unknown' ELSE 'street' END" in enrich_sql


def test_entity_address_unified_raw_enrichment_can_shard_by_checksum():
    enrich_sql = entity_address_unified._enrich_raw_stage_sql(
        "mrf",
        "entity_address_unified_raw",
        checksum_min=-100,
        checksum_max=100,
    )

    assert "WHERE r.checksum >= -100 AND r.checksum < 100" in enrich_sql


@pytest.mark.asyncio
async def test_entity_address_unified_sql_phase_uses_scoped_bulk_settings(monkeypatch):
    """Unified SQL materialization scopes bulk settings to its transaction."""
    statements = []
    events = []

    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_WORK_MEM", "64MB")
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_MAINTENANCE_WORK_MEM", "1GB")
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_TEMP_FILE_LIMIT", "32GB")
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_LOCK_TIMEOUT", "15s")
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_STATEMENT_TIMEOUT", "0")
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_SYNCHRONOUS_COMMIT", "off")
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_JIT", "off")

    class FakeConn:
        async def status(self, statement):
            statements.append(statement)
            return 7 if statement == "UPDATE mrf.entity_address_unified_raw SET address_key = address_key;" else None

    class FakeDB:
        @asynccontextmanager
        async def acquire(self):
            yield FakeConn()

    monkeypatch.setattr(entity_address_unified, "db", FakeDB())
    monkeypatch.setattr(entity_address_unified, "enqueue_live_progress", lambda **payload: events.append(payload))

    phase_context_map = {}
    rowcount = await entity_address_unified._run_sql_phase(
        "UPDATE mrf.entity_address_unified_raw SET address_key = address_key;",
        context=phase_context_map,
        run_id="run_eau",
        phase="entity-address-unified test phase",
        unit="shards",
        done=0,
        total=1,
        message="test phase",
        emit_start=True,
        emit_done=True,
    )
    assert rowcount == 7
    set_statements = [statement for statement in statements if statement.startswith("SET LOCAL")]
    assert set_statements[:7] == [
        "SET LOCAL work_mem = '64MB';",
        "SET LOCAL maintenance_work_mem = '1GB';",
        "SET LOCAL temp_file_limit = '32GB';",
        "SET LOCAL lock_timeout = '15s';",
        "SET LOCAL statement_timeout = '0';",
        "SET LOCAL synchronous_commit = 'off';",
        "SET LOCAL jit = 'off';",
    ]
    assert statements[-1] == "UPDATE mrf.entity_address_unified_raw SET address_key = address_key;"
    timing = phase_context_map["phase_timings"]["entity-address-unified test phase"]
    assert timing["count"] in {1}
    assert timing["rows"] in {7}
    assert timing["first_started_at"] is not None
    assert timing["last_finished_at"] is not None
    assert timing["wall_seconds"] >= 0
    assert events[0]["source"] == "entity-address-unified-sql-progress"
    assert events[-1]["message"].startswith("test phase: 7 row(s),")


@pytest.mark.asyncio
async def test_entity_address_unified_sql_phase_skips_unprivileged_bulk_setting(monkeypatch):
    statements = []

    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_WORK_MEM", "64MB")
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_TEMP_FILE_LIMIT", "32GB")

    class FakeConn:
        async def status(self, statement):
            statements.append(statement)
            if statement == "SET LOCAL temp_file_limit = '32GB';":
                raise RuntimeError('permission denied to set parameter "temp_file_limit"')
            if statement == "UPDATE mrf.entity_address_unified_raw SET address_key = address_key;":
                return 5
            return None

    class FakeDB:
        @asynccontextmanager
        async def acquire(self):
            yield FakeConn()

    monkeypatch.setattr(entity_address_unified, "db", FakeDB())

    phase_context_map = {}
    rowcount = await entity_address_unified._run_sql_phase(
        "UPDATE mrf.entity_address_unified_raw SET address_key = address_key;",
        context=phase_context_map,
        phase="entity-address-unified test phase",
    )

    assert rowcount == 5
    assert "SET LOCAL temp_file_limit = '32GB';" in statements
    assert any(statement.startswith("ROLLBACK TO SAVEPOINT") for statement in statements)
    assert statements[-1] == "UPDATE mrf.entity_address_unified_raw SET address_key = address_key;"
    assert phase_context_map["phase_timings"]["entity-address-unified test phase"]["rows"] == 5


@pytest.mark.asyncio
async def test_entity_address_unified_support_stage_records_bulk_phase_timings(monkeypatch):
    """Unified support staging reports timing for each bulk phase."""
    statements = []
    events = []
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_WORK_MEM", "32MB")

    class FakeModel:
        __tablename__ = "entity_address_evidence"

    class FakeStage:
        __tablename__ = "entity_address_evidence_20260614"

    class FakeConn:
        async def status(self, statement):
            statements.append(statement)
            if "INSERT INTO mrf.entity_address_evidence_20260614" in statement:
                return 11
            return None

    class FakeDB:
        @asynccontextmanager
        async def acquire(self):
            yield FakeConn()

        async def scalar(self, statement):
            statements.append(statement)
            return 3

    def fake_support_stage_statements(*_args, **_kwargs):
        return [
            entity_address_unified._SupportStageStatement(
                "support tables",
                "TRUNCATE TABLE mrf.entity_address_evidence_20260614;",
                parallel=False,
            ),
            entity_address_unified._SupportStageStatement(
                "evidence", "INSERT INTO mrf.entity_address_evidence_20260614 SELECT 1;"
            ),
        ]

    monkeypatch.setattr(entity_address_unified, "db", FakeDB())
    monkeypatch.setattr(entity_address_unified, "_support_stage_statements", fake_support_stage_statements)
    monkeypatch.setattr(entity_address_unified, "enqueue_live_progress", lambda **payload: events.append(payload))
    support_context_map = {}
    counts = await entity_address_unified._populate_support_stage_tables(
        "mrf",
        "entity_address_unified_stage",
        {FakeModel: FakeStage},
        plan=entity_address_unified._SupportStagePlan("run_1", "node_a"),
        run_id="run_eau",
        context=support_context_map,
    )
    assert counts == {"entity_address_evidence": 3}
    assert "SET LOCAL work_mem = '32MB';" in statements
    assert "INSERT INTO mrf.entity_address_evidence_20260614 SELECT 1;" in statements
    assert support_context_map["phase_timings"]["entity-address-unified building support tables"]["count"] in {1}
    assert support_context_map["phase_timings"]["entity-address-unified building evidence"]["count"] in {1}
    assert support_context_map["phase_timings"]["entity-address-unified building evidence"]["rows"] == 11
    assert events[0]["phase"] == "entity-address-unified building support tables"
    assert events[-1]["phase"] == "entity-address-unified built evidence"


@pytest.mark.asyncio
async def test_entity_address_unified_support_stage_runs_parallel_inserts(monkeypatch):
    """Independent unified support inserts execute concurrently."""
    concurrency_map = {"active": 0, "max_active": 0}
    operation_order_list = []

    class FakeModel:
        __tablename__ = "entity_address_evidence"

    class FakeStage:
        __tablename__ = "entity_address_evidence_20260614"

    class FakeDB:
        async def status(self, statement):
            if "TRUNCATE TABLE" in statement:
                operation_order_list.append("truncate")
                return None
            operation_order_list.append(statement)
            concurrency_map["active"] += 1
            concurrency_map["max_active"] = max(concurrency_map["max_active"], concurrency_map["active"])
            await asyncio.sleep(0.01)
            concurrency_map["active"] -= 1
            return 1

        async def scalar(self, _statement):
            return 0

    def fake_support_stage_statements(*_args, **_kwargs):
        return [
            entity_address_unified._SupportStageStatement(
                "support tables",
                "TRUNCATE TABLE mrf.entity_address_evidence_20260614;",
                parallel=False,
            ),
            entity_address_unified._SupportStageStatement(
                "evidence", "INSERT INTO mrf.entity_address_evidence_20260614 SELECT 1;"
            ),
            entity_address_unified._SupportStageStatement(
                "procedure bridge",
                "INSERT INTO mrf.entity_address_procedure_bridge_20260614 SELECT 1;",
            ),
            entity_address_unified._SupportStageStatement(
                "medication bridge",
                "INSERT INTO mrf.entity_address_medication_bridge_20260614 SELECT 1;",
            ),
        ]

    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_SUPPORT_CONCURRENCY", "2")
    monkeypatch.setattr(entity_address_unified, "db", FakeDB())
    monkeypatch.setattr(entity_address_unified, "_support_stage_statements", fake_support_stage_statements)
    support_context_map = {}
    await entity_address_unified._populate_support_stage_tables(
        "mrf",
        "entity_address_unified_stage",
        {FakeModel: FakeStage},
        plan=entity_address_unified._SupportStagePlan("run_1", "node_a"),
        context=support_context_map,
    )
    assert operation_order_list[0] == "truncate"
    assert concurrency_map["max_active"] in {2}
    assert support_context_map["support_stage_concurrency"] == 2


@pytest.mark.asyncio
async def test_entity_address_unified_support_stage_indexes_run_parallel(monkeypatch):
    concurrency_map = {"active": 0, "max_active": 0}
    events = []

    class FakeModelA:
        __tablename__ = "entity_address_evidence"

    class FakeModelB:
        __tablename__ = "entity_address_procedure_bridge"

    class FakeModelC:
        __tablename__ = "entity_address_medication_bridge"

    class FakeStageA:
        __tablename__ = "entity_address_evidence_20260614"

    class FakeStageB:
        __tablename__ = "entity_address_procedure_bridge_20260614"

    class FakeStageC:
        __tablename__ = "entity_address_medication_bridge_20260614"

    async def fake_create_stage_indexes(_stage_cls, _db_schema, *, context=None):
        concurrency_map["active"] += 1
        concurrency_map["max_active"] = max(concurrency_map["max_active"], concurrency_map["active"])
        await asyncio.sleep(0.01)
        concurrency_map["active"] -= 1
        if context is not None:
            context.setdefault("indexed", 0)
            context["indexed"] += 1

    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_SUPPORT_INDEX_CONCURRENCY", "2")
    monkeypatch.setattr(
        entity_address_unified,
        "_create_stage_indexes",
        fake_create_stage_indexes,
    )
    monkeypatch.setattr(entity_address_unified, "enqueue_live_progress", lambda **payload: events.append(payload))

    index_context_map = {}
    await entity_address_unified._create_support_stage_indexes(
        {
            FakeModelA: FakeStageA,
            FakeModelB: FakeStageB,
            FakeModelC: FakeStageC,
        },
        "mrf",
        context=index_context_map,
        run_id="run_eau",
    )

    assert concurrency_map["max_active"] in {2}
    assert index_context_map["support_stage_index_concurrency"] == 2
    assert index_context_map["indexed"] == 3
    assert events[-1]["done"] == 3


@pytest.mark.asyncio
async def test_entity_address_unified_prepare_support_tables_heap_load_drops_primary(monkeypatch):
    statements = []
    created_tables = []

    class FakeDB:
        async def status(self, statement):
            statements.append(statement)

        async def create_table(self, table, checkfirst=True):
            created_tables.append((table, checkfirst))

    class FakeStage:
        __tablename__ = "entity_address_procedure_bridge_20260614"
        __table__ = object()

    monkeypatch.setattr(entity_address_unified, "DEFAULT_SUPPORT_HEAP_LOAD", True)
    monkeypatch.setattr(entity_address_unified, "db", FakeDB())
    monkeypatch.setattr(
        entity_address_unified,
        "_support_stage_classes",
        lambda _import_date: {entity_address_unified.EntityAddressProcedureBridge: FakeStage},
    )

    stages = await entity_address_unified._prepare_support_stage_tables(
        "mrf",
        "20260614",
    )

    assert stages == {entity_address_unified.EntityAddressProcedureBridge: FakeStage}
    assert created_tables == [(FakeStage.__table__, True)]
    assert statements[0] == "DROP TABLE IF EXISTS mrf.entity_address_procedure_bridge_20260614;"
    assert "DROP CONSTRAINT" in statements[1]
    assert "entity_address_procedure_bridge_20260614" in statements[1]


@pytest.mark.asyncio
async def test_entity_address_unified_prepare_support_tables_can_keep_primary(monkeypatch):
    statements = []

    class FakeDB:
        async def status(self, statement):
            statements.append(statement)

        async def create_table(self, table, checkfirst=True):
            del table, checkfirst

    class FakeStage:
        __tablename__ = "entity_address_procedure_bridge_20260614"
        __table__ = object()

    monkeypatch.setattr(entity_address_unified, "DEFAULT_SUPPORT_HEAP_LOAD", False)
    monkeypatch.setattr(entity_address_unified, "db", FakeDB())
    monkeypatch.setattr(
        entity_address_unified,
        "_support_stage_classes",
        lambda _import_date: {entity_address_unified.EntityAddressProcedureBridge: FakeStage},
    )

    await entity_address_unified._prepare_support_stage_tables(
        "mrf",
        "20260614",
    )

    assert statements == ["DROP TABLE IF EXISTS mrf.entity_address_procedure_bridge_20260614;"]


def test_entity_address_unified_support_primary_key_sql_restores_constraint():
    sql = entity_address_unified._ensure_stage_primary_key_sql(
        "mrf",
        "entity_address_procedure_bridge_20260614",
        ["location_key", "npi", "code_system", "code"],
    )

    assert "IF NOT EXISTS" in sql
    assert "target_table_oid" in sql
    assert "resolved_constraint_name" in sql
    assert "orphan_index" in sql
    assert "DROP INDEX IF EXISTS %I.%I" in sql
    assert "ADD CONSTRAINT %I" in sql
    assert "MD5(target_table_oid::text)" in sql
    assert "entity_address_procedure_bridge_20260614_pkey" in sql
    assert "PRIMARY KEY (location_key, npi, code_system, code)" in sql


@pytest.mark.asyncio
async def test_entity_address_unified_support_indexes_restore_primary_before_secondary(monkeypatch):
    operation_order_list = []

    class FakeModelA:
        __tablename__ = "entity_address_procedure_bridge"

    class FakeStageA:
        __tablename__ = "entity_address_procedure_bridge_20260614"

    class FakeModelB:
        __tablename__ = "entity_address_medication_bridge"

    class FakeStageB:
        __tablename__ = "entity_address_medication_bridge_20260614"

    async def fake_ensure_stage_primary_key(stage_cls, _db_schema, *, context=None):
        del context
        operation_order_list.append(f"pk:{stage_cls.__tablename__}")

    async def fake_create_stage_indexes(stage_cls, _db_schema, *, context=None):
        del context
        operation_order_list.append(f"idx:{stage_cls.__tablename__}")

    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_SUPPORT_INDEX_CONCURRENCY", "1")
    monkeypatch.setattr(
        entity_address_unified,
        "_ensure_stage_primary_key",
        fake_ensure_stage_primary_key,
    )
    monkeypatch.setattr(
        entity_address_unified,
        "_create_stage_indexes",
        fake_create_stage_indexes,
    )

    await entity_address_unified._create_support_stage_indexes(
        {FakeModelA: FakeStageA, FakeModelB: FakeStageB},
        "mrf",
    )

    assert operation_order_list == [
        "pk:entity_address_procedure_bridge_20260614",
        "idx:entity_address_procedure_bridge_20260614",
        "pk:entity_address_medication_bridge_20260614",
        "idx:entity_address_medication_bridge_20260614",
    ]


def test_entity_address_unified_facility_candidate_sql_can_shard_targets():
    sql = entity_address_unified._facility_anchor_npi_candidate_sql(
        "mrf",
        "facility_anchor_npi_candidate_20260614",
        "entity_address_unified_20260614",
        source_run_id="run_1",
        candidate_shards=4,
        candidate_shard=2,
    )

    assert "hashtext(t.location_key) % 4" in sql
    assert "= 2" in sql
    assert "t.entity_type = 'facility_anchor'" in sql


def test_entity_address_unified_bridge_sql_can_shard_by_location_key():
    procedure_sql = entity_address_unified._procedure_bridge_sql(
        "mrf",
        "entity_address_procedure_bridge_20260614",
        "entity_address_unified_20260614",
        bridge_shards=4,
        bridge_shard=3,
    )
    medication_sql = entity_address_unified._medication_bridge_sql(
        "mrf",
        "entity_address_medication_bridge_20260614",
        "entity_address_unified_20260614",
        bridge_shards=2,
        bridge_shard=1,
    )

    assert "hashtext(t.location_key) % 4" in procedure_sql
    assert "= 3" in procedure_sql
    assert "hashtext(t.location_key) % 2" in medication_sql
    assert "= 1" in medication_sql


def test_entity_address_unified_support_statements_shard_facility_candidates(monkeypatch):
    def stage(name):
        return type(f"Stage_{name}", (), {"__tablename__": name})

    monkeypatch.setattr(entity_address_unified, "DEFAULT_FACILITY_CANDIDATE_SHARDS", 3)
    monkeypatch.setattr(entity_address_unified, "DEFAULT_PROCEDURE_BRIDGE_SHARDS", 1)
    monkeypatch.setattr(entity_address_unified, "DEFAULT_MEDICATION_BRIDGE_SHARDS", 1)

    statements = entity_address_unified._support_stage_statements(
        "mrf",
        "entity_address_unified_20260614",
        {
            entity_address_unified.EntityAddressEvidence: stage("entity_address_evidence_20260614"),
            entity_address_unified.EntityAddressPlanBridge: stage("entity_address_plan_bridge_20260614"),
            entity_address_unified.EntityAddressProcedureBridge: stage("entity_address_procedure_bridge_20260614"),
            entity_address_unified.EntityAddressMedicationBridge: stage("entity_address_medication_bridge_20260614"),
            entity_address_unified.FacilityAnchorNPICandidate: stage("facility_anchor_npi_candidate_20260614"),
        },
        plan=entity_address_unified._SupportStagePlan(
            source_run_id="run_1",
            node_id=None,
            build_network_bridge=False,
            available={
                "facility_anchor": True,
                "facility_anchor.medicare_ccn": True,
            },
        ),
    )

    facility_statements = [
        statement for statement in statements if statement.label.startswith("facility anchor npi candidate")
    ]

    assert [statement.label for statement in facility_statements] == [
        "facility anchor npi candidate shard 1/3",
        "facility anchor npi candidate shard 2/3",
        "facility anchor npi candidate shard 3/3",
    ]
    assert "hashtext(t.location_key) % 3" in facility_statements[0].statement
    assert "= 0" in facility_statements[0].statement
    assert "= 1" in facility_statements[1].statement
    assert "= 2" in facility_statements[2].statement


def test_entity_address_unified_support_statements_shard_code_bridges(monkeypatch):
    def stage(name):
        return type(f"Stage_{name}", (), {"__tablename__": name})

    monkeypatch.setattr(entity_address_unified, "DEFAULT_PROCEDURE_BRIDGE_SHARDS", 3)
    monkeypatch.setattr(entity_address_unified, "DEFAULT_MEDICATION_BRIDGE_SHARDS", 2)

    statements = entity_address_unified._support_stage_statements(
        "mrf",
        "entity_address_unified_20260614",
        {
            entity_address_unified.EntityAddressEvidence: stage("entity_address_evidence_20260614"),
            entity_address_unified.EntityAddressPlanBridge: stage("entity_address_plan_bridge_20260614"),
            entity_address_unified.EntityAddressProcedureBridge: stage("entity_address_procedure_bridge_20260614"),
            entity_address_unified.EntityAddressMedicationBridge: stage("entity_address_medication_bridge_20260614"),
        },
        plan=entity_address_unified._SupportStagePlan(
            source_run_id="run_1",
            node_id=None,
            build_network_bridge=False,
            available={},
        ),
    )

    procedure_statements = [statement for statement in statements if statement.label.startswith("procedure bridge")]
    medication_statements = [statement for statement in statements if statement.label.startswith("medication bridge")]

    assert [statement.label for statement in procedure_statements] == [
        "procedure bridge shard 1/3",
        "procedure bridge shard 2/3",
        "procedure bridge shard 3/3",
    ]
    assert [statement.label for statement in medication_statements] == [
        "medication bridge shard 1/2",
        "medication bridge shard 2/2",
    ]
    assert "hashtext(t.location_key) % 3" in procedure_statements[0].statement
    assert "= 0" in procedure_statements[0].statement
    assert "= 1" in procedure_statements[1].statement
    assert "= 2" in procedure_statements[2].statement
    assert "hashtext(t.location_key) % 2" in medication_statements[0].statement
    assert "= 0" in medication_statements[0].statement
    assert "= 1" in medication_statements[1].statement


def test_entity_address_unified_support_statements_can_skip_optional_serving_tables(
    monkeypatch,
):
    def stage(name):
        return type(f"Stage_{name}", (), {"__tablename__": name})

    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_BUILD_CODE_BRIDGES", "0")
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_BUILD_FACILITY_CANDIDATES", "0")

    statements = entity_address_unified._support_stage_statements(
        "mrf",
        "entity_address_unified_20260614",
        {
            entity_address_unified.EntityAddressEvidence: stage("entity_address_evidence_20260614"),
            entity_address_unified.EntityAddressPlanBridge: stage("entity_address_plan_bridge_20260614"),
            entity_address_unified.EntityAddressProcedureBridge: stage("entity_address_procedure_bridge_20260614"),
            entity_address_unified.EntityAddressMedicationBridge: stage("entity_address_medication_bridge_20260614"),
            entity_address_unified.FacilityAnchorNPICandidate: stage("facility_anchor_npi_candidate_20260614"),
        },
        plan=entity_address_unified._SupportStagePlan(
            source_run_id="run_1",
            node_id=None,
            build_network_bridge=False,
            available={
                "facility_anchor": True,
                "facility_anchor.medicare_ccn": True,
            },
        ),
    )

    labels = [statement.label for statement in statements]

    assert "evidence" in labels
    assert "plan bridge" in labels
    assert not any(label.startswith("procedure bridge") for label in labels)
    assert not any(label.startswith("medication bridge") for label in labels)
    assert not any(label.startswith("facility anchor npi candidate") for label in labels)


def _assert_evidence_stage_location_key_contract(apply_sql, evidence_table, index_sql):
    """Assert evidence stage location key contract."""
    assert f"FROM mrf.{evidence_table} AS e" in apply_sql
    assert "e.evidence_shard = 7" in apply_sql
    assert "t.location_key = e.location_key" in apply_sql
    assert "t.checksum =" not in apply_sql
    assert "IS DISTINCT FROM e.evidence_sources" in apply_sql
    assert "IS DISTINCT FROM e.evidence_record_ids" in apply_sql
    assert "WHEN e.is_mail_type THEN t.source_count" in apply_sql
    assert "WHEN e.is_mail_type THEN t.independent_source_count" in apply_sql
    assert "WHEN e.is_mail_type THEN t.multi_source_confirmed" in apply_sql
    assert "ELSE COALESCE(CARDINALITY(e.evidence_sources), 0)::int" in apply_sql
    assert "ELSE COALESCE(CARDINALITY(e.evidence_sources), 0) > 1" in apply_sql
    assert "is_telehealth_only = e.evidence_telehealth_only" in apply_sql


def test_entity_address_unified_evidence_stage_updates_by_location_key():
    """Evidence staging joins provider records through stable location keys."""
    evidence_table = entity_address_unified._evidence_stage_table_name("entity_address_unified_stage")
    prepare_sql = entity_address_unified._prepare_multi_source_evidence_table_sql(
        "mrf",
        evidence_table,
        unlogged=False,
    )
    load_sql = entity_address_unified._load_multi_source_evidence_base_sql(
        "mrf",
        "entity_address_unified_stage",
        evidence_table,
        evidence_shards=32,
    )
    insert_sql = entity_address_unified._insert_multi_source_evidence_shard_sql(
        "mrf",
        "entity_address_unified_stage",
        evidence_table,
        evidence_shards=32,
        evidence_shard=7,
    )
    index_sql = entity_address_unified._index_multi_source_evidence_table_sql(
        "mrf",
        evidence_table,
    )
    apply_sql = entity_address_unified._apply_multi_source_evidence_sql(
        "mrf",
        "entity_address_unified_stage",
        evidence_table,
        evidence_shard=7,
    )

    assert f"CREATE TABLE mrf.{evidence_table}" in prepare_sql
    assert "location_key varchar(64) PRIMARY KEY" in prepare_sql
    assert "address_key uuid" in prepare_sql
    assert "street_key varchar" in prepare_sql
    assert "source_record_ids varchar[] NOT NULL" in prepare_sql
    assert f"INSERT INTO mrf.{evidence_table}" in load_sql
    assert "FROM mrf.entity_address_unified_stage" in load_sql
    assert "COALESCE(address_key::text, '')" in load_sql
    assert "t.address_key::uuid AS address_key" in load_sql
    assert "CASE WHEN t.address_key IS NULL THEN regexp_replace(" in load_sql
    assert "COALESCE(NULLIF(t.city_norm, '')" in load_sql
    assert "% 32" in load_sql
    assert "keyed AS MATERIALIZED" in insert_sql
    assert "location_key," in insert_sql
    assert "address_key," in insert_sql
    assert f"FROM mrf.{evidence_table}" in insert_sql
    assert "= 7" in insert_sql
    assert "ARRAY_AGG(DISTINCT src.src ORDER BY src.src)" in insert_sql
    assert "ARRAY_AGG(DISTINCT rid.rid ORDER BY rid.rid)" in insert_sql
    assert "re.address_key IS NOT DISTINCT FROM se.address_key" in insert_sql
    assert "se.address_key IS NOT DISTINCT FROM k.address_key" in insert_sql
    assert "JOIN mrf.entity_address_unified_stage AS t" not in insert_sql
    assert "UPDATE mrf." in insert_sql
    assert "CREATE INDEX IF NOT EXISTS" in index_sql
    assert f"ON mrf.{evidence_table} (evidence_shard, location_key)" in index_sql
    _assert_evidence_stage_location_key_contract(apply_sql, evidence_table, index_sql)


def test_entity_address_unified_evidence_base_can_scope_to_affected_groups():
    evidence_table = entity_address_unified._evidence_stage_table_name("entity_address_unified_stage")
    load_sql = entity_address_unified._load_multi_source_evidence_base_sql(
        "mrf",
        "entity_address_unified_stage",
        evidence_table,
        evidence_shards=32,
        affected_group_table="entity_address_unified_stage_affected_groups",
    )

    assert "FROM mrf.entity_address_unified_stage AS t" in load_sql
    assert "FROM mrf.entity_address_unified_stage_affected_groups AS affected" in load_sql
    assert "affected.entity_type = t.entity_type" in load_sql
    assert "affected.entity_id = t.entity_id" in load_sql
    assert "affected.address_key = t.address_key" in load_sql
    assert "affected.street_key IS NOT DISTINCT FROM" in load_sql


def test_entity_address_unified_evidence_base_can_scope_to_affected_npis():
    evidence_table = entity_address_unified._evidence_stage_table_name("entity_address_unified_stage")
    load_sql = entity_address_unified._load_multi_source_evidence_base_sql(
        "mrf",
        "entity_address_unified_stage",
        evidence_table,
        evidence_shards=32,
        affected_group_table="entity_address_unified_stage_affected_groups",
        affected_scope="npi",
    )

    assert "FROM mrf.entity_address_unified_stage AS t" in load_sql
    assert "FROM mrf.entity_address_unified_stage_affected_groups AS affected" in load_sql
    assert "affected.entity_npi IS NOT NULL" in load_sql
    assert "affected.entity_npi = COALESCE(t.npi, CASE" in load_sql
    assert "affected.entity_type = t.entity_type" not in load_sql
    assert "affected.address_key = t.address_key" not in load_sql


def test_entity_address_unified_builds_evidence_and_bridge_stage_sql():
    stage_classes = entity_address_unified._support_stage_classes("20260614")
    sql_blob = "\n".join(
        entity_address_unified._support_stage_sql(
            "mrf",
            "entity_address_unified_stage",
            stage_classes,
            plan=entity_address_unified._SupportStagePlan(
                source_run_id="run_1",
                node_id="node_a",
                raw_table="entity_address_unified_raw",
                build_network_bridge=True,
            ),
        )
    )

    assert "TRUNCATE TABLE mrf.entity_address_evidence_20260614" in sql_blob
    assert "INSERT INTO mrf.entity_address_evidence_20260614" in sql_blob
    assert "FROM mrf.entity_address_unified_raw" in sql_blob
    assert "ROW_NUMBER() OVER ()::bigint AS evidence_id" in sql_blob
    assert "ROW_NUMBER() OVER (ORDER BY" not in sql_blob
    assert "'run_1'::varchar AS source_run_id" in sql_blob
    assert "'node_a'::varchar AS node_id" in sql_blob
    assert "INSERT INTO mrf.entity_address_plan_bridge_20260614" in sql_blob
    assert "unnest(COALESCE(t.aca_plan_array, ARRAY[]::varchar[]))" in sql_blob
    assert "INSERT INTO mrf.entity_address_network_bridge_20260614" in sql_blob
    assert "unnest(COALESCE(t.plans_network_array, ARRAY[]::int[]))" in sql_blob
    assert "INSERT INTO mrf.entity_address_procedure_bridge_20260614" in sql_blob
    assert "'HP_PROCEDURE_CODE'::varchar AS code_system" in sql_blob
    assert "INSERT INTO mrf.entity_address_medication_bridge_20260614" in sql_blob
    assert "'HP_RX_CODE'::varchar AS code_system" in sql_blob


def test_entity_address_unified_partial_support_stage_reuses_live_bridge_rows():
    stage_classes = entity_address_unified._support_stage_classes("20260614")
    sql_blob = "\n".join(
        entity_address_unified._support_stage_sql(
            "mrf",
            "entity_address_unified_stage",
            stage_classes,
            plan=entity_address_unified._SupportStagePlan(
                source_run_id="run_1",
                node_id="node_a",
                build_network_bridge=True,
                affected_group_table="entity_address_unified_stage_affected_groups",
            ),
        )
    )

    assert "INSERT INTO mrf.entity_address_procedure_bridge_20260614 (location_key, npi, code_system, code)" in sql_blob
    assert "FROM mrf.entity_address_procedure_bridge AS b" in sql_blob
    assert "FROM mrf.entity_address_medication_bridge AS b" in sql_blob
    assert "FROM mrf.entity_address_plan_bridge AS b" in sql_blob
    assert "FROM mrf.entity_address_network_bridge AS b" in sql_blob
    assert "JOIN mrf.entity_address_unified AS live" in sql_blob
    assert "FROM mrf.entity_address_unified_stage_affected_groups AS affected" in sql_blob
    assert "affected.entity_type = live.entity_type" in sql_blob
    assert "affected.address_key = live.address_key" in sql_blob
    assert "affected.entity_type = t.entity_type" in sql_blob
    assert "affected.address_key = t.address_key" in sql_blob
    assert "unnest(COALESCE(t.medications_array, ARRAY[]::int[]))" in sql_blob
    assert "unnest(COALESCE(t.procedures_array, ARRAY[]::int[]))" in sql_blob


def test_entity_address_unified_partial_support_patch_stages_only_affected_rows():
    stage_classes = entity_address_unified._support_stage_classes("20260614")
    sql_blob = "\n".join(
        entity_address_unified._support_stage_sql(
            "mrf",
            "entity_address_unified_stage",
            stage_classes,
            plan=entity_address_unified._SupportStagePlan(
                source_run_id="run_1",
                node_id="node_a",
                build_network_bridge=True,
                available={
                    "facility_anchor": True,
                    "facility_anchor.medicare_ccn": True,
                },
                affected_group_table="entity_address_unified_stage_affected_groups",
                copy_unaffected_bridges=False,
            ),
        )
    )

    assert "FROM mrf.entity_address_procedure_bridge AS b" not in sql_blob
    assert "FROM mrf.entity_address_medication_bridge AS b" not in sql_blob
    assert "FROM mrf.entity_address_unified_stage_affected_groups AS affected" in sql_blob
    assert "affected.entity_type = t.entity_type" in sql_blob
    assert "affected.address_key = t.address_key" in sql_blob
    assert "INSERT INTO mrf.entity_address_evidence_20260614" in sql_blob
    assert "FROM mrf.entity_address_unified_stage AS t" in sql_blob
    assert "INSERT INTO mrf.facility_anchor_npi_candidate_20260614" not in sql_blob


def test_entity_address_unified_partial_support_patch_sql_offsets_evidence_ids():
    stage_classes = entity_address_unified._support_stage_classes("20260614")
    statements = entity_address_unified._partial_support_patch_sql(
        "mrf",
        stage_classes,
        old_entity_table="entity_address_unified_old",
        affected_group_table="entity_address_unified_stage_affected_groups",
        build_network_bridge=True,
    )
    sql_blob = "\n".join(statement for _, statement in statements)

    assert "DELETE FROM mrf.entity_address_evidence AS support" in sql_blob
    assert "DELETE FROM mrf.entity_address_procedure_bridge AS support" in sql_blob
    assert "FROM mrf.entity_address_unified_old AS live" in sql_blob
    assert "live.location_key = support.location_key" in sql_blob
    assert "FROM mrf.entity_address_unified_stage_affected_groups AS affected" in sql_blob
    assert "INSERT INTO mrf.entity_address_evidence (evidence_id" in sql_blob
    assert "SELECT COALESCE(MAX(evidence_id), 0) FROM mrf.entity_address_evidence" in sql_blob
    assert "ROW_NUMBER() OVER ())::bigint AS evidence_id" in sql_blob


class _OrdinaryPublicationDB:
    """Expose transactional ordinary input selection without snapshot custody."""

    is_in_transaction = False

    @asynccontextmanager
    async def session_factory(self):
        yield self

    @asynccontextmanager
    async def begin(self):
        self.is_in_transaction = True
        try:
            yield self
        finally:
            self.is_in_transaction = False

    def in_transaction(self):
        return self.is_in_transaction

    async def scalar(self, statement, _params=None):
        assert self.in_transaction()
        statement = str(statement)
        if statement == "SELECT to_regclass(:name)":
            return None
        if "SELECT EXISTS(SELECT 1 FROM pg_inherits" in statement:
            return False
        raise AssertionError(f"unexpected ordinary input SQL: {statement}")


@pytest.mark.asyncio
async def test_entity_address_unified_shutdown_rejects_live_main_patch_publish(monkeypatch):
    monkeypatch.setattr(entity_address_unified, "ensure_database", AsyncMock())
    monkeypatch.setattr(entity_address_unified, "db", _OrdinaryPublicationDB())
    shutdown_context_map = {
        "import_date": "20260614",
        "context": {
            "run": 1,
            "refresh_mode": "full",
            "partial_main_patch_publish": True,
        },
    }

    with pytest.raises(RuntimeError, match="live main-table patch publishing is disabled"):
        await entity_address_unified.shutdown(shutdown_context_map)


def test_entity_address_unified_provider_directory_replacement_copies_unaffected_live_rows():
    sql = entity_address_unified._copy_unaffected_live_entity_rows_sql(
        "mrf",
        live_table="entity_address_unified",
        stage_table="entity_address_unified_20260614",
        affected_group_table="entity_address_unified_20260614_pd_groups",
    )

    assert "INSERT INTO mrf.entity_address_unified_20260614" in sql
    assert "FROM mrf.entity_address_unified AS live" in sql
    assert "FROM mrf.entity_address_unified_20260614_pd_groups AS affected" in sql
    assert "affected_npis AS MATERIALIZED" in sql
    assert "affected_unknown_groups AS MATERIALIZED" in sql
    assert "affected_npi.entity_npi = COALESCE(live.npi, CASE" in sql
    assert "affected.entity_npi IS NULL" in sql
    assert "LEFT JOIN mrf.entity_address_unified_20260614 AS replacement" in sql
    assert "replacement.location_key = live.location_key" in sql
    assert "replacement.location_key IS NULL" in sql
    assert "ON CONFLICT (location_key) DO NOTHING" in sql
    assert "DELETE FROM mrf.entity_address_unified" not in sql


def _provider_directory_replacement_sql_parts():
    heap_name = _entity_address_unified_private("_provider_directory_replacement_stage_table_name")(
        "entity_address_unified_20260614"
    )
    affected_location_table = _entity_address_unified_private("_affected_live_location_table")(
        "entity_address_unified_20260614"
    )
    create_sql = _entity_address_unified_private("_create_provider_directory_replacement_stage_sql")(
        "mrf",
        replacement_stage_table=heap_name,
        stage_table="entity_address_unified_20260614",
    )
    prepare_affected_sql = _entity_address_unified_private("_prepare_affected_live_locations_sql")(
        "mrf",
        live_table="entity_address_unified",
        affected_group_table="entity_address_unified_20260614_pd_groups",
        replacement_lookup_table="entity_address_unified_20260614",
        affected_location_table=affected_location_table,
    )
    index_affected_sql = _entity_address_unified_private("_index_affected_live_locations_sql")(
        "mrf",
        affected_location_table,
    )
    copy_live_sql = _entity_address_unified_private("_copy_unaffected_rows_by_location_sql")(
        "mrf",
        live_table="entity_address_unified",
        target_stage_table=heap_name,
        affected_location_table=affected_location_table,
    )
    copy_stage_sql = _entity_address_unified_private("_copy_stage_entity_rows_sql")(
        "mrf",
        source_stage_table="entity_address_unified_20260614",
        target_stage_table=heap_name,
    )
    return {
        "heap_name": heap_name,
        "affected_location_table": affected_location_table,
        "create_sql": create_sql,
        "prepare_affected_sql": prepare_affected_sql,
        "index_affected_sql": index_affected_sql,
        "copy_live_sql": copy_live_sql,
        "copy_stage_sql": copy_stage_sql,
    }


def test_entity_address_unified_provider_directory_replacement_can_copy_into_heap():
    parts = _provider_directory_replacement_sql_parts()
    heap_name = parts["heap_name"]
    affected_location_table = parts["affected_location_table"]
    create_sql = parts["create_sql"]
    prepare_affected_sql = parts["prepare_affected_sql"]
    index_affected_sql = parts["index_affected_sql"]
    copy_live_sql = parts["copy_live_sql"]
    copy_stage_sql = parts["copy_stage_sql"]
    assert heap_name.endswith("_pd_replacement")
    assert f"CREATE UNLOGGED TABLE mrf.{heap_name}" in create_sql
    assert "(LIKE mrf.entity_address_unified_20260614 INCLUDING DEFAULTS)" in create_sql
    assert affected_location_table.endswith("_pd_live_locations")
    assert f"CREATE UNLOGGED TABLE mrf.{affected_location_table} AS" in prepare_affected_sql
    assert "affected_npis AS MATERIALIZED" in prepare_affected_sql
    assert "affected_unknown_groups AS MATERIALIZED" in prepare_affected_sql
    assert "FROM mrf.entity_address_unified AS live" in prepare_affected_sql
    assert "JOIN affected_npis AS affected_npi" in prepare_affected_sql
    assert "FROM mrf.entity_address_unified_20260614 AS replacement" in prepare_affected_sql
    assert prepare_affected_sql.count("FROM mrf.entity_address_unified_20260614 AS replacement") == 1
    assert "CREATE UNIQUE INDEX" in index_affected_sql
    assert f"ON mrf.{affected_location_table} (location_key)" in index_affected_sql
    assert f"INSERT INTO mrf.{heap_name}" in copy_live_sql
    assert f"LEFT JOIN mrf.{affected_location_table} AS affected" in copy_live_sql
    assert "affected.location_key = live.location_key" in copy_live_sql
    assert "WHERE affected.location_key IS NULL" in copy_live_sql
    assert "ON CONFLICT" not in copy_live_sql
    assert "DELETE FROM" not in "\n".join((prepare_affected_sql, copy_live_sql, copy_stage_sql))
    assert f"INSERT INTO mrf.{heap_name}" in copy_stage_sql
    assert "FROM mrf.entity_address_unified_20260614 AS stage" in copy_stage_sql


def test_provider_directory_replacement_stage_rebuilds_indexes_after_promote():
    from process import entity_address_pre_cutover as pre_cutover

    source = inspect.getsource(entity_address_unified.process_data)
    finalize_source = inspect.getsource(pre_cutover.finalize_stage_before_cutover)
    compaction_source = inspect.getsource(pre_cutover.run_geo_compaction_phase)
    promote = "await preparation_admission.replace_compacted_stage("
    invalidate = 'context["stage_indexes_prepared"] = False'
    rebuild = "await native._create_stage_indexes(stage_cls, db_schema, context=context)"

    promote_at = source.index(promote)
    invalidate_at = source.index(invalidate, promote_at)
    projection_at = finalize_source.index("await native._materialize_geo_assurance(")
    compact_at = finalize_source.index("await run_geo_compaction_phase(")
    rebuild_at = finalize_source.index(rebuild)

    assert promote_at < invalidate_at
    assert projection_at < compact_at < rebuild_at
    assert "await native._compact_geo_assurance_stage(" in compaction_source
    assert "partial_provider_directory_replacement_stage_indexes_invalidated" in source[promote_at:]


@pytest.mark.asyncio
async def test_provider_directory_shutdown_rejects_support_patch_publish(monkeypatch):
    monkeypatch.setattr(entity_address_unified, "ensure_database", AsyncMock())
    monkeypatch.setattr(entity_address_unified, "db", _OrdinaryPublicationDB())
    shutdown_context_map = {
        "import_date": "20260614",
        "context": {
            "run": 1,
            "refresh_mode": "provider-directory-partial",
            "partial_support_patch_publish": True,
        },
    }

    with pytest.raises(RuntimeError, match="replacement-stage table swap"):
        await entity_address_unified.shutdown(shutdown_context_map)


def _partial_shutdown_payload():
    return {
        "import_date": "20260614",
        "context": {
            "run": 1,
            "test_mode": False,
            "refresh_mode": "provider-directory-partial",
            "stage_indexes_prepared": True,
            "support_stage_indexes_prepared": True,
            "partial_provider_directory_replacement_publish": True,
            "partial_provider_directory_coordinate_scope_table": ("entity_address_unified_20260614_pd_live_locations"),
            "partial_provider_directory_replacement_rows": 120,
            "partial_provider_directory_unaffected_live_rows_copied": 100,
            "partial_provider_directory_affected_stage_rows_copied": 20,
            "staged_rows": 120,
            "npi_rows": 0,
            "inferred_rows": 0,
            "multi_source_rows": 0,
            "support_counts": {},
        },
    }


@pytest.mark.asyncio
async def test_provider_directory_partial_shutdown_uses_atomic_publisher(monkeypatch):
    """Publish the replacement stage atomically without mutating live relations."""
    statements = []
    publish_mock = AsyncMock()

    class FakeDB(_OrdinaryPublicationDB):
        async def scalar(self, statement, _params=None):
            if "COUNT(*) FROM mrf.entity_address_unified" in str(statement):
                return 100
            return await super().scalar(statement, _params)

        async def status(self, statement):
            statements.append(statement)
            return "OK"

    monkeypatch.setattr(entity_address_unified, "DEFAULT_MIN_ROWS", 1)
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_POST_PUBLISH_INDEX_PROFILE", "none")
    for attr_name, patch_value in (
        ("db", FakeDB()),
        ("_address_alias_generation", AsyncMock(return_value=0)),
        ("ensure_database", AsyncMock()),
        ("_has_table", AsyncMock(return_value=True)),
        ("_inherit_archive_coordinates", AsyncMock(return_value={"inherited_rows": 0, "ambiguous_rows": 0})),
        ("_support_stage_classes", lambda _import_date: {}),
        ("mark_control_run", AsyncMock()),
        ("_run_publish_validation", AsyncMock(return_value={})),
        ("_publish_staged_entity_address_tables", publish_mock),
        ("_drop_stage_secondary_indexes", AsyncMock(return_value=0)),
        ("_materialize_geo_assurance", AsyncMock(return_value=120)),
        ("_compact_geo_assurance_stage", AsyncMock(return_value="set_logged")),
        ("_create_stage_indexes", AsyncMock()),
    ):
        monkeypatch.setattr(entity_address_unified, attr_name, patch_value)

    await entity_address_unified.shutdown(_partial_shutdown_payload())

    joined = "\n".join(statements)
    assert "DELETE FROM" not in joined
    publish_mock.assert_awaited_once()
    assert publish_mock.await_args.args[0] == "mrf"
    assert publish_mock.await_args.args[1].__tablename__ == "entity_address_unified_20260614"
    assert publish_mock.await_args.kwargs["partial_support_patch"] is False
    assert "entity_address_unified_20260614_pd_live_locations" in joined
    assert "UPDATE mrf.entity_address_unified AS" not in joined
    assert "LOCK TABLE" not in joined


def test_entity_address_unified_builds_facility_anchor_npi_candidate_stage_sql(monkeypatch):
    monkeypatch.setattr(entity_address_unified, "DEFAULT_FACILITY_ANCHOR_NPI_CANDIDATE_INCLUDE_NPPES", True)
    stage_classes = entity_address_unified._support_stage_classes("20260614")
    sql_blob = "\n".join(
        entity_address_unified._support_stage_sql(
            "mrf",
            "entity_address_unified_stage",
            stage_classes,
            plan=entity_address_unified._SupportStagePlan(
                source_run_id="run_1",
                node_id="node_a",
                raw_table="entity_address_unified_raw",
                build_network_bridge=True,
                available={
                    "facility_anchor": True,
                    "provider_enrollment_hospital": True,
                    "provider_enrollment_fqhc": True,
                    "provider_enrollment_ffs_additional_npi": True,
                    "npi": True,
                    "npi_address": True,
                    "npi_taxonomy": True,
                    "nucc_taxonomy": True,
                    "npi_other_identifier": True,
                },
            ),
        )
    )

    assert "INSERT INTO mrf.facility_anchor_npi_candidate_20260614" in sql_blob
    assert "t.entity_type = 'facility_anchor'" in sql_blob
    assert "t.npi IS NULL" in sql_blob
    assert "t.inferred_npi IS NULL" in sql_blob
    assert "hospital_ccn_match" in sql_blob
    assert "hospital_pecos_additional_npi" in sql_blob
    assert "hospital_ccn_enrollment_additional_npi" in sql_blob
    assert "fqhc_pecos_additional_npi" in sql_blob
    assert "fqhc_ccn_enrollment_additional_npi" in sql_blob
    assert "provider_enrollment_ffs_additional_npi AS a" in sql_blob
    assert "regexp_replace(UPPER(COALESCE(h.ccn, '')), '[^A-Z0-9]', '', 'g')" in sql_blob
    assert "hospital_nppes_address_key" in sql_blob
    assert "fqhc_parent_enrollment_exact_address" in sql_blob
    assert "fqhc_nppes_address_key" in sql_blob
    assert "fqhc_nppes_dba_phone_zip" in sql_blob
    assert "hospital_nppes_dba_zip_state" in sql_blob
    assert "hospital_dba_zip_state" in sql_blob
    assert "do_business_as_text" in sql_blob
    assert "282E00000X" in sql_blob
    assert "286500000X" in sql_blob
    assert "fqhc_clinic_center_address_key" in sql_blob
    assert "fqhc_clinic_center_phone_zip" in sql_blob
    assert "fqhc_parent_nppes_exact_address_primary" in sql_blob
    assert "target.address_key" in sql_blob
    assert "no_candidate_after_inference" in sql_blob
    assert "'run_1'::varchar AS source_run_id" in sql_blob


def test_facility_anchor_npi_candidate_stage_keeps_indexed_nppes_default(monkeypatch):
    monkeypatch.setattr(entity_address_unified, "DEFAULT_FACILITY_ANCHOR_NPI_CANDIDATE_INCLUDE_NPPES", False)
    stage_classes = entity_address_unified._support_stage_classes("20260614")
    sql_blob = "\n".join(
        entity_address_unified._support_stage_sql(
            "mrf",
            "entity_address_unified_stage",
            stage_classes,
            plan=entity_address_unified._SupportStagePlan(
                source_run_id="run_1",
                node_id="node_a",
                raw_table="entity_address_unified_raw",
                build_network_bridge=True,
                available={
                    "facility_anchor": True,
                    "provider_enrollment_hospital": True,
                    "provider_enrollment_fqhc": True,
                    "npi": True,
                    "npi_address": True,
                    "npi_taxonomy": True,
                    "nucc_taxonomy": True,
                    "npi_other_identifier": True,
                },
            ),
        )
    )

    assert "fqhc_nppes_address_key" in sql_blob
    assert "fqhc_nppes_dba_phone_zip" in sql_blob
    assert "hospital_nppes_dba_zip_state" in sql_blob
    assert "fqhc_clinic_center_address_key" in sql_blob
    assert "fqhc_clinic_center_phone_zip" in sql_blob
    assert "fqhc_parent_nppes_exact_address_primary" not in sql_blob


def test_entity_address_unified_promotes_approved_facility_anchor_candidates_sql():
    sql = entity_address_unified._promote_facility_npi_candidates_sql("mrf")

    assert "INSERT INTO mrf.facility_anchor_npi_override" in sql
    assert "FROM mrf.facility_anchor_npi_candidate AS c" in sql
    assert "c.review_status = 'approved'" in sql
    assert "c.candidate_npi IS NOT NULL" in sql
    assert "ON CONFLICT (facility_anchor_id, npi) DO UPDATE" in sql
    assert "'facility_anchor_npi_candidate'::varchar AS source" in sql
    assert "'candidate_evidence', c.evidence" in sql


def test_entity_address_unified_can_skip_network_bridge_stage_sql():
    stage_classes = entity_address_unified._support_stage_classes("20260614")
    sql_blob = "\n".join(
        entity_address_unified._support_stage_sql(
            "mrf",
            "entity_address_unified_stage",
            stage_classes,
            plan=entity_address_unified._SupportStagePlan(
                source_run_id="run_1",
                node_id="node_a",
                raw_table="entity_address_unified_raw",
                build_network_bridge=False,
            ),
        )
    )

    assert "mrf.entity_address_network_bridge_20260614" in sql_blob
    assert "INSERT INTO mrf.entity_address_network_bridge_20260614" not in sql_blob
    assert "unnest(COALESCE(t.plans_network_array, ARRAY[]::int[]))" not in sql_blob
    assert "INSERT INTO mrf.entity_address_plan_bridge_20260614" in sql_blob
    assert "INSERT INTO mrf.entity_address_procedure_bridge_20260614" in sql_blob
    assert "INSERT INTO mrf.entity_address_medication_bridge_20260614" in sql_blob


@pytest.mark.asyncio
async def test_entity_address_unified_compacts_source_record_ids_by_metadata_reset(monkeypatch):
    statements = []

    class FakeDB:
        async def scalar(self, statement):
            statements.append(statement)
            return 42

        async def status(self, statement):
            statements.append(statement)
            return None

    monkeypatch.setattr(entity_address_unified, "DEFAULT_COMPACT_SOURCE_RECORD_IDS_BY_REWRITE", False)
    monkeypatch.setattr(entity_address_unified, "db", FakeDB())

    compacted_row_count = await entity_address_unified._compact_hot_row_source_record_ids(
        "mrf",
        "entity_address_unified_stage",
    )

    assert compacted_row_count == 42
    joined = "\n".join(statements)
    assert "pg_class" in statements[0]
    assert "DROP COLUMN IF EXISTS source_record_ids_compact" in joined
    assert "ADD COLUMN source_record_ids_compact varchar[] NOT NULL DEFAULT '{}'" in joined
    assert "UPDATE mrf.entity_address_unified_stage" in joined
    assert "provider_directory_fhir:%" in joined
    assert "WHERE address_sources @> ARRAY['provider_directory_fhir']::varchar[]" in joined
    assert "ALTER TABLE mrf.entity_address_unified_stage DROP COLUMN source_record_ids" in joined
    assert "RENAME COLUMN source_record_ids_compact TO source_record_ids" in joined
    assert "ADD COLUMN source_record_ids varchar[] NOT NULL DEFAULT '{}'" not in joined
    assert "entity_address_unified_stage_compact" not in joined


@pytest.mark.asyncio
@pytest.mark.parametrize("with_logits", [False, True])
async def test_entity_address_unified_can_compact_source_record_ids_by_rewrite(monkeypatch, with_logits):
    statements = []

    class FakeDB:
        async def scalar(self, statement, **params):
            assert params["column_name"] == "payer_positive_logits"
            return with_logits

        async def status(self, statement):
            statements.append(statement)
            if "INSERT INTO mrf.entity_address_unified_stage_compact" in statement:
                return 42
            return None

    monkeypatch.setattr(entity_address_unified, "DEFAULT_COMPACT_SOURCE_RECORD_IDS_BY_REWRITE", True)
    monkeypatch.setattr(entity_address_unified, "db", FakeDB())

    compacted_row_count = await entity_address_unified._compact_hot_row_source_record_ids(
        "mrf",
        "entity_address_unified_stage",
    )

    assert ("payer_positive_logits" in statements[2]) is with_logits
    assert compacted_row_count == 42
    assert statements[0] == "DROP TABLE IF EXISTS mrf.entity_address_unified_stage_compact;"
    assert (
        statements[1] == "CREATE TABLE mrf.entity_address_unified_stage_compact "
        "(LIKE mrf.entity_address_unified_stage INCLUDING ALL);"
    )
    insert_sql = statements[2]
    assert "INSERT INTO mrf.entity_address_unified_stage_compact" in insert_sql
    assert "source_record_ids" in insert_sql
    assert "provider_directory_fhir:%" in insert_sql
    assert "ARRAY[]::varchar[] END AS source_record_ids" in insert_sql
    assert "UPDATE mrf.entity_address_unified_stage" not in "\n".join(statements)
    assert statements[3] == "DROP TABLE mrf.entity_address_unified_stage;"
    assert (
        statements[4] == "ALTER TABLE mrf.entity_address_unified_stage_compact RENAME TO entity_address_unified_stage;"
    )


@pytest.mark.asyncio
async def test_entity_address_unified_stage_indexes_do_not_duplicate_primary(monkeypatch):
    statements = []

    class FakeDB:
        async def status(self, statement):
            statements.append(statement)

    class FakeStage:
        __tablename__ = "entity_address_unified_stage"
        __my_index_elements__ = ["location_key"]
        __my_additional_indexes__ = [
            {"index_elements": ("npi",), "name": "npi"},
        ]

    monkeypatch.setattr(entity_address_unified, "db", FakeDB())

    await entity_address_unified._create_stage_indexes(FakeStage, "mrf")

    assert not any("entity_address_unified_stage_idx_primary" in statement for statement in statements)
    assert any("entity_address_unified_stage_idx_npi" in statement for statement in statements)


@pytest.mark.asyncio
async def test_entity_address_unified_skips_support_code_location_indexes_by_default(monkeypatch):
    statements = []
    index_context_map = {}

    class FakeDB:
        async def status(self, statement):
            statements.append(statement)

    class FakeStage:
        __tablename__ = "entity_address_medication_bridge_20260614"
        __main_table__ = "entity_address_medication_bridge"
        __my_additional_indexes__ = [
            {"index_elements": ("code_system", "code", "location_key"), "name": "code_location"},
            {"index_elements": ("npi",), "name": "npi"},
        ]

    monkeypatch.setattr(entity_address_unified, "DEFAULT_SUPPORT_CODE_LOCATION_INDEXES", False)
    monkeypatch.setattr(entity_address_unified, "db", FakeDB())

    await entity_address_unified._create_stage_indexes(FakeStage, "mrf", context=index_context_map)

    assert "entity_address_medication_bridge_20260614.code_location" in index_context_map["skipped_stage_indexes"]
    assert not any("idx_code_location" in statement for statement in statements)
    assert any("idx_npi" in statement for statement in statements)


@pytest.mark.asyncio
async def test_entity_address_unified_support_code_location_indexes_can_be_enabled(monkeypatch):
    statements = []
    index_context_map = {}

    class FakeDB:
        async def status(self, statement):
            statements.append(statement)

    class FakeStage:
        __tablename__ = "entity_address_procedure_bridge_20260614"
        __main_table__ = "entity_address_procedure_bridge"
        __my_additional_indexes__ = [
            {"index_elements": ("code_system", "code", "location_key"), "name": "code_location"},
        ]

    monkeypatch.setattr(entity_address_unified, "DEFAULT_SUPPORT_CODE_LOCATION_INDEXES", True)
    monkeypatch.setattr(entity_address_unified, "db", FakeDB())

    await entity_address_unified._create_stage_indexes(FakeStage, "mrf", context=index_context_map)

    assert index_context_map.get("skipped_stage_indexes") in (None, [])
    assert any("idx_code_location" in statement for statement in statements)


def _assert_serving_stage_indexes(statements, index_context_map) -> None:
    joined = "\n".join(statements)
    assert index_context_map["stage_index_profile"] == "serving"
    for index_name in (
        "idx_npi",
        "idx_procedures_array",
        "idx_geo_bbox",
        "idx_geo_idx",
        "idx_geo_taxonomy",
        "idx_primary_phone_npi",
        "idx_service_phone_lookup_npi",
        "idx_service_phone_digits_npi",
        "idx_service_phone_number_npi",
        "idx_service_address_key_npi",
        "idx_service_premise_key_npi",
        "idx_service_plans_network_array",
        "idx_address_sources",
    ):
        assert index_name in joined
    for index_name in (
        "idx_primary_phone_digits_npi",
        "idx_inferred_npi",
        "idx_entity_type_coalesced_npi",
        "idx_row_origin",
        "idx_zip5",
        "idx_ptg_plan_array",
    ):
        assert index_name not in joined
    for skipped_name in (
        "inferred_npi",
        "entity_type_coalesced_npi",
        "primary_phone_digits_npi",
        "row_origin",
        "zip5",
        "ptg_plan_array",
    ):
        assert f"entity_address_unified_20260614.{skipped_name}" in index_context_map["skipped_stage_indexes"]


class _StageIndexRecorder:
    def __init__(self, statements):
        self._statements = statements

    async def status(self, statement):
        self._statements.append(statement)

    async def scalar(self, statement):
        self._statements.append(statement)
        return 1


class _EntityAddressServingStage:
    __tablename__ = "entity_address_unified_20260614"
    __main_table__ = "entity_address_unified"
    __my_additional_indexes__ = [
        {"index_elements": ("npi",), "name": "npi"},
        {"index_elements": ("inferred_npi",), "name": "inferred_npi"},
        {
            "index_elements": ("entity_type", "coalesce(npi, inferred_npi)"),
            "name": "entity_type_coalesced_npi",
        },
        {
            "index_elements": (
                "COALESCE(NULLIF(phone_number, ''), regexp_replace(COALESCE(telephone_number, ''), '[^0-9]', '', 'g'))",
                "npi",
            ),
            "name": "service_phone_lookup_npi",
            "where": (
                "type IN ('primary', 'secondary', 'practice', 'site') "
                "AND COALESCE(NULLIF(phone_number, ''), "
                "regexp_replace(COALESCE(telephone_number, ''), "
                "'[^0-9]', '', 'g')) <> ''"
            ),
        },
        {
            "index_elements": (
                "regexp_replace(COALESCE(telephone_number, ''), '[^0-9]', '', 'g')",
                "npi",
            ),
            "name": "primary_phone_digits_npi",
            "where": "type='primary'",
        },
        {
            "index_elements": ("telephone_number", "npi"),
            "name": "primary_phone_npi",
            "where": ("type='primary' AND telephone_number IS NOT NULL AND telephone_number <> ''"),
        },
        {
            "index_elements": (
                "regexp_replace(COALESCE(telephone_number, ''), '[^0-9]', '', 'g')",
                "npi",
            ),
            "name": "service_phone_digits_npi",
            "where": (
                "type IN ('primary', 'secondary', 'practice', 'site') "
                "AND regexp_replace(COALESCE(telephone_number, ''), "
                "'[^0-9]', '', 'g') <> ''"
            ),
        },
        {
            "index_elements": ("phone_number", "npi"),
            "name": "service_phone_number_npi",
            "where": (
                "type IN ('primary', 'secondary', 'practice', 'site') "
                "AND phone_number IS NOT NULL AND phone_number <> ''"
            ),
        },
        {
            "index_elements": ("address_key", "npi"),
            "name": "service_address_key_npi",
            "where": ("type IN ('primary', 'secondary', 'practice', 'site') AND address_key IS NOT NULL"),
        },
        {
            "index_elements": ("premise_key", "npi"),
            "name": "service_premise_key_npi",
            "where": ("type IN ('primary', 'secondary', 'practice', 'site') AND premise_key IS NOT NULL"),
        },
        {
            "index_elements": ("address_sources",),
            "using": "gin",
            "name": "address_sources",
        },
        {"index_elements": ("row_origin",), "name": "row_origin"},
        {"index_elements": ("zip5",), "name": "zip5"},
        {
            "index_elements": ("ptg_plan_array",),
            "using": "gin",
            "name": "ptg_plan_array",
        },
        {
            "index_elements": ("plans_network_array gin__int_ops",),
            "using": "gin",
            "name": "service_plans_network_array",
            "where": "type IN ('primary', 'secondary', 'practice', 'site')",
        },
        {
            "index_elements": ("procedures_array gin__int_ops",),
            "using": "gin",
            "name": "procedures_array",
        },
        {
            "index_elements": ("Geography(ST_MakePoint((long)::double precision, (lat)::double precision))",),
            "using": "gist",
            "name": "geo_idx",
            "where": "lat IS NOT NULL AND long IS NOT NULL",
        },
        {
            "index_elements": (
                "public.Geography(public.ST_MakePoint((long)::double precision, (lat)::double precision))",
                "taxonomy_array public.gist__intbig_ops",
            ),
            "using": "gist",
            "name": "geo_taxonomy",
            "where": "lat IS NOT NULL AND long IS NOT NULL",
        },
        {
            "index_elements": ("lat", "long"),
            "name": "geo_bbox",
            "where": "lat IS NOT NULL AND long IS NOT NULL",
        },
    ]


@pytest.mark.asyncio
async def test_entity_address_unified_serving_stage_index_profile_skips_debug_indexes(monkeypatch):
    """Serving-stage index creation omits diagnostic-only indexes."""
    statements = []
    index_context_map = {}

    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_STAGE_INDEX_PROFILE", "serving")
    monkeypatch.setattr(entity_address_unified, "db", _StageIndexRecorder(statements))

    await entity_address_unified._create_stage_indexes(
        _EntityAddressServingStage,
        "mrf",
        context=index_context_map,
    )

    _assert_serving_stage_indexes(statements, index_context_map)
    assert index_context_map["geo_taxonomy_stage_index_valid"] is True
    geo_taxonomy_ddl = next(
        statement
        for statement in statements
        if statement.lstrip().startswith("CREATE INDEX") and "idx_geo_taxonomy" in statement
    )
    assert "taxonomy_array public.gist__intbig_ops" in geo_taxonomy_ddl
    service_network_ddl = next(
        statement
        for statement in statements
        if statement.lstrip().startswith("CREATE INDEX") and "idx_service_plans_network_array" in statement
    )
    assert "USING gin (plans_network_array gin__int_ops)" in service_network_ddl
    assert "type IN ('primary', 'secondary', 'practice', 'site')" in service_network_ddl


@pytest.mark.asyncio
async def test_entity_address_unified_skips_geo_validation_without_postgis(monkeypatch):
    class FakeDB:
        async def status(self, statement):
            if "ST_MakePoint" in statement:
                raise RuntimeError("PostGIS is unavailable")

        async def scalar(self, _statement):
            raise AssertionError("geo index validation should be skipped")

    index_context_map = {}
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_STAGE_INDEX_PROFILE", "serving")
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_STAGE_INDEX_CONCURRENCY", "1")
    monkeypatch.setattr(entity_address_unified, "db", FakeDB())

    await entity_address_unified._create_stage_indexes(
        _EntityAddressServingStage,
        "mrf",
        context=index_context_map,
    )

    assert index_context_map["postgis_skipped_stage_indexes"] == {
        _EntityAddressServingStage.__tablename__: ["geo_idx", "geo_taxonomy"]
    }
    assert "geo_taxonomy_stage_index_valid" not in index_context_map


def test_entity_address_unified_detects_nested_postgis_sqlstate():
    missing_function = RuntimeError("undefined function")
    missing_function.sqlstate = "42883"
    driver_error = RuntimeError("ST_MakePoint lookup failed")
    driver_error.__cause__ = missing_function
    wrapped_error = RuntimeError("statement failed")
    wrapped_error.orig = driver_error

    assert entity_address_unified._is_postgis_unavailable_error(wrapped_error)


@pytest.mark.asyncio
async def test_entity_address_unified_does_not_hide_non_postgis_index_errors(monkeypatch):
    class FakeDB:
        async def status(self, statement):
            if "ST_MakePoint" in statement:
                raise RuntimeError(f"disk full while executing {statement}")

    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_STAGE_INDEX_PROFILE", "serving")
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_STAGE_INDEX_CONCURRENCY", "1")
    monkeypatch.setattr(entity_address_unified, "db", FakeDB())

    with pytest.raises(RuntimeError, match="disk full"):
        await entity_address_unified._create_stage_indexes(
            _EntityAddressServingStage,
            "mrf",
            context={},
        )


@pytest.mark.asyncio
async def test_entity_address_unified_requires_geo_taxonomy_stage_index(monkeypatch):
    class FakeDB:
        async def scalar(self, _statement):
            return None

    monkeypatch.setattr(entity_address_unified, "db", FakeDB())

    with pytest.raises(RuntimeError, match="requires a valid geo_taxonomy GiST index"):
        await entity_address_unified._require_geo_taxonomy_stage_index(
            _EntityAddressServingStage,
            "mrf",
            {"stage_index_profile": "serving"},
        )


@pytest.mark.asyncio
async def test_entity_address_unified_does_not_reuse_stale_postgis_skip(monkeypatch):
    class FakeDB:
        async def status(self, _statement):
            return None

        async def scalar(self, _statement):
            return None

    table_name = _EntityAddressServingStage.__tablename__
    index_context_map = {
        "postgis_skipped_stage_indexes": {
            table_name: ["geo_idx", "geo_taxonomy"],
            "another_stage": ["geo_idx", "geo_taxonomy"],
        }
    }
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_STAGE_INDEX_PROFILE", "serving")
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_STAGE_INDEX_CONCURRENCY", "1")
    monkeypatch.setattr(entity_address_unified, "db", FakeDB())

    with pytest.raises(RuntimeError, match="requires a valid geo_taxonomy GiST index"):
        await entity_address_unified._create_stage_indexes(
            _EntityAddressServingStage,
            "mrf",
            context=index_context_map,
        )

    assert index_context_map["postgis_skipped_stage_indexes"][table_name] == []
    assert index_context_map["postgis_skipped_stage_indexes"]["another_stage"] == [
        "geo_idx",
        "geo_taxonomy",
    ]


@pytest.mark.asyncio
async def test_entity_address_unified_can_defer_all_additional_stage_indexes(monkeypatch):
    statements = []
    index_context_map = {}

    class FakeDB:
        async def status(self, statement):
            statements.append(statement)

    class FakeStage:
        __tablename__ = "entity_address_unified_20260614"
        __main_table__ = "entity_address_unified"
        __my_additional_indexes__ = [
            {"index_elements": ("npi",), "name": "npi"},
            {"index_elements": ("address_key",), "name": "address_key"},
        ]

    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_STAGE_INDEX_PROFILE", "none")
    monkeypatch.setattr(entity_address_unified, "db", FakeDB())

    await entity_address_unified._create_stage_indexes(FakeStage, "mrf", context=index_context_map)

    assert statements == []
    assert index_context_map["stage_index_profile"] == "none"
    assert index_context_map["skipped_stage_indexes"] == [
        "entity_address_unified_20260614.npi",
        "entity_address_unified_20260614.address_key",
        "entity_address_unified_20260614.serving_office_page",
    ]


@pytest.mark.asyncio
async def test_entity_address_unified_post_publish_serving_indexes_use_live_table(monkeypatch):
    statements = []
    index_context_map = {}

    class FakeDB:
        async def scalar(self, _statement):
            return None

        async def execute_ddl(self, statement):
            statements.append(statement)

        async def status(self, statement):
            raise AssertionError(f"post-publish concurrent indexes should use execute_ddl: {statement}")

    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_POST_PUBLISH_INDEX_PROFILE", "serving")
    monkeypatch.setattr(entity_address_unified, "db", FakeDB())

    await entity_address_unified._create_post_publish_indexes("mrf", context=index_context_map)

    joined = "\n".join(statements)
    assert index_context_map["post_publish_index_profile"] == "serving"
    assert index_context_map["post_publish_index_concurrently"] is True
    assert "CREATE INDEX CONCURRENTLY IF NOT EXISTS entity_address_unified_idx_npi" in joined
    assert "ON mrf.entity_address_unified (npi)" in joined
    assert "entity_address_unified_idx_geo_bbox" in joined
    assert "(lat, long) INCLUDE (npi, address_key, confidence_score)" in joined
    assert "entity_address_unified_idx_geo_idx" in joined
    assert "entity_address_unified_idx_geo_taxonomy" in joined
    assert "taxonomy_array public.gist__intbig_ops" in joined
    assert "entity_address_unified_idx_primary_phone_npi" in joined
    assert "entity_address_unified_idx_service_phone_lookup_npi" in joined
    assert (
        "COALESCE(NULLIF(phone_number, ''), regexp_replace(COALESCE(telephone_number, ''), '[^0-9]', '', 'g')), npi"
    ) in joined
    assert "entity_address_unified_idx_service_phone_digits_npi" in joined
    assert "regexp_replace(COALESCE(telephone_number, ''), '[^0-9]', '', 'g'), npi" in joined
    assert "entity_address_unified_idx_service_phone_number_npi" in joined
    assert "ON mrf.entity_address_unified (phone_number, npi)" in joined
    assert "entity_address_unified_idx_service_address_key_npi" in joined
    assert "ON mrf.entity_address_unified (address_key, npi)" in joined
    assert "entity_address_unified_idx_service_premise_key_npi" in joined
    assert "ON mrf.entity_address_unified (premise_key, npi)" in joined
    assert "entity_address_unified.zip5" in index_context_map["post_publish_skipped_indexes"]
    assert index_context_map["post_publish_index_concurrency"] in {1}
    index_statements = [
        sql_text
        for sql_text in statements
        if "CREATE EXTENSION" not in sql_text and not sql_text.startswith("ANALYZE ")
    ]
    assert "CREATE EXTENSION IF NOT EXISTS btree_gin" in statements
    assert "ANALYZE mrf.entity_address_unified;" in statements
    assert index_context_map["post_publish_index_total"] == len(index_statements)
    assert index_context_map["post_publish_index_completed"] == len(index_statements)
    assert index_context_map["post_publish_index_pending"] is False
    assert index_context_map["post_publish_analyzed"] is True
    assert len(index_context_map["post_publish_index_timings"]) == len(index_statements)


@pytest.mark.asyncio
async def test_entity_address_unified_swap_renames_model_serving_indexes(monkeypatch):
    statements = []

    class FakeDB:
        async def status(self, statement):
            statements.append(statement)

    monkeypatch.setattr(entity_address_unified, "db", FakeDB())
    stage_cls = entity_address_unified.make_class(EntityAddressUnified, "20260614")

    await entity_address_unified._swap_stage_table("mrf", EntityAddressUnified, stage_cls)

    joined = "\n".join(statements)
    expected_indexes = {
        "service_phone_digits_npi",
        "service_phone_lookup_npi",
        "service_phone_number_npi",
        "service_address_key_npi",
        "service_premise_key_npi",
        "geo_taxonomy",
    }
    for index_name in expected_indexes:
        assert f"entity_address_unified_20260614_idx_{index_name}" in joined
        assert f"RENAME TO entity_address_unified_idx_{index_name};" in joined


@pytest.mark.asyncio
async def test_entity_address_unified_post_publish_non_concurrent_indexes_can_fan_out(monkeypatch):
    statements = []
    index_context_map = {}

    class FakeDB:
        async def scalar(self, _statement):
            return None

        async def execute_ddl(self, statement):
            raise AssertionError(f"non-concurrent indexes should use status: {statement}")

        async def status(self, statement):
            statements.append(statement)
            return "CREATE INDEX"

    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_POST_PUBLISH_INDEX_PROFILE", "serving")
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_POST_PUBLISH_INDEX_CONCURRENTLY", "false")
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_POST_PUBLISH_INDEX_CONCURRENCY", "6")
    monkeypatch.setattr(entity_address_unified, "db", FakeDB())

    await entity_address_unified._create_post_publish_indexes("mrf", context=index_context_map)

    joined = "\n".join(statements)
    assert index_context_map["post_publish_index_profile"] == "serving"
    assert index_context_map["post_publish_index_concurrently"] is False
    assert index_context_map["post_publish_index_concurrency"] == 6
    assert "CREATE INDEX IF NOT EXISTS entity_address_unified_idx_npi" in joined
    assert "entity_address_unified_idx_service_premise_key_npi" in joined
    assert "CREATE INDEX CONCURRENTLY" not in joined
    index_statements = [
        sql_text
        for sql_text in statements
        if "CREATE EXTENSION" not in sql_text and not sql_text.startswith("ANALYZE ")
    ]
    assert "CREATE EXTENSION IF NOT EXISTS btree_gin" in statements
    assert "ANALYZE mrf.entity_address_unified;" in statements
    assert index_context_map["post_publish_index_total"] == len(index_statements)
    assert index_context_map["post_publish_index_completed"] == len(index_statements)
    assert index_context_map["post_publish_index_pending"] is False
    assert index_context_map["post_publish_analyzed"] is True


@pytest.mark.asyncio
async def test_entity_address_unified_post_publish_drops_invalid_index_before_retry(monkeypatch):
    statements = []
    invalid_checks = []

    class FakeDB:
        async def scalar(self, statement):
            invalid_checks.append(statement)
            return 1 if len(invalid_checks) in {1} else None

        async def execute_ddl(self, statement):
            statements.append(statement)

        async def status(self, statement):
            raise AssertionError(f"post-publish concurrent indexes should use execute_ddl: {statement}")

    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_POST_PUBLISH_INDEX_PROFILE", "serving")
    monkeypatch.setattr(entity_address_unified, "db", FakeDB())
    monkeypatch.setattr(
        entity_address_unified.EntityAddressUnified,
        "__my_additional_indexes__",
        [{"index_elements": ("npi",), "name": "npi"}],
    )

    index_context_map = {}
    await entity_address_unified._create_post_publish_indexes("mrf", context=index_context_map)

    assert statements[0] == "DROP INDEX CONCURRENTLY IF EXISTS mrf.entity_address_unified_idx_npi;"
    assert statements[1].startswith("CREATE INDEX CONCURRENTLY IF NOT EXISTS entity_address_unified_idx_npi")
    assert "ix.indisvalid IS FALSE" in invalid_checks[0]
    assert index_context_map["post_publish_index_total"] in {1}
    assert index_context_map["post_publish_index_completed"] in {1}
    assert index_context_map["post_publish_index_pending"] is False
    assert index_context_map["post_publish_index_timings"][0]["index"] == "npi"


@pytest.mark.asyncio
async def test_entity_address_unified_post_publish_does_not_hide_non_postgis_errors(monkeypatch):
    statement = "CREATE INDEX ON mrf.entity_address_unified USING gist (Geography(ST_MakePoint(long, lat)));"

    class FakeDB:
        async def scalar(self, _statement):
            return None

        async def execute_ddl(self, _statement):
            raise RuntimeError(f"disk full while executing {statement}")

    monkeypatch.setattr(entity_address_unified, "db", FakeDB())
    build = entity_address_unified._PostPublishIndexBuild("mrf", "entity_address_unified", {}, True)

    with pytest.raises(RuntimeError, match="disk full"):
        await entity_address_unified._build_post_publish_index(build, "geo_taxonomy", statement)


@pytest.mark.asyncio
async def test_ensure_entity_address_unified_live_columns_adds_missing_stale_columns(monkeypatch):
    existing_columns = [
        {"column_name": column.name}
        for column in EntityAddressUnified.__table__.columns
        if column.name != "phone_number"
    ]
    all_mock = AsyncMock(return_value=existing_columns)
    status_mock = AsyncMock()
    monkeypatch.setattr(entity_address_unified.db, "all", all_mock)
    monkeypatch.setattr(entity_address_unified.db, "status", status_mock)
    monkeypatch.setattr(
        entity_address_unified,
        "_has_table",
        AsyncMock(return_value=True),
    )

    await entity_address_unified._ensure_entity_address_unified_live_columns("mrf")

    all_mock.assert_awaited_once()
    status_mock.assert_awaited_once()
    sql = status_mock.await_args.args[0]
    assert "ALTER TABLE mrf.entity_address_unified ADD COLUMN IF NOT EXISTS phone_number" in sql
    assert "VARCHAR(15)" in sql


@pytest.mark.asyncio
async def test_entity_address_unified_stage_summary_counts_use_single_scan(monkeypatch):
    statements = []

    class FakeDB:
        async def all(self, statement):
            statements.append(statement)
            return [
                {
                    "staged_rows": 10,
                    "npi_rows": 7,
                    "inferred_rows": 2,
                    "multi_source_rows": 3,
                }
            ]

    monkeypatch.setattr(entity_address_unified, "db", FakeDB())

    counts = await entity_address_unified._stage_summary_counts(
        "mrf",
        "entity_address_unified_20260614",
    )

    assert counts == {
        "staged_rows": 10,
        "npi_rows": 7,
        "inferred_rows": 2,
        "multi_source_rows": 3,
    }
    assert len(statements) in {1}
    joined = " ".join(statements[0].split())
    assert "COUNT(*)::bigint AS staged_rows" in joined
    assert "COUNT(*) FILTER (WHERE entity_type = 'npi')::bigint AS npi_rows" in joined
    assert "COUNT(*) FILTER (WHERE inferred_npi IS NOT NULL)::bigint AS inferred_rows" in joined
    assert "COUNT(*) FILTER (WHERE multi_source_confirmed IS TRUE)::bigint AS multi_source_rows" in joined


def test_entity_address_unified_phase_timing_rows_reads_insert_rowcount():
    phase_context_map = {
        "phase_timings": {
            "entity-address-unified aggregating": {
                "rows": 35553296,
            },
        },
    }

    assert (
        entity_address_unified._phase_timing_rows(
            phase_context_map,
            "entity-address-unified aggregating",
        )
        == 35553296
    )
    assert not entity_address_unified._phase_timing_rows(phase_context_map, "missing")


def test_entity_address_unified_fallback_summary_counts_prefer_replacement_rows():
    fallback_summary_counts = getattr(entity_address_unified, "_fallback_summary_counts")
    summary_context_map = {
        "partial_provider_directory_replacement_rows": 35506247,
        "phase_timings": {
            "entity-address-unified aggregating": {
                "rows": 585171,
            },
        },
    }

    assert fallback_summary_counts(summary_context_map) == {
        "staged_rows": 35506247,
        "npi_rows": 0,
        "inferred_rows": 0,
        "multi_source_rows": 0,
    }


def test_entity_address_unified_final_summary_counts_can_be_disabled(monkeypatch):
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_FINAL_SUMMARY_COUNTS", "false")

    assert entity_address_unified._should_compute_final_summary_counts() is False


def test_entity_address_unified_publish_validation_tolerates_coordinate_roundoff():
    from process import entity_address_publish_validation as publish_validation

    relations = publish_validation.ValidationRelations("mrf", "stage_test", "mrf", "address_archive_v2", True)
    eps = entity_address_unified.ARCHIVE_COORDINATE_EPSILON_DEGREES
    for sql in (
        publish_validation.build_combined_stage_archive_counts_sql(entity_address_unified, relations),
        publish_validation.build_archive_inner_counts_sql(entity_address_unified, relations),
    ):
        assert f"ABS(t.lat - a.lat) > {eps}" in sql
        assert f"ABS(t.long - a.long) > {eps}" in sql
        assert "t.lat IS NULL" in sql
        assert "t.long IS NULL" in sql
        assert "t.lat IS DISTINCT FROM a.lat" not in sql
        assert "t.long IS DISTINCT FROM a.long" not in sql


def test_entity_address_unified_archive_coordinate_backfill_sql_only_fills_missing():
    sql = entity_address_unified._backfill_archive_coordinates_sql(
        "mrf",
        "entity_address_unified_20260614",
    )

    assert "UPDATE mrf.entity_address_unified_20260614 AS t" in sql
    assert "SET lat = a.lat" in sql
    assert "long = a.long" in sql
    assert "FROM mrf.address_archive_v2 AS a" in sql
    assert "a.merged_into IS NULL" in sql
    assert "NOT (a.lat IS NULL OR a.long IS NULL" in sql
    assert "a.lat < -90 OR a.lat > 90" in sql
    assert "a.long < -180 OR a.long > 180" in sql
    assert "t.lat IS NULL OR t.long IS NULL" in sql
    assert "ABS(t.lat) < 0.0000001" in sql


def test_provider_directory_partial_post_build_mutations_only_touch_scoped_stage_rows():
    scope_table = "entity_address_unified_20260614_pd_live_locations"
    same_key_sql = entity_address_unified._backfill_archive_coordinates_sql(
        "mrf",
        "entity_address_unified_20260614",
        coordinate_scope_table=scope_table,
    )
    inherited_sql = entity_address_unified._inherit_archive_coordinates_sql(
        "mrf",
        "entity_address_unified_20260614",
        coordinate_scope_table=scope_table,
    )
    same_provider_sql = entity_address_unified._backfill_same_provider_address_fields_sql(
        "mrf",
        "entity_address_unified_20260614",
        coordinate_scope_table=scope_table,
    )
    clear_invalid_sql = entity_address_unified._clear_invalid_coordinates_sql(
        "mrf",
        "entity_address_unified_20260614",
        coordinate_scope_table=scope_table,
    )

    for sql in (same_key_sql, inherited_sql, same_provider_sql, clear_invalid_sql):
        assert f"mrf.{scope_table} AS scope" in sql
        assert "UPDATE mrf.entity_address_unified_20260614 AS" in sql
        assert "UPDATE mrf.entity_address_unified AS" not in sql
        assert "LOCK TABLE" not in sql

    assert "WITH scoped_targets AS MATERIALIZED" in same_key_sql
    assert "t.location_key = scope.location_key" in same_key_sql
    assert "t.ctid = scoped.target_row_id" in same_key_sql
    assert "JOIN mrf.address_archive_v2 AS a" in same_key_sql
    assert "JOIN mrf.entity_address_unified_20260614_pd_live_locations AS scope" in inherited_sql
    assert "scope.location_key = target.location_key" in inherited_sql
    scoped_targets_sql, source_rows_sql = same_provider_sql.split("source_rows AS MATERIALIZED", maxsplit=1)
    assert "FROM mrf.entity_address_unified_20260614" in source_rows_sql
    assert scope_table not in source_rows_sql
    assert "IN (SELECT address_key, provider_npi FROM scoped_targets)" in source_rows_sql
    assert f"mrf.{scope_table} AS scope" in scoped_targets_sql
    assert "scoped_targets AS MATERIALIZED" in same_provider_sql
    assert "target_row.ctid = scoped_targets.target_row_id" in same_provider_sql
    assert "t.location_key = scope.location_key" in clear_invalid_sql

    assert scope_table not in entity_address_unified._backfill_same_provider_address_fields_sql(
        "mrf",
        "entity_address_unified_20260614",
    )
    assert scope_table not in entity_address_unified._clear_invalid_coordinates_sql(
        "mrf",
        "entity_address_unified_20260614",
    )


def test_legacy_coordinate_inheritance_sql():
    sql = entity_address_unified._inherit_archive_coordinates_sql(
        "mrf",
        "entity_address_unified_20260614",
    )
    normalized = sql.lower()

    assert "update mrf.entity_address_unified_20260614 as target" in normalized
    assert "set lat = candidates.lat" in normalized
    assert "long = candidates.long" in normalized
    assert "legacy.identity_version < eligible.current_identity_version" in normalized
    assert "legacy.line1_norm = eligible.line1_norm" in normalized
    assert "legacy.city_norm = eligible.city_norm" in normalized
    assert "legacy.state_code = eligible.state_code" in normalized
    assert "legacy.zip5 = eligible.zip5" in normalized
    assert "legacy.country_code = eligible.country_code" in normalized
    assert "current_archive.country_code = 'us'" in normalized
    assert "current_archive.precision = 'street'" in normalized
    assert "legacy.merged_into is null" in normalized
    assert "legacy.precision = 'street'" in normalized
    assert "count(distinct legacy.address_key)" in normalized
    assert "candidates.candidate_count = 1" in normalized
    assert "candidate_count > 1" in normalized
    assert "update mrf.address_archive_v2" not in normalized
    assert "entity_address_unified as target" not in normalized
    for fuzzy_predicate in ("similarity(", "levenshtein(", "st_distance", "<->", "limit 1"):
        assert fuzzy_predicate not in normalized


def test_entity_address_unified_clear_invalid_coordinates_sql_nulls_bad_pairs():
    sql = entity_address_unified._clear_invalid_coordinates_sql(
        "mrf",
        "entity_address_unified_20260614",
    )

    assert "UPDATE mrf.entity_address_unified_20260614 AS t" in sql
    assert "SET lat = NULL" in sql
    assert "long = NULL" in sql
    assert "t.lat IS NOT NULL AND (t.lat < -90 OR t.lat > 90)" in sql
    assert "t.long IS NOT NULL AND (t.long < -180 OR t.long > 180)" in sql
    assert "ABS(t.lat) < 0.0000001" in sql
    assert "ABS(t.long) < 0.0000001" in sql


def test_entity_address_unified_clears_invalid_coordinates_before_validation():
    from process import entity_address_pre_cutover as pre_cutover

    finalize_source = inspect.getsource(pre_cutover.finalize_stage_before_cutover)
    passes_source = inspect.getsource(pre_cutover.run_post_build_coordinate_passes)

    assert finalize_source.index("run_post_build_coordinate_passes") < finalize_source.index("_run_publish_validation")
    assert "_clear_invalid_coordinates_sql" in passes_source
    assert "_validate_publish_integrity" in inspect.getsource(entity_address_unified._run_publish_validation)
    assert "invalid_coordinate_clear_rows" in passes_source


def test_provider_directory_partial_keeps_scope_for_all_post_build_mutations():
    from process import entity_address_pre_cutover as pre_cutover

    archive_source = inspect.getsource(pre_cutover._run_archive_coordinate_passes)
    passes_source = inspect.getsource(pre_cutover.run_post_build_coordinate_passes)
    finalize_source = inspect.getsource(pre_cutover.finalize_stage_before_cutover)

    same_key_backfill = archive_source.index("_backfill_archive_coordinates_sql")
    inherited_backfill = archive_source.index("_inherit_archive_coordinates(", same_key_backfill)
    archive_call = passes_source.index("_run_archive_coordinate_passes(")
    same_provider_backfill = passes_source.index("_backfill_same_provider_address_fields_sql", archive_call)
    invalid_coordinate_clear = passes_source.index("_clear_invalid_coordinates_sql", same_provider_backfill)
    passes_call = finalize_source.index("run_post_build_coordinate_passes(")
    scope_drop = finalize_source.index("dropping Provider Directory post-build scope", passes_call)
    validation = finalize_source.index("_run_publish_validation", scope_drop)

    assert same_key_backfill < inherited_backfill
    assert archive_call < same_provider_backfill < invalid_coordinate_clear
    assert passes_call < scope_drop < validation
    assert (archive_source + passes_source).count("coordinate_scope_table=scope_table or None") == 4


def test_entity_address_unified_keep_raw_stage_is_opt_in(monkeypatch):
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_KEEP_RAW_STAGE", "true")
    assert entity_address_unified._should_keep_raw_stage() is False
    assert entity_address_unified._should_keep_raw_stage({"keep_raw_stage": True}) is True
    assert entity_address_unified._should_keep_raw_stage(None, {"keep_raw_stage": True}) is True


def _assert_unified_address_index_contract(index_by_name):
    """Assert unified address index contract."""
    assert index_by_name["service_phone_number_npi"] == {
        "index_elements": ("phone_number", "npi"),
        "name": "service_phone_number_npi",
        "where": (
            "type IN ('primary', 'secondary', 'practice', 'site') AND phone_number IS NOT NULL AND phone_number <> ''"
        ),
    }
    assert index_by_name["service_address_key_npi"] == {
        "index_elements": ("address_key", "npi"),
        "name": "service_address_key_npi",
        "where": "type IN ('primary', 'secondary', 'practice', 'site') AND address_key IS NOT NULL",
    }
    assert index_by_name["service_premise_key_npi"] == {
        "index_elements": ("premise_key", "npi"),
        "name": "service_premise_key_npi",
        "where": "type IN ('primary', 'secondary', 'practice', 'site') AND premise_key IS NOT NULL",
    }
    assert index_by_name["primary_state_city_npi"] == {
        "index_elements": ("state_name", "city_name", "npi"),
        "name": "primary_state_city_npi",
        "where": "type='primary'",
    }
    assert index_by_name["taxonomy_plans_network"]["where"] == "type='primary'"
    assert index_by_name["service_plans_network_array"] == {
        "index_elements": ("plans_network_array public.gin__int_ops",),
        "using": "gin",
        "name": "service_plans_network_array",
        "where": "type IN ('primary', 'secondary', 'practice', 'site')",
    }
    assert index_by_name["procedures_array"]["where"] == "type='primary'"
    assert index_by_name["medications_array"]["where"] == "type='primary'"
    assert index_by_name["geo_idx"]["where"] == (
        "type IN ('primary', 'secondary', 'practice', 'site') "
        "AND COALESCE(address_precision, '') <> 'city_zip' "
        "AND lat IS NOT NULL AND long IS NOT NULL"
    )
    assert index_by_name["geo_bbox"] == {
        "index_elements": ("lat", "long"),
        "include": ("npi", "address_key", "confidence_score"),
        "name": "geo_bbox",
        "where": (
            "type IN ('primary', 'secondary', 'practice', 'site') "
            "AND COALESCE(address_precision, '') <> 'city_zip' "
            "AND lat IS NOT NULL AND long IS NOT NULL"
        ),
    }


def test_entity_address_unified_indexes_cover_primary_serving_queries():
    """Unified address indexes cover the primary API lookup predicates."""
    index_by_name = {index["name"]: index for index in EntityAddressUnified.__my_additional_indexes__}

    assert index_by_name["primary_npi"] == {
        "index_elements": ("npi",),
        "name": "primary_npi",
        "where": "type='primary'",
    }
    assert index_by_name["primary_zip5_npi"] == {
        "index_elements": ("zip5", "npi"),
        "name": "primary_zip5_npi",
        "where": "type='primary'",
    }
    assert index_by_name["primary_phone_digits_npi"] == {
        "index_elements": (
            "regexp_replace(COALESCE(telephone_number, ''), '[^0-9]', '', 'g')",
            "npi",
        ),
        "name": "primary_phone_digits_npi",
        "where": "type='primary'",
    }
    assert index_by_name["primary_phone_npi"] == {
        "index_elements": ("telephone_number", "npi"),
        "name": "primary_phone_npi",
        "where": "type='primary' AND telephone_number IS NOT NULL AND telephone_number <> ''",
    }
    assert index_by_name["service_phone_lookup_npi"] == {
        "index_elements": (
            "COALESCE(NULLIF(phone_number, ''), regexp_replace(COALESCE(telephone_number, ''), '[^0-9]', '', 'g'))",
            "npi",
        ),
        "name": "service_phone_lookup_npi",
        "where": (
            "type IN ('primary', 'secondary', 'practice', 'site') "
            "AND COALESCE(NULLIF(phone_number, ''), regexp_replace(COALESCE(telephone_number, ''), '[^0-9]', '', 'g')) <> ''"
        ),
    }
    assert index_by_name["service_phone_digits_npi"] == {
        "index_elements": (
            "regexp_replace(COALESCE(telephone_number, ''), '[^0-9]', '', 'g')",
            "npi",
        ),
        "name": "service_phone_digits_npi",
        "where": (
            "type IN ('primary', 'secondary', 'practice', 'site') "
            "AND regexp_replace(COALESCE(telephone_number, ''), '[^0-9]', '', 'g') <> ''"
        ),
    }
    _assert_unified_address_index_contract(index_by_name)


def test_entity_address_unified_disables_autovacuum_on_disposable_tables():
    sql = entity_address_unified._disable_autovacuum_sql("mrf", "entity_address_unified_raw")

    assert "ALTER TABLE mrf.entity_address_unified_raw" in sql
    assert "autovacuum_enabled = false" in sql
    assert "toast.autovacuum_enabled = false" in sql


def test_entity_address_unified_can_make_stage_unlogged():
    assert (
        entity_address_unified._set_unlogged_table_sql("mrf", "entity_address_unified_20260627")
        == "ALTER TABLE mrf.entity_address_unified_20260627 SET UNLOGGED;"
    )


def test_entity_address_unified_support_stage_sql_has_stage_fallback_evidence():
    stage_classes = entity_address_unified._support_stage_classes("20260615")
    sql_blob = "\n".join(
        entity_address_unified._support_stage_sql(
            "mrf",
            "entity_address_unified_stage",
            stage_classes,
            plan=entity_address_unified._SupportStagePlan(
                source_run_id="run_2",
                node_id=None,
                raw_table=None,
            ),
        )
    )

    assert "INSERT INTO mrf.entity_address_evidence_20260615" in sql_blob
    assert "FROM mrf.entity_address_unified_stage AS t" in sql_blob
    assert "NULL::varchar AS node_id" in sql_blob
    assert "'run_2'::varchar AS source_run_id" in sql_blob


@pytest.mark.asyncio
async def test_push_objects_rewrite_dedupes_mrf_address_on_full_unique_key(monkeypatch):
    captured_chunks = []

    class _Excluded:
        def __getattr__(self, name):
            return f"excluded.{name}"

    class _FakeInsert:
        excluded = _Excluded()

        def values(self, chunk):
            captured_chunks.append(chunk)
            return self

        def on_conflict_do_update(self, **_kwargs):
            return self

        def on_conflict_do_nothing(self, **_kwargs):
            return self

        async def status(self):
            return len(captured_chunks[-1])

    class _FakeDB:
        def insert(self, _table):
            return _FakeInsert()

    monkeypatch.setattr(utils, "db", _FakeDB())

    address_rows = [
        {"npi": 1, "type": "practice", "checksum": 42, "first_line": "1 Main St"},
        {"npi": 2, "type": "practice", "checksum": 42, "first_line": "1 Main St"},
    ]

    await utils.push_objects(address_rows, MRFAddress, rewrite=True, use_copy=False)

    assert len(captured_chunks) in {1}
    assert len(captured_chunks[0]) in {2}


def test_repeated_bare_line2_unit_value_matches_inline_unit():
    repeated = address_canon.identity_key_v1("2227 HALTOM RD STE F", "F", "HALTOM CITY", "TX", "76117", "US")
    inline = address_canon.identity_key_v1("2227 HALTOM RD STE F", "", "HALTOM CITY", "TX", "76117", "US")

    assert repeated == inline == "v2|2227haltomrd|stef||TX|76117|US|street"
    assert address_canon.street_norm("2227 HALTOM RD STE F", "F") == "2227haltomrd"
    assert address_canon.unit_norm("2227 HALTOM RD STE F", "F") == "stef"


def test_incomplete_line2_unit_designator_stays_address_text():
    identity = address_canon.identity_key_v1("209 S HOUSTON AVE DEPT", "DEPARTMENT", "CAMERON", "TX", "76520", "")

    assert identity == "v2|209shoustonavedept|||TX|76520|US|street"
    assert address_canon.street_norm("209 S HOUSTON AVE DEPT", "DEPARTMENT") == "209shoustonavedept"
    assert address_canon.unit_norm("209 S HOUSTON AVE DEPT", "DEPARTMENT") == ""
