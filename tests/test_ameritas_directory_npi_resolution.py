# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Verify Option B set-based NPI resolution tiers and precision safeguards on synthetic fixtures."""

from collections import defaultdict
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from process import ameritas_directory_npi_resolution as npi_res
from process.ameritas_directory_npi_resolution import (
    compute_office_address_keys,
    empty_reference_index,
    load_reference_index_from_db,
    resolve_rows_from_reference_index,
)
from tests.test_ameritas_directory_normalization import make_synthetic_row

NPI_A = "1234567893"
NPI_B = "1245319599"
NPI_C = "1356420689"
NPI_CORP_TYPE2 = "1467531754"


def _cand(npi, last, first, mid="", *, sex="F", zips=(), phones=(), tax=("1223G0001X",)):
    return {
        "npi": npi,
        "l1": last,
        "f1": first,
        "m1": mid,
        "l2": None,
        "f2": None,
        "m2": None,
        "sex": sex,
        "cred": "DDS",
        "tax": list(tax),
        "zips": list(zips),
        "phones": list(phones),
    }


def test_address_premise_phone_and_zip_tiers():
    entry_1a = make_synthetic_row(ain="000100001", providerId="000100001", name="Rivera, Jordan M")
    entry_1b = make_synthetic_row(
        ain="000100002",
        providerId="000100002",
        name="Brooks, Taylor K",
        stdAddress="200 Elm St",
        stdAddress2="Ste 999",
    )
    entry_2a = make_synthetic_row(
        ain="000100003",
        providerId="000100003",
        name="Morgan, Robin L",
        stdAddress="300 Pine Rd",
        phone="(512) 555-0199",
    )
    entry_2b = make_synthetic_row(
        ain="000100004",
        providerId="000100004",
        name="Hayes, Morgan T",
        stdAddress="400 Cedar Ln",
        phone="(800) 555-0100",
        stdZip="78702",
    )

    entries = [entry_1a, entry_1b, entry_2a, entry_2b]
    keys_by_office = compute_office_address_keys(entries)
    ak_1a, _ = keys_by_office["100 Main St", "Ste 200", "Austin", "TX", "78701"]
    _, pk_1b = keys_by_office["200 Elm St", "Ste 999", "Austin", "TX", "78701"]
    assert ak_1a is not None and pk_1b is not None

    ref_index = empty_reference_index()
    aliased_target = "00000000-0000-0000-0000-000000000099"
    ref_index["alias_by_ak"][ak_1a] = aliased_target
    ref_index["cands_by_ak"][aliased_target].append(_cand(NPI_A, "RIVERA", "JORDAN", "MARIE"))
    ref_index["cands_by_pk"][pk_1b].append(_cand(NPI_B, "BROOKS", "TAYLOR", "KAY"))
    ref_index["cands_by_state_last"]["TX", "MORGAN"].append(
        _cand(NPI_C, "MORGAN", "ROBIN", "LEE", phones=["5125550199"], zips=["75001"])
    )
    ref_index["cands_by_state_last"]["TX", "HAYES"].append(
        _cand("1578642847", "HAYES", "MORGAN", "T", phones=["2145550100"], zips=["78702"])
    )

    resolved_by_ain = {
        ain: (npi, tier) for ain, npi, tier in resolve_rows_from_reference_index(entries, keys_by_office, ref_index)
    }
    assert resolved_by_ain["000100001"] == (NPI_A, "tier_1a_address_key")
    assert resolved_by_ain["000100002"] == (NPI_B, "tier_1b_premise_key")
    assert resolved_by_ain["000100003"] == (NPI_C, "tier_2a_phone")
    assert resolved_by_ain["000100004"] == ("1578642847", "tier_2b_zip5")


def test_publisher_type2_npi_falls_back():
    assoc_entry = make_synthetic_row(
        ain="000100050",
        providerId="000100050",
        stdState="CA",
        name="Rivera, Jordan M",
        npi=NPI_CORP_TYPE2,
    )
    keys_by_office = compute_office_address_keys([assoc_entry])
    ak, _ = next(iter(keys_by_office.values()))
    ref_index = empty_reference_index()
    ref_index["publisher_meta_by_npi"][NPI_CORP_TYPE2] = (2, set())
    ref_index["cands_by_ak"][ak].append(_cand(NPI_A, "RIVERA", "JORDAN", "M"))

    outcomes = resolve_rows_from_reference_index([assoc_entry], keys_by_office, ref_index)
    assert outcomes == [("000100050", NPI_A, "tier_1a_address_key")]


def test_compound_given_name_and_ambiguity_guards():
    compound_entry = make_synthetic_row(
        ain="000100060",
        providerId="000100060",
        name="Sample, Mai-Huong Thi",
        stdZip="78701",
    )
    ambig_entry = make_synthetic_row(
        ain="000100061",
        providerId="000100061",
        name="Foster, Alex",
        stdAddress="700 Market St",
    )
    entries = [compound_entry, ambig_entry]
    keys_by_office = compute_office_address_keys(entries)
    ak_ambig, _ = keys_by_office["700 Market St", "Ste 200", "Austin", "TX", "78701"]

    ref_index = empty_reference_index()
    ref_index["cands_by_state_last"] = defaultdict(list)
    ref_index["cands_by_state_last"]["TX", "SAMPLE"].append(_cand(NPI_A, "SAMPLE", "MAI CHI", "THI", zips=["78701"]))
    ref_index["cands_by_ak"][ak_ambig].extend(
        [
            _cand(NPI_B, "FOSTER", "ALEX", "J"),
            _cand(NPI_C, "FOSTER", "ALEX", "R"),
        ]
    )

    resolved_by_ain = {
        ain: (npi, tier) for ain, npi, tier in resolve_rows_from_reference_index(entries, keys_by_office, ref_index)
    }
    assert resolved_by_ain["000100060"] == (None, "unmatched")
    assert resolved_by_ain["000100061"] == (None, "ambiguous")


def _dental_clinician_fixture():
    """Return synthetic active Type 1 dental clinician rows for NPI reference loading tests."""
    return [
        {"npi": NPI_A, "l1": "RIVERA", "f1": "JORDAN", "m1": "M", "l2": None, "f2": None, "m2": None, "sex": "F"},
        {"npi": NPI_B, "l1": "BROOKS", "f1": "CASEY", "m1": "", "l2": None, "f2": None, "m2": None, "sex": "M"},
        {
            "npi": NPI_C,
            "l1": "PATEL",
            "f1": "PRIYA",
            "m1": "K",
            "l2": "OTHERLAST",
            "f2": "PRIYA",
            "m2": "K",
            "sex": "F",
        },
        {
            "npi": "1578642847",
            "l1": "UNREQUESTED",
            "f1": "ALEX",
            "m1": "",
            "l2": None,
            "f2": None,
            "m2": None,
            "sex": "M",
        },
    ]


def _fake_readonly_driver(ak_tx, pk_fl, *, dental_rows=None):
    """Build an asyncpg-compatible read-only test double for set-based NPI reference queries."""

    async def fake_fetchval(sql, *_args):
        """Confirm target reference table presence."""
        return True if "to_regclass" in sql else None

    async def fake_fetch(sql, *args):
        """Serve synthetic publisher, alias, address-key, premise-key, and state-surname rows."""
        if 'FROM "mrf"."npi" WHERE npi = ANY($1::bigint[])' in sql:
            assert all(isinstance(npi_int, int) for npi_int in args[0])
            return [{"npi": NPI_A, "et": 1, "l1": "RIVERA", "f1": "JORDAN", "l2": None, "f2": None}]
        if "address_alias_v1" in sql:
            return [{"src": ak_tx, "tgt": "00000000-0000-0000-0000-000000000088"}]
        if 'u."address_key" = ANY' in sql:
            row_by_field = {"k": "00000000-0000-0000-0000-000000000088", "npi": NPI_A}
            return [row_by_field, row_by_field, {"k": None, "npi": NPI_A}, {"k": ak_tx, "npi": "9999999999"}]
        if 'u."premise_key" = ANY' in sql:
            return [{"k": pk_fl, "npi": NPI_B}]
        if 'FROM "mrf"."npi" n WHERE n.entity_type_code = 1' in sql:
            return _dental_clinician_fixture() if dental_rows is None else dental_rows
        assert "WHERE u.npi = ANY($1::bigint[])" in sql
        assert all(isinstance(npi_int, int) for npi_int in args[0])
        return [
            {"npi": NPI_C, "st": "NY", "zips": ["12207"], "phones": ["5185550100"]},
            {"npi": NPI_C, "st": "WA", "zips": ["98101"], "phones": ["2065550100"]},
        ]

    return SimpleNamespace(fetchval=fake_fetchval, fetch=fake_fetch)


def _readonly_sample_entries():
    """Construct synthetic multi-state captured rows spanning all lookup tiers."""
    return [
        make_synthetic_row(ain="000100201", providerId="000100201", stdState="CA", npi=NPI_A),
        make_synthetic_row(ain="000100202", providerId="000100202", stdState="TX", name="Rivera, Jordan M"),
        make_synthetic_row(
            ain="000100203",
            providerId="000100203",
            stdState="FL",
            stdCity="Miami",
            stdZip="33101",
            stdAddress="200 Bay Blvd",
            name="Brooks, Casey",
            gender="M",
        ),
        make_synthetic_row(
            ain="000100204",
            providerId="000100204",
            stdState="NY",
            stdCity="Albany",
            stdZip="12207",
            stdAddress="99 State St",
            name="Patel, Priya K",
            phone="518-555-0100",
        ),
        make_synthetic_row(ain="000100205", providerId="000100205", stdState="", name="DDS"),
        make_synthetic_row(
            ain="000100206",
            providerId="000100206",
            stdState="OH",
            stdCity="Columbus",
            stdZip="43215",
            stdAddress="50 High St",
            name="Otherlast, Priya K",
        ),
    ]


@asynccontextmanager
async def _fake_ro_tx(_db, *, isolation):
    """Yield a synthetic read-committed session handle."""
    assert isolation == "read committed"
    yield object()


@pytest.mark.asyncio
async def test_load_reference_index_readonly(monkeypatch):
    """Verify single-table NPI, alias, address, premise, and state-surname candidate loading."""
    entries = _readonly_sample_entries()
    keys_by_office = compute_office_address_keys(entries)
    ak_tx, _ = keys_by_office["100 Main St", "Ste 200", "Austin", "TX", "78701"]
    _, pk_fl = keys_by_office["200 Bay Blvd", "Ste 200", "Miami", "FL", "33101"]
    fake_dir = SimpleNamespace(db=object(), _schema=lambda: "mrf")

    token = npi_res._FACTORY.set(object())
    try:
        monkeypatch.setattr(npi_res, "source_readonly_transaction", _fake_ro_tx)
        monkeypatch.setattr(npi_res, "_copy_driver", AsyncMock(return_value=_fake_readonly_driver(ak_tx, pk_fl)))
        loaded_by_kind = await load_reference_index_from_db(fake_dir, entries, keys_by_office, AsyncMock())
        await _assert_readonly_early_returns(monkeypatch, fake_dir, entries, keys_by_office, ak_tx, pk_fl)
    finally:
        npi_res._FACTORY.reset(token)

    assert NPI_A in loaded_by_kind["publisher_meta_by_npi"]
    assert loaded_by_kind["alias_by_ak"][ak_tx] == "00000000-0000-0000-0000-000000000088"
    assert len(loaded_by_kind["cands_by_ak"]["00000000-0000-0000-0000-000000000088"]) == 1
    assert len(loaded_by_kind["cands_by_pk"][pk_fl]) == 1
    assert len(loaded_by_kind["cands_by_state_last"]["NY", "PATEL"]) == 1
    assert ("NY", "OTHERLAST") not in loaded_by_kind["cands_by_state_last"]


async def _assert_readonly_early_returns(monkeypatch, fake_dir, entries, keys_by_office, ak_tx, pk_fl):
    """Exercise early-return guards when Tier 0/1 resolves all rows or no dental surname matches."""
    ca_entry, tx_entry, _fl_entry, ny_entry, blank_entry, _oh_entry = entries
    tier0_by_kind = await load_reference_index_from_db(fake_dir, [ca_entry], keys_by_office, AsyncMock())
    assert tier0_by_kind["cands_by_ak"] == {} and tier0_by_kind["cands_by_pk"] == {}
    resolved_by_kind = await load_reference_index_from_db(fake_dir, [ca_entry, tx_entry], keys_by_office, AsyncMock())
    assert resolved_by_kind["cands_by_state_last"] == {}
    blank_by_kind = await load_reference_index_from_db(fake_dir, [blank_entry], keys_by_office, AsyncMock())
    assert blank_by_kind["cands_by_ak"] == {}
    for override_rows in ([], [_dental_clinician_fixture()[-1]]):
        driver = _fake_readonly_driver(ak_tx, pk_fl, dental_rows=override_rows)
        monkeypatch.setattr(npi_res, "_copy_driver", AsyncMock(return_value=driver))
        empty_by_kind = await load_reference_index_from_db(fake_dir, [ny_entry], keys_by_office, AsyncMock())
        assert empty_by_kind["cands_by_state_last"] == {}


def _tile_extent_miles(tile):
    """Compute diagonal half-extent in miles for synthetic GeoTile coverage checks."""
    from process.vsp_directory_geometry import distance_miles

    lat_center, lon_center = tile.center
    return max(
        distance_miles(lat_center, lon_center, corner_lat, corner_lon)
        for corner_lat in (tile.south, tile.north)
        for corner_lon in (tile.west, tile.east)
    )


def test_fast_subtree_restore(tmp_path):
    """Verify in-memory circle indexing and recursive child-circle subtree coverage on reopen."""
    import sqlite3
    from contextlib import closing

    from process.ameritas_directory_store import AmeritasCapture
    from process.vsp_directory_geometry import GeoTile

    db_file = tmp_path / "retained.sqlite3"
    scope_json = '["ameritas-dental-directory-json-v1","{\\"regions\\":[],\\"networks\\":[\\"classic-ppo\\"]}"]'
    parent_tile = GeoTile(30.0, 30.2, -98.2, -98.0)
    children = parent_tile.split()

    with closing(sqlite3.connect(db_file)) as conn:
        cap = AmeritasCapture(conn, scope_json, 100, is_fresh=True)
        assert not cap.covers_tile("missing-scope", parent_tile.center, 1.0)
        assert not cap.is_tile_subtree_covered("missing-scope", parent_tile, _tile_extent_miles)
        cap.add_circle("s1", (45.0, -120.0), 1.0)
        assert not cap.covers_tile("s1", parent_tile.center, 1.0)
        assert not cap.is_tile_subtree_covered("s1", parent_tile, _tile_extent_miles)
        for child_tile in children[:3]:
            cap.add_circle("s1", child_tile.center, _tile_extent_miles(child_tile) + 1.0)
        assert not cap.is_tile_subtree_covered("s1", parent_tile, _tile_extent_miles)
        cap.add_circle("s2", (30.005, -98.005), 0.1)
        assert not cap.is_tile_subtree_covered("s2", GeoTile(30.0, 30.002, -98.002, -98.0), _tile_extent_miles)
        cap.add_circle("s1", children[3].center, _tile_extent_miles(children[3]) + 1.0)
        assert cap.is_tile_subtree_covered("s1", parent_tile, _tile_extent_miles)

    with closing(sqlite3.connect(db_file)) as reopened_conn:
        reopened = AmeritasCapture(reopened_conn, scope_json, 100, is_fresh=False)
        assert reopened.is_tile_subtree_covered("s1", parent_tile, _tile_extent_miles)
        assert reopened.covers_tile("s1", children[0].center, _tile_extent_miles(children[0]))


def test_in_memory_and_sqlite_staging_fallbacks(tmp_path):
    """Verify legacy SQLite table fallbacks and in-memory NPI/FHIR resource staging."""
    import sqlite3
    from contextlib import closing

    from process.ameritas_directory_store import AmeritasCapture

    scope_json = '["ameritas-dental-directory-json-v1","{\\"regions\\":[],\\"networks\\":[\\"classic-ppo\\"]}"]'
    with closing(sqlite3.connect(tmp_path / "staging.sqlite3")) as conn:
        cap = AmeritasCapture(conn, scope_json, 100, is_fresh=True)
        with conn:
            conn.execute(
                'INSERT INTO provider_row VALUES (\'0001\', \'TX\', 30.0, -98.0, \'{"ain":"0001","stdState":"TX"}\')'
            )
            conn.execute("INSERT INTO npi_resolution VALUES ('0001', ?, 'tier_0_publisher_npi')", (NPI_A,))
            conn.execute(
                'INSERT INTO resource VALUES (\'Organization\', \'org-1\', \'{"id":"org-1","resourceType":"Organization"}\')'
            )
        assert list(cap.iter_provider_rows()) == [{"ain": "0001", "stdState": "TX"}]
        assert cap.npi_lookup_map() == {"0001": NPI_A}
        assert cap.npi_tier_counts() == {"tier_0_publisher_npi": 1}
        assert list(cap.iter_resources()) == [{"id": "org-1", "resourceType": "Organization"}]
        assert cap.resource_counts(("Organization", "Location")) == {"Organization": 1, "Location": 0}

        cap.store_npi_resolutions([("0001", NPI_B, "tier_1a_address_key"), ("0002", None, "unmatched")])
        assert cap.npi_lookup_map() == {"0001": NPI_B}
        assert cap.npi_tier_counts() == {"tier_1a_address_key": 1, "unmatched": 1}
        cap.store_resources([{"resourceType": "Location", "id": f"loc-{idx:04d}"} for idx in range(512)])
        assert cap.resource_counts(("Organization", "Location")) == {"Organization": 0, "Location": 512}
        unsorted_resources = [
            *(
                {"resourceType": "Location", "id": f"loc-{idx:04d}", "address": {"state": "TX", "postalCode": "78701"}}
                for idx in range(1, 514)
            ),
            {"resourceType": "Location", "id": "loc-0000", "address": {"state": "CA", "postalCode": "90001"}},
            {"resourceType": "Organization", "id": "org-1", "identifier": [{"system": "urn:test", "value": "1"}]},
        ]
        cap.store_resources(unsorted_resources)
        replayed_resources = list(cap.iter_resources())
        expected_resources = sorted(
            unsorted_resources, key=lambda res_by_field: (res_by_field["resourceType"], res_by_field["id"])
        )
        assert replayed_resources == expected_resources
        assert cap.resource_counts(("Organization", "Location")) == {"Organization": 1, "Location": 514}
