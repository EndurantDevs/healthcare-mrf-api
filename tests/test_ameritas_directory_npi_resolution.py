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
from process.clinician_name_matching import is_sibling_middle_compatible
from tests.test_ameritas_directory_normalization import make_synthetic_row

NPI_A = "1234567893"
NPI_B = "1245319599"
NPI_C = "1356420689"
NPI_CORP_TYPE2 = "1467531754"


def _cand(npi, last, first, mid="", *, sex="F", zips=(), phones=(), tax=("1223G0001X",)):
    return {
        "npi": npi,
        "provider_last_name": last,
        "provider_first_name": first,
        "provider_middle_name": mid,
        "provider_other_last_name": None,
        "provider_other_first_name": None,
        "provider_other_middle_name": None,
        "provider_sex_code": sex,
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
        {
            "npi": NPI_A,
            "provider_last_name": "RIVERA",
            "provider_first_name": "JORDAN",
            "provider_middle_name": "M",
            "provider_other_last_name": None,
            "provider_other_first_name": None,
            "provider_other_middle_name": None,
            "provider_sex_code": "F",
        },
        {
            "npi": NPI_B,
            "provider_last_name": "BROOKS",
            "provider_first_name": "CASEY",
            "provider_middle_name": "",
            "provider_other_last_name": None,
            "provider_other_first_name": None,
            "provider_other_middle_name": None,
            "provider_sex_code": "M",
        },
        {
            "npi": NPI_C,
            "provider_last_name": "PATEL",
            "provider_first_name": "PRIYA",
            "provider_middle_name": "K",
            "provider_other_last_name": "OTHERLAST",
            "provider_other_first_name": "PRIYA",
            "provider_other_middle_name": "K",
            "provider_sex_code": "F",
        },
        {
            "npi": "1578642847",
            "provider_last_name": "UNREQUESTED",
            "provider_first_name": "ALEX",
            "provider_middle_name": "",
            "provider_other_last_name": None,
            "provider_other_first_name": None,
            "provider_other_middle_name": None,
            "provider_sex_code": "M",
        },
    ]


def _fake_readonly_driver(ak_tx, pk_fl, *, dental_rows=None, supp_rows=()):
    """Build an asyncpg-compatible read-only test double for set-based NPI reference queries."""

    async def fake_fetchval(sql, *_args):
        """Confirm target reference table presence."""
        return True if "to_regclass" in sql else None

    async def fake_fetch(sql, *args):
        """Serve synthetic publisher, alias, address-key, premise-key, and state-surname rows."""
        if 'FROM "mrf"."npi" WHERE npi = ANY($1::bigint[])' in sql:
            assert all(isinstance(npi_int, int) for npi_int in args[0])
            return [
                {
                    "npi": NPI_A,
                    "et": 1,
                    "provider_last_name": "RIVERA",
                    "provider_first_name": "JORDAN",
                    "provider_other_last_name": None,
                    "provider_other_first_name": None,
                }
            ]
        if "address_alias_v1" in sql:
            return [{"src": ak_tx, "tgt": "00000000-0000-0000-0000-000000000088"}]
        if 'u."address_key" = ANY' in sql:
            row_by_field = {"k": "00000000-0000-0000-0000-000000000088", "npi": NPI_A}
            supp_hits = [{"k": ak_tx, "npi": entry["npi"]} for entry in supp_rows]
            return [
                row_by_field,
                row_by_field,
                {"k": None, "npi": NPI_A},
                {"k": ak_tx, "npi": "9999999999"},
                *supp_hits,
            ]
        if 'u."premise_key" = ANY' in sql:
            return [{"k": pk_fl, "npi": NPI_B}]
        if "search_taxonomy_codes && $1" in sql:
            assert all(code for code in args[0])
            assert 0 < len(args[1]) <= 2000
            return [clinician for clinician in supp_rows if int(clinician["npi"]) in args[1]]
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


def _rules_1_to_7_entries():
    return [
        make_synthetic_row(
            ain="000200001", providerId="000200001", name="Fieldmere, Calen", gender="F", stdAddress="10 A St"
        ),
        make_synthetic_row(
            ain="000200002", providerId="000200002", name="Cloudbank, Neri", gender="F", stdAddress="11 B St"
        ),
        make_synthetic_row(
            ain="000200003", providerId="000200003", name="Pinecroft Dawnwell, Elda Wren", stdAddress="12 C St"
        ),
        make_synthetic_row(ain="000200004", providerId="000200004", name="Ve, Luma Starling", stdAddress="13 D St"),
        make_synthetic_row(
            ain="000200005", providerId="000200005", name="Meadow De Wold, Kora Lin", stdAddress="14 E St"
        ),
        make_synthetic_row(
            ain="000200006", providerId="000200006", name="Birchmere-Firrow, Vela", stdAddress="15 F St", stdZip="78704"
        ),
        make_synthetic_row(ain="000200007", providerId="000200007", name="De La Moonfen, Oren", stdAddress="16 G St"),
        make_synthetic_row(
            ain="000200008", providerId="000200008", name="Dewlake-Rillstone, Avi", stdAddress="17 H St", stdZip="78799"
        ),
        make_synthetic_row(ain="000200009", providerId="000200009", name="Fernhollow, R A", stdAddress="18 I St"),
        make_synthetic_row(
            ain="000200010", providerId="000200010", name="Pinecroft Dawnwell, Elda Wren", stdAddress="19 J St"
        ),
        make_synthetic_row(ain="000200011", providerId="000200011", name="Resi, Dana K", stdAddress="20 K St"),
        make_synthetic_row(ain="000200012", providerId="000200012", name="Embermire, Tavi Vale", stdAddress="21 L St"),
        make_synthetic_row(ain="000200013", providerId="000200013", name="Flintvale, Nilo Orlan", stdAddress="22 M St"),
        make_synthetic_row(
            ain="000200014", providerId="000200014", name="NoMatch, Pat Wrongmid", stdAddress="23 N St", stdZip="78705"
        ),
    ]


def _rules_1_to_7_ref_index(entries, keys_by_office):
    ref_by_kind = empty_reference_index()

    def ak(row):
        return keys_by_office[
            (row["stdAddress"], row["stdAddress2"], row["stdCity"], row["stdState"], row["stdZip"][:5])
        ][0]

    ref_by_kind["cands_by_ak"][ak(entries[0])].append(_cand(NPI_A, "FIELDMERE", "CALEN", "", sex="M"))
    ref_by_kind["cands_by_ak"][ak(entries[1])].extend(
        [
            _cand(NPI_B, "CLOUDBANK", "NERI", "", sex="F"),
            _cand(NPI_C, "CLOUDBANK", "NERI", "", sex="M"),
        ]
    )
    ref_by_kind["cands_by_ak"][ak(entries[2])].append(_cand("1578642847", "DAWNWELL", "ELDA", "WREN"))
    ref_by_kind["cands_by_ak"][ak(entries[3])].append(_cand("1689753958", "STARLING", "LUMA", ""))
    ref_by_kind["cands_by_ak"][ak(entries[4])].append(_cand("1790864065", "NORTHLEAF", "KORA LIN", "MEADOW DE WOLD"))
    ref_by_kind["cands_by_state_tok"]["TX", "BIRCHMERE"].append(
        _cand("1801975179", "BIRCHMERE", "VELA", "", zips=["78704"])
    )
    ref_by_kind["cands_by_ak"][ak(entries[6])].append(_cand("1912086283", "DE LOS LIGHTFALL", "OREN", ""))
    ref_by_kind["cands_by_state_tok"]["TX", "DEWLAKE"].append(_cand("1023197396", "DEWLAKE", "AVI", "", zips=["75001"]))
    ref_by_kind["cands_by_ak"][ak(entries[8])].append(_cand("1134208400", "FERNHOLLOW", "RIVEN", "A"))
    ref_by_kind["supp_by_ak"][ak(entries[10])].append(_cand("1245319516", "RESI", "DANA", "KAY", tax=("390200000X",)))
    ref_by_kind["cands_by_ak"][ak(entries[11])].append(_cand("1356420622", "EMBERMARE", "TAVI", "VALE"))
    ref_by_kind["cands_by_ak"][ak(entries[12])].append(_cand("1467531739", "FLINTVALE", "NILO", "ORLON"))
    ref_by_kind["cands_by_state_last"]["TX", "NOMATCH"].append(
        _cand("1578642854", "NOMATCH", "PAT", "RIGHTMID", zips=["78705"])
    )
    return ref_by_kind


def test_rules_1_to_7_recovery_and_precision_guards():
    """Verify Rules 1-7 recovery tiers, sibling propagation, and state-only safety boundaries."""
    entries = _rules_1_to_7_entries()
    keys_by_office = compute_office_address_keys(entries)
    ref_by_kind = _rules_1_to_7_ref_index(entries, keys_by_office)
    out_by_ain = {
        ain: (npi, tier) for ain, npi, tier in resolve_rows_from_reference_index(entries, keys_by_office, ref_by_kind)
    }
    assert out_by_ain["000200001"] == (NPI_A, "tier_1a_address_key")
    assert out_by_ain["000200002"] == (NPI_B, "tier_1a_address_key")
    assert out_by_ain["000200003"] == ("1578642847", "tier_1a_compound_last")
    assert out_by_ain["000200004"] == ("1689753958", "tier_1a_compound_last")
    assert out_by_ain["000200005"] == ("1790864065", "tier_1a_compound_last")
    assert out_by_ain["000200006"] == ("1801975179", "tier_2b_compound_zip5")
    assert out_by_ain["000200007"] == (None, "unmatched")
    assert out_by_ain["000200008"] == (None, "unmatched")
    assert out_by_ain["000200009"] == ("1134208400", "tier_1a_relaxed_first")
    assert out_by_ain["000200010"] == ("1578642847", "tier_4_sibling_office")
    assert out_by_ain["000200011"] == ("1245319516", "tier_1a_supplemental_office")
    assert out_by_ain["000200012"] == ("1356420622", "tier_1a_surname_typo")
    assert out_by_ain["000200013"] == ("1467531739", "tier_1a_mid_mismatch")
    assert out_by_ain["000200014"] == (None, "unmatched")


@pytest.mark.asyncio
async def test_supplemental_rows_loaded_only_at_office(monkeypatch):
    """Verify supplemental taxonomies populate supp_by_ak without entering state-wide indexes."""
    entries = _readonly_sample_entries()
    keys_by_office = compute_office_address_keys(entries)
    ak_tx, _ = keys_by_office["100 Main St", "Ste 200", "Austin", "TX", "78701"]
    _, pk_fl = keys_by_office["200 Bay Blvd", "Ste 200", "Miami", "FL", "33101"]
    supp_npi = "1987654325"
    supp_by_field = {
        "npi": supp_npi,
        "provider_last_name": "RESI",
        "provider_first_name": "DANA",
        "provider_middle_name": "K",
        "provider_other_last_name": None,
        "provider_other_first_name": None,
        "provider_other_middle_name": None,
        "provider_sex_code": "F",
    }
    fake_dir = SimpleNamespace(db=object(), _schema=lambda: "mrf")
    token = npi_res._FACTORY.set(object())
    try:
        monkeypatch.setattr(npi_res, "source_readonly_transaction", _fake_ro_tx)
        monkeypatch.setattr(
            npi_res,
            "_copy_driver",
            AsyncMock(return_value=_fake_readonly_driver(ak_tx, pk_fl, supp_rows=[supp_by_field])),
        )
        loaded_by_kind = await load_reference_index_from_db(fake_dir, entries, keys_by_office, AsyncMock())
    finally:
        npi_res._FACTORY.reset(token)

    assert len(loaded_by_kind["supp_by_ak"][ak_tx]) == 1
    assert ("NY", "RESI") not in loaded_by_kind["cands_by_state_last"]


def test_sibling_middle_conflict_blocks_propagation():
    """Verify sibling middle check ignores missing alternate names and supplemental pool prefers exact match."""
    assert not is_sibling_middle_compatible(
        ["JOHN", "B"],
        {
            "provider_first_name": "JOHN",
            "provider_middle_name": "A",
            "provider_other_first_name": None,
            "provider_other_middle_name": None,
        },
    )
    entry_home = make_synthetic_row(ain="000300001", providerId="000300001", stdState="TX", name="Park, John A")
    entry_other = make_synthetic_row(
        ain="000300002",
        providerId="000300002",
        stdState="TX",
        stdAddress="900 Side St",
        name="Park, John B",
    )
    entry_supp = make_synthetic_row(
        ain="000300003",
        providerId="000300003",
        stdState="TX",
        stdAddress="950 Supp Ave",
        name="Lee, Dana K",
    )
    entries = [entry_home, entry_other, entry_supp]
    keys_by_office = compute_office_address_keys(entries)
    ak_home, _ = keys_by_office["100 Main St", "Ste 200", "Austin", "TX", "78701"]
    ak_supp, _ = keys_by_office["950 Supp Ave", "Ste 200", "Austin", "TX", "78701"]

    ref_by_kind = empty_reference_index()
    ref_by_kind["cands_by_ak"][ak_home].append(_cand(NPI_A, "PARK", "JOHN", "A"))
    ref_by_kind["supp_by_ak"][ak_supp].extend(
        [
            _cand(NPI_B, "LEE", "DANA", "K", tax=("390200000X",)),
            _cand(NPI_C, "LEE", "DANA", "M", tax=("390200000X",)),
        ]
    )
    out_by_ain = {
        ain: (npi, tier) for ain, npi, tier in resolve_rows_from_reference_index(entries, keys_by_office, ref_by_kind)
    }
    assert out_by_ain["000300001"] == (NPI_A, "tier_1a_address_key")
    assert out_by_ain["000300002"] == (None, "unmatched")
    assert out_by_ain["000300003"] == (NPI_B, "tier_1a_supplemental_office")


def test_exact_supplemental_office_match_precedes_dental_typo():
    entry = make_synthetic_row(name="Dewrift, Elun Moss")
    keys = compute_office_address_keys([entry])
    key = next(iter(keys.values()))[0]
    ref = empty_reference_index()
    ref["supp_by_ak"][key].append(_cand(NPI_A, "DEWRIFT", "ELUN", "MOSS"))
    ref["cands_by_ak"][key].append(_cand(NPI_B, "DEWRIFT", "ELON", "MOSS"))
    assert resolve_rows_from_reference_index([entry], keys, ref) == [
        (entry["ain"], NPI_A, "tier_1a_supplemental_office")
    ]
    ref["cands_by_ak"][key].append(_cand(NPI_C, "DEWRIFT", "ELUN", "MOSS"))
    assert resolve_rows_from_reference_index([entry], keys, ref) == [(entry["ain"], None, "ambiguous")]


@pytest.mark.parametrize("reverse", [False, True])
def test_sibling_requires_full_middle_and_unique_uncontested_identity(reverse):
    def row(ain, name, address):
        return make_synthetic_row(ain=ain, providerId=ain, name=name, stdAddress=address)

    home = row("000310001", "Oakglass, Brin Vale", "12 Home Way")
    remote = row("000310002", "Oakglass, Brin", "14 Far Way")
    initial = row("000310003", "Oakglass, Brin V", "15 Far Way")
    confirmed = row("000310004", "Oakglass, Brin Vale", "16 Far Way")
    conflict = row("000310005", "Oakglass, Brin Vela", "17 Home Way")
    entries = [home, remote, initial, confirmed, conflict]
    keys = compute_office_address_keys(entries)
    ref = empty_reference_index()
    home_key = keys[npi_res._office_key_tuple(home)][0]
    ref["cands_by_ak"][home_key].append(_cand(NPI_A, "OAKGLASS", "BRIN", "VALE"))
    sample = entries[:-1]
    npi_by_ain = dict((ain, npi) for ain, npi, _ in resolve_rows_from_reference_index(sample, keys, ref))
    assert npi_by_ain == {home["ain"]: NPI_A, remote["ain"]: None, initial["ain"]: None, confirmed["ain"]: NPI_A}

    other_key = keys[npi_res._office_key_tuple(conflict)][0]
    ref["cands_by_ak"][other_key].append(_cand(NPI_A, "OAKGLASS", "BRIN", "VELA"))
    ordered = entries[::-1] if reverse else entries
    npi_by_ain = {ain: npi for ain, npi, _ in resolve_rows_from_reference_index(ordered, keys, ref)}
    assert npi_by_ain[confirmed["ain"]] is None


@pytest.mark.parametrize(
    "other_middle, expected",
    [("V C", None), ("V Brook", None), ("V B", NPI_A), ("V Birch", NPI_A), ("V", NPI_A)],
)
def test_sibling_compares_every_overlapping_middle(other_middle, expected):
    def row(ain, middle, address, *, npi=""):
        return make_synthetic_row(ain=ain, name=f"Oakglass, Brin {middle}", stdAddress=address, npi=npi)

    first = row("000321001", "Vale Birch", "12 Home Way", npi=NPI_A)
    other = row("000321002", other_middle, "14 Home Way", npi=NPI_A)
    pending = row("000321003", "Vale Birch", "16 Far Way")
    entries = [first, other, pending]
    matches = resolve_rows_from_reference_index(entries, compute_office_address_keys(entries), empty_reference_index())
    assert matches[-1] == (pending["ain"], expected, "tier_4_sibling_office" if expected else "unmatched")


def test_sibling_preserves_ambiguity_and_direct_publisher_evidence():
    home = make_synthetic_row(ain="000320001", name="Woldmere, Vale Nori", npi=NPI_A)
    far = make_synthetic_row(ain="000320002", name=home["name"], stdAddress="32 Far Way")
    other = make_synthetic_row(ain="000320003", name="Wrenlake, Ilan Jori", stdAddress="33 Far Way")
    entries = [home, far, other]
    keys = compute_office_address_keys(entries)
    ref = empty_reference_index()
    ref["cands_by_state_last"]["TX", "WOLDMERE"].extend(
        [_cand(npi, "WOLDMERE", "VALE", "NORI", zips=["78701"]) for npi in (NPI_B, NPI_C)]
    )
    ref["cands_by_ak"][keys[npi_res._office_key_tuple(other)][0]].append(_cand(NPI_A, "WRENLAKE", "ILAN", "JORI"))
    assert resolve_rows_from_reference_index(entries, keys, ref) == [
        (home["ain"], NPI_A, "tier_0_publisher_npi"),
        (far["ain"], None, "ambiguous"),
        (other["ain"], None, "ambiguous_cross_surname"),
    ]


@pytest.mark.asyncio
async def test_query_address_candidates_skips_premise_when_resolved_at_ak(monkeypatch):
    """Verify compound tier-1a resolution short-circuits before premise_key database lookup."""
    entry_compound = make_synthetic_row(
        ain="000300010",
        providerId="000300010",
        stdState="TX",
        name="Smith-Rivera, Jordan M",
    )
    keys_by_office = compute_office_address_keys([entry_compound])
    ak_tx, _ = keys_by_office["100 Main St", "Ste 200", "Austin", "TX", "78701"]
    seen_queries = []

    async def fake_fetchval(sql, *_args):
        return True if "to_regclass" in sql else None

    async def fake_fetch(sql, *_args):
        seen_queries.append(sql)
        if 'FROM "mrf"."npi" n WHERE n.entity_type_code = 1' in sql:
            return [
                {
                    "npi": NPI_A,
                    "provider_last_name": "RIVERA",
                    "provider_first_name": "JORDAN",
                    "provider_middle_name": "M",
                    "provider_other_last_name": None,
                    "provider_other_first_name": None,
                    "provider_other_middle_name": None,
                    "provider_sex_code": "F",
                }
            ]
        if 'u."address_key" = ANY' in sql:
            return [{"k": ak_tx, "npi": NPI_A}]
        return []

    fake_dir = SimpleNamespace(db=object(), _schema=lambda: "mrf")
    token = npi_res._FACTORY.set(object())
    try:
        monkeypatch.setattr(npi_res, "source_readonly_transaction", _fake_ro_tx)
        monkeypatch.setattr(
            npi_res,
            "_copy_driver",
            AsyncMock(return_value=SimpleNamespace(fetchval=fake_fetchval, fetch=fake_fetch)),
        )
        await load_reference_index_from_db(fake_dir, [entry_compound], keys_by_office, AsyncMock())
    finally:
        npi_res._FACTORY.reset(token)

    assert all('u."premise_key" = ANY' not in sql for sql in seen_queries)
