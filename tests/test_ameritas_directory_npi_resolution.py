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


def _fake_readonly_driver(ak_tx, pk_tx):
    async def fake_fetchval(sql, *_args):
        return True if "to_regclass" in sql else None

    async def fake_fetch(sql, *_args):
        if 'FROM "mrf"."npi" WHERE npi = ANY' in sql:
            return [{"npi": NPI_A, "et": 1, "l1": "RIVERA", "f1": "JORDAN", "l2": None, "f2": None}]
        if "address_alias_v1" in sql:
            return [{"src": ak_tx, "tgt": "00000000-0000-0000-0000-000000000088"}]
        if 'u."address_key" = ANY' in sql or 'u."premise_key" = ANY' in sql:
            return [
                {
                    "ak": "00000000-0000-0000-0000-000000000088",
                    "pk": pk_tx,
                    "npi": NPI_B,
                    "l1": "RIVERA",
                    "f1": "JORDAN",
                    "m1": "M",
                    "l2": None,
                    "f2": None,
                    "m2": None,
                    "sex": "F",
                    "cred": "DDS",
                    "tax": ["1223G0001X"],
                }
            ]
        return [
            {
                "npi": NPI_C,
                "l1": "RIVERA",
                "f1": "JORDAN",
                "m1": "M",
                "l2": None,
                "f2": None,
                "m2": None,
                "sex": "F",
                "zips": ["78701"],
                "phones": ["5125550100"],
            }
        ]

    return SimpleNamespace(fetchval=fake_fetchval, fetch=fake_fetch)


@pytest.mark.asyncio
async def test_load_reference_index_readonly(monkeypatch):
    ca_entry = make_synthetic_row(ain="000100201", providerId="000100201", stdState="CA", npi=NPI_A)
    tx_entry = make_synthetic_row(ain="000100202", providerId="000100202", stdState="TX", name="Rivera, Jordan M")
    entries = [ca_entry, tx_entry]
    keys_by_office = compute_office_address_keys(entries)
    ak_tx, pk_tx = keys_by_office["100 Main St", "Ste 200", "Austin", "TX", "78701"]

    @asynccontextmanager
    async def fake_ro_tx(_db, *, isolation):
        assert isolation == "read committed"
        yield object()

    token = npi_res._FACTORY.set(object())
    try:
        monkeypatch.setattr(npi_res, "source_readonly_transaction", fake_ro_tx)
        monkeypatch.setattr(npi_res, "_copy_driver", AsyncMock(return_value=_fake_readonly_driver(ak_tx, pk_tx)))
        loaded_by_kind = await load_reference_index_from_db(
            SimpleNamespace(db=object(), _schema=lambda: "mrf"), entries, keys_by_office, AsyncMock()
        )
    finally:
        npi_res._FACTORY.reset(token)

    assert NPI_A in loaded_by_kind["publisher_meta_by_npi"]
    assert loaded_by_kind["alias_by_ak"][ak_tx] == "00000000-0000-0000-0000-000000000088"
    assert len(loaded_by_kind["cands_by_ak"]["00000000-0000-0000-0000-000000000088"]) == 1
    assert len(loaded_by_kind["cands_by_state_last"]["TX", "RIVERA"]) == 1
