# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for general-medical deterministic Stage 2 NPI resolution."""

from __future__ import annotations

from contextlib import asynccontextmanager
from types import SimpleNamespace

import pytest

from process import medical_directory_npi_resolution as med_npi
from process.medical_directory_npi_resolution import (
    empty_reference_index,
    load_reference_index_from_db,
    prepare_medical_clinician_name,
    resolve_clinicians_from_reference_index,
)


def _person(npi: str, last: str, first: str, middle: str = "", sex: str = "", phones: tuple[str, ...] = ()):
    return {
        "npi": npi,
        "provider_last_name": last,
        "provider_first_name": first,
        "provider_middle_name": middle,
        "provider_other_last_name": None,
        "provider_other_first_name": None,
        "provider_other_middle_name": None,
        "provider_sex_code": sex,
        "phones": phones,
    }


def test_prepare_medical_clinician_name_strips_medical_credentials():
    name = prepare_medical_clinician_name({"ProviderLastName": "Smith, MD", "ProviderFirstName": "Jane A"})
    assert name.surname == "SMITH"
    assert list(name.given_tokens) == ["JANE", "A"]


def test_resolve_medical_clinicians_tiered_and_cross_surname_safe():
    offices_by_id = {
        "off-1": {
            "Address1": "100 Main St",
            "City": "Jackson",
            "State": "MS",
            "Zip": "39216",
            "ContactPhone": "6015551234",
        },
        "off-2": {
            "Address1": "200 Oak Ave",
            "City": "Jackson",
            "State": "MS",
            "Zip": "39216",
            "ContactPhone": "6015559999",
        },
        "off-3": {
            "Address1": "300 Pine Rd",
            "City": "Fort Wayne",
            "State": "IN",
            "Zip": "46802",
            "ContactPhone": "2605551111",
        },
    }
    keys_by_office = {
        "off-1": ("ak-1", "pk-1"),
        "off-2": ("ak-2", "pk-2"),
        "off-3": ("ak-3", "pk-3"),
    }
    ref_index = empty_reference_index()
    ref_index["cands_by_ak"]["ak-1"].append(_person("1234567893", "ABAI", "AJA", "", "F"))
    ref_index["cands_by_zip_last"][("46802", "MONDHEIM")].append(
        _person("1003000126", "MONDHEIM", "MICHAEL", "C", "M", phones=("2605551111",))
    )
    entries = (
        ("off-1", "p-1", "MS", {"ProviderLastName": "Abai", "ProviderFirstName": "Aja", "ProviderSex": ""}),
        ("off-2", "p-1", "MS", {"ProviderLastName": "Abai", "ProviderFirstName": "Aja", "ProviderSex": ""}),
        ("off-3", "p-2", "IN", {"ProviderLastName": "Mondheim", "ProviderFirstName": "Michael C", "ProviderSex": ""}),
    )
    resolved = resolve_clinicians_from_reference_index(offices_by_id, entries, keys_by_office, ref_index)
    by_pair = {(oid, pid): (npi, tier) for oid, pid, npi, tier in resolved}
    assert by_pair[("off-1", "p-1")] == ("1234567893", "tier_1a_address_key")
    assert by_pair[("off-2", "p-1")] == ("1234567893", "tier_4_provider_id")
    assert by_pair[("off-3", "p-2")] == ("1003000126", "tier_2a_phone")


def test_provider_id_propagation_blocked_by_conflicting_zip_tier_npi():
    offices_by_id = {
        "off-1": {"Address1": "100 Main St", "City": "Jackson", "State": "MS", "Zip": "39216", "ContactPhone": ""},
        "off-2": {"Address1": "200 Oak Ave", "City": "Jackson", "State": "MS", "Zip": "39217", "ContactPhone": ""},
        "off-3": {"Address1": "300 Pine Rd", "City": "Jackson", "State": "MS", "Zip": "39218", "ContactPhone": ""},
    }
    keys_by_office = {
        "off-1": ("ak-1", "pk-1"),
        "off-2": ("ak-2", "pk-2"),
        "off-3": ("ak-3", "pk-3"),
    }
    ref_index = empty_reference_index()
    ref_index["cands_by_ak"]["ak-1"].append(_person("1234567893", "SMITH", "JANE", "", "F"))
    ref_index["cands_by_zip_last"][("39217", "SMITH")].append(_person("1003000126", "SMITH", "JANE", "", "F"))
    entries = (
        ("off-1", "p-1", "MS", {"ProviderLastName": "Smith", "ProviderFirstName": "Jane", "ProviderSex": ""}),
        ("off-2", "p-1", "MS", {"ProviderLastName": "Smith", "ProviderFirstName": "Jane", "ProviderSex": ""}),
        ("off-3", "p-1", "MS", {"ProviderLastName": "Smith", "ProviderFirstName": "Jane", "ProviderSex": ""}),
    )
    resolved = resolve_clinicians_from_reference_index(offices_by_id, entries, keys_by_office, ref_index)
    by_pair = {(oid, pid): (npi, tier) for oid, pid, npi, tier in resolved}
    assert by_pair[("off-1", "p-1")] == ("1234567893", "tier_1a_address_key")
    assert by_pair[("off-2", "p-1")] == ("1003000126", "tier_2b_zip5")
    assert by_pair[("off-3", "p-1")] == (None, "unmatched")


def test_cross_surname_veto_returns_ambiguous_cross_surname():
    offices_by_id = {
        "off-1": {"Address1": "100 Main St", "City": "Jackson", "State": "MS", "Zip": "39216", "ContactPhone": ""},
        "off-2": {"Address1": "200 Oak Ave", "City": "Jackson", "State": "MS", "Zip": "39216", "ContactPhone": ""},
    }
    keys_by_office = {
        "off-1": ("ak-1", "pk-1"),
        "off-2": ("ak-2", "pk-2"),
    }
    candidate_map = {**_person("1234567893", "SMITH", "JANE", "", "F"), "provider_other_last_name": "JONES"}
    ref_index = empty_reference_index()
    ref_index["cands_by_ak"]["ak-1"].append(candidate_map)
    ref_index["cands_by_ak"]["ak-2"].append(candidate_map)
    entries = (
        ("off-1", "p-1", "MS", {"ProviderLastName": "Smith", "ProviderFirstName": "Jane", "ProviderSex": ""}),
        ("off-2", "p-2", "MS", {"ProviderLastName": "Jones", "ProviderFirstName": "Jane", "ProviderSex": ""}),
    )
    resolved = resolve_clinicians_from_reference_index(offices_by_id, entries, keys_by_office, ref_index)
    by_pair = {(oid, pid): (npi, tier) for oid, pid, npi, tier in resolved}
    assert by_pair[("off-1", "p-1")] == (None, "ambiguous_cross_surname")
    assert by_pair[("off-2", "p-2")] == (None, "ambiguous_cross_surname")


@pytest.mark.asyncio
async def test_load_reference_index_from_db_fails_closed_when_tables_missing(monkeypatch):
    class _FakeDriver:
        def __init__(self, has_tables: bool):
            self._has_tables = has_tables

        async def fetchval(self, sql: str, *_args):
            if "entity_address_unified" in sql or "$2" in sql:
                return self._has_tables
            return False

        async def fetch(self, _sql: str, *_args):
            return []

    @asynccontextmanager
    async def _fake_tx(_db, **_kwargs):
        yield object()

    async def _noop_cancel():
        return None

    fake_dir = SimpleNamespace(db=object(), _schema=lambda: "public")
    offices_by_id = {"off-1": {"Address1": "100 Main St", "City": "Jackson", "State": "MS", "Zip": "39216"}}
    keys_by_office = {"off-1": ("00000000-0000-0000-0000-000000000001", "00000000-0000-0000-0000-000000000002")}
    entries = (("off-1", "p-1", "MS", {"ProviderLastName": "Smith", "ProviderFirstName": "Jane", "ProviderSex": ""}),)

    token = med_npi._FACTORY.set(object())
    try:
        monkeypatch.setattr(med_npi, "source_readonly_transaction", _fake_tx)

        async def _missing_driver(_session):
            return _FakeDriver(has_tables=False)

        monkeypatch.setattr(med_npi, "_copy_driver", _missing_driver)
        with pytest.raises(RuntimeError, match="medical_directory_npi_reference_tables_missing"):
            await load_reference_index_from_db(fake_dir, offices_by_id, entries, keys_by_office, _noop_cancel)

        async def _present_empty_driver(_session):
            return _FakeDriver(has_tables=True)

        monkeypatch.setattr(med_npi, "_copy_driver", _present_empty_driver)
        index = await load_reference_index_from_db(fake_dir, offices_by_id, entries, keys_by_office, _noop_cancel)
        assert index["cands_by_ak"] == {}
        assert index["cands_by_pk"] == {}
        assert index["cands_by_zip_last"] == {}
    finally:
        med_npi._FACTORY.reset(token)
