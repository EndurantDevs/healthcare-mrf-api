# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Exercise deterministic vision clinician NPI resolution tiers, ambiguity guards, and DB loading."""

from contextlib import asynccontextmanager
from types import SimpleNamespace

import pytest

from process import superior_vision_directory_npi_resolution as npi_res
from process.superior_vision_directory_npi_resolution import (
    empty_reference_index,
    load_reference_index_from_db,
    prepare_superior_clinician_name,
    resolve_clinicians_from_reference_index,
)


def _office(office_id, *, state="NY", zip_code="100011111", phone="2125550199"):
    return {
        "OfficeId": office_id,
        "Address1": "100 Main St",
        "Address2": "",
        "City": "NEW YORK",
        "State": state,
        "Zip": zip_code,
        "ContactPhone": phone,
    }


def _clinician(provider_id, first, last, *, sex="F"):
    return {
        "ProviderId": provider_id,
        "ProviderFirstName": first,
        "ProviderLastName": last,
        "ProviderType": "OD",
        "ProviderSex": sex,
    }


def _npi_cand(npi, last, first, *, middle="", sex="F", zips=(), phones=()):
    return {
        "npi": npi,
        "provider_last_name": last,
        "provider_first_name": first,
        "provider_middle_name": middle,
        "provider_other_last_name": None,
        "provider_other_first_name": None,
        "provider_other_middle_name": None,
        "provider_sex_code": sex,
        "zips": list(zips),
        "phones": list(phones),
    }


def test_prepare_superior_clinician_name_strips_vision_credentials():
    parsed = prepare_superior_clinician_name(_clinician("1", "Jane M., O.D.", "Smith, FAAO"))
    assert parsed.surname == "SMITH"
    assert parsed.given_tokens == ["JANE", "M"]


def test_tier1_address_alias_premise_and_supplemental_resolution():
    offices_by_id = {"10": _office("10"), "20": _office("20"), "30": _office("30")}
    keys_by_office = {"10": ("ak-10", "pk-10"), "20": ("ak-20", "pk-20"), "30": ("ak-30", "pk-30")}
    ref = empty_reference_index()
    ref["alias_by_ak"]["ak-10"] = "ak-alias"
    ref["cands_by_ak"]["ak-alias"].append(_npi_cand("1234567893", "MILLER", "ALICE", sex="F"))
    ref["cands_by_pk"]["pk-20"].append(_npi_cand("1245319599", "CLARK", "ROBERT", sex="M"))
    ref["supp_by_ak"]["ak-30"].append(_npi_cand("1114982071", "YOUNG", "ELENA", sex="F"))

    entries = [
        ("10", "101", "NY", _clinician("101", "Alice", "Miller", sex="F")),
        ("20", "102", "NY", _clinician("102", "Robert", "Clark", sex="M")),
        ("30", "103", "NY", _clinician("103", "Elena", "Young", sex="F")),
    ]
    resolved = resolve_clinicians_from_reference_index(offices_by_id, entries, keys_by_office, ref)
    assert resolved == [
        ("10", "101", "1234567893", "tier_1a_address_key"),
        ("20", "102", "1245319599", "tier_1b_premise_key"),
        ("30", "103", "1114982071", "tier_1a_supplemental_office"),
    ]


def test_state_tiers_phone_zip_unique_and_ambiguity_guards():
    offices_by_id = {
        "10": _office("10", zip_code="10001", phone="2125550111"),
        "20": _office("20", zip_code="10002", phone="8005550199"),
        "30": _office("30", zip_code="10003", phone=""),
        "40": _office("40", zip_code="10004", phone=""),
    }
    keys_by_office = {oid: (f"ak-{oid}", f"pk-{oid}") for oid in offices_by_id}
    ref = empty_reference_index()
    ref["cands_by_state_last"]["NY", "ADAMS"].extend(
        [
            _npi_cand("1234567893", "ADAMS", "SAM", sex="M", zips=["10001"], phones=["2125550111"]),
            _npi_cand("1245319599", "ADAMS", "SAM", sex="M", zips=["10002"], phones=["2125550222"]),
        ]
    )
    ref["cands_by_state_last"]["NY", "BAKER"].append(_npi_cand("1114982071", "BAKER", "NORA", sex="F"))
    ref["cands_by_state_last"]["NY", "EVANS"].extend(
        [
            _npi_cand("1679576722", "EVANS", "ALEX", sex="M"),
            _npi_cand("1588667638", "EVANS", "ALEX", sex="M"),
        ]
    )

    entries = [
        ("10", "201", "NY", _clinician("201", "Sam", "Adams", sex="M")),
        ("20", "202", "NY", _clinician("202", "Sam", "Adams", sex="M")),
        ("30", "203", "NY", _clinician("203", "Nora", "Baker", sex="F")),
        ("40", "204", "NY", _clinician("204", "Alex", "Evans", sex="M")),
    ]
    resolved = resolve_clinicians_from_reference_index(offices_by_id, entries, keys_by_office, ref)
    assert resolved == [
        ("10", "201", "1234567893", "tier_2a_phone"),
        ("20", "202", "1245319599", "tier_2b_zip5"),
        ("30", "203", "1114982071", "tier_3_state_unique"),
        ("40", "204", None, "ambiguous"),
    ]


def test_provider_id_propagation_and_cross_surname_veto():
    offices_by_id = {"10": _office("10"), "11": _office("11"), "12": _office("12")}
    keys_by_office = {"10": ("ak-10", "pk-10"), "11": ("ak-11", "pk-11"), "12": ("ak-12", "pk-12")}
    ref = empty_reference_index()
    ref["cands_by_ak"]["ak-10"].append(_npi_cand("1234567893", "LEE", "DAVID", sex="M"))
    ref["cands_by_ak"]["ak-12"].append(_npi_cand("1245319599", "PARKER", "JORDAN", sex="F"))

    entries = [
        ("10", "777", "NY", _clinician("777", "David", "Lee", sex="M")),
        ("11", "777", "NY", _clinician("777", "David", "Lee", sex="M")),
        ("12", "888", "NY", _clinician("888", "Jordan", "Parker", sex="F")),
    ]
    resolved = resolve_clinicians_from_reference_index(offices_by_id, entries, keys_by_office, ref)
    assert resolved == [
        ("10", "777", "1234567893", "tier_1a_address_key"),
        ("11", "777", "1234567893", "tier_4_provider_id"),
        ("12", "888", "1245319599", "tier_1a_address_key"),
    ]

    # Conflicting surnames resolving to the same NPI are vetoed
    ref_conflict = empty_reference_index()
    shared = _npi_cand("1234567893", "ALPHA", "CHRIS", sex="M")
    shared["provider_other_last_name"] = "OMEGA"
    ref_conflict["cands_by_ak"]["ak-10"].append(shared)
    ref_conflict["cands_by_ak"]["ak-11"].append(shared)
    conflict_entries = [
        ("10", "901", "NY", _clinician("901", "Chris", "Alpha", sex="M")),
        ("11", "902", "NY", _clinician("902", "Chris", "Omega", sex="M")),
    ]
    conflict_res = resolve_clinicians_from_reference_index(
        offices_by_id, conflict_entries, keys_by_office, ref_conflict
    )
    assert conflict_res == [
        ("10", "901", None, "ambiguous_cross_surname"),
        ("11", "902", None, "ambiguous_cross_surname"),
    ]


@pytest.mark.asyncio
async def test_load_reference_index_queries_vision_npi_in_readonly_batches(monkeypatch):
    queries = []

    class FakeDriver:
        has_table = True

        async def fetchval(self, sql, *args):
            queries.append((sql, args))
            return self.has_table

        async def fetch(self, sql, *args):
            queries.append((sql, args))
            if "152W%" in sql:
                return [_npi_cand("1234567893", "STONE", "CLARA", sex="F")]
            if "address_alias_v1" in sql:
                return []
            if "address_key" in sql:
                return [{"k": "ak-10", "npi": "1234567893"}]
            return []

    @asynccontextmanager
    async def fake_readonly(_db, **_kw):
        yield object()

    async def fake_driver(_session):
        return FakeDriver()

    async def noop_cancel():
        return None

    monkeypatch.setattr(npi_res, "_FACTORY", SimpleNamespace(get=lambda: object()))
    monkeypatch.setattr(npi_res, "source_readonly_transaction", fake_readonly)
    monkeypatch.setattr(npi_res, "_copy_driver", fake_driver)

    directory = SimpleNamespace(db=object(), _schema=lambda: "mrf")
    offices_by_id = {"10": _office("10")}
    entries = [("10", "101", "NY", _clinician("101", "Clara", "Stone", sex="F"))]
    keys_by_office = {"10": ("ak-10", "pk-10")}
    index = await load_reference_index_from_db(directory, offices_by_id, entries, keys_by_office, noop_cancel)
    assert any("152W%" in sql and "207W%" in sql and "156F%" in sql for sql, _args in queries)
    resolved = resolve_clinicians_from_reference_index(offices_by_id, entries, keys_by_office, index)
    assert resolved == [("10", "101", "1234567893", "tier_1a_address_key")]
