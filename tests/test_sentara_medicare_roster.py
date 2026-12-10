# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

import io
import json
from collections import Counter

import pytest

from process.sentara_medicare_roster import iter_memberships, iter_reconciled_memberships

PLAN_ID = "H0001-001-000"
SITE_A = {"address": "123 Test St", "city": "Test City", "state": "VA", "zip": "12345"}
SITE_B = {**SITE_A, "address_2": "Suite 2"}
SITE_C = {**SITE_A, "address": "456 Example Ave"}


def plan(sites, *, plan_id=PLAN_ID, year="2027"):
    return {"maPlanId": plan_id, "year": [year], "addresses": sites}


def memberships(rows, *, year=2027):
    source = io.BytesIO(json.dumps(rows).encode())
    return list(iter_memberships(source, plan_id=PLAN_ID, plan_year=year))


def test_imports_only_sites_explicitly_listed_for_the_exact_plan_and_year():
    practitioner_by_field = {
        "type": "INDIVIDUAL",
        "npi": "1234567893",
        "name": {"first": "Sample", "last": "Clinician"},
        "addresses": [SITE_C],
        "plans": [
            plan([SITE_A, SITE_B]),
            plan([{**SITE_A, "address": "123 TEST ST", "phone": "5555555555"}]),
            plan([SITE_C], plan_id="H0001-001-001"),
            plan([SITE_C], year="2026"),
        ],
    }
    facility_by_field = {
        "type": "FACILITY",
        "npi": "1234567893",
        "facilityName": "Example Clinic",
        "plans": [plan([{**SITE_A, "state": "Virginia"}], year=2027)],
    }

    first, suite, clinic = memberships([practitioner_by_field, facility_by_field])

    assert first == {
        "network_id": PLAN_ID,
        "effective_start": "2027-01-01",
        "effective_end": "2027-12-31",
        "site_id": clinic["site_id"],
        "npi": "1234567893",
        "provider_type": "practitioner",
        "first_name": "Sample",
        "last_name": "Clinician",
        "address_line1": "123 TEST ST",
        "address_line2": "",
        "city": "TEST CITY",
        "state": "VA",
        "postal_code": "12345",
    }
    assert suite["site_id"] != first["site_id"]
    assert suite["address_line2"] == "SUITE 2"
    assert clinic["provider_type"] == "facility"
    assert clinic["organization_name"] == "Example Clinic"


@pytest.mark.parametrize(
    ("plans", "error"),
    [
        ([plan([SITE_A], plan_id="H0002-001-000")], "contract_mismatch"),
        ([plan([SITE_A], year="2026")], "empty_plan_scope"),
        ([plan([{"city": "Test City"}])], "invalid_address"),
        ([plan([])], "invalid_addresses"),
    ],
)
def test_rejects_an_unusable_plan_snapshot(plans, error):
    with pytest.raises(ValueError, match=error):
        memberships([{"type": "FACILITY", "npi": "1234567893", "facilityName": "Example Clinic", "plans": plans}])


def test_checks_the_end_of_the_source_before_accepting_a_snapshot():
    provider_by_field = {
        "type": "FACILITY",
        "npi": "1234567893",
        "facilityName": "Example Clinic",
        "plans": [plan([SITE_A])],
    }
    stream = io.BytesIO(b"[" + json.dumps(provider_by_field).encode())

    with pytest.raises(ValueError, match="invalid_json"):
        list(iter_memberships(stream, plan_id=PLAN_ID, plan_year=2027))


def test_audits_unidentifiable_provider_only_when_rejections_are_collected():
    facility_by_field = {
        "type": "FACILITY",
        "npi": "1234567893",
        "facilityName": "Example Clinic",
        "plans": [plan([SITE_A])],
    }
    rows = json.dumps([{**facility_by_field, "npi": "0000000000"}, facility_by_field]).encode()
    rejected = Counter()

    with pytest.raises(ValueError, match="invalid_npi"):
        list(iter_memberships(io.BytesIO(rows), plan_id=PLAN_ID, plan_year=2027))

    membership_rows = list(iter_memberships(io.BytesIO(rows), plan_id=PLAN_ID, plan_year=2027, rejected=rejected))
    assert len(membership_rows) == 1
    assert rejected == {"invalid_npi": 1}


def test_rejects_an_object_envelope_even_when_it_has_an_item_key():
    provider_by_field = {
        "type": "FACILITY",
        "npi": "1234567893",
        "facilityName": "Example Clinic",
        "plans": [plan([SITE_A])],
    }
    stream = io.BytesIO(json.dumps({"item": provider_by_field}).encode())

    with pytest.raises(ValueError, match="invalid_json"):
        list(iter_memberships(stream, plan_id=PLAN_ID, plan_year=2027))


def test_audits_an_unsupported_address_without_losing_other_plan_sites():
    facility_by_field = {
        "type": "FACILITY",
        "npi": "1234567893",
        "facilityName": "Example Clinic",
        "plans": [plan([{**SITE_A, "state": "Northwest Territories"}, SITE_A])],
    }
    rejected = Counter()
    rows = json.dumps([facility_by_field]).encode()

    with pytest.raises(ValueError, match="unsupported_state"):
        list(iter_memberships(io.BytesIO(rows), plan_id=PLAN_ID, plan_year=2027))

    membership_rows = list(iter_memberships(io.BytesIO(rows), plan_id=PLAN_ID, plan_year=2027, rejected=rejected))
    assert len(membership_rows) == 1
    assert membership_rows[0]["state"] == "VA"
    assert rejected == {"unsupported_state": 1}


def test_reconciliation_preserves_exact_sites_under_a_reviewed_identity(tmp_path):
    facility_by_field = {
        "type": "FACILITY",
        "npi": "1234567893",
        "facilityName": "Source Clinic",
        "plans": [plan([SITE_A, SITE_A, SITE_B])],
    }
    practitioner_by_field = {
        "type": "INDIVIDUAL",
        "npi": "1234567893",
        "name": {"first": "Sample", "last": "Clinician"},
        "plans": [plan([SITE_C])],
    }
    source_provider_records = [
        facility_by_field,
        practitioner_by_field,
        {**facility_by_field, "facilityName": "Other Label", "plans": [plan([SITE_A])]},
    ]
    membership_rows = iter_reconciled_memberships(
        io.BytesIO(json.dumps(source_provider_records).encode()),
        plan_id=PLAN_ID,
        plan_year=2027,
        reviewed_identities={"1234567893": {"provider_type": "facility", "organization_name": "Registered Clinic"}},
        expected_rejections={"entity_type_conflict": 1, "duplicate_membership": 2},
        scratch_dir=tmp_path,
    )

    reconciled_memberships = list(membership_rows)
    assert len(reconciled_memberships) == 2
    assert {provider_by_field["organization_name"] for provider_by_field in reconciled_memberships} == {
        "Registered Clinic"
    }
    assert {provider_by_field["address_line2"] for provider_by_field in reconciled_memberships} == {"", "SUITE 2"}
    assert {provider_by_field["address_line1"] for provider_by_field in reconciled_memberships} == {"123 TEST ST"}


def test_reconciliation_checks_counts_before_yielding(tmp_path):
    provider_by_field = {
        "type": "FACILITY",
        "npi": "1234567893",
        "facilityName": "Example Clinic",
        "plans": [plan([SITE_A])],
    }
    rows = iter_reconciled_memberships(
        io.BytesIO(json.dumps([provider_by_field, provider_by_field]).encode()),
        plan_id=PLAN_ID,
        plan_year=2027,
        reviewed_identities={},
        expected_rejections={},
        scratch_dir=tmp_path,
    )

    with pytest.raises(ValueError, match="rejection_count_mismatch"):
        next(rows)


def test_reconciliation_does_not_hide_unreviewed_conflicting_duplicates(tmp_path):
    provider_by_field = {
        "type": "FACILITY",
        "npi": "1234567893",
        "facilityName": "Example Clinic",
        "plans": [plan([SITE_A])],
    }
    rows = iter_reconciled_memberships(
        io.BytesIO(
            json.dumps([provider_by_field, {**provider_by_field, "facilityName": "Conflicting Clinic"}]).encode()
        ),
        plan_id=PLAN_ID,
        plan_year=2027,
        reviewed_identities={},
        expected_rejections={"duplicate_membership": 1},
        scratch_dir=tmp_path,
    )

    with pytest.raises(ValueError, match="conflicting_duplicate"):
        next(rows)
