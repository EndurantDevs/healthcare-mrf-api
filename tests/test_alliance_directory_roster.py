# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

import csv
import io
from datetime import date

import pytest

from process.alliance_directory_roster import AllianceRosterError, iter_alliance_roster

_AS_OF = date(2026, 12, 6)
_APPROVALS_HEADER = "PROVNUM,ADDRNUM,PHYSNUM,NETWORK_CODE\n"
_BASE_ROW = {
    "PROVNUM": "00101",
    "GROUPNAME": "Example Medical Group",
    "ID1": "not-for-projection",
    "GRP_NPI": "",
    "GRP_EFF": "01/01/2025",
    "GRP_TERM": "  /  /    ",
    "ADDRNUM": "30003",
    "CLINICNAME": "Example Clinic",
    "ADDR1": "100 Example Street",
    "ADDR2": "Suite 400",
    "CITY": "Sample Town",
    "STATE": "WI",
    "ZIP": "53700",
    "PHYSNUM": "8007",
    "DOC_LNAME": "Example",
    "DOC_FNAME": "Alex",
    "DOC_NPI": "1234567893",
    "DOC_EFF": "02/01/2025",
    "DOC_TERM": "  /  /    ",
    "NOPUBLISH": "F",
    "TERMREASON": "not-for-projection",
}


def _read_roster(approvals, *overrides):
    demographics = io.StringIO(newline="")
    writer = csv.DictWriter(demographics, _BASE_ROW.keys())
    demographics.write("\ufeff")
    writer.writeheader()
    writer.writerows({**_BASE_ROW, **override} for override in overrides)
    demographics.seek(0)
    return list(iter_alliance_roster(demographics, io.StringIO(_APPROVALS_HEADER + approvals), as_of=_AS_OF))


def test_alliance_preserves_exact_site_and_membership():
    memberships = _read_roster(
        "101,30003,8007,AlliancePremierNetworkRuby\n"
        "101,30003,8007,AllianceComprehensive\n"
        "101,30004,8007,AlliancePremierNetworkEmerald\n"
        "101,30005,0,AllianceComprehensive\n",
        {},
        {},
        {"ADDRNUM": "30004", "ADDR1": "200 Example Street", "ADDR2": ""},
        {"ADDRNUM": "30005", "PHYSNUM": "0", "DOC_EFF": "", "DOC_NPI": "", "GRP_NPI": "1234567893"},
    )
    assert [(entry["network_id"], entry["site_id"]) for entry in memberships] == [
        ("AllianceComprehensive", "101-30003"),
        ("AlliancePremierNetworkRuby", "101-30003"),
        ("AlliancePremierNetworkEmerald", "101-30004"),
        ("AllianceComprehensive", "101-30005"),
    ]
    assert memberships[0] == {
        "network_id": "AllianceComprehensive",
        "site_id": "101-30003",
        "provider_type": "practitioner",
        "npi": "1234567893",
        "first_name": "Alex",
        "last_name": "Example",
        "address_line1": "100 Example Street",
        "address_line2": "Suite 400",
        "city": "Sample Town",
        "state": "WI",
        "postal_code": "53700",
    }
    assert "address_line2" not in memberships[2]
    assert memberships[3]["provider_type"] == "facility"
    assert memberships[3]["organization_name"] == "Example Medical Group"


def test_alliance_filters_suppressed_terminated_and_excluded_entries():
    memberships = _read_roster(
        "101,30003,8007,AllianceComprehensive\n"
        "101,30003,8008,AllianceComprehensive\n"
        "101,30003,8009,AllianceComprehensive\n"
        "101,30003,8011,\n"
        "101,30003,8012,AllianceComprehensive\n",
        {"NOPUBLISH": "T"},
        {"PHYSNUM": "8008", "DOC_TERM": "12/06/2026"},
        {"PHYSNUM": "8009", "GRP_EFF": "01/01/2027"},
        {"PHYSNUM": "8011", "DOC_NPI": ""},
        {"PHYSNUM": "8012", "DOC_EFF": "12/01/2026", "DOC_TERM": "11/30/2026"},
    )
    assert memberships == []


def test_alliance_hides_a_practitioner_only_at_unpublished_sites():
    memberships = _read_roster(
        "101,30003,8007,AllianceComprehensive\n101,30005,8007,\n",
        {},
        {"ADDRNUM": "30004", "NOPUBLISH": "T"},
        {"ADDRNUM": "30005"},
        {"ADDRNUM": "30005", "NOPUBLISH": "T"},
    )
    assert [entry["site_id"] for entry in memberships] == ["101-30003"]


@pytest.mark.parametrize(
    ("approval_lines", "overrides", "message"),
    [
        ("101,30004,8007,AllianceComprehensive\n", ({},), "no approved scope"),
        (
            "101,30003,8007,AllianceComprehensive\n101,30003,8008,AllianceComprehensive\n",
            ({},),
            "missing from demographics",
        ),
        ("101,30003,8007,\n101,30003,8007,AllianceComprehensive\n", ({},), "both includes and excludes"),
        ("101,30003,8007,AllianceUnknown\n", ({},), "unknown network code"),
        ("101,30003,8007,AllianceComprehensive\n", ({"DOC_NPI": ""},), "valid NPI"),
        ("101,30003,8007,AllianceComprehensive\n", ({"NOPUBLISH": "?"},), "invalid NOPUBLISH"),
        (
            "101,30003,8007,AllianceComprehensive\n",
            ({}, {"NOPUBLISH": "T"}),
            "conflicting NOPUBLISH",
        ),
        (
            "101,30003,8007,AllianceComprehensive\n",
            ({}, {"ADDR1": "200 Example Street"}),
            "conflicts with an earlier entry",
        ),
    ],
)
def test_alliance_rejects_untrusted_scope_or_roster(approval_lines, overrides, message):
    with pytest.raises(AllianceRosterError, match=message):
        _read_roster(approval_lines, *overrides)
