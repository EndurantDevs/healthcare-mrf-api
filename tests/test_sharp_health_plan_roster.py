# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Sharp commercial directory preparation, including site and release boundaries."""

import csv
import hashlib
import json
from datetime import date

import pytest

from process import sharp_health_plan_roster as sharp
from process.provider_roster_artifacts import prepare_roster_from_args
from process.provider_roster_directory_integration import ROSTER_ADAPTERS

_DAY = date(2026, 10, 1)
_NAMES = ["Choice", "Performance", "Premier", "Value"]
_PERSON = "1111111112"
_FACILITY = "1222222220"
_OFFICE = f"1 Test Dr, Ste 2, Example\nCity, CA 90001\nClinic/Practice: Test\nPhone: 555\nNPI: {_PERSON}\n"
_ANOTHER = f"2 Example St, Test, CA 90002\nPhone: 555\nNPI: {_PERSON}\n"
_HOME = f"Agency-Patient Home\nVisit, Test, CA 90003\nPhone: 555\nNPI: {_PERSON}\n"
_VIRTUAL = "Example-Virtual, In Home and In Facility Care, Test, CA 90003\nClinic/Practice: A\nPhone: 555\n"
_PHARMACY = f"1 Example Pharmacy\n3 Test St, Test, CA 90004\nPhone: 555\nFax: 555\nNPI: {_FACILITY}\n"


def _extract(records, name="Choice", key="0310.0001"):
    return (
        f"{name} Network\n2026 Provider and\nPharmacy Directory\n(Network ID {key})\fPublished October 1, 2026\f"
        "Sharp Health Plan Introduction\nNPI: National Provider Identifier number.\n" + records
    )


@pytest.fixture
def reviewed(tmp_path):
    directories_by_id = {}
    for i, name in enumerate(_NAMES, 1):
        key = f"0310.000{i}"
        person = _OFFICE.replace("NPI:", "\fSharp Health Plan\nProvider Ethnicity: Test\nNPI:")
        records = person + _OFFICE + _HOME + _VIRTUAL + _PHARMACY
        if i == 1:
            records += _ANOTHER
        raw = _extract(records, name, key).encode()
        (tmp_path / f"{name.lower()}_provider_directory.txt").write_bytes(raw)
        directories_by_id[key] = {
            "sha256": hashlib.sha256(raw).hexdigest(),
            "listings": 5 if i == 1 else 4,
            "home_visits": 1,
            "virtual": 1,
            "memberships": 3 if i == 1 else 2,
        }
    identities_by_npi = {
        _PERSON: {"provider_type": "practitioner", "first_name": "Test", "last_name": "Doctor"},
        _FACILITY: {"provider_type": "facility", "organization_name": "Test Pharmacy"},
    }
    return {"directories": directories_by_id, "identities": identities_by_npi}


def _prepare(path, reviewed):
    review = path / "review.json"
    review.write_text(json.dumps(reviewed))
    prepare_roster_from_args(
        [
            "--snapshot-date",
            _DAY.isoformat(),
            "--output",
            str(path / "artifact"),
            "sharp-health-plan",
            str(path),
            "--review",
            str(review),
        ]
    )


def test_sharp_emits_exact_network_and_site_evidence(reviewed, tmp_path):
    _prepare(tmp_path, reviewed)
    output = tmp_path / "artifact"
    manifest = json.loads((output / "manifest.json").read_bytes())
    adapter = next(source for source in ROSTER_ADAPTERS if source.SOURCE_ID == manifest["source_id"])
    assert adapter.ORG_NAME == "Sharp Health Plan"
    assert adapter.CORROBORATION_ELIGIBLE
    assert manifest["networks"] == {
        f"0310.000{i}": {"name": f"Sharp Health Plan {name}", "row_count": 3 if i == 1 else 2}
        for i, name in enumerate(_NAMES, 1)
    }
    assert manifest["row_count"] == 9
    assert manifest["provider_site_count"] == 3
    with (output / "roster.csv").open(newline="") as stream:
        rows = list(csv.DictReader(stream))
    assert len(rows) == 9
    assert all(row["site_id"] for row in rows)
    shared_rows = [row for row in rows if row["postal_code"] == "90001"]
    assert len({row["site_id"] for row in shared_rows}) == 1
    assert {row["network_id"] for row in shared_rows} == manifest["networks"].keys()
    assert {(row["npi"], row["address_line1"], row["address_line2"], row["city"]) for row in shared_rows} == {
        (_PERSON, "1 Test Dr", "Ste 2", "Example City")
    }
    assert {row["network_id"] for row in rows if row["postal_code"] == "90002"} == {"0310.0001"}
    assert {row["address_line1"] for row in rows if row["npi"] == _FACILITY} == {"3 Test St"}


@pytest.mark.parametrize(
    ("text", "failure"),
    [
        ("", "scope_invalid"),
        (_extract(_OFFICE, name="Value"), "scope_invalid"),
        (_extract(_OFFICE, key="0310.0003"), "scope_invalid"),
        (_extract(_OFFICE).replace("October", "August"), "scope_invalid"),
        (_extract(_OFFICE.replace(_PERSON, "1111111111")), "invalid_listing"),
        (_extract(_OFFICE + "NPI: 1111111112"), "invalid_listing"),
        (_extract(_OFFICE.replace("NPI:", "\n" * 36 + "NPI:")), "invalid_listing"),
        (_extract(_OFFICE.replace("90001", "")), "address_ambiguous"),
        (_extract(_OFFICE.replace("1 Test Dr", "Unknown")), "street_missing"),
        (_extract(_OFFICE.split("NPI:")[0] + _PHARMACY), "missing_npi"),
        (_extract(_HOME + _PHARMACY), "incomplete"),
        (_extract(_OFFICE + _PHARMACY.split("NPI:")[0]), "incomplete"),
    ],
)
def test_sharp_rejects_misbound_or_incomplete_listings(text, failure):
    with pytest.raises(ValueError, match=failure):
        sharp._listing_sites(text, "0310.0001", _DAY)


@pytest.mark.parametrize("change", ["totals", "digest", "scope", "unregistered", "missing", "oversize", "bool"])
def test_sharp_fails_closed_before_creating_release(reviewed, tmp_path, change, monkeypatch):
    item = reviewed["directories"]["0310.0004"]
    match change:
        case "totals":
            item["listings"] += 1
        case "digest":
            item["sha256"] = "0" * 64
        case "scope":
            reviewed["directories"].pop("0310.0003")
        case "unregistered":
            reviewed["identities"][_PERSON] = None
        case "missing":
            reviewed["identities"].pop(_PERSON)
        case "oversize":
            monkeypatch.setattr(sharp, "_MAX_TEXT_BYTES", 8)
        case "bool":
            item["home_visits"] = True
    with pytest.raises(ValueError, match="sharp_directory_|tic_roster_identity_scope_changed"):
        _prepare(tmp_path, reviewed)
    assert not (tmp_path / "artifact").exists()
