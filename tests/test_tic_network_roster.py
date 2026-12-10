# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Read network membership from a synthetic in-network rate archive."""

import csv
import json
from zipfile import ZipFile

import pytest

from process import tic_network_roster
from process.provider_roster_artifacts import prepare_roster_from_args
from process.tic_network_roster import iter_tic_roster, read_rated_npis

_PRACTITIONER = {"provider_type": "practitioner", "first_name": "Ada", "last_name": "Example"}
_FACILITY = {"provider_type": "facility", "organization_name": "Example Clinic"}


def _group(*npis):
    return [{"npi": list(npis), "tin": {"type": "ein", "value": "00-0000000"}}]


def _archive(path, *, rated=(1, 2), files=(1, 3)):
    """Group 1 and 3 are files, group 2 is inline, and one rate carries its own group."""
    rate_file_by_field = {
        "provider_references": [
            {"provider_group_id": 1, "location": "provs/1.json"},
            {"provider_group_id": 2, "provider_groups": _group(1000000004)},
            {"provider_group_id": 3, "location": "provs/3.json"},
        ],
        "in_network": [
            {"negotiated_rates": [{"provider_references": list(rated), "negotiated_prices": []}]},
            {"negotiated_rates": [{"provider_groups": _group(1234567802), "negotiated_prices": []}]},
        ],
    }
    npis_by_file = {1: (1234567893, 1234567890), 3: (1999999984,)}
    with ZipFile(path, "w") as archive:
        archive.writestr("rates.json", json.dumps(rate_file_by_field))
        for number in files:
            archive.writestr(f"provs/{number}.json", json.dumps({"provider_groups": _group(*npis_by_file[number])}))
    return path


def test_only_rated_groups_with_valid_npis_are_members(tmp_path):
    npis, invalid_count = read_rated_npis(_archive(tmp_path / "rates.zip"))
    assert npis == {"1234567893", "1000000004", "1234567802"}
    assert invalid_count == 1


@pytest.mark.parametrize("change", [{"files": (3,)}, {"rated": (1, 2, 9)}])
def test_unresolved_rated_group_fails(tmp_path, change):
    with pytest.raises(ValueError, match="provider_reference_unavailable"):
        read_rated_npis(_archive(tmp_path / "rates.zip", **change))


def test_oversized_archive_fails_before_any_member_is_read(tmp_path, monkeypatch):
    path = _archive(tmp_path / "rates.zip")
    with ZipFile(path) as archive:
        unpacked_bytes = sum(member.file_size for member in archive.infolist())
    monkeypatch.setattr(tic_network_roster, "_MAX_UNPACKED_BYTES", unpacked_bytes)
    assert read_rated_npis(path)[1] == 1
    monkeypatch.setattr(tic_network_roster, "_MAX_UNPACKED_BYTES", unpacked_bytes - 1)
    monkeypatch.setattr(ZipFile, "read", lambda *_: pytest.fail("read a member of an oversized archive"))
    with pytest.raises(ValueError, match="rate_file_too_large"):
        read_rated_npis(path)


@pytest.mark.parametrize(
    ("identities", "reason"),
    [
        ({}, "scope_changed"),
        ({"1234567893": {"provider_type": "unknown"}}, "identity_invalid"),
        ({"1234567893": {**_PRACTITIONER, "organization_name": "Example"}}, "identity_invalid"),
    ],
)
def test_every_member_needs_a_reviewed_identity(identities, reason):
    with pytest.raises(ValueError, match=reason):
        list(iter_tic_roster({"1234567893"}, identities, network_id="basic"))


def test_rate_archive_becomes_a_siteless_roster_artifact(tmp_path, capsys):
    identities = tmp_path / "identities.json"
    identities.write_text(
        json.dumps({"1234567893": _PRACTITIONER, "1000000004": _FACILITY, "1234567802": None}), encoding="utf-8"
    )
    output = tmp_path / "prepared"
    arguments = [
        *("--snapshot-date", "2026-12-10", "--output", str(output), "tic-in-network"),
        *(str(_archive(tmp_path / "rates.zip")), str(identities)),
        *("--source-id", "imagine-health-roster-directory"),
    ]
    prepare_roster_from_args([*arguments, "--network", "basic", "Test Basic"])
    manifest = json.loads((output / "manifest.json").read_bytes())
    assert manifest["provider_site_count"] == 0
    assert manifest["networks"] == {"basic": {"name": "Test Basic", "row_count": 2}}
    with (output / "roster.csv").open(newline="", encoding="utf-8") as stream:
        rows = list(csv.DictReader(stream))
    assert [(row["npi"], row["site_id"], row["state"]) for row in rows] == [
        ("1000000004", "", ""),
        ("1234567893", "", ""),
    ]
    assert json.loads(capsys.readouterr().err) == {"excluded": {"invalid_npis": 1, "unregistered_npis": 1}}
    with pytest.raises(ValueError, match="network_scope_invalid"):
        prepare_roster_from_args([*arguments, "--network", "a", "A", "--network", "b", "B"])
