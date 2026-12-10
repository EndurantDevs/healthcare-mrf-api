# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Read network membership from a synthetic in-network rate archive."""

import csv
import gzip
import json
from zipfile import ZipFile

import pytest

from process.provider_roster_artifacts import prepare_roster_from_args
from process.tic_network_roster import iter_tic_roster, print_rated_npis, read_rated_npis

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
    npis, count_by_exclusion = read_rated_npis(_archive(tmp_path / "rates.zip"))
    assert npis == {"1234567893", "1000000004", "1234567802"}
    assert count_by_exclusion == {"invalid_npis": 1, "excluded_network_npis": 0, "undefined_groups": 0}


@pytest.mark.parametrize("change", [{"files": (3,)}, {"rated": (1, 2, 9)}])
def test_unresolved_rated_group_fails(tmp_path, change):
    with pytest.raises(ValueError, match="provider_reference_unavailable"):
        read_rated_npis(_archive(tmp_path / "rates.zip", **change))


@pytest.mark.parametrize("is_rate_first", [True, False])
def test_gzip_file_with_labelled_and_undefined_groups(tmp_path, capsys, is_rate_first):
    """Group 1 has no network, group 2 has one, group 3 has no rate, and group 4 has no definition."""
    references = [
        {"provider_group_id": 1, "network_name": ["None"], "provider_groups": _group(1234567893, 1000000004)},
        {"provider_group_id": 2, "network_name": ["None", "Basic"], "provider_groups": _group("1000000004")},
        {"provider_group_id": 3, "network_name": ["Basic"], "provider_groups": _group(1234567802)},
    ]
    rates = [{"negotiated_rates": [{"provider_references": [1, 2, 4], "negotiated_prices": [{"rate": 1.5}]}]}]
    sections = [("in_network", rates), ("provider_references", references)]
    path = tmp_path / "rates.json.gz"
    path.write_bytes(gzip.compress(json.dumps(dict(sections if is_rate_first else sections[::-1])).encode()))
    print_rated_npis([str(path), "--exclude-network-name", "None", "--undefined-groups", "1"])
    printed = capsys.readouterr()
    assert printed.out.split() == ["1000000004"]
    assert json.loads(printed.err) == {
        "excluded": {"invalid_npis": 0, "excluded_network_npis": 1, "undefined_groups": 1}
    }
    for undefined_groups in (0, 2):
        with pytest.raises(ValueError, match="provider_reference_unavailable"):
            read_rated_npis(path, undefined_groups=undefined_groups)


def test_remote_group_files_and_extra_rate_files_fail(tmp_path):
    rate_file_by_field = {
        "provider_references": [{"provider_group_id": 1, "location": "https://example.test/1.json"}],
        "in_network": [{"negotiated_rates": [{"provider_references": [1]}]}],
    }
    path = tmp_path / "rates.json.gz"
    path.write_bytes(gzip.compress(json.dumps(rate_file_by_field).encode()))
    with pytest.raises(ValueError, match="provider_reference_unavailable"):
        read_rated_npis(path)
    archive_path = _archive(tmp_path / "rates.zip")
    with ZipFile(archive_path, "a") as archive:
        archive.writestr("other.json", "{}")
    with pytest.raises(ValueError, match="rate_file_ambiguous"):
        read_rated_npis(archive_path)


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
        list(iter_tic_roster({"basic": {"1234567893"}}, identities))


def test_member_lists_become_a_siteless_roster_artifact(tmp_path, capsys):
    """Two rate files form the combined network, and one of them is a network of its own."""
    (tmp_path / "one").write_text("1234567893\n1234567802\n", encoding="ascii")
    (tmp_path / "two").write_text("1000000004\n1234567893\n", encoding="ascii")
    identities = tmp_path / "identities.json"
    identities.write_text(
        json.dumps({"1234567893": _PRACTITIONER, "1000000004": _FACILITY, "1234567802": None}), encoding="utf-8"
    )
    output = tmp_path / "prepared"
    arguments = [
        *("--snapshot-date", "2026-12-10", "--output", str(output), "tic-in-network", str(identities)),
        *("--source-id", "imagine-health-roster-directory"),
        *("--network", "single", "Test Single", "--network", "combined", "Test Combined"),
        *("--members", "single", str(tmp_path / "one"), "--members", "combined", str(tmp_path / "one")),
    ]
    prepare_roster_from_args([*arguments, "--members", "combined", str(tmp_path / "two")])
    manifest = json.loads((output / "manifest.json").read_bytes())
    assert manifest["provider_site_count"] == 0
    assert manifest["networks"] == {
        "single": {"name": "Test Single", "row_count": 1},
        "combined": {"name": "Test Combined", "row_count": 2},
    }
    with (output / "roster.csv").open(newline="", encoding="utf-8") as stream:
        memberships = list(csv.DictReader(stream))
    assert [(member["network_id"], member["npi"], member["site_id"], member["state"]) for member in memberships] == [
        ("single", "1234567893", "", ""),
        ("combined", "1000000004", "", ""),
        ("combined", "1234567893", "", ""),
    ]
    assert json.loads(capsys.readouterr().err) == {"excluded": {"unregistered_npis": 1}}
    with pytest.raises(ValueError, match="network_scope_invalid"):
        prepare_roster_from_args([*arguments, "--members", "other", str(tmp_path / "two")])
