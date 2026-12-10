# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

import hashlib
import json

import pytest

from process.provider_roster_artifacts import prepare_roster_from_args


def _input(path):
    path.write_text(
        "network_id,provider_type,npi,site_id,first_name,last_name,address_line1,city,state,postal_code\n"
        "basic,practitioner,1234567893,office,Test,Provider,1 Test Ave,Test City,VA,23456\n",
        encoding="utf-8",
    )


def test_authorized_roster_preparation_creates_complete_artifact(tmp_path):
    source = tmp_path / "input.csv"
    _input(source)
    output = tmp_path / "prepared"
    prepare_roster_from_args(
        [
            "--snapshot-date",
            "2026-12-10",
            "--output",
            str(output),
            "authorized-csv",
            str(source),
            "--source-id",
            "imagine-health-roster-directory",
            "--network",
            "basic",
            "Test Basic",
        ]
    )
    manifest = json.loads((output / "manifest.json").read_bytes())
    assert manifest["provider_site_count"] == manifest["row_count"] == 1
    assert manifest["networks"] == {"basic": {"name": "Test Basic", "row_count": 1}}
    assert manifest["roster_sha256"] == hashlib.sha256((output / "roster.csv").read_bytes()).hexdigest()
    assert output.stat().st_mode & 0o777 == 0o700
    assert (output / "roster.csv").stat().st_mode & 0o777 == 0o600
    assert (output / "manifest.json").stat().st_mode & 0o777 == 0o600


def test_authorized_roster_preparation_leaves_no_candidate_on_scope_mismatch(tmp_path):
    source = tmp_path / "input.csv"
    _input(source)
    output = tmp_path / "prepared"
    with pytest.raises(ValueError, match="unknown_network"):
        prepare_roster_from_args(
            [
                "--snapshot-date",
                "2026-12-10",
                "--output",
                str(output),
                "authorized-csv",
                str(source),
                "--source-id",
                "three-rivers-preferred-roster-directory",
                "--network",
                "wrong",
                "Test Wrong",
            ]
        )
    assert set(tmp_path.iterdir()) == {source}
