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


def test_alliance_preparation_reads_the_publisher_encoding(tmp_path):
    demographics = tmp_path / "demographics.csv"
    demographics.write_bytes(
        b"PROVNUM,GROUPNAME,GRP_NPI,GRP_EFF,GRP_TERM,ADDRNUM,CLINICNAME,ADDR1,ADDR2,CITY,STATE,ZIP,"
        b"PHYSNUM,DOC_LNAME,DOC_FNAME,DOC_NPI,DOC_EFF,DOC_TERM,NOPUBLISH\n"
        b"101,Children\x92s Example Group,1234567893,01/01/2025,,30003,,1 Test Ave,,Test City,WI,53700,0,,,,,,F\n"
    )
    approvals = tmp_path / "approvals.csv"
    approvals.write_text("PROVNUM,ADDRNUM,PHYSNUM,NETWORK_CODE\n101,30003,0,AllianceComprehensive\n")
    output = tmp_path / "prepared"
    prepare_roster_from_args(
        ["--snapshot-date", "2026-12-06", "--output", str(output), "alliance", str(demographics), str(approvals)]
        + ["--network", "AllianceComprehensive", "Example Network"]
    )
    assert json.loads((output / "manifest.json").read_bytes())["source_id"] == "wps-alliance-roster-directory"
    assert "Children\u2019s Example Group" in (output / "roster.csv").read_text(encoding="utf-8")
