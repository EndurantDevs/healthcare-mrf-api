# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for Health Payment Systems (HPS) directory contract validation."""

from __future__ import annotations

import pytest

from process import hps_directory_contract as contract


def test_validated_url_accepts_official_host_and_rejects_untrusted():
    assert contract.validated_url(contract.NETWORKS_URL) == contract.NETWORKS_URL
    assert contract.validated_url(contract.FETCH_URL) == contract.FETCH_URL
    for bad in (
        "",
        "http://www.hps-findcare.com/pdx-api/networks",
        "https://evil.example/pdx-api/networks",
        "https://user:pass@www.hps-findcare.com/pdx-api/networks",
        "https://www.hps-findcare.com/pdx-api/networks#frag",
    ):
        with pytest.raises(contract.HpsDirectoryError, match="hps_directory_url_invalid"):
            contract.validated_url(bad)


def test_validate_networks_and_specialties_envelopes():
    payers = contract.validate_networks_payload(
        [
            {"networkName": "HPS PPO", "payerIds": [1]},
            {"networkName": "HPS Integrated with WPS", "payerIds": [1, 3]},
            {"networkName": "HPS Integrated with Trilogy", "payerIds": [1, 4]},
        ]
    )
    assert payers == (1, 3, 4)

    with pytest.raises(contract.HpsDirectoryError, match="hps_directory_networks_incomplete"):
        contract.validate_networks_payload([{"networkName": "HPS PPO", "payerIds": [1]}])

    specs = contract.validate_specialties_payload(
        [{"label": "Cardiology", "value": "Cardiology"}, {"label": "Cardiology", "value": "Cardiology"}, "Pediatrics"]
    )
    assert specs == ("Cardiology", "Pediatrics")


def test_networks_for_payer_ids_expands_integrated_networks():
    assert [n.org_id for n in contract.networks_for_payer_ids({1})] == [
        "hps-network-ppo",
        "hps-network-trilogy",
        "hps-network-wps",
    ]
    assert [n.org_id for n in contract.networks_for_payer_ids({3})] == ["hps-network-wps"]
    assert [n.org_id for n in contract.networks_for_payer_ids({4})] == ["hps-network-trilogy"]


def test_normalization_helpers_and_payload_builder():
    assert contract.normalize_postal_code("532021234") == "53202-1234"
    assert contract.normalize_postal_code("53202") == "53202"
    assert contract.format_phone("1-414-555-0199") == "(414) 555-0199"
    assert contract.normalize_state("wi") == "WI"
    assert contract.normalize_state("bad") == ""
    assert contract.parse_coordinate("43.0453411", min_val=-90.0, max_val=90.0) == 43.0453411
    assert contract.parse_coordinate("0.0", min_val=-90.0, max_val=90.0) is None
    assert contract.sanitize_website_url("example.org/clinic") == "https://example.org/clinic"
    assert contract.sanitize_website_url("not a url") == ""
    assert contract.sanitize_website_url("https://[example.org") == ""

    payload = contract.build_fetch_payload(payer_id=1, speciality="Family Medicine")
    assert payload["payerIds"] == [1]
    assert payload["speciality"] == "Family Medicine"
    assert payload["zipCode"] == contract.ANCHOR_ZIP
    assert payload["distance"] == contract.ANCHOR_DISTANCE_MILES
    with pytest.raises(contract.HpsDirectoryError, match="hps_directory_payer_invalid"):
        contract.build_fetch_payload(payer_id=99)
