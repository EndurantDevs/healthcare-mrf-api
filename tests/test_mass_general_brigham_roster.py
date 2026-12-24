# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Verify the four direct medical files and their shared product labels."""

import csv
import gzip
import json
import re
from unittest.mock import AsyncMock

import pytest

from process.tic_roster_refresh import (
    TIC_ROSTER_RECIPES_BY_SOURCE_ID,
    select_rate_files_for_recipe,
    stage_tic_roster_release,
)

_RECIPE = TIC_ROSTER_RECIPES_BY_SOURCE_ID["mass-general-brigham-roster-directory"]
_LABELS = {
    "COMMERCIAL_HMO": "Complete HMO, Choice Easy Tier HMO, 2026 Choice Easy Tier HMO",
    "COMMERCIAL_PPO": "Complete PPO Plus, Choice Easy Tier PPO Plus, 2026 Choice Easy Tier PPO Plus",
    "ALLIES_HMO": "Allies HMO, Allies Choice HMO",
    "VALUE_HMO": "Value HMO",
}


def _rate_file(path, label, npi):
    refs = [
        {"provider_group_id": key, "network_name": [name], "provider_groups": [{"npi": [member]}]}
        for key, name, member in ((1, label, npi), (2, label + " Extra", 1000000046), (3, label, 1234567893))
    ]
    rates = [
        {
            "provider_references": [1, 2],
            "negotiated_prices": [{"negotiated_rate": 10, "expiration_date": "9999-12-31"}],
        },
        {"provider_references": [3], "negotiated_prices": [{"negotiated_rate": 10, "expiration_date": "2025-01-01"}]},
    ]
    payload = {
        "last_updated_on": "2025-02-01",
        "provider_references": refs,
        "in_network": [{"negotiated_rates": rates}],
    }
    path.write_bytes(gzip.compress(json.dumps(payload).encode()))


@pytest.mark.asyncio
async def test_mgb_keeps_product_pairs_together_without_office_or_tier_inference(tmp_path):
    paths = [tmp_path / f"INN_{key}_2025-02-01.json.gz" for key in _LABELS]
    npis = (1000000004, 1000000012, 1000000020, 1000000038)
    for path, label, npi in zip(paths, _LABELS.values(), npis, strict=True):
        _rate_file(path, label, npi)
    connection = AsyncMock()
    connection.fetch.return_value = [
        {"npi": str(npi), "entity_type_code": 2, "provider_organization_name": "Example Clinic"} for npi in npis
    ]
    roster_dir = tmp_path / "output"
    release = await stage_tic_roster_release(
        _RECIPE, paths, snapshot_date="2025-02-01", connection=connection, target_dir=roster_dir
    )
    assert release.published
    assert release.manifest["provider_site_count"] == 0
    assert {key: network["name"] for key, network in release.manifest["networks"].items()} == {
        "mgb-commercial-hmo": "Mass General Brigham Complete HMO / Choice Easy Tier HMO",
        "mgb-commercial-ppo": "Mass General Brigham Complete PPO Plus / Choice Easy Tier PPO Plus",
        "mgb-allies-hmo": "Mass General Brigham Allies HMO / Allies Choice HMO",
        "mgb-value-hmo": "Mass General Brigham Value HMO",
    }
    assert release.extraction_metrics["total_rated_npis"] == 4
    with (roster_dir / "roster.csv").open(newline="", encoding="utf-8") as file:
        assert {(membership["network_id"], membership["npi"]) for membership in csv.DictReader(file)} == {
            ("mgb-commercial-hmo", "1000000004"),
            ("mgb-commercial-ppo", "1000000012"),
            ("mgb-allies-hmo", "1000000020"),
            ("mgb-value-hmo", "1000000038"),
        }

    _rate_file(paths[0], "Complete HMO", npis[0])
    with pytest.raises(ValueError, match="tic_roster_named_network_empty"):
        await stage_tic_roster_release(
            _RECIPE, paths, snapshot_date="2025-02-01", connection=connection, target_dir=roster_dir
        )
    connection.fetch.assert_awaited_once()


def test_mgb_requires_all_four_direct_files_and_rejects_similar_names(tmp_path):
    paths = [tmp_path / f"INN_{key}_2025-02-01.json.gz" for key in _LABELS]
    unrelated_paths = [
        tmp_path / f"{stem}_2025-02-01.json.gz" for stem in ("INN_SELECT_HMO", "INN_MGB_ASO", "EMPLOYER_INN_VALUE_HMO")
    ]
    matches = select_rate_files_for_recipe(_RECIPE, paths + unrelated_paths)
    assert set(matches.values()) == set(paths)
    for rule, path in matches.items():
        assert re.search(rule.file_pattern, f"https://example.org/INN/AWHP/{path.name}")
    with pytest.raises(ValueError, match="tic_roster_source_file_missing"):
        select_rate_files_for_recipe(_RECIPE, paths[:-1] + unrelated_paths)
