# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Verify Health New England provider references across its three rate files."""

import gzip
import json
import re

import pytest

from process.tic_roster_refresh import TIC_ROSTER_RECIPES_BY_SOURCE_ID, _collect_network_npis

_RECIPE = TIC_ROSTER_RECIPES_BY_SOURCE_ID["health-new-england-roster-directory"]
_DATE = "2026-04-02"
_LABELS = (
    "HMO PLAN",
    "HNE ADVANTAGE POS",
    "HNE FULLY INSURED PPO",
    "SELECT EXCLUSIVE BAYSTATE HMO",
    "SELECT EXCLUSIVE HMO",
    "SELECT EXCLUSIVE NON CAP HMO",
    "SELECT GROUP HMO",
    "SELECT PPO",
    "SELECT PREFERRED POS",
)


def _file(tmp_path, kind, npi, *, labels=_LABELS, updated=_DATE):
    rows = (
        (labels, 1234567893, 5, "2026-09-01"),
        (["SELECT PPO"], npi, 4, "2026-05-01"),
        (["HMO PLAN"], npi, 8, "2026-04-30"),
        (["HNE ADVANTAGE POS"], npi, 0, "2027-01-01"),
        (["SELECT EXCLUSIVE BAYSTATE HMO-UPDATED DESCRP FROM NON CAP HMO 9/16/22"], npi, 6, "2027-01-01"),
    )
    references, rates = [], []
    for key, (names, member, amount, expiration) in enumerate(rows, start=1):
        references.append({"provider_group_id": key, "network_name": names, "provider_groups": [{"npi": [member]}]})
        rates.append(
            {
                "provider_references": [key],
                "negotiated_prices": [{"negotiated_rate": amount, "expiration_date": expiration}],
            }
        )
    payload = {
        "last_updated_on": updated,
        "provider_references": references,
        "in_network": [{"negotiated_rates": rates}],
    }
    path = tmp_path / f"{_DATE}_{kind}_HEALTH-NEW-ENGLAND.json.gz"
    path.write_bytes(gzip.compress(json.dumps(payload).encode()))
    return path


def _collect(files):
    return _collect_network_npis(_RECIPE, files, snapshot_date=_DATE, active_on="2026-05-01")


def test_networks_use_only_their_own_current_references_from_all_three_files(tmp_path):
    files = [
        _file(tmp_path, "MA", 1000000004),
        _file(tmp_path, "HS", 1000000012),
        _file(tmp_path, "CONNECTORCARE", 1234567802),
    ]
    members, names, _, sources = _collect(files)
    assert sources == tuple(sorted(path.name for path in files))
    assert len(names) == len(members) == 9
    assert names["hne-select-ppo"] == "Health New England Select PPO"
    assert names["hne-fully-insured-ppo"] == "Health New England Fully Insured PPO"
    assert members.pop("hne-select-ppo") == {"1234567893", "1000000004", "1000000012", "1234567802"}
    assert all(npis == {"1234567893"} for npis in members.values())


def test_same_filename_in_allowed_amounts_is_excluded_from_discovery():
    patterns = {rule.file_pattern for network in _RECIPE.networks for rule in network.file_rules}
    for kind in ("MA", "HS", "CONNECTORCARE"):
        name = f"{_DATE}_{kind}_HEALTH-NEW-ENGLAND.json.gz"
        matching_patterns = [pattern for pattern in patterns if re.search(pattern, name)]
        assert len(matching_patterns) == 1
        assert re.search(matching_patterns[0], f"https://example.org/{_DATE}/inNetworkRates/{name}")
        assert not re.search(matching_patterns[0], f"https://example.org/{_DATE}/allowedAmounts/{name}")


def test_partial_or_mixed_editions_cannot_silently_reduce_membership(tmp_path):
    files = [_file(tmp_path, "MA", 1000000004), _file(tmp_path, "HS", 1000000012)]
    with pytest.raises(ValueError, match="source_file_missing"):
        _collect(files)
    with pytest.raises(ValueError, match="named_network_empty"):
        _collect([*files, _file(tmp_path, "CONNECTORCARE", 1234567802, labels=_LABELS[:-1])])
    with pytest.raises(ValueError, match="release_date_mismatch"):
        _collect([*files, _file(tmp_path, "CONNECTORCARE", 1234567802, updated="2026-03-02")])
