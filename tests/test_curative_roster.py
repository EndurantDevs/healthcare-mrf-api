# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Check complete monthly rate sets and exact provider-level evidence."""

import csv
import gzip
import json
from datetime import date
from unittest.mock import AsyncMock

import pytest

from process.tic_network_roster import RatedNetworkFilter, read_rated_npis
from process.tic_roster_refresh import TIC_ROSTER_RECIPES_BY_SOURCE_ID, stage_tic_roster_release

_RECIPE = TIC_ROSTER_RECIPES_BY_SOURCE_ID["curative-roster-directory"]
_DATE = "2024-01-01"
_LABEL = "Curative Network"


def _rate_file(path, *, published=_DATE, label=_LABEL, extra_rates=()):
    rate_by_field = {"negotiated_rate": 5, "expiration_date": "9999-12-31"}
    document_by_field = {
        "last_updated_on": published,
        "provider_references": [
            {"provider_group_id": 1, "network_name": [label], "provider_groups": [{"npi": [1234567893]}]},
            {"provider_group_id": 2, "network_name": [label + " Plus"], "provider_groups": [{"npi": [1000000004]}]},
        ],
        "in_network": [
            {"negotiated_rates": [{"provider_references": [1, 2], "negotiated_prices": [rate_by_field]}, *extra_rates]}
        ],
    }
    path.write_bytes(gzip.compress(json.dumps(document_by_field).encode()))
    return path


def test_filter_keeps_only_exact_scoped_active_prices(tmp_path):
    """Neither unaffiliated inline groups nor expired or nonpositive prices qualify."""
    inline_by_field = {"network_name": _LABEL, "provider_groups": [{"npi": [1000000004]}]}
    rates = [
        dict(inline_by_field, negotiated_prices=[{"negotiated_rate": amount, "expiration_date": expiry}])
        for amount, expiry in [(0, _DATE), (-1, _DATE), (True, _DATE), ("1", _DATE), (1, "2023-12-31"), (5, None)]
    ]
    price_by_field = {"negotiated_rate": 1.5, "expiration_date": _DATE}
    rates.append({"provider_groups": inline_by_field["provider_groups"], "negotiated_prices": [price_by_field]})
    path = _rate_file(tmp_path / "rates.gz", extra_rates=rates)
    selection = RatedNetworkFilter(frozenset({_LABEL}), date.fromisoformat(_DATE))
    assert read_rated_npis(path, network_filter=selection)[0] == {"1234567893"}
    rates.append(dict(inline_by_field, negotiated_prices=[price_by_field]))
    _rate_file(path, extra_rates=rates)
    assert read_rated_npis(path, network_filter=selection)[0] == {"1234567893", "1000000004"}
    assert read_rated_npis(path, network_filter=RatedNetworkFilter(selection.names, date(2024, 1, 2)))[0] == {
        "1234567893"
    }


@pytest.mark.asyncio
async def test_curative_parts_qualify_together_preserving_prior_output(tmp_path):
    """Require all six unique parts, matching dates and named members before staging."""
    parts = [_rate_file(tmp_path / f"{_DATE}_curative_in-network-rates_{i:03d}-of-006.json.gz") for i in range(1, 7)]
    output_dir = tmp_path / "roster"
    conn = AsyncMock()
    conn.fetch.return_value = [
        {"npi": "1234567893", "entity_type_code": 2, "provider_organization_name": "Example Clinic"}
    ]

    async def stage(files, snapshot=_DATE):
        return await stage_tic_roster_release(
            _RECIPE, files, snapshot_date=snapshot, target_dir=output_dir, connection=conn
        )

    outcome = await stage(parts)
    assert outcome.published and outcome.source_files == tuple(part.name for part in parts)
    assert outcome.manifest["networks"]["curative-network"]["row_count"] == 1
    with (output_dir / "roster.csv").open() as stream:
        (membership,) = csv.DictReader(stream)
    assert membership["npi"] == "1234567893" and membership["network_id"] == "curative-network"
    assert not membership["site_id"] and not membership["address_line1"]
    before = (output_dir / "manifest.json").read_bytes()
    with pytest.raises(ValueError, match="source_file_missing"):
        await stage(parts[:-1])
    with pytest.raises(ValueError, match="source_file_ambiguous"):
        await stage([*parts, parts[-1]])
    with pytest.raises(ValueError, match="future_release"):
        await stage(parts, "9999-12-31")
    _rate_file(parts[-1], published="2024-02-01")
    with pytest.raises(ValueError, match="release_date_mismatch"):
        await stage(parts)
    _rate_file(parts[-1], label="Other Network")
    with pytest.raises(ValueError, match="named_network_empty"):
        await stage(parts)
    assert (output_dir / "manifest.json").read_bytes() == before
    conn.fetch.assert_awaited_once()
