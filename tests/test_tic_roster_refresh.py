# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Verify multi-member zip extraction, tolerance bounds, active NPPES resolution, and release gates."""

from __future__ import annotations

import gzip
import json
from datetime import date
from unittest.mock import AsyncMock
from zipfile import ZipFile

import pytest

from process.provider_roster_directory_integration import (
    ACCEPTED_RELEASES_TABLE_ENV,
    RELEASES_ENV,
    ROSTER_ADAPTERS,
    ProviderRosterDirectoryError,
    _authorized_releases,
)
from process.tic_network_roster import list_zip_rate_members, print_rated_npis, read_rated_npis
from process.tic_roster_refresh import (
    TIC_ROSTER_RECIPES,
    TIC_ROSTER_RECIPES_BY_SOURCE_ID,
    TicNetworkRecipe,
    TicRateFileRule,
    TicRosterGatePolicy,
    TicRosterSourceRecipe,
    evaluate_tic_roster_release_gates,
    resolve_active_nppes_identities,
    select_rate_files_for_recipe,
    stage_tic_roster_release,
)


def _group(*npis: int) -> list[dict]:
    return [{"npi": list(npis), "tin": {"type": "ein", "value": "00-0000000"}}]


def _rate_payload(*, npis: tuple[int, ...], undefined_ids: tuple[int, ...] = ()) -> bytes:
    refs = [{"provider_group_id": 1, "provider_groups": _group(*npis)}]
    rates = [{"negotiated_rates": [{"provider_references": [1, *undefined_ids]}]}]
    return json.dumps({"provider_references": refs, "in_network": rates}).encode("utf-8")


def test_multi_member_zip_extraction_and_cli(tmp_path, capsys):
    archive_path = tmp_path / "multi.zip"
    with ZipFile(archive_path, "w") as archive:
        archive.writestr("2026-12_PRAC.json", _rate_payload(npis=(1234567893,)))
        archive.writestr("2026-12_FAC.json", _rate_payload(npis=(1000000004,)))

    assert list_zip_rate_members(archive_path) == ("2026-12_FAC.json", "2026-12_PRAC.json")
    with pytest.raises(ValueError, match="rate_file_ambiguous"):
        read_rated_npis(archive_path)
    with pytest.raises(ValueError, match="rate_file_ambiguous"):
        read_rated_npis(archive_path, zip_member="*MISSING*.json")

    prac_npis, _ = read_rated_npis(archive_path, zip_member="*PRAC*.json")
    fac_npis, _ = read_rated_npis(archive_path, zip_member="*FAC*.json")
    assert prac_npis == {"1234567893"}
    assert fac_npis == {"1000000004"}

    print_rated_npis([str(archive_path), "--zip-member", "*PRAC*.json", "--zip-member", "*FAC*.json"])
    captured = capsys.readouterr()
    assert captured.out.split() == ["1000000004", "1234567893"]
    assert json.loads(captured.err)["excluded"]["undefined_groups"] == 0


def test_bounded_undefined_group_tolerance_fails_closed(tmp_path):
    gz_path = tmp_path / "rates.json.gz"
    gz_path.write_bytes(gzip.compress(_rate_payload(npis=(1234567893,), undefined_ids=(2,))))

    with pytest.raises(ValueError, match="rate_file_ambiguous"):
        read_rated_npis(gz_path, zip_member="member.json")
    with pytest.raises(ValueError, match="undefined_ratio_invalid"):
        read_rated_npis(gz_path, max_undefined_ratio=1.5)
    with pytest.raises(ValueError, match="provider_reference_unavailable"):
        read_rated_npis(gz_path, max_undefined_groups=0)
    with pytest.raises(ValueError, match="provider_reference_unavailable"):
        read_rated_npis(gz_path, max_undefined_groups=5, max_undefined_ratio=0.1)

    npis, stats = read_rated_npis(gz_path, max_undefined_groups=2, max_undefined_ratio=0.5)
    assert npis == {"1234567893"}
    assert stats["undefined_groups"] == 1


def test_declarative_recipes_match_registered_rate_file_adapters(tmp_path):
    rate_adapters_by_id = {
        adapter.SOURCE_ID: adapter
        for adapter in ROSTER_ADAPTERS
        if adapter.COVERAGE_MODE == "published_rate_file_provider_network_roster"
    }
    assert TIC_ROSTER_RECIPES_BY_SOURCE_ID.keys() <= rate_adapters_by_id.keys()
    assert len(TIC_ROSTER_RECIPES) == len(TIC_ROSTER_RECIPES_BY_SOURCE_ID)

    recipe = TIC_ROSTER_RECIPES_BY_SOURCE_ID["bcbs-il-roster-directory"]
    file_a = tmp_path / "2026-12_Blue-Cross-and-Blue-Shield-of-Illinois_Blue-Advantage-HMO_in-network-rates.json.gz"
    file_b = tmp_path / "2026-12_Blue-Cross-and-Blue-Shield-of-Illinois_Blue-Advantage-HMO_in-network-rates_alt.json.gz"
    with pytest.raises(ValueError, match="source_file_missing"):
        select_rate_files_for_recipe(recipe, [])
    with pytest.raises(ValueError, match="source_file_ambiguous"):
        select_rate_files_for_recipe(recipe, [file_a, file_b])
    selected = select_rate_files_for_recipe(recipe, [file_a])
    assert list(selected.values()) == [file_a]

    hs_recipe = TIC_ROSTER_RECIPES_BY_SOURCE_ID["healthsmart-roster-directory"]
    assert tuple(net.network_id for net in hs_recipe.networks) == (
        "healthsmart-preferred",
        "healthsmart-physician-ancillary-only",
        "healthsmart-accel",
    )
    hs_pref = (
        tmp_path
        / "2026-11-02_HealthSmart-Preferred-Care-II-LP_HealthSmart-Preferred-SmartNET_in-network-rates.json.zip"
    )
    hs_pa = (
        tmp_path
        / "2026-11-02_HealthSmart-Preferred-Care-II-LP_HealthSmart-Physician-Ancillary-Only_in-network-rates.json.zip"
    )
    hs_accel = (
        tmp_path / "2026-12-02_HealthSmart-Preferred-Care-II-LP_HealthSmart-Accel-SmartNET_in-network-rates.json.zip"
    )
    assert set(select_rate_files_for_recipe(hs_recipe, [hs_pref, hs_pa, hs_accel]).values()) == {
        hs_pref,
        hs_pa,
        hs_accel,
    }


@pytest.mark.asyncio
async def test_resolve_active_nppes_identities_excludes_deactivated_and_never_reads_addresses():
    nppes_rows = [
        {
            "npi": "1234567893",
            "entity_type_code": 1,
            "provider_first_name": "Ada",
            "provider_last_name": "Example",
            "provider_organization_name": None,
            "npi_deactivation_date": None,
            "npi_reactivation_date": None,
        },
        {
            "npi": "1000000004",
            "entity_type_code": 2,
            "provider_first_name": None,
            "provider_last_name": None,
            "provider_organization_name": "Example Clinic",
            "npi_deactivation_date": date(2024, 1, 1),
            "npi_reactivation_date": date(2025, 1, 1),
        },
        {
            "npi": "1234567802",
            "entity_type_code": 1,
            "provider_first_name": "Retired",
            "provider_last_name": "Doctor",
            "provider_organization_name": None,
            "npi_deactivation_date": date(2025, 6, 1),
            "npi_reactivation_date": None,
        },
    ]
    conn = AsyncMock()
    conn.fetch = AsyncMock(return_value=nppes_rows)
    identities = await resolve_active_nppes_identities(conn, {"1234567893", "1000000004", "1234567802", "1999999992"})
    executed_sql = conn.fetch.await_args.args[0]
    assert "FROM mrf.npi " in executed_sql
    assert "npi_address" not in executed_sql
    assert identities == {
        "1234567893": {"provider_type": "practitioner", "first_name": "Ada", "last_name": "Example"},
        "1000000004": {"provider_type": "facility", "organization_name": "Example Clinic"},
        "1234567802": None,
        "1999999992": None,
    }


def test_release_gates_enforce_parity_drift_and_unregistered_bounds():
    incumbent_by_field = {
        "snapshot_date": "2026-11-01",
        "provider_site_count": 0,
        "networks": {"net-a": {"name": "Network A", "row_count": 100}},
    }
    healthy_by_field = {
        "snapshot_date": "2026-12-01",
        "provider_site_count": 0,
        "networks": {"net-a": {"name": "Network A", "row_count": 105}},
    }
    decision = evaluate_tic_roster_release_gates(
        healthy_by_field, incumbent_by_field, total_rated_npis=110, unregistered_npis=5
    )
    assert decision.accepted is True
    assert decision.status == "accepted"

    dropped_by_field = {
        "snapshot_date": "2026-12-01",
        "provider_site_count": 0,
        "networks": {"net-a": {"name": "Network A", "row_count": 50}},
    }
    drop_decision = evaluate_tic_roster_release_gates(
        dropped_by_field, incumbent_by_field, total_rated_npis=60, unregistered_npis=10
    )
    assert drop_decision.accepted is False
    assert drop_decision.status == "held"
    assert any(reason.startswith("membership_drop_exceeded:net-a") for reason in drop_decision.reasons)
    assert any(reason.startswith("unregistered_npi_ratio_exceeded") for reason in drop_decision.reasons)

    regressed_by_field = {
        "snapshot_date": "2026-10-01",
        "provider_site_count": 0,
        "networks": {"net-a": {"name": "Renamed A", "row_count": 250}, "net-extra": {"name": "Extra", "row_count": 5}},
    }
    bad_decision = evaluate_tic_roster_release_gates(
        regressed_by_field, incumbent_by_field, total_rated_npis=260, unregistered_npis=5
    )
    assert bad_decision.accepted is False
    assert "snapshot_date_regressed" in bad_decision.reasons
    assert "network_set_changed" in bad_decision.reasons
    assert "network_name_changed:net-a" in bad_decision.reasons
    assert any(reason.startswith("membership_surge_exceeded:net-a") for reason in bad_decision.reasons)


def _sample_nppes_rows() -> list[dict]:
    return [
        {
            "npi": "1234567893",
            "entity_type_code": 1,
            "provider_first_name": "Ada",
            "provider_last_name": "Example",
            "provider_organization_name": None,
            "npi_deactivation_date": None,
            "npi_reactivation_date": None,
        },
        {
            "npi": "1000000004",
            "entity_type_code": 2,
            "provider_first_name": None,
            "provider_last_name": None,
            "provider_organization_name": "Example Clinic",
            "npi_deactivation_date": None,
            "npi_reactivation_date": None,
        },
    ]


@pytest.mark.asyncio
async def test_stage_tic_roster_release_publishes_healthy_and_holds_anomalies(tmp_path):
    """Verify dry-run hold, initial atomic publish, and incumbent preservation on anomalous drop."""
    recipe = TicRosterSourceRecipe(
        source_id="bcbs-il-roster-directory",
        networks=(
            TicNetworkRecipe(
                "blue-advantage-hmo",
                "BCBS IL Blue Advantage HMO",
                (TicRateFileRule(file_pattern=r"sample-rates\.json\.gz$"),),
            ),
        ),
        gate_policy=TicRosterGatePolicy(min_member_ratio=0.75, max_member_ratio=2.0, max_unregistered_ratio=0.25),
    )
    conn = AsyncMock()
    conn.fetch = AsyncMock(return_value=_sample_nppes_rows())
    target_dir = tmp_path / "rosters" / recipe.source_id

    rate_v1 = tmp_path / "v1" / "sample-rates.json.gz"
    rate_v1.parent.mkdir()
    rate_v1.write_bytes(gzip.compress(_rate_payload(npis=(1234567893, 1000000004))))

    dry_run = await stage_tic_roster_release(
        recipe, [rate_v1], snapshot_date="2026-11-01", target_dir=target_dir, connection=conn, hold_only=True
    )
    assert dry_run.status == "held_dry_run"
    assert dry_run.published is False
    assert not (target_dir / "manifest.json").exists()

    published = await stage_tic_roster_release(
        recipe, [rate_v1], snapshot_date="2026-11-01", target_dir=target_dir, connection=conn, hold_only=False
    )
    assert published.status == "accepted"
    assert published.published is True
    incumbent_bytes = (target_dir / "manifest.json").read_bytes()

    rate_v2_drop = tmp_path / "v2" / "sample-rates.json.gz"
    rate_v2_drop.parent.mkdir()
    rate_v2_drop.write_bytes(gzip.compress(_rate_payload(npis=(1234567893,))))
    held = await stage_tic_roster_release(
        recipe, [rate_v2_drop], snapshot_date="2026-12-01", target_dir=target_dir, connection=conn, hold_only=False
    )
    assert held.status == "held"
    assert held.published is False
    assert (target_dir / "manifest.json").read_bytes() == incumbent_bytes


@pytest.mark.asyncio
async def test_db_accepted_releases_precede_env_for_rate_file_adapters_only(monkeypatch):
    rate_adapter = next(adapter for adapter in ROSTER_ADAPTERS if adapter.SOURCE_ID == "bcbs-il-roster-directory")
    manual_adapter = next(adapter for adapter in ROSTER_ADAPTERS if adapter.SOURCE_ID == "sentara-roster-directory")
    db_digest = "a" * 64
    env_digest = "b" * 64
    monkeypatch.setenv(ACCEPTED_RELEASES_TABLE_ENV, "roster_control.accepted_release")
    monkeypatch.setenv(
        RELEASES_ENV,
        json.dumps({rate_adapter.SOURCE_ID: [env_digest], manual_adapter.SOURCE_ID: [env_digest]}),
    )
    db = AsyncMock()
    db.fetch = AsyncMock(return_value=[{"manifest_sha256": db_digest}])

    assert await _authorized_releases(rate_adapter, db) == [db_digest, env_digest]
    assert '"roster_control"."accepted_release"' in db.fetch.call_args.args[0]
    assert await _authorized_releases(manual_adapter, db) == [env_digest]

    monkeypatch.delenv(RELEASES_ENV, raising=False)
    assert await _authorized_releases(rate_adapter, db) == [db_digest]

    monkeypatch.setenv(ACCEPTED_RELEASES_TABLE_ENV, "bad-table; DROP TABLE x")
    with pytest.raises(ProviderRosterDirectoryError, match="provider_roster_release_allowlist_invalid"):
        await _authorized_releases(rate_adapter, db)
