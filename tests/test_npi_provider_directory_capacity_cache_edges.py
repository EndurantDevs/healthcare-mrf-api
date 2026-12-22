# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Provider Directory cache-identity and profile-date edge coverage."""

from __future__ import annotations

import json
import types
from unittest.mock import AsyncMock

import pytest

from api.endpoint import npi as npi_module
from tests.provider_profile_snapshot_test_support import (
    stub_provider_profile_snapshot as stub_provider_profile_snapshot,
)
from tests.test_npi_api_extended import (
    _install_profile_transition_cache_dependencies,
    _npi_details_builder,
    _profile_cache_transition_records,
)


class _AddressServingIdentityRow:
    def __init__(
        self,
        overlay_generation,
        overlay_updated_at,
        unified_lineage_id,
        unified_generation,
        unified_origin_lineage_id=None,
        unified_origin_generation=None,
        unified_published_at=None,
    ):
        self.overlay_generation = overlay_generation
        self.overlay_updated_at = overlay_updated_at
        self.unified_lineage_id = unified_lineage_id
        self.unified_generation = unified_generation
        self.unified_origin_lineage_id = unified_origin_lineage_id
        self.unified_origin_generation = unified_origin_generation
        self.unified_published_at = unified_published_at


class _AddressServingIdentityResult:
    def __init__(
        self,
        overlay_generation,
        overlay_updated_at,
        unified_lineage_id,
        unified_generation,
        unified_origin_lineage_id=None,
        unified_origin_generation=None,
        unified_published_at=None,
    ):
        self.row = _AddressServingIdentityRow(
            overlay_generation,
            overlay_updated_at,
            unified_lineage_id,
            unified_generation,
            unified_origin_lineage_id,
            unified_origin_generation,
            unified_published_at,
        )

    def first(self):
        return self.row


@pytest.mark.asyncio
async def test_address_overlay_identity_tracks_adopted_origin(monkeypatch):
    monkeypatch.setattr(
        npi_module,
        "_execute_stmt",
        AsyncMock(
            side_effect=[
                _AddressServingIdentityResult(
                    334,
                    "2026-12-19T21:10:15.283243Z",
                    "local-lin",
                    46,
                    "origin-a",
                    10,
                    "2026-12-19T20:00:00.000000Z",
                ),
                _AddressServingIdentityResult(
                    334,
                    "2026-12-19T21:10:15.283243Z",
                    "local-lin",
                    46,
                    "origin-b",
                    11,
                    "2026-12-19T21:00:00.000000Z",
                ),
            ]
        ),
    )

    first_identity = await npi_module._provider_directory_address_overlay_serving_identity()
    second_identity = await npi_module._provider_directory_address_overlay_serving_identity()
    assert first_identity != second_identity
    assert "orig:origin-a:ogen:10:pub:2026-12-19T20:00:00.000000Z" in first_identity
    assert "orig:origin-b:ogen:11:pub:2026-12-19T21:00:00.000000Z" in second_identity


@pytest.mark.parametrize(
    ("overlay_generation", "overlay_updated_at", "unified_lineage_id", "unified_generation", "expected"),
    (
        (None, None, None, None, "overlay:absent|unified:absent"),
        (
            334,
            "2026-12-19T21:10:15.283243Z",
            "cc3dec1d-aa61-4db8-a0ec-e84aa490becb",
            46,
            "overlay:gen:334:at:2026-12-19T21:10:15.283243Z|unified:lin:cc3dec1d-aa61-4db8-a0ec-e84aa490becb:gen:46",
        ),
    ),
)
@pytest.mark.asyncio
async def test_address_overlay_identity_serializes_relation_state(
    monkeypatch,
    overlay_generation,
    overlay_updated_at,
    unified_lineage_id,
    unified_generation,
    expected,
):
    monkeypatch.setattr(
        npi_module,
        "_execute_stmt",
        AsyncMock(
            return_value=_AddressServingIdentityResult(
                overlay_generation,
                overlay_updated_at,
                unified_lineage_id,
                unified_generation,
            )
        ),
    )

    assert await npi_module._provider_directory_address_overlay_serving_identity() == expected


@pytest.mark.parametrize(
    ("overlay_generation", "overlay_updated_at", "unified_lineage_id", "unified_generation", "invalid_relation"),
    (
        (True, "2026-12-19T21:10:15Z", "lin-1", 1, "provider_directory_address_overlay"),
        (1, "", "lin-1", 1, "provider_directory_address_overlay"),
        (1, "2026-12-19T21:10:15Z", "lin-1", "not-a-gen", "entity_address_unified"),
        (1, "2026-12-19T21:10:15Z", "lin-1", -1, "entity_address_unified"),
        (1, "2026-12-19T21:10:15Z", "", 1, "entity_address_unified"),
    ),
)
@pytest.mark.asyncio
async def test_address_overlay_identity_rejects_invalid_revisions(
    monkeypatch,
    overlay_generation,
    overlay_updated_at,
    unified_lineage_id,
    unified_generation,
    invalid_relation,
):
    monkeypatch.setattr(
        npi_module,
        "_execute_stmt",
        AsyncMock(
            return_value=_AddressServingIdentityResult(
                overlay_generation,
                overlay_updated_at,
                unified_lineage_id,
                unified_generation,
            )
        ),
    )

    with pytest.raises(
        RuntimeError,
        match=f"{invalid_relation}_identity_invalid",
    ):
        await npi_module._provider_directory_address_overlay_serving_identity()


def test_profile_as_of_rejects_non_date_scalar():
    with pytest.raises(TypeError, match="ISO date string"):
        npi_module._serialize_provider_directory_profile_as_of(20260730)


@pytest.mark.asyncio
async def test_npi_detail_cache_bypasses_overlay_identity_failure(monkeypatch):
    profile_fetch = AsyncMock(return_value=_profile_cache_transition_records()[0])
    build_details = AsyncMock(side_effect=_npi_details_builder([{"checksum": 3, "lat": 40.0, "long": -80.0}]))
    _install_profile_transition_cache_dependencies(
        monkeypatch,
        profile_fetch,
        build_details,
    )
    monkeypatch.setattr(
        npi_module,
        "_provider_directory_address_overlay_serving_identity",
        AsyncMock(side_effect=RuntimeError("transient identity failure")),
    )
    request = types.SimpleNamespace(
        args={},
        app=types.SimpleNamespace(config={"NPI_API_UPDATE_GEOCODE": False}),
    )

    first_response = await npi_module.get_npi(request, "1518379601")
    second_response = await npi_module.get_npi(request, "1518379601")

    assert json.loads(first_response.body)["npi"] == 1518379601
    assert second_response.body == first_response.body
    assert build_details.await_count == 2
    assert npi_module._NPI_DETAIL_RESPONSE_CACHE == {}


@pytest.mark.asyncio
async def test_profile_only_npi_detail_populates_identity_bound_cache(
    monkeypatch,
):
    profile_fetch = AsyncMock(return_value=_profile_cache_transition_records()[0])
    build_details = AsyncMock(return_value={})
    _install_profile_transition_cache_dependencies(
        monkeypatch,
        profile_fetch,
        build_details,
    )
    request = types.SimpleNamespace(
        args={"sync_geocode": "false", "include_profile": "true"},
        app=types.SimpleNamespace(config={"NPI_API_UPDATE_GEOCODE": False}),
    )

    first_response = await npi_module.get_npi(request, "1518379601")
    second_response = await npi_module.get_npi(request, "1518379601")

    assert second_response.body == first_response.body
    assert build_details.await_count == 1
    assert len(npi_module._NPI_DETAIL_RESPONSE_CACHE) == 1
