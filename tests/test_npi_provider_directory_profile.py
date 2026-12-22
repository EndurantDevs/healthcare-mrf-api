# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

from __future__ import annotations

import json
import types
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock

import pytest

from api.endpoint import npi as npi_module
from tests.provider_profile_snapshot_test_support import (
    stub_provider_profile_snapshot as stub_provider_profile_snapshot,
)


class _Result:
    def __init__(self, *, scalar_value=None, rows=None):
        self.scalar_value = scalar_value
        self.rows = list(rows or [])

    def scalar(self):
        return self.scalar_value

    def all(self):
        return self.rows


def _build_profile_dict() -> dict:
    """Return a compact profile fixture with derived profile facts."""
    return {
        "schema_version": 1,
        "facts": {
            "age": {"items": [{"value": {"years": 56}}]},
            "years_of_practice": {
                "items": [
                    {
                        "value": {
                            "years": 25,
                            "estimated": True,
                            "basis": ("FHIR Practitioner.qualification.period.start"),
                        }
                    }
                ]
            },
        },
    }


def _build_evidence_dict(source_id: str) -> dict:
    """Return an evidence fixture for one source."""
    return {
        "schema_version": 1,
        "facts": {
            "age": {"items": [{"evidence": [{"source_id": source_id}]}]},
            "years_of_practice": {"items": [{"evidence": [{"source_id": source_id}]}]},
        },
    }


def _build_profile_payload_by_kind(source_id: str) -> dict:
    """Return the profile map payload consumed by the NPI route."""
    profile_dict = _build_profile_dict()
    profile_dict["generation_id"] = "generation_1"
    evidence_dict = _build_evidence_dict(source_id)
    evidence_dict["generation_id"] = "generation_1"
    return {"profile": profile_dict, "evidence": evidence_dict}


def _patch_npi_detail_dependencies(
    monkeypatch,
    profile_payload_by_kind,
    *,
    provider_npi: int = 1588616783,
) -> None:
    """Install stable NPI-detail dependencies for the route test."""
    monkeypatch.setattr(
        npi_module,
        "_fetch_provider_directory_profile_map",
        AsyncMock(return_value={provider_npi: profile_payload_by_kind}),
    )
    monkeypatch.setattr(
        npi_module,
        "_build_npi_details",
        AsyncMock(
            return_value={
                "npi": provider_npi,
                "taxonomy_list": [],
                "taxonomy_group_list": [],
                "do_business_as": [],
                "address_list": [],
            }
        ),
    )
    monkeypatch.setattr(
        npi_module,
        "_fetch_npi_location_candidates",
        AsyncMock(return_value=[]),
    )
    monkeypatch.setattr(
        npi_module,
        "_fetch_provider_directory_address_overlay",
        AsyncMock(return_value=[]),
    )
    monkeypatch.setattr(
        npi_module,
        "_fetch_other_names",
        AsyncMock(return_value=[]),
    )
    monkeypatch.setattr(
        npi_module,
        "_fetch_provider_enrichment_detail",
        AsyncMock(
            return_value={
                "summary": None,
                "enrollments": {},
                "ffs_visibility": {},
            }
        ),
    )
    monkeypatch.setattr(
        npi_module,
        "_NPI_DETAIL_RESPONSE_CACHE_TTL_SECONDS",
        0.0,
    )


@pytest.mark.asyncio
async def test_profile_fetch_is_safe_before_first_artifact_publication(
    monkeypatch,
):
    execute = AsyncMock(return_value=_Result(scalar_value=None))
    monkeypatch.setattr(npi_module, "_execute_stmt", execute)
    monkeypatch.setattr(
        npi_module,
        "_PROVIDER_DIRECTORY_PROFILE_TABLES_SEEN",
        set(),
    )

    assert await npi_module._fetch_provider_directory_profile_map([1588616783]) == {}
    assert execute.await_count == 1
    assert "to_regclass" in str(execute.await_args.args[0])


@pytest.mark.asyncio
async def test_profile_fetch_fails_closed_without_serving_generation(
    monkeypatch,
):
    execute = AsyncMock(
        side_effect=[
            _Result(scalar_value="mrf.provider_directory_profile"),
            _Result(scalar_value=None),
        ]
    )
    monkeypatch.setattr(npi_module, "_execute_stmt", execute)
    monkeypatch.setattr(
        npi_module,
        "_PROVIDER_DIRECTORY_PROFILE_TABLES_SEEN",
        set(),
    )

    assert await npi_module._fetch_provider_directory_profile_map([1588616783]) == {}
    assert execute.await_count == 2


def test_profile_publication_timestamp_normalizes_aware_datetime_to_utc():
    published_at = datetime(
        2026,
        7,
        13,
        22,
        0,
        tzinfo=timezone(timedelta(hours=2)),
    )

    assert npi_module._serialize_utc_rfc3339_datetime(published_at) == ("2026-07-13T20:00:00Z")


@pytest.mark.asyncio
async def test_profile_fetch_rejects_invalid_npi_before_query(monkeypatch):
    execute = AsyncMock()
    monkeypatch.setattr(npi_module, "_execute_stmt", execute)

    profiles_by_npi = await npi_module._fetch_provider_directory_profile_map(
        [1000000492, 999999999, 3_000_000_000, "not-an-npi"]
    )

    assert profiles_by_npi == {}
    execute.assert_not_awaited()


def test_npi_cache_key_tracks_profile_generation_and_visibility():
    common_options_by_name = {
        "npi": 1588616783,
        "view": "full",
        "include_chain": False,
        "extra_info": False,
        "sync_geocode": False,
        "lookup_stored_geocode": False,
    }

    def cache_key(**overrides):
        return npi_module._npi_detail_cache_key(
            npi_module._NpiDetailCacheIdentity(**(common_options_by_name | overrides))
        )

    first_generation = cache_key(
        include_profile=True,
        profile_generation="generation_1",
    )
    second_generation = cache_key(
        include_profile=True,
        profile_generation="generation_2",
    )
    profile_disabled = cache_key(
        include_profile=False,
        profile_generation=None,
    )
    first_overlay = cache_key(
        include_profile=False,
        profile_generation=None,
        address_overlay_serving_identity="oid:101",
    )
    second_overlay = cache_key(
        include_profile=False,
        profile_generation=None,
        address_overlay_serving_identity="oid:202",
    )
    fallback_generation = cache_key(
        include_profile=True,
        profile_generation="generation_1",
        profile_serving_identity=("fallback:generation_1:2026-07-13T20:00:00Z:101"),
    )
    adopted_generation = cache_key(
        include_profile=True,
        profile_generation="generation_1",
        profile_serving_identity=("singleton:generation_1:2026-07-30T15:00:00Z:6:101:102"),
    )

    assert first_generation != second_generation
    assert first_generation != profile_disabled
    assert first_overlay != second_overlay
    assert fallback_generation != adopted_generation


@pytest.mark.asyncio
async def test_npi_detail_exposes_profile_and_evidence(monkeypatch):
    """Expose compact profile facts and opt-in evidence through NPI detail."""
    profile_payload_by_kind = _build_profile_payload_by_kind("pdfhir_source_a")
    _patch_npi_detail_dependencies(monkeypatch, profile_payload_by_kind)
    request = types.SimpleNamespace(
        args={
            "include_evidence": "1",
            "sync_geocode": "0",
            "lookup_stored_geocode": "0",
        },
        app=types.SimpleNamespace(config={"NPI_API_UPDATE_GEOCODE": False}),
    )

    response = await npi_module.get_npi(request, "1588616783")
    response_payload = json.loads(response.body)

    assert (
        response_payload["provider_directory_profile"]["facts"]["years_of_practice"]["items"][0]["value"]["years"] == 25
    )
    assert (
        response_payload["provider_directory_profile_evidence"]["facts"]["years_of_practice"]["items"][0]["evidence"][
            0
        ]["source_id"]
        == "pdfhir_source_a"
    )


@pytest.mark.asyncio
async def test_npi_detail_returns_profile_only_provider(monkeypatch):
    provider_npi = 1000000491
    profile_payload_by_kind = _build_profile_payload_by_kind("pdfhir_source_a")
    _patch_npi_detail_dependencies(
        monkeypatch,
        profile_payload_by_kind,
        provider_npi=provider_npi,
    )
    npi_module._build_npi_details.return_value = {}
    request = types.SimpleNamespace(
        args={
            "include_evidence": "1",
            "sync_geocode": "0",
            "lookup_stored_geocode": "0",
        },
        app=types.SimpleNamespace(config={"NPI_API_UPDATE_GEOCODE": False}),
    )

    response = await npi_module.get_npi(request, str(provider_npi))
    response_payload = json.loads(response.body)

    assert response_payload == {
        "npi": provider_npi,
        "provider_directory_profile": profile_payload_by_kind["profile"],
        "provider_directory_profile_evidence": profile_payload_by_kind["evidence"],
        "address_list": [],
        "address_pagination": {
            "limit": npi_module.NPI_DETAIL_ADDRESS_DEFAULT_LIMIT,
            "offset": 0,
            "returned": 0,
            "total": 0,
            "has_more": False,
        },
        "other_name_list": [],
        "do_business_as": [],
        "provider_enrichment": {
            "summary": None,
            "enrollments": {},
            "ffs_visibility": {},
        },
    }
    npi_module._fetch_other_names.assert_awaited_once()
    npi_module._fetch_provider_enrichment_detail.assert_awaited_once()


@pytest.mark.asyncio
async def test_npi_detail_without_base_or_profile_stays_not_found(monkeypatch):
    _patch_npi_detail_dependencies(monkeypatch, None)
    npi_module._fetch_provider_directory_profile_map.return_value = {}
    npi_module._build_npi_details.return_value = {}
    request = types.SimpleNamespace(
        args={"sync_geocode": "0", "lookup_stored_geocode": "0"},
        app=types.SimpleNamespace(config={"NPI_API_UPDATE_GEOCODE": False}),
    )

    with pytest.raises(npi_module.sanic.exceptions.NotFound):
        await npi_module.get_npi(request, "1588616783")


@pytest.mark.asyncio
async def test_npi_detail_with_base_provider_keeps_normal_response(monkeypatch):
    profile_payload_by_kind = _build_profile_payload_by_kind("pdfhir_source_a")
    _patch_npi_detail_dependencies(monkeypatch, profile_payload_by_kind)
    request = types.SimpleNamespace(
        args={"sync_geocode": "0", "lookup_stored_geocode": "0"},
        app=types.SimpleNamespace(config={"NPI_API_UPDATE_GEOCODE": False}),
    )

    response = await npi_module.get_npi(request, "1588616783")
    response_payload = json.loads(response.body)

    assert response_payload["npi"] == 1588616783
    assert response_payload["taxonomy_list"] == []
    assert response_payload["address_list"] == []
    assert response_payload["provider_enrichment"]["summary"] is None
    assert response_payload["provider_directory_profile"] == (profile_payload_by_kind["profile"])


@pytest.mark.asyncio
async def test_npi_detail_omits_plans_network_array_and_allows_profile_opt_out(monkeypatch):
    """NPI detail always hides plans_network_array and skips profile reads when include_profile=0."""
    profile_payload_by_kind = _build_profile_payload_by_kind("pdfhir_source_a")
    _patch_npi_detail_dependencies(monkeypatch, profile_payload_by_kind)
    base_detail_json = json.dumps(
        {
            **npi_module._build_npi_details.return_value,
            "address_list": [{"checksum": 1, "first_line": "100 Main St", "plans_network_array": [-17, 42]}],
        }
    )
    npi_module._build_npi_details.side_effect = lambda *_args, **_kwargs: json.loads(base_detail_json)
    default_request = types.SimpleNamespace(
        args={"sync_geocode": "0", "lookup_stored_geocode": "0"},
        app=types.SimpleNamespace(config={"NPI_API_UPDATE_GEOCODE": False}),
    )
    default_response = await npi_module.get_npi(default_request, "1588616783")
    default_body = json.loads(default_response.body)

    assert default_body["provider_directory_profile"] == profile_payload_by_kind["profile"]
    assert "plans_network_array" not in default_body["address_list"][0]

    npi_module._fetch_provider_directory_profile_map.reset_mock()
    opt_out_request = types.SimpleNamespace(
        args={"include_profile": "0", "include_evidence": "1", "sync_geocode": "0", "lookup_stored_geocode": "0"},
        app=types.SimpleNamespace(config={"NPI_API_UPDATE_GEOCODE": False}),
    )
    opt_out_response = await npi_module.get_npi(opt_out_request, "1588616783")
    opt_out_body = json.loads(opt_out_response.body)

    npi_module._fetch_provider_directory_profile_map.assert_not_awaited()
    assert "provider_directory_profile" not in opt_out_body
    assert "provider_directory_profile_evidence" not in opt_out_body
    assert "plans_network_array" not in opt_out_body["address_list"][0]

    npi_module._build_npi_details.side_effect = None
    npi_module._build_npi_details.return_value = {}
    with pytest.raises(npi_module.sanic.exceptions.NotFound):
        await npi_module.get_npi(opt_out_request, "1588616783")
    npi_module._fetch_provider_directory_profile_map.assert_not_awaited()


def _query_failure_loader(query_label, query_result, read_session, events, failures):
    """Record bound reads and raise selected synthetic query failures."""

    async def read(*_args, session=None, **_kwargs):
        assert session is read_session
        events.append(query_label)
        if query_label in failures:
            raise RuntimeError("synthetic query failure")
        return query_result

    return AsyncMock(side_effect=read)


def _install_bound_read_snapshot(monkeypatch, events):
    """Bind route reads to a session that records savepoint exit outcomes."""
    read_session = types.SimpleNamespace()

    @asynccontextmanager
    async def savepoint():
        try:
            yield
        except RuntimeError:
            events.append("rollback")
            raise
        else:
            events.append("release")

    read_session.begin_nested = savepoint

    @asynccontextmanager
    async def snapshot(_database, _schema, *, include_detail=False):
        assert include_detail
        yield read_session

    monkeypatch.setattr(npi_module, "provider_profile_read_snapshot", snapshot)
    return read_session


@pytest.mark.asyncio
@pytest.mark.parametrize("other_names_unavailable", [False, True])
async def test_npi_detail_optional_query_failures_release_savepoints(
    monkeypatch,
    other_names_unavailable,
):
    """Serve base details after optional query rollback, retaining name fallback."""
    provider_npi = 1000000001
    _patch_npi_detail_dependencies(monkeypatch, None, provider_npi=provider_npi)
    events = []
    read_session = _install_bound_read_snapshot(monkeypatch, events)
    names = [
        {
            "other_provider_identifier": "Example Clinic",
            "other_provider_identifier_type_code": "3",
        }
    ]
    failures = {"profile", "enrichment"}
    if other_names_unavailable:
        failures.add("names")

    for function_name, query_label, query_result in (
        ("_fetch_provider_directory_profile_map", "profile", {}),
        ("_build_npi_details", "base", npi_module._build_npi_details.return_value),
        ("_fetch_other_names", "names", names),
        ("_fetch_provider_enrichment_detail", "enrichment", None),
    ):
        query_loader = _query_failure_loader(query_label, query_result, read_session, events, failures)
        monkeypatch.setattr(npi_module, function_name, query_loader)
    request = types.SimpleNamespace(
        args={"sync_geocode": "0", "lookup_stored_geocode": "0"},
        app=types.SimpleNamespace(config={"NPI_API_UPDATE_GEOCODE": False}),
    )

    response = await npi_module.get_npi(request, str(provider_npi))
    response_payload = json.loads(response.body)

    assert response.status == 200 and response_payload["npi"] == provider_npi
    assert "provider_directory_profile" not in response_payload
    assert response_payload["other_name_list"] == ([] if other_names_unavailable else names)
    assert response_payload["do_business_as"] == ([] if other_names_unavailable else ["Example Clinic"])
    assert response_payload["provider_enrichment"]["summary"] is None
    assert all(
        not enrollment_rows for enrollment_rows in response_payload["provider_enrichment"]["enrollments"].values()
    )
    assert events == [
        "profile",
        "rollback",
        "base",
        "names",
        *(
            ["rollback", "names", "rollback"]
            if other_names_unavailable
            else ["enrichment", "rollback", "names", "release"]
        ),
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("failed_query", ["profile", "enrichment"])
async def test_npi_detail_keeps_base_provider_when_optional_query_fails(monkeypatch, failed_query):
    provider_npi = 1000000491
    profile_payload = _build_profile_payload_by_kind("pdfhir_source_a")
    _patch_npi_detail_dependencies(monkeypatch, profile_payload, provider_npi=provider_npi)
    failed_function = (
        "_fetch_provider_directory_profile_map" if failed_query == "profile" else "_fetch_provider_enrichment_detail"
    )
    monkeypatch.setattr(npi_module, failed_function, AsyncMock(side_effect=RuntimeError("query unavailable")))
    request = types.SimpleNamespace(
        args={"sync_geocode": "0", "lookup_stored_geocode": "0"},
        app=types.SimpleNamespace(config={"NPI_API_UPDATE_GEOCODE": False}),
    )

    response = await npi_module.get_npi(request, str(provider_npi))
    payload = json.loads(response.body)

    assert response.status == 200
    assert payload["npi"] == provider_npi
    assert payload["address_list"] == []
    assert payload["other_name_list"] == []
    assert payload["provider_enrichment"]["summary"] is None
    assert payload.get("provider_directory_profile") == (
        None if failed_query == "profile" else profile_payload["profile"]
    )
