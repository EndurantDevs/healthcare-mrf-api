# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""RAW provider reads preserve named generation selection and native query refusals."""

import asyncio
import json
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import UUID

import asyncpg
import pytest

from api import network_provider_only_read as provider_only
from api import network_provider_read as readers
from api.network_address_scope import NetworkAddressReadScope
from process.network_compact_layout import CompactAddressRelation, CompactEdgeArtifact, CompactNetworkLayout
from process.network_serving_read import PinnedNetworkServingManifest

pytestmark = pytest.mark.asyncio


def _manifest(*, compact=False, artifacts=False):
    identity = str(UUID(int=1))
    schema = "network_candidate_" + UUID(identity).hex
    manifest = PinnedNetworkServingManifest(
        7, identity, schema, 1, {}, 3, "a" * 64, CompactAddressRelation(schema, "entity_address_unified")
    )
    if compact:
        artifact_id = str(UUID(int=2))
        layout = CompactNetworkLayout(
            CompactAddressRelation(schema, "network_slice_ref"),
            CompactAddressRelation("synthetic_addresses", "entity_address_unified"),
            (CompactEdgeArtifact(artifact_id, "network_candidate_" + UUID(artifact_id).hex),) if artifacts else (),
            CompactAddressRelation("synthetic_custom", "entity_address_unified"),
        )
        object.__setattr__(manifest, "_compact_layout", layout)
        object.__setattr__(manifest, "address_relation", manifest.compact_layout.base)
    return manifest


def _office_spies(monkeypatch, manifest, *, guard_error=None):
    events = []
    connection = SimpleNamespace(
        is_in_transaction=lambda: True,
        fetchval=AsyncMock(return_value="repeatable read"),
        acquire=Mock(side_effect=AssertionError("RAW read acquired a new backend")),
    )

    async def data(query, *arguments):
        assert events == ["resolve"]
        events.append("data")
        if guard_error is not None:
            raise guard_error
        return {
            "valid": True,
            "bounded": True,
            "result": json.dumps({"generation_id": manifest.generation_id, "total_count": 0, "providers": []}),
        }

    async def resolve(actual, **keywords):
        assert actual is connection and keywords["api_read"] is True
        events.append("resolve")
        return manifest

    native_result = readers._result

    def decode(receipt):
        assert events[-1] == "data"
        events.append("decode")
        return native_result(receipt)

    connection.fetchrow = AsyncMock(side_effect=data)
    monkeypatch.setattr(readers, "resolve_network_serving_manifest", AsyncMock(side_effect=resolve))
    monkeypatch.setattr(readers, "_result", Mock(side_effect=decode))
    return connection, connection.fetchrow, events


@pytest.mark.parametrize("compact,artifacts", [(False, False), (True, False), (True, True)])
async def test_office_page_guards_only_rendered_relations(monkeypatch, compact, artifacts):
    """Resolve one generation, then read its exact named office layout before decoding."""
    manifest = _manifest(compact=compact, artifacts=artifacts)
    connection, query_read, events = _office_spies(monkeypatch, manifest)
    caller_manifest = replace(manifest)
    result = await readers.read_network_provider_page(connection, NetworkAddressReadScope(caller_manifest, (11,), None))
    assert result["providers"] == [] and events == ["resolve", "data", "decode"]
    query, *arguments = query_read.await_args.args
    addresses, _ = readers._provider_addresses(manifest, (11,))
    assert addresses in query and manifest.schema_name in query
    assert ("WHERE canonical_network_ids && $1::text::integer[]" in query) is not compact
    assert arguments[0] == "{11}" and arguments[7] == manifest.generation_id
    query_read.assert_awaited_once()
    connection.acquire.assert_not_called()


@pytest.mark.parametrize("trusted", [False, True])
async def test_membership_page_uses_fresh_capability_and_only_consumed_pins(monkeypatch, trusted):
    manifest = _manifest(compact=True, artifacts=True)
    object.__setattr__(manifest, "_supports_membership_pages", trusted)
    connection, query_read, events = _office_spies(monkeypatch, manifest)
    caller_manifest = replace(manifest)
    object.__setattr__(caller_manifest, "_supports_membership_pages", True)
    await readers.read_network_provider_page(connection, NetworkAddressReadScope(caller_manifest, (11,), None))
    query = query_read.await_args.args[0]
    assert query.startswith("WITH identities AS MATERIALIZED") is trusted
    addresses, _ = readers._provider_addresses(manifest, (11,), location_lookup=trusted)
    assert addresses in query and events == ["resolve", "data", "decode"]


@pytest.mark.parametrize("network_search", [False, True])
@pytest.mark.parametrize("location_lookup", [False, True])
@pytest.mark.parametrize("selection", ["detail", "location", "geo"])
async def test_filtered_reads_only_bound_location_lookup_for_detail(
    monkeypatch, selection, location_lookup, network_search
):
    manifest = _manifest(compact=True, artifacts=True)
    object.__setattr__(manifest, "_supports_membership_pages", True)
    object.__setattr__(manifest, "_supports_location_lookup", location_lookup)
    if network_search:
        geo_rel = CompactAddressRelation("synthetic_geo", "network_geo_search")
        object.__setattr__(manifest.compact_layout, "_geo_search", geo_rel)
        object.__setattr__(manifest.compact_layout, "_network_search", True)
    connection, query_read, _ = _office_spies(monkeypatch, manifest)
    scope = NetworkAddressReadScope(manifest, (11,), None)
    if selection == "detail":
        with pytest.raises(readers.NetworkProviderNotFound):
            await readers.read_network_provider_detail(
                connection, scope, provider_system="npi", provider_id="1000000491"
            )
    else:
        filters = (
            readers.NetworkOfficeSelection(location_id=str(UUID(int=9)))
            if selection == "location"
            else readers.NetworkOfficeSelection(lat=10, long=20, radius_miles=1)
        )
        await readers.read_network_provider_page(connection, scope, office_filters=filters)
    query = query_read.await_args.args[0]
    has_geo_search = getattr(manifest.compact_layout, "network_search", None) is not None
    uses_bounded_location = selection == "location" and location_lookup
    uses_bounded_geo = selection == "geo" and location_lookup and has_geo_search
    bounded_detail = selection == "detail" and location_lookup
    if uses_bounded_location:
        assert query.startswith("WITH selected_memberships AS MATERIALIZED")
    elif uses_bounded_geo:
        assert query.startswith("WITH qualifying_location_keys AS MATERIALIZED")
        assert '"synthetic_geo"."network_geo_search"' in query
    else:
        assert query.startswith("WITH selected_addresses")
    assert ("UNION SELECT location_key FROM selected" in query) is bounded_detail
    uses_bounded_address_lookup = bounded_detail or uses_bounded_location or uses_bounded_geo
    addresses, _ = readers._provider_addresses(
        manifest,
        (11,),
        location_lookup=uses_bounded_address_lookup,
        columns=readers._PAGE_ADDRESS_COLUMNS if uses_bounded_address_lookup else None,
    )
    assert addresses in query


@pytest.mark.parametrize("missing", ["network_membership", "provider_location_binding", "all"])
async def test_missing_candidate_pins_refuse_before_data(monkeypatch, missing):
    """Missing named tables fail at the native query before any page can be decoded."""
    manifest = _manifest()
    connection, query_read, events = _office_spies(
        monkeypatch, manifest, guard_error=asyncpg.UndefinedTableError("missing named " + missing)
    )
    with pytest.raises(readers.NetworkProviderReadUnavailable):
        await readers.read_network_provider_page(connection, NetworkAddressReadScope(manifest, (11,), None))
    assert events == ["resolve", "data"]
    query_read.assert_awaited_once()
    readers._result.assert_not_called()


def _provider_page():
    """Build one valid provider and office for isolated response-boundary changes."""
    location_by_field = dict(
        location_id=str(UUID(int=9)),
        location_key="a" * 64,
        first_line="1 Example Street",
        second_line=None,
        city_name="Example City",
        state_name="CA",
        postal_code="90001",
        country_code="US",
        lat=10.0,
        long=20.0,
    )
    provider_by_field = dict(
        provider_system="npi",
        provider_id="1000000491",
        npi=1000000491,
        display_name="Example",
        locations=[location_by_field],
    )
    return dict(generation_id=7, total_count=1, providers=[provider_by_field])


@pytest.mark.parametrize(
    "changes,reason",
    [
        ({"provider_system": "unsupported"}, "identity"),
        ({"provider_system": "manual", "provider_id": str(UUID(int=0)), "npi": None}, "identity"),
        ({"provider_system": "manual", "provider_id": UUID(int=1).hex, "npi": None}, "identity"),
        ({"display_name": False}, "display"),
        ({"display_name": "x" * 513}, "display"),
        ({"display_name": "bad\x00name"}, "display"),
        ({"npi": True}, "NPI is unavailable"),
        ({"npi": 1000000000}, "NPI is unavailable"),
        ({"npi": 1000000004}, "NPI differs"),
    ],
)
async def test_invalid_provider_never_returns_a_partial_page(changes, reason):
    """One invalid provider rejects the whole page after a valid provider was decoded."""
    document = _provider_page()
    receipt_by_field = {"valid": True, "bounded": True, "result": json.dumps(document)}
    assert readers._result(receipt_by_field) == document
    document["providers"].append(_provider_page()["providers"][0] | changes)
    document["total_count"] = 2
    with pytest.raises(readers.NetworkProviderReadUnavailable, match=reason):
        readers._result(receipt_by_field | {"result": json.dumps(document)})


@pytest.mark.parametrize(
    "changes,reason",
    [
        ({"location_id": str(UUID(int=0))}, "display"),
        ({"location_key": "G" * 64}, "display"),
        ({"first_line": 1}, "display"),
        ({"first_line": "x" * 513}, "display"),
        ({"city_name": "bad\x00city"}, "display"),
        ({"lat": None}, "coordinates"),
        ({"long": None}, "coordinates"),
        ({"lat": True}, "coordinates"),
        ({"lat": float("nan")}, "coordinates"),
        ({"long": float("inf")}, "coordinates"),
        ({"lat": 91}, "coordinates"),
        ({"long": -181}, "coordinates"),
    ],
)
async def test_invalid_office_never_returns_a_partial_page(changes, reason):
    """Malformed office display or geometry rejects the complete bounded response."""
    document = _provider_page()
    receipt_by_field = {"valid": True, "bounded": True, "result": json.dumps(document)}
    assert readers._result(receipt_by_field) == document
    document["providers"][0]["locations"].append(_provider_page()["providers"][0]["locations"][0] | changes)
    with pytest.raises(readers.NetworkProviderReadUnavailable, match=reason):
        readers._result(receipt_by_field | {"result": json.dumps(document)})


@pytest.mark.parametrize("coordinates", [(None, None), (-90, -180), (90, 180)])
async def test_valid_office_coordinate_boundaries_are_preserved(coordinates):
    """Optional and inclusive endpoint coordinates remain valid without coercion."""
    document = _provider_page()
    location = document["providers"][0]["locations"][0]
    location["lat"], location["long"] = coordinates
    assert readers._result({"valid": True, "bounded": True, "result": json.dumps(document)}) == document


@pytest.mark.parametrize("pins", [[], (object(),)])
async def test_untyped_candidate_pins_refuse_before_data(monkeypatch, pins):
    """An obsolete inventory cannot bypass native access to the selected QName."""
    manifest = _manifest()
    object.__setattr__(manifest, "_candidate_relation_pins", pins)
    connection, query_read, events = _office_spies(
        monkeypatch, manifest, guard_error=asyncpg.InsufficientPrivilegeError("named data denied")
    )
    with pytest.raises(readers.NetworkProviderReadUnavailable):
        await readers.read_network_provider_page(connection, NetworkAddressReadScope(manifest, (11,), None))
    assert events == ["resolve", "data"]
    query_read.assert_awaited_once()
    readers._result.assert_not_called()


async def test_untyped_office_filter_refuses_before_reader_access():
    """A mapping cannot substitute for the typed office selection contract."""
    connection = SimpleNamespace(is_in_transaction=Mock())
    scope = NetworkAddressReadScope(_manifest(), (11,), None)
    with pytest.raises(readers.NetworkProviderReadError, match="Office selection is invalid"):
        await readers.read_network_provider_page(connection, scope, office_filters={"lat": 10})
    connection.is_in_transaction.assert_not_called()


@pytest.mark.parametrize("fast", [False, True])
async def test_guard_refusal_precedes_empty_result_and_cache(monkeypatch, fast):
    manifest = _manifest(compact=fast, artifacts=fast)
    object.__setattr__(manifest, "_supports_membership_pages", fast)
    connection, query_read, events = _office_spies(
        monkeypatch, manifest, guard_error=asyncpg.InsufficientPrivilegeError("named data denied")
    )
    cached_documents = []
    with pytest.raises(readers.NetworkProviderReadUnavailable):
        cached_documents.append(
            await readers.read_network_provider_page(connection, NetworkAddressReadScope(manifest, (11,), None))
        )
    assert cached_documents == [] and events == ["resolve", "data"]
    readers._result.assert_not_called()
    query_read.assert_awaited_once()


async def test_empty_detail_is_guarded_before_not_found(monkeypatch):
    manifest = _manifest()
    connection, query_read, events = _office_spies(monkeypatch, manifest)
    with pytest.raises(readers.NetworkProviderNotFound):
        await readers.read_network_provider_detail(
            connection,
            NetworkAddressReadScope(manifest, (11,), None),
            provider_system="npi",
            provider_id="1000000491",
        )
    assert events == ["resolve", "data", "decode"]
    query_read.assert_awaited_once()


async def test_cancellation_does_not_decode_result(monkeypatch):
    manifest = _manifest()
    connection, _, _ = _office_spies(monkeypatch, manifest, guard_error=asyncio.CancelledError())
    with pytest.raises(asyncio.CancelledError):
        await readers.read_network_provider_page(connection, NetworkAddressReadScope(manifest, (11,), None))
    readers._result.assert_not_called()


@pytest.mark.parametrize("providers", [False, True])
async def test_provider_only_projection_guards_real_tables(monkeypatch, providers):
    from tests.test_registry_source_inventory_provider_read import CONTROL, _fixture, _result, _spies

    fixture = _fixture()
    connection, resolver, approved, events = _spies(monkeypatch, fixture, receipt=_result(fixture, providers=providers))
    legacy = AsyncMock(side_effect=AssertionError("projection selected legacy Source hydration"))
    monkeypatch.setattr(provider_only, "_source_bindings", legacy)
    native_decode = provider_only._result

    def decode(receipt, *arguments):
        assert events == ["resolve", "candidate", "page"]
        return native_decode(receipt, *arguments)

    monkeypatch.setattr(provider_only, "_result", Mock(side_effect=decode))
    document = await provider_only.read_network_provider_only_page(connection, fixture.scope, control_schema=CONTROL)
    assert document["total_count"] == int(providers)
    assert connection.fetchrow.await_count == 2
    assert fixture.manifest.schema_name in connection.fetchrow.await_args.args[0]
    assert resolver.await_args.kwargs["api_read"] is True
    approved.assert_awaited_once_with(connection, fixture.manifest, control_schema=CONTROL)
    legacy.assert_not_awaited()


@pytest.mark.parametrize("failure_at", [1, 2])
async def test_provider_only_refusal_precedes_projection_decode(monkeypatch, failure_at):
    from tests.test_registry_source_inventory_provider_read import CONTROL, _fixture, _spies

    fixture = _fixture()
    phase = "candidate" if failure_at == 1 else "page"
    connection, _, _, events = _spies(monkeypatch, fixture, refusal_at=phase)
    decoder = Mock(side_effect=AssertionError("denied projection decoded"))
    monkeypatch.setattr(provider_only, "_result", decoder)
    with pytest.raises(readers.NetworkProviderReadUnavailable):
        await provider_only.read_network_provider_only_page(connection, fixture.scope, control_schema=CONTROL)
    assert events[-1] == phase and connection.fetchrow.await_count == failure_at
    decoder.assert_not_called()


async def test_canceled_provider_projection_never_decodes_or_exposes_partial_page(monkeypatch):
    from tests.test_registry_source_inventory_provider_read import CONTROL, _fixture, _spies

    fixture = _fixture()
    connection, _, _, events = _spies(monkeypatch, fixture)
    original = connection.fetchrow.side_effect
    entered = asyncio.Event()

    async def fetch(query, *arguments):
        if "network_membership_candidate" in query:
            return await original(query, *arguments)
        entered.set()
        await asyncio.Event().wait()

    connection.fetchrow.side_effect = fetch
    decoder = Mock(side_effect=AssertionError("canceled page was decoded"))
    monkeypatch.setattr(provider_only, "_result", decoder)
    task = asyncio.create_task(
        provider_only.read_network_provider_only_page(connection, fixture.scope, control_schema=CONTROL)
    )
    await entered.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    decoder.assert_not_called()
    assert events == ["resolve", "candidate"]
