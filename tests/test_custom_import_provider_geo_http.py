# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Closed HTTP-boundary regressions for imported provider geo pages only."""

from __future__ import annotations

import asyncio
import json
import uuid
from contextlib import asynccontextmanager
from dataclasses import replace
from types import SimpleNamespace

import pytest
from sanic import Blueprint, Sanic, response
from sqlalchemy import literal, select

from api import custom_import_provider_geo as geo
from api import custom_import_provider_geo_cursor as geo_cursor
from api import custom_import_read_http as transport
from api.custom_import_provider_sql import ProviderImportQuery, compile_npi_entity_relation
from api.endpoint import extension_reads
from api.provider_geo_sql import native_geo_entity_scope
from process.custom_import.read_contracts import (
    MAX_CURSOR_TTL_SECONDS,
    CustomImportReadCursorError,
    CustomImportReadRequestError,
    CustomImportReadUnavailableError,
    ExtensionReadAuthorization,
    PinnedReadTarget,
)
from process.custom_import.read_core import PreparedNpiEntityRelation, ReadFieldValue
from tests import test_custom_import_read_http as fixtures
from tests.test_custom_import_provider_http import _Session

_ADDRESS_A = "00000000-0000-4000-8000-000000000001"
_ADDRESS_B = "00000000-0000-4000-8000-000000000002"
_ADDRESS_C = "00000000-0000-4000-8000-000000000003"
_PINNED_TARGET = PinnedReadTarget(11, 101, 21, 31, "synthetic_profile")


def _native_query(**changes):
    native_query_by_name = {
        "lat": "40.0",
        "long": "-73.0",
        "radius": "5.0",
        "limit": "3",
        "include_total": "true",
        "view": "card",
    }
    native_query_by_name.update(changes)
    return native_query_by_name


def _body(**changes):
    request_document_by_name = {
        "target": fixtures._TARGET,
        "native_query": _native_query(),
        "context": [{"field_id": "region", "operator": "eq", "value": "north"}],
        "filters": [],
        "order": [{"field_id": "metric", "direction": "desc"}],
        "require_match": False,
        "include_filter": True,
    }
    request_document_by_name.update(changes)
    return transport._canonical_json_bytes(request_document_by_name)


def _request(body=None, **changes):
    body = _body() if body is None else body
    request = SimpleNamespace(
        body=body,
        headers=fixtures._provider_headers(body=body, path=geo.CUSTOM_IMPORT_PROVIDER_GEO_PATH),
        method="POST",
        path=geo.CUSTOM_IMPORT_PROVIDER_GEO_PATH,
        query_string="",
    )
    for name, value in changes.items():
        setattr(request, name, value)
    return request


def _provider(npi, address_key):
    return {"npi": npi, "address_key": address_key, "latitude": 40.25}


def _geo_reply(items, *, has_more=False, anchor=None, total_count=None):
    return response.json(
        {
            "items": items,
            "total_count": len(items) + int(has_more) if total_count is None else total_count,
            "next_cursor": None,
            "has_more": has_more,
            "result_identity": ["npi", "address_key"],
            "_custom_import_next_anchor": anchor,
        }
    )


def _install_snapshot(monkeypatch, session):
    fixtures._install_keyring(monkeypatch, session)

    @asynccontextmanager
    async def bounded(same_session, *, timeout_ms):
        assert same_session is session and timeout_ms > 0
        session.events.append("bounded")
        yield

    async def resolve(same_session, target):
        assert same_session is session
        session.events.append("resolve")
        return await fixtures._resolved_target(same_session, target)

    monkeypatch.setattr(geo, "_bounded_read_window", bounded)
    monkeypatch.setattr(transport, "_resolve_pinned_target", resolve)


def _install_geo_service(monkeypatch, session, *, imported_items=None, finality_failure=False, filters=()):
    """Bind the synthetic import preparation and hydration to one session."""

    _install_snapshot(monkeypatch, session)
    observed_calls_by_name = {"hydration": [], "prepared": []}

    class PreparedGeoReadService:
        def __init__(self, *, authorizer):
            self.authorizer = authorizer

        async def prepare_npi_entity_relation(self, same_session, *, authorization, target, query):
            assert same_session is session and target == _PINNED_TARGET
            assert isinstance(authorization, ExtensionReadAuthorization)
            assert type(query.require_match) is bool
            assert self.authorizer.authorize(authorization, target=target) is not None
            assert query.context_filters[0].value == "north"
            assert tuple((term.field_id, term.operator, term.value) for term in query.filters) == filters
            session.events.append("prepare")
            prepared = PreparedNpiEntityRelation(
                select(literal("1104212877").label("entity_value"), literal(5).label("sort_0")),
                query.order_terms or (),
                "b" * 64,
                "a" * 64,
            )
            observed_calls_by_name["prepared"].append(prepared)
            return prepared

        async def hydrate_npi_page(self, same_session, **kwargs):
            assert same_session is session
            session.events.append("hydrate")
            observed_calls_by_name["hydration"].append(kwargs)
            return imported_items or {}

    async def finality(same_session, target):
        assert same_session is session and target == _PINNED_TARGET
        session.events.append("finality")
        if finality_failure:
            raise CustomImportReadUnavailableError("synthetic ineligible generation")

    monkeypatch.setattr(geo, "CustomImportReadService", PreparedGeoReadService)
    monkeypatch.setattr(geo, "verify_published_generation", finality)
    return observed_calls_by_name


async def _prepare_geo_cursor(prepare_cursor, session, native_args):
    """Supply the normalized private geo values the native helper would bind."""

    return await prepare_cursor(
        session=session,
        address_table_sql="mrf.entity_address_unified",
        query_parameters={
            "in_lat": float(native_args.get("lat")),
            "in_long": float(native_args.get("long")),
            "radius": float(native_args.get("radius")),
        },
        taxonomy_conditions="1=1",
        extra_clause="",
        ilike_clause="",
        primary_only=True,
        use_taxonomy_filter=False,
        geo_precision_clause="precision-v1",
        geo_type_clause="type-v1",
        limit=int(native_args.get("limit")),
    )


def _cursor_binding(*, scope="a" * 64, native_args=None, trusted_now=100):
    session = object()
    prepared = PreparedNpiEntityRelation(select(literal("1104212877").label("entity_value")), (), "b" * 64, scope)
    context = ProviderImportQuery(prepared, compile_npi_entity_relation(prepared.statement), False)
    binding = geo._GeoCursorBinding(
        session,
        _PINNED_TARGET,
        context,
        geo._parse_geo_native_query(native_args or _native_query()),
        b"synthetic-geo-cursor-key-32-bytes!",
        trusted_now,
    )
    return session, binding


def _assert_geo_inclusion(response_document, native_rows, observed_calls_by_name, include_filter, require_match):
    assert [
        {
            field_name: field_value
            for field_name, field_value in provider_document.items()
            if field_name != "custom_import"
        }
        for provider_document in response_document["items"]
    ] == native_rows
    assert response_document["total_count"] == 4 and response_document["has_more"] is True
    assert response_document["result_identity"] == ["npi", "address_key"]
    if include_filter:
        assert response_document["items"][0]["custom_import"]["target"] == fixtures._TARGET
        assert response_document["items"][1]["custom_import"]["root_fields"][0]["value"] == 7
        assert response_document["items"][0]["custom_import"] == response_document["items"][1]["custom_import"]
        assert response_document["items"][0]["custom_import"]["children"][0]["fields"][0]["value"] == 3
        if not require_match:
            assert response_document["items"][2]["custom_import"] is None
        hydration_by_name = observed_calls_by_name["hydration"][0]
        assert hydration_by_name["entity_values"] == tuple(
            dict.fromkeys(str(provider_document["npi"]) for provider_document in native_rows)
        )
        assert hydration_by_name["prepared"] is observed_calls_by_name["prepared"][0]
    else:
        assert response_document["items"] == native_rows
        assert observed_calls_by_name["hydration"] == []


async def _bind_cursor(binding, session, *, geo_precision_clause="precision-v1", geo_type_clause="type-v1"):
    return await binding.prepare(
        session=session,
        address_table_sql="mrf.entity_address_unified",
        query_parameters={"in_lat": 40.0, "in_long": -73.0, "radius": 5.0},
        taxonomy_conditions="1=1",
        extra_clause="",
        ilike_clause="",
        primary_only=True,
        use_taxonomy_filter=False,
        geo_precision_clause=geo_precision_clause,
        geo_type_clause=geo_type_clause,
        limit=3,
    )


def test_geo_native_query_is_closed_bounded_and_forces_exact_total():
    args = geo._parse_geo_native_query(_native_query(limit="50", state="IL"))
    assert args.get("include_total") == "true"
    assert args.get("limit") == "50"
    assert args.get("state") == "IL"
    no_total_args = geo._parse_geo_native_query(_native_query(limit="50", include_total="false"))
    assert no_total_args.get("include_total") == "false"
    zero_total_args = geo._parse_geo_native_query(_native_query(limit="50", include_total="0"))
    assert zero_total_args.get("include_total") == "false"
    for document in (
        _native_query(limit="51"),
        _native_query(include_total="no"),
        _native_query(start="0"),
        _native_query(lat=40.0),
    ):
        with pytest.raises(CustomImportReadRequestError):
            geo._parse_geo_native_query(document)


def test_geo_payload_enforces_nullable_total_when_include_total_is_false():
    body = json.dumps(
        {
            "items": [{"npi": 1000000001, "address_key": "00000000-0000-0000-0000-000000000001"}],
            "total_count": None,
            "next_cursor": None,
            "has_more": False,
            "result_identity": ["npi", "address_key"],
            "_custom_import_next_anchor": None,
        }
    ).encode()
    payload = geo._geo_payload(body, 5, include_total=False)
    assert payload["total_count"] is None
    with pytest.raises(CustomImportReadUnavailableError):
        geo._geo_payload(body, 5, include_total=True)
    numeric_body = json.dumps(
        {
            "items": [{"npi": 1000000001, "address_key": "00000000-0000-0000-0000-000000000001"}],
            "total_count": 1,
            "next_cursor": None,
            "has_more": False,
            "result_identity": ["npi", "address_key"],
            "_custom_import_next_anchor": None,
        }
    ).encode()
    with pytest.raises(CustomImportReadUnavailableError):
        geo._geo_payload(numeric_body, 5, include_total=False)


@pytest.mark.asyncio
@pytest.mark.parametrize("include_filter", [False, True])
async def test_geo_transport_rejects_before_storage(monkeypatch, include_filter):
    fixtures._install_keyring(monkeypatch)
    request = _request(_body(include_filter=include_filter))
    request.headers[transport.CUSTOM_IMPORT_READ_SIGNATURE_HEADER] = "A" * 43

    class NoStorage:
        def in_transaction(self):
            raise AssertionError("invalid transport reached storage")

    reply = await geo.serve_custom_import_provider_geo(request, NoStorage())

    assert reply.status == 404
    assert reply.headers["cache-control"] == "private, no-store"


@pytest.mark.asyncio
async def test_geo_rejects_closed_body_route_and_query_before_storage(monkeypatch):
    fixtures._install_keyring(monkeypatch)
    canonical = _body()
    noncanonical = json.dumps(json.loads(canonical), separators=(", ", ": "), sort_keys=True).encode("ascii")
    requests = (
        _request(_body(extra="unexpected")),
        _request(noncanonical),
        _request(method="GET"),
        _request(path="/api/v1/extensions/custom-import/providers"),
        _request(query_string="native=untrusted"),
    )
    for request in requests:
        session = _Session()
        reply = await geo.serve_custom_import_provider_geo(request, session)
        assert reply.status == 404
        assert session.events == []


@pytest.mark.asyncio
@pytest.mark.parametrize("include_filter", [False, True])
@pytest.mark.parametrize("require_match", [False, True])
async def test_geo_inclusion_keeps_native_page_and_private_anchor(monkeypatch, include_filter, require_match):
    session = _Session()
    imported_item = SimpleNamespace(
        root_fields=(ReadFieldValue("metric", "integer", "value", 7),),
        context_fields=(ReadFieldValue("region", "string", "value", "north"),),
        children=(SimpleNamespace(collection="facts", fields=(ReadFieldValue("score", "integer", "value", 3),)),),
    )
    observed_calls_by_name = _install_geo_service(
        monkeypatch,
        session,
        imported_items={"1104212877": imported_item},
        filters=(("metric", "gt", "5"),) if require_match else (),
    )
    observed_bindings = []
    native_rows = [_provider(1104212877, _ADDRESS_A), _provider(1104212877, _ADDRESS_B)]
    if not require_match:
        native_rows.append(_provider("1000000000", _ADDRESS_C))
    anchor_parts = [str(native_rows[-1]["npi"]), native_rows[-1]["address_key"]]

    async def page(request, *, native_args, import_context, prepare_cursor, native_scope_preparer):
        assert request.path == geo.CUSTOM_IMPORT_PROVIDER_GEO_PATH
        assert native_args.get("include_total") == "true"
        assert import_context.prepared is observed_calls_by_name["prepared"][0]
        assert import_context.require_match is require_match
        assert callable(native_scope_preparer)
        assert await _prepare_geo_cursor(prepare_cursor, session, native_args) is None
        observed_bindings.append(prepare_cursor.__self__)
        return _geo_reply(native_rows, has_more=True, anchor=anchor_parts, total_count=4)

    monkeypatch.setattr(geo, "_geo_page", page)
    body = _body(
        include_filter=include_filter,
        require_match=require_match,
        filters=[{"field_id": "metric", "operator": "gt", "value": "5"}] if require_match else [],
    )
    reply = await geo.serve_custom_import_provider_geo(_request(body), session)

    assert reply.status == 200
    response_document = json.loads(reply.body)
    _assert_geo_inclusion(response_document, native_rows, observed_calls_by_name, include_filter, require_match)
    assert "_custom_import_next_anchor" not in response_document
    binding = observed_bindings[0]
    cursor = geo_cursor.open_geo_cursor(
        response_document["next_cursor"],
        secret=binding.secret,
        pinned_target=_PINNED_TARGET,
        query_fingerprint=binding.query_fingerprint,
        authorization_scope_sha256=binding.import_context.prepared.authorization_scope_sha256,
        trusted_now=binding.trusted_now,
    )
    assert [cursor.anchor_npi, cursor.anchor_address_key] == anchor_parts
    assert cursor.expires_at == binding.trusted_now + MAX_CURSOR_TTL_SECONDS
    assert binding.session is session
    expected_events = ["begin", "snapshot", "bounded", "resolve", "prepare"]
    assert session.events == expected_events + (["hydrate"] if include_filter else []) + ["finality", "end"]


@pytest.mark.asyncio
@pytest.mark.parametrize("require_match", [False, True])
async def test_geo_scope_preserves_cursor_binding_and_exact_hydration(monkeypatch, require_match):
    session = _Session()
    observed = _install_geo_service(monkeypatch, session)
    scoped_relations = []

    async def page(_request, *, native_args, import_context, prepare_cursor, native_scope_preparer):
        preparer = native_scope_preparer.__self__
        original = import_context.prepared
        scoped = replace(original, statement=select(literal("1104212877").label("entity_value")))

        async def scope(same_session, **arguments):
            assert same_session is session and arguments["prepared"] is original
            assert arguments["query"] is preparer.query
            assert arguments["use_default_roots"] is require_match
            assert "native_eligible_geo" in str(arguments["native_entity_scope"])
            return scoped

        preparer.service.scope_npi_entity_relation = scope
        assert not import_context.has_native_scope
        context = await native_scope_preparer(native_geo_entity_scope())
        assert context.has_native_scope
        assert context.prepared is scoped and preparer.prepared is scoped
        assert await _prepare_geo_cursor(prepare_cursor, session, native_args) is None
        assert prepare_cursor.__self__.scope_preparer.prepared is scoped
        assert scoped.query_fingerprint == original.query_fingerprint
        scoped_relations.append(scoped)
        return _geo_reply([])

    monkeypatch.setattr(geo, "_geo_page", page)
    reply = await geo.serve_custom_import_provider_geo(_request(_body(require_match=require_match)), session)

    assert reply.status == 200 and not session.rolled_back
    assert observed["hydration"][0]["prepared"] is scoped_relations[0]
    assert observed["hydration"][0]["entity_values"] == ()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("row_count", "field_bytes", "status"),
    [(25, 300, 200), (50, 300, 200), (25, 262144, 503)],
)
async def test_complete_geo_page_counts_each_address_in_finite_envelope(monkeypatch, row_count, field_bytes, status):
    session = _Session()
    imported = SimpleNamespace(
        root_fields=(),
        context_fields=(),
        children=tuple(
            SimpleNamespace(
                collection="facts",
                fields=(ReadFieldValue("text", "string", "value", "x" * field_bytes),),
            )
            for _ in range(42)
        ),
    )
    observed = _install_geo_service(monkeypatch, session, imported_items={"1104212877": imported})
    provider_rows = [_provider(1104212877, str(uuid.UUID(int=index + 1))) for index in range(row_count)]

    async def page(request, *, native_args, import_context, prepare_cursor, native_scope_preparer):
        assert await _prepare_geo_cursor(prepare_cursor, session, native_args) is None
        return _geo_reply(provider_rows)

    monkeypatch.setattr(geo, "_geo_page", page)
    reply = await geo.serve_custom_import_provider_geo(
        _request(_body(native_query=_native_query(limit=str(row_count)))), session
    )
    assert reply.status == status
    assert len(observed["hydration"]) == 1
    assert observed["hydration"][0]["entity_values"] == ("1104212877",)
    if status == 200:
        response_document = json.loads(reply.body)
        assert transport._MAX_RESPONSE_BYTES < len(reply.body) <= (row_count + 1) * transport._MAX_RESPONSE_BYTES
        assert (
            response_document["total_count"] == row_count
            and response_document["has_more"] is False
            and response_document["next_cursor"] is None
        )
        assert [provider_document["address_key"] for provider_document in response_document["items"]] == [
            provider_document["address_key"] for provider_document in provider_rows
        ]
        assert all(
            provider_document["custom_import"] == response_document["items"][0]["custom_import"]
            for provider_document in response_document["items"]
        )
        assert all(
            len(provider_document["custom_import"]["children"]) == 42
            for provider_document in response_document["items"]
        )
    else:
        assert session.rolled_back and len(reply.body) < 256


@pytest.mark.asyncio
async def test_geo_order_only_retains_native_absence(monkeypatch):
    session = _Session()
    _install_geo_service(monkeypatch, session)

    async def page(_request, *, native_args, prepare_cursor, **_kwargs):
        assert await _prepare_geo_cursor(prepare_cursor, session, native_args) is None
        return _geo_reply([_provider(1104212877, _ADDRESS_A)])

    monkeypatch.setattr(geo, "_geo_page", page)
    reply = await geo.serve_custom_import_provider_geo(_request(_body(filters=[])), session)

    assert reply.status == 200
    assert json.loads(reply.body)["items"][0]["custom_import"] is None


@pytest.mark.asyncio
async def test_geo_missing_required_import_match_never_returns_native_row(monkeypatch):
    session = _Session()
    _install_geo_service(monkeypatch, session)

    async def page(_request, *, native_args, prepare_cursor, **_kwargs):
        assert await _prepare_geo_cursor(prepare_cursor, session, native_args) is None
        return _geo_reply([_provider(1104212877, _ADDRESS_A)])

    monkeypatch.setattr(geo, "_geo_page", page)
    reply = await geo.serve_custom_import_provider_geo(_request(_body(order=None, require_match=True)), session)

    assert reply.status == 503 and session.rolled_back
    assert b'"items"' not in reply.body


@pytest.mark.asyncio
async def test_geo_cursor_binds_scope_normalized_values_and_original_ttl():
    session, initial = _cursor_binding()
    assert await _bind_cursor(initial, session) is None
    token = initial.next_cursor(["1000000000", _ADDRESS_C])
    assert token is not None

    continuation_session, continuation = _cursor_binding(native_args=_native_query(cursor=token), trusted_now=150)
    assert await _bind_cursor(continuation, continuation_session) == ("1000000000", _ADDRESS_C)
    renewed = continuation.next_cursor(["1000000001", _ADDRESS_A])
    state = geo_cursor.open_geo_cursor(
        renewed,
        secret=b"synthetic-geo-cursor-key-32-bytes!",
        pinned_target=_PINNED_TARGET,
        query_fingerprint=continuation.query_fingerprint,
        authorization_scope_sha256="a" * 64,
        trusted_now=150,
    )
    assert (state.issued_at, state.expires_at) == (100, 100 + MAX_CURSOR_TTL_SECONDS)

    scope_session, changed_scope = _cursor_binding(scope="c" * 64, native_args=_native_query(cursor=token))
    with pytest.raises(CustomImportReadCursorError):
        await _bind_cursor(changed_scope, scope_session)
    values_session, changed_values = _cursor_binding(native_args=_native_query(cursor=token))
    with pytest.raises(CustomImportReadCursorError):
        await _bind_cursor(changed_values, values_session, geo_precision_clause="precision-v2")
    type_session, changed_type = _cursor_binding(native_args=_native_query(cursor=token))
    with pytest.raises(CustomImportReadCursorError):
        await _bind_cursor(changed_type, type_session, geo_type_clause="type-v2")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "page_factory",
    [
        pytest.param(lambda: response.json({"items": []}), id="malformed-envelope"),
        pytest.param(
            lambda: response.raw(b"x" * (transport._MAX_RESPONSE_BYTES + 1), status=200),
            id="oversized-response",
        ),
    ],
)
async def test_geo_malformed_or_unbounded_native_reply_fails_closed(monkeypatch, page_factory):
    session = _Session()
    _install_geo_service(monkeypatch, session)

    async def page(*_args, **_kwargs):
        return page_factory()

    monkeypatch.setattr(geo, "_geo_page", page)
    reply = await geo.serve_custom_import_provider_geo(_request(), session)

    assert reply.status == 503 and session.rolled_back
    assert len(reply.body) < 256
    assert "hydrate" not in session.events


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("provider_address_key", "anchor_address_key"),
    [
        pytest.param(_ADDRESS_A, _ADDRESS_B, id="wrong-last-address"),
        pytest.param("not-a-uuid", "not-a-uuid", id="malformed-uuid"),
    ],
)
async def test_geo_rejects_mismatched_or_malformed_private_anchor_as_unavailable(
    monkeypatch, provider_address_key, anchor_address_key
):
    session = _Session()
    _install_geo_service(monkeypatch, session)

    async def page(_request, *, native_args, prepare_cursor, **_kwargs):
        assert await _prepare_geo_cursor(prepare_cursor, session, native_args) is None
        return _geo_reply(
            [_provider(1104212877, provider_address_key)],
            has_more=True,
            anchor=["1104212877", anchor_address_key],
        )

    monkeypatch.setattr(geo, "_geo_page", page)
    reply = await geo.serve_custom_import_provider_geo(_request(), session)

    assert reply.status == 503
    assert reply.headers["cache-control"] == "private, no-store"
    assert "hydrate" not in session.events


@pytest.mark.asyncio
@pytest.mark.parametrize("include_filter", [False, True])
async def test_geo_finality_failure_never_exposes_native_page(monkeypatch, include_filter):
    session = _Session()
    _install_geo_service(monkeypatch, session, finality_failure=True)

    async def page(_request, *, native_args, prepare_cursor, **_kwargs):
        assert await _prepare_geo_cursor(prepare_cursor, session, native_args) is None
        return _geo_reply([])

    monkeypatch.setattr(geo, "_geo_page", page)
    reply = await geo.serve_custom_import_provider_geo(_request(_body(include_filter=include_filter)), session)

    assert reply.status == 503 and session.rolled_back
    assert b'"items"' not in reply.body
    assert session.events[-2:] == ["finality", "end"]


@pytest.mark.asyncio
async def test_geo_external_cancellation_rolls_back_and_propagates(monkeypatch):
    session = _Session()
    _install_geo_service(monkeypatch, session)

    async def cancelled_page(*_args, **_kwargs):
        raise asyncio.CancelledError()

    monkeypatch.setattr(geo, "_geo_page", cancelled_page)
    with pytest.raises(asyncio.CancelledError):
        await geo.serve_custom_import_provider_geo(_request(), session)

    assert session.events[-1] == "end"
    assert session.rolled_back
    assert "finality" not in session.events


@pytest.mark.asyncio
async def test_registered_geo_route_forwards_the_bound_session(monkeypatch):
    session = object()
    observed_calls = []

    async def serve(request, candidate_session):
        observed_calls.append((request.method, request.path, candidate_session))
        return response.json({"ok": True})

    monkeypatch.setattr(extension_reads, "serve_custom_import_provider_geo", serve)
    app = Sanic(f"custom-import-provider-geo-route-{uuid.uuid4().hex}")

    @app.middleware("request")
    async def bind(request):
        request.ctx.sa_session = session

    app.blueprint(Blueprint.group([extension_reads.blueprint], version_prefix="/api/v"))
    _request, result = await app.asgi_client.post(geo.CUSTOM_IMPORT_PROVIDER_GEO_PATH, data=_body())

    assert result.status_code == 200
    assert result.json == {"ok": True}
    assert observed_calls == [("POST", geo.CUSTOM_IMPORT_PROVIDER_GEO_PATH, session)]


@pytest.mark.asyncio
async def test_geo_legacy_body_cap_precedes_signature_and_snapshot(monkeypatch):
    from unittest.mock import Mock

    verifier = Mock(wraps=transport._verify_provider_transport)
    monkeypatch.setattr(transport, "_verify_provider_transport", verifier)
    session = _Session()
    fixtures._install_keyring(monkeypatch, session)
    body = _body()
    request = _request(body)
    monkeypatch.setattr(transport, "_MAX_BODY_BYTES", len(body) - 1)
    reply = await geo.serve_custom_import_provider_geo(request, session)
    assert reply.status == 404 and session.events == []

    verifier.assert_not_called()


@pytest.mark.parametrize("items,anchor", [([{"npi": "invalid"}], None), ([], ["1000000001", _ADDRESS_A])])
def test_geo_payload_rejects_invalid_npi_or_unexpected_final_anchor(items, anchor):
    body = _geo_reply(items, anchor=anchor).body
    with pytest.raises(CustomImportReadUnavailableError):
        geo._geo_payload(body, 3)


@pytest.mark.asyncio
async def test_geo_cursor_stays_valid_across_inline_and_exists_source_count_filters():
    """Custom-import geo cursors remain openable across inline and EXISTS source-count filters."""
    from api.provider_geo_sql import nearby_extra_clauses

    legacy_filter = (
        "EXISTS (SELECT 1 FROM mrf.entity_address_unified source_address "
        "WHERE source_address.location_key = a.location_key AND source_address.source_count >= 2)"
    )
    legacy_extra, _ = nearby_extra_clauses([legacy_filter], None, 1)
    inline_extra, _ = nearby_extra_clauses(["a.source_count >= 2"], None, 1)

    legacy_session, legacy_binding = _cursor_binding(
        native_args={"lat": "41.8", "long": "-87.6", "limit": "5", "min_address_sources": "2"}
    )
    assert (
        await legacy_binding.prepare(
            session=legacy_session,
            address_table_sql="mrf.entity_address_unified",
            query_parameters={"min_address_sources": 2},
            extra_clause=legacy_extra,
        )
        is None
    )
    token = legacy_binding.next_cursor(["1104212877", _ADDRESS_A])
    assert token

    inline_session, inline_binding = _cursor_binding(
        native_args={"lat": "41.8", "long": "-87.6", "limit": "5", "min_address_sources": "2", "cursor": token},
        trusted_now=110,
    )
    anchor = await inline_binding.prepare(
        session=inline_session,
        address_table_sql="mrf.entity_address_unified",
        query_parameters={"min_address_sources": 2},
        extra_clause=inline_extra,
    )
    assert anchor == ("1104212877", _ADDRESS_A)

    mismatched_session, mismatched_binding = _cursor_binding(
        native_args={"lat": "41.8", "long": "-87.6", "limit": "5", "min_address_sources": "3", "cursor": token},
        trusted_now=110,
    )
    other_extra, _ = nearby_extra_clauses(["a.source_count >= 3"], None, 1)
    with pytest.raises(CustomImportReadCursorError):
        await mismatched_binding.prepare(
            session=mismatched_session,
            address_table_sql="mrf.entity_address_unified",
            query_parameters={"min_address_sources": 3},
            extra_clause=other_extra,
        )


def _dual_order_import_payload(**overrides):
    """Build a canonical dual-import geo request body with secondary order_import."""
    payload = {
        "context": [],
        "filters": [{"field_id": "metric", "operator": "gt", "value": "5"}],
        "include_filter": False,
        "native_query": {"lat": "40.0", "long": "-73.0", "radius": "25.0", "limit": "5", "include_total": "true"},
        "order": [{"direction": "desc", "field_id": "is_featured", "source": "order_import"}],
        "order_import": {
            "authorization_scope_sha256": "b" * 64,
            "target": {
                "dataset_key": "featured_import",
                "definition_revision_id": 21,
                "generation_id": 22,
                "profile_id": "default",
                "schema_revision_id": 23,
            },
        },
        "require_match": True,
        "target": fixtures._TARGET,
    }
    payload.update(overrides)
    return transport._canonical_json_bytes(payload)


def test_parse_provider_request_accepts_dual_order_import_only_on_geo():
    """Secondary order_import is admitted for geo requests and rejected on non-geo or malformed payloads."""
    from api import custom_import_provider_http as provider_http

    parsed = provider_http._parse_provider_request(
        _dual_order_import_payload(),
        native_query_parser=geo._parse_geo_native_query,
        allow_managed_collection=True,
        collection_kind="geo",
    )
    assert parsed.order_terms is None
    assert parsed.order_import is not None and parsed.order_import.target.dataset_key == "featured_import"
    assert len(parsed.composed_order) == 1 and parsed.composed_order[0][0] == "order_import"

    with pytest.raises(transport.CustomImportReadTransportError):
        provider_http._parse_provider_request(_dual_order_import_payload(), collection_kind="list")

    no_secondary_term = _dual_order_import_payload(
        order=[{"direction": "desc", "field_id": "metric", "source": "primary"}]
    )
    with pytest.raises(transport.CustomImportReadTransportError):
        provider_http._parse_provider_request(
            no_secondary_term, native_query_parser=geo._parse_geo_native_query, collection_kind="geo"
        )


def _install_dual_geo_stubs(monkeypatch, session):
    """Install primary + secondary CustomImportReadService stubs for dual-import geo HTTP tests."""
    from process.custom_import.read_contracts import PinnedReadTarget
    from process.custom_import.read_core import PreparedNpiEntityRelation, ReadOrderTerm

    _install_snapshot(monkeypatch, session)
    secondary_pinned = PinnedReadTarget(99, 22, 21, 23, "default")
    verified_targets: list[PinnedReadTarget] = []

    async def resolve_target(_session, raw_target):
        session.events.append(f"resolve:{raw_target.dataset_key}")
        return secondary_pinned if raw_target.dataset_key == "featured_import" else _PINNED_TARGET

    async def verify_finality(_session, pinned):
        verified_targets.append(pinned)

    class DualService:
        def __init__(self, authorizer):
            self.authorizer = authorizer

        async def prepare_npi_entity_relation(self, _session, *, authorization, target, query):
            assert self.authorizer.authorize(authorization, target=target) is not None
            if target == secondary_pinned:
                assert query.require_match is False and query.filters == ()
                stmt = select(literal("1104212877").label("entity_value"), literal(True).label("sort_0"))
                return PreparedNpiEntityRelation(
                    stmt,
                    (ReadOrderTerm("is_featured", "desc", "last"),),
                    "2" * 64,
                    "b" * 64,
                    False,
                    order_absent_defaults=(False,),
                )
            return PreparedNpiEntityRelation(
                select(literal("1104212877").label("entity_value")), (), "1" * 64, "a" * 64, True
            )

        async def scope_npi_entity_relation(
            self,
            _session,
            *,
            authorization,
            pinned_target,
            prepared,
            query,
            native_entity_scope,
            use_default_roots=False,
        ):
            expected_cte = "primary_selected_geo" if pinned_target == secondary_pinned else "native_eligible_geo"
            assert expected_cte in str(native_entity_scope)
            return prepared

    monkeypatch.setattr(transport, "_resolve_pinned_target", resolve_target)
    monkeypatch.setattr(geo, "CustomImportReadService", DualService)
    monkeypatch.setattr(geo, "verify_published_generation", verify_finality)
    return secondary_pinned, verified_targets


@pytest.mark.asyncio
async def test_geo_dual_order_import_resolves_scopes_verifies_both_and_pins_cursor(monkeypatch):
    """Dual-import geo prepares both services, scopes secondary to primary_selected_geo, and pins both in cursor."""
    session = _Session()
    fixtures._install_keyring(monkeypatch, session)
    secondary_pinned, verified_targets = _install_dual_geo_stubs(monkeypatch, session)
    observed_bindings = []

    async def page(_request, *, native_args, import_context, prepare_cursor, native_scope_preparer):
        scoped_ctx = await native_scope_preparer(native_geo_entity_scope())
        assert scoped_ctx.has_secondary_order and scoped_ctx.has_native_scope
        assert (
            len(scoped_ctx.effective_order_terms) == 1 and scoped_ctx.effective_order_terms[0].absent_default is False
        )
        assert await _prepare_geo_cursor(prepare_cursor, session, native_args) is None
        observed_bindings.append(prepare_cursor.__self__)
        return _geo_reply([_provider(1104212877, _ADDRESS_A)], has_more=True, anchor=["1104212877", _ADDRESS_A])

    monkeypatch.setattr(geo, "_geo_page", page)
    reply = await geo.serve_custom_import_provider_geo(_request(_dual_order_import_payload()), session)

    assert reply.status == 200 and verified_targets == [_PINNED_TARGET, secondary_pinned]
    response_doc = json.loads(reply.body)
    binding = observed_bindings[0]
    opened = geo_cursor.open_geo_cursor(
        response_doc["next_cursor"],
        secret=binding.secret,
        pinned_target=_PINNED_TARGET,
        query_fingerprint=binding.query_fingerprint,
        authorization_scope_sha256=geo._cursor_scope_digest("a" * 64, "b" * 64),
        trusted_now=binding.trusted_now,
    )
    assert opened.anchor_npi == "1104212877"
    with pytest.raises(CustomImportReadCursorError):
        geo_cursor.open_geo_cursor(
            response_doc["next_cursor"],
            secret=binding.secret,
            pinned_target=_PINNED_TARGET,
            query_fingerprint=binding.query_fingerprint,
            authorization_scope_sha256=geo._cursor_scope_digest("a" * 64, "c" * 64),
            trusted_now=binding.trusted_now,
        )
