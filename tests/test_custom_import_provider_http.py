# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Signed provider composition cannot bypass scope, snapshot, or exact totals."""

import asyncio
import json
import uuid
from contextlib import asynccontextmanager
from dataclasses import replace
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest
from sanic import Blueprint, Sanic, response
from sanic.exceptions import InvalidUsage
from sqlalchemy import literal, select

from api import custom_import_provider_http as provider_http
from api import custom_import_read_http as transport
from api.endpoint import extension_reads
from api.provider_list_sql import _provider_native_entity_scope
from process.custom_import.read_contracts import CustomImportReadRequestError, CustomImportReadUnavailableError
from process.custom_import.read_core import EntityFamilySet, PreparedNpiEntityRelation, ReadChild, ReadFieldValue
from tests import custom_import_grouped_support as grouped_fixture
from tests import test_custom_import_read_http as fixtures
from tests.openapi_route_contract_support import load_openapi_document


def _body(**changes):
    body_map = {
        "target": fixtures._TARGET,
        "native_query": {"name_like": ["Synthetic", "Example"]},
        "context": [{"field_id": "region", "operator": "eq", "value": "north"}],
        "filters": [],
        "order": [{"field_id": "metric", "direction": "desc"}],
        "require_match": False,
        "include_filter": True,
    }
    body_map.update(changes)
    return transport._canonical_json_bytes(body_map)


def _request(body=None, **changes):
    body = _body() if body is None else body
    request = SimpleNamespace(
        body=body,
        headers=fixtures._provider_headers(body=body, path=provider_http.CUSTOM_IMPORT_PROVIDERS_PATH),
        method="POST",
        path=provider_http.CUSTOM_IMPORT_PROVIDERS_PATH,
        query_string="",
    )
    for name, value in changes.items():
        setattr(request, name, value)
    return request


class _Session:
    def __init__(self, *, already_active=False):
        self.events = []
        self.already_active = already_active
        self.rolled_back = False

    def in_transaction(self):
        return self.already_active

    @asynccontextmanager
    async def begin(self):
        self.events.append("begin")
        try:
            yield self
        except BaseException:
            self.rolled_back = True
            raise
        finally:
            self.events.append("end")

    async def execute(self, statement):
        assert str(statement) == "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"
        self.events.append("snapshot")


def _install_window(monkeypatch, session):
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

    monkeypatch.setattr(provider_http, "_bounded_read_window", bounded)
    monkeypatch.setattr(transport, "_resolve_pinned_target", resolve)


def _install(
    monkeypatch,
    session,
    *,
    page_failure=None,
    finality_failure=False,
    page_rows=None,
    imported_items=None,
    require_match=False,
    effective_require_match=None,
):
    """Bind synthetic native results and import hydration to one session."""

    _install_window(monkeypatch, session)
    effective_membership = require_match if effective_require_match is None else effective_require_match

    class PreparedProviderReadService:
        def __init__(self, *, authorizer):
            self.authorizer = authorizer

        async def prepare_npi_entity_relation(self, same_session, *, authorization, target, query):
            assert same_session is session
            assert self.authorizer.authorize(authorization, target=target).value == "a" * 64
            assert query.context_filters[0].value == "north" and query.filters == ()
            assert query.require_match is require_match
            session.events.append("prepare")
            return PreparedNpiEntityRelation(
                select(literal("1104212877").label("entity_value"), literal(5).label("sort_0")),
                query.order_terms or (),
                "b" * 64,
                "c" * 64,
                effective_require_match,
            )

        async def hydrate_npi_page(self, same_session, **kwargs):
            assert same_session is session
            assert kwargs["entity_values"] == tuple(str(provider["npi"]) for provider in page_rows or [])
            session.events.append("hydrate")
            return imported_items or {}

    async def page(request, *, native_args, import_context, native_scope_preparer):
        assert request.path == provider_http.CUSTOM_IMPORT_PROVIDERS_PATH
        assert native_args.getlist("name_like") == ["Synthetic", "Example"]
        assert native_args.get("include_total") == "true"
        assert import_context.require_match is effective_membership
        assert import_context.prepared.normalized_order_terms[0].direction == "desc"
        session.events.append("page")
        if page_failure is not None:
            raise page_failure
        return response.json({"rows": page_rows or [], "total": len(page_rows or [])})

    async def finality(same_session, target):
        assert same_session is session and target.dataset_id == 11
        session.events.append("finality")
        if finality_failure:
            raise CustomImportReadUnavailableError("synthetic ineligible generation")

    monkeypatch.setattr(provider_http, "CustomImportReadService", PreparedProviderReadService)
    monkeypatch.setattr(provider_http, "_provider_page", page)
    monkeypatch.setattr(provider_http, "verify_published_generation", finality)


def test_context_selection_does_not_require_imported_membership():
    parsed = provider_http._parse_provider_request(_body())
    assert parsed.context[0].field_id == "region" and parsed.filters == ()
    assert parsed.require_match is False
    assert parsed.native_args.getlist("name_like") == ["Synthetic", "Example"]
    assert parsed.native_args.get("include_total") == "true"
    filtered = provider_http._parse_provider_request(_body(order=None, require_match=True))
    assert filtered.order_terms is None and filtered.require_match is True


@pytest.mark.parametrize("value", [None, 0, 1, "true", [], {}])
def test_payload_inclusion_requires_an_actual_boolean(value):
    with pytest.raises(CustomImportReadRequestError, match="payload mode"):
        provider_http._parse_provider_request(_body(include_filter=value))


def test_rolling_provider_body_retains_import_payload_when_flag_is_missing():
    document = json.loads(_body())
    del document["include_filter"]
    parsed = provider_http._parse_provider_request(transport._canonical_json_bytes(document))
    assert parsed.include_filter is True


@pytest.mark.asyncio
async def test_rolling_provider_body_still_hydrates_the_legacy_import_payload(monkeypatch):
    session = _Session()
    imported = SimpleNamespace(root_fields=(), context_fields=(), children=())
    _install(monkeypatch, session, page_rows=[{"npi": 1104212877}], imported_items={"1104212877": imported})
    document_map = json.loads(_body())
    document_map.pop("include_filter")
    reply = await provider_http.serve_custom_import_providers(
        _request(transport._canonical_json_bytes(document_map)), session
    )
    assert reply.status == 200 and "hydrate" in session.events
    assert json.loads(reply.body)["rows"][0]["custom_import"] is not None


@pytest.mark.asyncio
async def test_filter_only_page_does_not_hydrate_or_render_imports(monkeypatch):
    session = _Session()
    _install(monkeypatch, session, page_rows=[{"npi": 1104212877}], require_match=True)

    def forbidden_render(*args):
        pytest.fail("filter-only reads must not render imported fields")

    monkeypatch.setattr(transport, "_provider_import_payload", forbidden_render)
    reply = await provider_http.serve_custom_import_providers(
        _request(_body(include_filter=False, require_match=True)), session
    )
    assert reply.status == 200
    assert json.loads(reply.body)["rows"] == [{"npi": 1104212877}]
    assert "prepare" in session.events and "hydrate" not in session.events
    assert session.events[-2:] == ["finality", "end"]


@pytest.mark.asyncio
async def test_filter_only_page_rejects_unexpected_native_import_payload(monkeypatch):
    session = _Session()
    _install(monkeypatch, session, page_rows=[{"npi": 1104212877, "custom_import": {"fields": []}}])
    reply = await provider_http.serve_custom_import_providers(_request(_body(include_filter=False)), session)
    assert reply.status == 503 and session.rolled_back
    assert "hydrate" not in session.events


@pytest.mark.parametrize("operator", ("gte", "lte"))
def test_provider_transport_accepts_inclusive_metric_comparisons(operator):
    parsed = provider_http._parse_provider_request(
        _body(filters=[{"field_id": "metric", "operator": operator, "value": "5"}], require_match=True)
    )
    assert parsed.filters[0].operator == operator and parsed.filters[0].value == "5"
    assert parsed.context[0].operator == "eq" and parsed.require_match is True


def test_provider_inclusive_metric_openapi_contract():
    schemas = load_openapi_document(Path("doc/openapi.yaml"))["components"]["schemas"]
    properties = schemas["CustomImportProviderRequest"]["properties"]
    predicate_map = {"$ref": "#/components/schemas/CustomImportProviderPredicate"}
    assert properties["context"]["items"] == {"allOf": [predicate_map, {"properties": {"operator": {"enum": ["eq"]}}}]}
    assert properties["filters"]["items"] == predicate_map
    assert schemas["CustomImportProviderPredicate"]["properties"]["operator"]["enum"] == [
        "eq",
        "gt",
        "gte",
        "lt",
        "lte",
    ]


def test_provider_v1_body_is_not_a_provider_v2_body():
    body_document = json.loads(_body())
    del body_document["context"]

    with pytest.raises(transport.CustomImportReadTransportError):
        provider_http._parse_provider_request(transport._canonical_json_bytes(body_document))


@pytest.mark.parametrize(
    "changes",
    [
        {"require_match": 0},
        {"order": None},
        {"native_query": {"include_total": "false"}},
        {"native_query": {"view": "sitemap"}},
        {"native_query": {"count_only": "1"}},
        {"native_query": {"format": "classification"}},
        {"native_query": {"source_url": "https://example.invalid"}},
        {"native_query": {"q": ["one", "two"]}},
        {"native_query": {"name_like": []}},
        {"native_query": {"name_like": ["x"] * 17}},
        {"native_query": {"q": "x" * 2049}},
        {"native_query": {"page": 1}},
        {"filters": [{"field_id": "metric", "operator": "eq", "value": "5"}] * 3},
        {"context": [{"field_id": "region", "operator": "neq", "value": "north"}]},
        {"context": [{"field_id": "region", "operator": "gte", "value": "north"}]},
        {"context": [{"field_id": "region", "operator": "lte", "value": "north"}]},
        {"filters": [{"field_id": "metric", "operator": "neq", "value": "5"}]},
        {"filters": [{"field_id": "metric", "operator": "gte", "value": None}]},
        {"filters": [{"field_id": "metric", "operator": "lte", "value": None}]},
        {"filters": [{"field_id": "metric", "operator": "eq", "value": None}]},
    ],
)
def test_provider_page_shape_rejects_ambiguous_or_nonpage_inputs(changes):
    with pytest.raises(CustomImportReadRequestError):
        provider_http._parse_provider_request(_body(**changes))


@pytest.mark.asyncio
@pytest.mark.parametrize("page_rows", [[{"npi": "bad"}], [{"npi": True}], [{"npi": 1104212877}] * 2])
async def test_malformed_native_page_is_a_service_failure(monkeypatch, page_rows):
    session = _Session()
    _install(monkeypatch, session, page_rows=page_rows)
    reply = await provider_http.serve_custom_import_providers(_request(), session)
    assert reply.status == 503 and session.rolled_back
    assert "hydrate" not in session.events


@pytest.mark.asyncio
async def test_signed_provider_page_uses_one_snapshot_and_checks_empty_result_finality(monkeypatch):
    session = _Session()
    _install(monkeypatch, session)

    reply = await provider_http.serve_custom_import_providers(_request(), session)

    assert reply.status == 200
    assert reply.headers["cache-control"] == "private, no-store"
    assert session.events == [
        "begin",
        "snapshot",
        "bounded",
        "resolve",
        "prepare",
        "page",
        "hydrate",
        "finality",
        "end",
    ]

    setup_statements = [str(statement) for statement, _ in session.reader_setup.executed]
    assert setup_statements[:3] == [
        "SET LOCAL lock_timeout = '250ms'",
        "SET LOCAL statement_timeout = '2s'",
        "SET LOCAL plan_cache_mode = 'force_custom_plan'",
    ]
    assert len(setup_statements) == 5
    assert setup_statements[3].endswith(" IN ACCESS SHARE MODE")
    assert setup_statements[4] == "SET LOCAL statement_timeout = '8500ms'"
    assert all(
        name in setup_statements[3]
        for name in ("cms_doctor_education", "provider_directory_profile", "npi_result_generation")
    )
    assert session.reader_setup.nested_transactions == 1
    with pytest.raises(AssertionError):
        await session.execute("SELECT unexpected_payload_query")


@pytest.mark.asyncio
async def test_provider_scope_retains_exact_prepared_for_hydration(monkeypatch):
    session = _Session()
    _install(monkeypatch, session)
    scopes = []

    async def page(_request, *, native_scope_preparer, **kwargs):
        preparer = native_scope_preparer.__self__
        original = kwargs["import_context"].prepared
        scoped = replace(original, statement=select(literal("1104212877").label("entity_value")))

        async def scope(same_session, **arguments):
            assert same_session is session and arguments["prepared"] is original
            assert arguments["query"] is preparer.query
            scopes.append(arguments["native_entity_scope"])
            return scoped

        async def hydrate(same_session, **arguments):
            assert same_session is session and arguments["prepared"] is scoped
            session.events.append("scoped_hydrate")
            return {}

        preparer.service.scope_npi_entity_relation = scope
        preparer.service.hydrate_npi_page = hydrate
        context = await native_scope_preparer(_provider_native_entity_scope())
        assert context.prepared is scoped and preparer.prepared is scoped
        return response.json({"rows": [], "total": 0})

    monkeypatch.setattr(provider_http, "_provider_page", page)
    reply = await provider_http.serve_custom_import_providers(_request(), session)

    assert reply.status == 200 and len(scopes) == 1
    assert "scoped_hydrate" in session.events and not session.rolled_back


@pytest.mark.asyncio
async def test_bare_provider_membership_does_not_enumerate_the_native_population(monkeypatch):
    session = _Session()
    _install(monkeypatch, session, require_match=True)

    async def prepare(service, same_session, *, query, **kwargs):
        assert same_session is session
        assert query.context_filters == query.filters == () and query.order_terms is None
        session.events.append("prepare")
        return PreparedNpiEntityRelation(select(literal("1104212877").label("entity_value")), (), "b" * 64, "c" * 64)

    async def page(_request, *, native_args, import_context, native_scope_preparer):
        assert native_args.get("state") == "CA" and native_args.get("limit") == "2"
        assert import_context.require_match is True and native_scope_preparer is None
        session.events.append("page")
        return response.json({"rows": [], "total": 0})

    monkeypatch.setattr(provider_http.CustomImportReadService, "prepare_npi_entity_relation", prepare)
    monkeypatch.setattr(provider_http, "_provider_page", page)
    reply = await provider_http.serve_custom_import_providers(
        _request(_body(context=[], order=None, require_match=True, native_query={"state": "CA", "limit": "2"})),
        session,
    )
    assert reply.status == 200 and not session.rolled_back
    assert session.events[-3:] == ["hydrate", "finality", "end"]


@pytest.mark.asyncio
async def test_provider_hydration_preserves_order_native_values_and_absence(monkeypatch):
    session = _Session()
    imported_item = SimpleNamespace(
        root_fields=(ReadFieldValue("metric", "integer", "value", 7),),
        context_fields=(ReadFieldValue("context_metric", "decimal", "null", None),),
        children=(ReadChild("facts", 1, (ReadFieldValue("score", "decimal", "value", Decimal("2.5")),)),),
    )
    _install(
        monkeypatch,
        session,
        page_rows=[{"npi": 1104212877, "latitude": 40.25}, {"npi": "1000000000"}],
        imported_items={"1104212877": imported_item},
    )
    reply = await provider_http.serve_custom_import_providers(_request(), session)
    assert reply.status == 200
    provider_payload = json.loads(reply.body)
    assert [provider["npi"] for provider in provider_payload["rows"]] == [1104212877, "1000000000"]
    assert provider_payload["rows"][0]["latitude"] == 40.25
    assert provider_payload["rows"][0]["custom_import"] == {
        "target": fixtures._TARGET,
        **transport._search_item_payload(imported_item),
        "children": [
            {
                "collection": "facts",
                "fields": [{"field_id": "score", "field_type": "decimal", "state": "value", "value": "2.5"}],
            }
        ],
    }
    assert provider_payload["rows"][1]["custom_import"] is None
    assert session.events.index("hydrate") < session.events.index("finality")


@pytest.mark.asyncio
async def test_missing_required_imported_match_cannot_return_native_provider(monkeypatch):
    session = _Session()
    _install(monkeypatch, session, page_rows=[{"npi": 1104212877}], require_match=True)
    reply = await provider_http.serve_custom_import_providers(_request(_body(require_match=True)), session)
    assert reply.status == 503 and session.rolled_back
    assert b'"rows"' not in reply.body


@pytest.mark.asyncio
async def test_normalized_episode_membership_rejects_missing_hydrated_family(monkeypatch):
    session = _Session()
    _install(monkeypatch, session, page_rows=[{"npi": 1104212877}], effective_require_match=True)
    reply = await provider_http.serve_custom_import_providers(_request(), session)
    assert reply.status == 503 and session.rolled_back
    assert b'"rows"' not in reply.body


@pytest.mark.asyncio
@pytest.mark.parametrize("raw", ("9000000000", " 9000000000 "))
async def test_native_exact_npi_scopes_import_preparation(monkeypatch, raw):
    session = _Session()
    _install(monkeypatch, session)
    observed_scopes = []
    original = provider_http._provider_relation_query

    def relation_query(parsed, **arguments):
        query = original(parsed, **arguments)
        observed_scopes.append(query.entity_values)
        return query

    monkeypatch.setattr(provider_http, "_provider_relation_query", relation_query)
    reply = await provider_http.serve_custom_import_providers(
        _request(_body(native_query={"name_like": ["Synthetic", "Example"], "npi": raw})), session
    )
    assert reply.status == 200 and observed_scopes == [("9000000000",)]


@pytest.mark.asyncio
@pytest.mark.parametrize("raw", ("short", "0110421287", "9000000000,1000000000"))
async def test_native_invalid_npi_cannot_prepare_import_candidates(monkeypatch, raw):
    session = _Session()
    _install(monkeypatch, session)
    reply = await provider_http.serve_custom_import_providers(_request(_body(native_query={"npi": raw})), session)
    assert reply.status == 400 and "prepare" not in session.events and session.rolled_back


@pytest.mark.asyncio
async def test_provider_response_limit_applies_after_imported_field_hydration(monkeypatch):
    session = _Session()
    oversized = SimpleNamespace(
        root_fields=(),
        context_fields=(),
        children=(
            ReadChild("facts", 1, (ReadFieldValue("text", "string", "value", "x" * transport._MAX_RESPONSE_BYTES),)),
        ),
    )
    _install(monkeypatch, session, page_rows=[{"npi": 1104212877}], imported_items={"1104212877": oversized})
    reply = await provider_http.serve_custom_import_providers(_request(), session)
    assert reply.status == 503 and session.rolled_back
    assert len(reply.body) < 256


@pytest.mark.asyncio
@pytest.mark.parametrize("alias", ["limit", "page_size"])
@pytest.mark.parametrize("limit", ["51", "100"])
@pytest.mark.parametrize("row_count", [0, 50, 51])
@pytest.mark.parametrize("grouped", [False, True])
async def test_complete_family_page_size_is_rejected_before_storage(monkeypatch, alias, limit, row_count, grouped):
    session = _Session()
    _install(monkeypatch, session, page_rows=[{"npi": str(1000000000 + index)} for index in range(row_count)])
    body_map = {"native_query": {"name_like": ["Synthetic", "Example"], alias: limit}}
    if grouped:
        body_map.update(family_entitlement="full_family", grouped_entity_selection=grouped_fixture.selection_document())
    request = _request(_body(**body_map))

    reply = await provider_http.serve_custom_import_providers(request, session)

    assert reply.status == 400
    assert session.events == []


@pytest.mark.parametrize("alias", ["limit", "page_size"])
def test_full_family_page_bound_preserves_native_defaults_and_grouped_projection_sizes(alias):
    for value in ("50", " 50 ", "0", "", "null"):
        parsed = provider_http._parse_provider_request(
            _body(
                native_query={alias: value},
                family_entitlement="full_family",
                grouped_entity_selection=grouped_fixture.selection_document(),
            )
        )
        assert parsed.native_args[alias] == [value]
    legacy = provider_http._parse_provider_request(
        _body(native_query={alias: "100"}, grouped_entity_selection=grouped_fixture.selection_document())
    )
    assert legacy.native_args[alias] == ["100"]


@pytest.mark.asyncio
@pytest.mark.parametrize("alias", ["limit", "page_size"])
@pytest.mark.parametrize("row_count", [0, 50])
async def test_ordinary_page_limit_accepts_fifty_before_hydrating_unmatched_rows(monkeypatch, alias, row_count):
    session = _Session()
    rows = [{"npi": str(1000000000 + index)} for index in range(row_count)]
    _install(monkeypatch, session, page_rows=rows)
    request = _request(_body(native_query={"name_like": ["Synthetic", "Example"], alias: "50"}))

    reply = await provider_http.serve_custom_import_providers(request, session)

    assert reply.status == 200
    payload = json.loads(reply.body)
    assert len(payload["rows"]) == row_count and payload["total"] == row_count
    assert all(row["custom_import"] is None for row in payload["rows"])
    assert session.events.index("hydrate") < session.events.index("finality")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("row_count", "field_bytes", "status"), [(25, 300, 200), (50, 300, 200), (51, 300, 503), (25, 262144, 503)]
)
async def test_full_provider_page_bounds_apply_per_entity_and_to_actual_rows(
    monkeypatch, row_count, field_bytes, status
):
    session = _Session()
    family = SimpleNamespace(
        root_fields=(),
        children=tuple(
            SimpleNamespace(collection="rates", fields=(ReadFieldValue("code", "string", "value", "x" * field_bytes),))
            for _ in range(21)
        ),
    )
    imported = EntityFamilySet(
        None, "full_family", "period", 2024, (("segment_a", family), ("segment_b", family)), (), "b" * 64, "c" * 64
    )
    provider_rows = [{"npi": str(1000000000 + index)} for index in range(row_count)]
    _install(
        monkeypatch,
        session,
        page_rows=provider_rows,
        imported_items={provider["npi"]: imported for provider in provider_rows},
    )
    request = _request(
        _body(family_entitlement="full_family", grouped_entity_selection=grouped_fixture.selection_document())
    )
    reply = await provider_http.serve_custom_import_providers(request, session)
    assert reply.status == status
    if status == 200:
        provider_payload = json.loads(reply.body)
        assert len(reply.body) > transport._MAX_RESPONSE_BYTES
        assert len(reply.body) <= (row_count + 1) * transport._MAX_RESPONSE_BYTES
        assert provider_payload["total"] == row_count
        assert [provider["npi"] for provider in provider_payload["rows"]] == [
            provider["npi"] for provider in provider_rows
        ]
        assert all(
            len(group["children"]) == 21
            for provider in provider_payload["rows"]
            for group in provider["custom_import"]["families"]
        )
    else:
        assert session.rolled_back and len(reply.body) < 256


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("row_count", "field_bytes", "status"),
    [(25, 300, 200), (50, 300, 200), (51, 300, 503), (25, 262144, 503)],
)
async def test_ordinary_complete_page_has_finite_per_provider_envelope(monkeypatch, row_count, field_bytes, status):
    session = _Session()
    imported = SimpleNamespace(
        root_fields=(),
        context_fields=(),
        children=tuple(
            ReadChild(
                "facts",
                index + 1,
                (ReadFieldValue("text", "string", "value", "x" * field_bytes),),
            )
            for index in range(42)
        ),
    )
    provider_rows = [{"npi": str(1000000000 + index)} for index in range(row_count)]
    _install(
        monkeypatch,
        session,
        page_rows=provider_rows,
        imported_items={provider_document["npi"]: imported for provider_document in provider_rows},
    )
    reply = await provider_http.serve_custom_import_providers(_request(), session)
    assert reply.status == status
    if status == 200:
        response_document = json.loads(reply.body)
        assert transport._MAX_RESPONSE_BYTES < len(reply.body) <= (row_count + 1) * transport._MAX_RESPONSE_BYTES
        assert response_document["total"] == row_count
        assert [provider_document["npi"] for provider_document in response_document["rows"]] == [
            provider_document["npi"] for provider_document in provider_rows
        ]
        assert all(
            len(provider_document["custom_import"]["children"]) == 42 for provider_document in response_document["rows"]
        )
        assert session.events.index("hydrate") < session.events.index("finality")
    else:
        assert session.rolled_back and len(reply.body) < 256
        if row_count > 50:
            assert "hydrate" not in session.events


def test_grouped_query_projection_bound_grows_with_rows():
    parsed = provider_http._parse_provider_request(_body(grouped_entity_selection=grouped_fixture.selection_document()))
    assert provider_http._provider_response_limit(parsed, 200) == 201 * transport._MAX_RESPONSE_BYTES


@pytest.mark.asyncio
@pytest.mark.parametrize("grouped", [False, True])
@pytest.mark.parametrize("include_filter", [False, True])
async def test_wide_native_rows_fill_a_complete_page(monkeypatch, grouped, include_filter):
    session = _Session()
    rows = [{"npi": str(1000000000 + index), "notes": "x" * 6000} for index in range(50)]
    _install(monkeypatch, session, page_rows=rows)
    body_map = {"include_filter": include_filter}
    if grouped:
        body_map["grouped_entity_selection"] = grouped_fixture.selection_document()

    reply = await provider_http.serve_custom_import_providers(_request(_body(**body_map)), session)

    assert reply.status == 200 and len(reply.body) > transport._MAX_RESPONSE_BYTES
    assert len(json.loads(reply.body)["rows"]) == 50


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["signature", "body", "path", "query", "target", "expired"])
async def test_provider_permit_failures_do_not_touch_database(monkeypatch, failure):
    fixtures._install_keyring(monkeypatch)
    request = _request()
    match failure:
        case "signature":
            request.headers[transport.CUSTOM_IMPORT_READ_SIGNATURE_HEADER] = "A" * 43
        case "body":
            request.body = _body(require_match=True)
        case "path":
            request.headers = fixtures._provider_headers(body=request.body, path=transport.CUSTOM_IMPORT_READ_PATH)
        case "query":
            request.query_string = "npi=1104212877"
        case "target":
            request.headers = fixtures._resigned_provider_headers(
                body=request.body, path=request.path, target={**fixtures._TARGET, "generation_id": 102}
            )
        case "expired":
            monkeypatch.setattr(transport, "_trusted_now", lambda: "2031-01-02T03:05:05Z")
    session = _Session()

    reply = await provider_http.serve_custom_import_providers(request, session)

    assert reply.status == 404
    assert reply.headers["cache-control"] == "private, no-store"
    assert session.events == []


@pytest.mark.asyncio
async def test_provider_read_never_resets_an_existing_transaction(monkeypatch):
    fixtures._install_keyring(monkeypatch)
    session = _Session(already_active=True)

    reply = await provider_http.serve_custom_import_providers(_request(), session)

    assert reply.status == 503 and session.events == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("failure", "status"),
    [(InvalidUsage("synthetic invalid query"), 400), (RuntimeError("synthetic backend detail"), 503)],
)
async def test_provider_failures_are_safe_and_do_not_fall_back(monkeypatch, failure, status):
    session = _Session()
    _install(monkeypatch, session, page_failure=failure)

    reply = await provider_http.serve_custom_import_providers(_request(), session)

    assert reply.status == status and b"synthetic" not in reply.body
    assert reply.headers["cache-control"] == "private, no-store"
    assert session.events[-1] == "end"


@pytest.mark.asyncio
async def test_failed_finality_cannot_return_native_rows(monkeypatch):
    session = _Session()
    _install(monkeypatch, session, finality_failure=True)

    reply = await provider_http.serve_custom_import_providers(_request(), session)

    assert reply.status == 503 and b'"rows"' not in reply.body
    assert session.events[-2:] == ["finality", "end"]
    assert session.rolled_back


@pytest.mark.asyncio
async def test_provider_deadline_cancels_the_shared_transaction_without_fallback(monkeypatch):
    session = _Session()
    _install(monkeypatch, session)

    async def delayed_page(*_args, **_kwargs):
        await asyncio.sleep(1)
        pytest.fail("provider response outlived its deadline")

    monkeypatch.setattr(provider_http, "DEFAULT_READ_TIMEOUT_MS", 10)
    monkeypatch.setattr(provider_http, "_provider_page", delayed_page)

    reply = await provider_http.serve_custom_import_providers(_request(), session)

    assert reply.status == 503 and session.rolled_back
    assert "finality" not in session.events


@pytest.mark.asyncio
async def test_external_cancellation_propagates_after_rolling_back_the_snapshot(monkeypatch):
    session = _Session()
    _install(monkeypatch, session, page_failure=asyncio.CancelledError())

    with pytest.raises(asyncio.CancelledError):
        await provider_http.serve_custom_import_providers(_request(), session)

    assert session.events[-2:] == ["page", "end"]
    assert session.rolled_back
    assert "finality" not in session.events


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [200, 500])
async def test_oversized_or_failed_native_response_is_not_exposed(monkeypatch, status):
    session = _Session()
    _install(monkeypatch, session)

    async def invalid_page(*_args, **_kwargs):
        return response.raw(b"x" * (transport._MAX_RESPONSE_BYTES + 1), status=status)

    monkeypatch.setattr(provider_http, "_provider_page", invalid_page)

    reply = await provider_http.serve_custom_import_providers(_request(), session)

    assert reply.status == 503 and session.rolled_back
    assert len(reply.body) < 256


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "body",
    [
        pytest.param(_body(extra="unexpected"), id="extra-key"),
        pytest.param(
            json.dumps(json.loads(_body()), separators=(", ", ": "), sort_keys=True).encode("ascii"), id="noncanonical"
        ),
    ],
)
async def test_signed_provider_body_shape_failure_never_opens_a_transaction(monkeypatch, body):
    fixtures._install_keyring(monkeypatch)
    session = _Session()

    reply = await provider_http.serve_custom_import_providers(_request(body), session)

    assert reply.status == 404
    assert reply.headers["cache-control"] == "private, no-store"
    assert session.events == []


@pytest.mark.asyncio
@pytest.mark.parametrize("body", [b"", b"x" * (transport._MAX_BODY_BYTES + 1)])
async def test_unbounded_provider_body_never_opens_a_transaction(monkeypatch, body):
    fixtures._install_keyring(monkeypatch)
    session = _Session()
    request = _request()
    request.body = body

    reply = await provider_http.serve_custom_import_providers(request, session)

    assert reply.status == 404 and session.events == []


@pytest.mark.asyncio
async def test_registered_provider_route_forwards_the_bound_session(monkeypatch):
    session = object()
    observed_calls = []

    async def serve(request, candidate_session):
        observed_calls.append((request.method, request.path, candidate_session))
        return response.json({"ok": True})

    monkeypatch.setattr(extension_reads, "serve_custom_import_providers", serve)
    app = Sanic(f"custom-import-provider-route-{uuid.uuid4().hex}")

    @app.middleware("request")
    async def bind(request):
        request.ctx.sa_session = session

    app.blueprint(Blueprint.group([extension_reads.blueprint], version_prefix="/api/v"))
    _request, result = await app.asgi_client.post(provider_http.CUSTOM_IMPORT_PROVIDERS_PATH, data=_body())

    assert result.status_code == 200
    assert result.json == {"ok": True}
    assert observed_calls == [("POST", provider_http.CUSTOM_IMPORT_PROVIDERS_PATH, session)]


@pytest.mark.asyncio
async def test_legacy_body_cap_is_enforced_after_valid_parse_before_signature(monkeypatch):
    from unittest.mock import Mock

    verifier = Mock(wraps=transport._verify_provider_transport)
    monkeypatch.setattr(transport, "_verify_provider_transport", verifier)
    session = _Session()
    fixtures._install_keyring(monkeypatch, session)
    body = _body()
    request = _request(body)
    monkeypatch.setattr(transport, "_MAX_BODY_BYTES", len(body) - 1)
    reply = await provider_http.serve_custom_import_providers(request, session)
    assert reply.status == 404 and session.events == []

    verifier.assert_not_called()


@pytest.mark.asyncio
async def test_serialized_provider_page_bound_cannot_be_bypassed_by_payload_reader(monkeypatch):
    from unittest.mock import AsyncMock

    session = _Session()
    _install(monkeypatch, session)
    reader = AsyncMock(return_value={"rows": [{"npi": "1000000001", "notes": "x" * 3000}]})
    monkeypatch.setattr(provider_http, "_read_provider_payload", reader)
    monkeypatch.setattr(transport, "_MAX_RESPONSE_BYTES", 1024)
    reply = await provider_http.serve_custom_import_providers(_request(), session)
    assert reply.status == 503 and session.rolled_back
    reader.assert_awaited_once()
    assert "rows" not in json.loads(reply.body)


@pytest.mark.asyncio
async def test_managed_provider_native_failure_keeps_status_without_hydrating(monkeypatch):
    from unittest.mock import AsyncMock

    from sanic.exceptions import SanicException

    from tests.test_custom_import_provider_collection import _body as collection_body

    session = _Session()
    _install(monkeypatch, session)
    parsed = provider_http._parse_provider_request(
        collection_body(), allow_network_binding=True, allow_managed_collection=True
    )
    verified = SimpleNamespace(credential="synthetic-secret", scope="a" * 64)
    monkeypatch.setattr(
        provider_http, "_provider_page", AsyncMock(return_value=response.json({"error": "denied"}, status=404))
    )
    with pytest.raises(SanicException) as caught:
        await provider_http._read_provider_payload(_request(), session, parsed, verified)
    assert caught.value.status_code == 404


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("grouped_full_family", "row_count", "size", "status"),
    [
        (False, 1, 300 * 1024, 503),
        (True, 1, 2 * 1024 * 1024, 200),
        (True, 1, 4 * 1024 * 1024, 503),
        (True, 9, 3_800_000, 503),
    ],
)
async def test_grouped_full_family_provider_page_wire_bounds(monkeypatch, grouped_full_family, row_count, size, status):
    from process.custom_import.read_core import EntityFamilySet

    session = _Session()
    provider_rows = [{"npi": str(1104212877 + index)} for index in range(row_count)]
    family = SimpleNamespace(
        root_fields=(ReadFieldValue("payload", "string", "value", "a" * size),),
        context_fields=(),
        children=(),
    )
    if grouped_full_family:
        family = EntityFamilySet(
            None, "full_family", "period", 2024, (("segment_a", family),), ("segment_b",), "b" * 64, "c" * 64
        )
        body = _body(
            native_query={"name_like": ["Synthetic", "Example"], "limit": str(row_count)},
            family_entitlement="full_family",
            grouped_entity_selection=grouped_fixture.selection_document(),
        )
    else:
        body = _body(native_query={"name_like": ["Synthetic", "Example"], "limit": str(row_count)})
    imported_items = {provider["npi"]: family for provider in provider_rows}
    _install(monkeypatch, session, page_rows=provider_rows, imported_items=imported_items)
    reply = await provider_http.serve_custom_import_providers(_request(body), session)
    assert reply.status == status
    if status == 200:
        provider_payload = json.loads(reply.body)
        assert len(provider_payload["rows"]) == row_count
        assert provider_payload["rows"][0]["custom_import"]["families"][0]["root_fields"][0]["value"] == "a" * size
    else:
        assert session.rolled_back and b'"rows"' not in reply.body
