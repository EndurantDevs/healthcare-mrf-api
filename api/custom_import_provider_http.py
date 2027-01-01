# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Signed, pinned composition of imported fields with native provider search."""

from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass
from typing import Any

from sanic.exceptions import InvalidUsage
from sanic.request.parameters import RequestParameters

from api import custom_import_provider_collection as managed_collection
from api import custom_import_read_http as transport
from api.custom_import_provider_network import (
    ProviderNetworkBinding,
    parse_provider_network_binding,
    provider_network_read_scope,
    provider_network_response,
)
from api.custom_import_provider_sql import (
    ProviderImportQuery,
    compile_npi_entity_prefilter,
    compile_npi_entity_relation,
)
from api.endpoint.pagination import _parse_non_negative_int
from api.signed_request_reader import signed_request_reader
from process.custom_import.read_contracts import (
    DEFAULT_READ_TIMEOUT_MS,
    MAX_FILTER_TERMS,
    MAX_FULL_FAMILY_PAGE_SIZE,
    MAX_GROUPED_CHILD_PREDICATE_TERMS,
    MAX_GROUPED_DETAIL_RESPONSE_BYTES,
    MAX_GROUPED_PAGE_RESPONSE_BYTES,
    MAX_GROUPED_PREDICATE_TERMS,
    MAX_NPI_PAGE_SIZE,
    MAX_PROVIDER_FILTER_TERMS,
    MAX_PROVIDER_ORDER_TERMS,
    CustomImportReadRequestError,
    CustomImportReadUnavailableError,
    ExtensionReadAuthorization,
    PinnedReadTarget,
)
from process.custom_import.read_core import (
    CustomImportReadService,
    NpiEntityRelationQuery,
    PreparedNpiEntityRelation,
    ReadFilter,
    ReadOrderTerm,
    _bounded_read_window,
    _validate_npi_page,
)
from process.custom_import.read_identity import verify_published_generation

CUSTOM_IMPORT_PROVIDERS_PATH = "/api/v1/extensions/custom-import/providers"

_PROVIDER_QUERY_FIELDS = frozenset(
    "q name_like first_name last_name organization_name npi phone address_key address_site_key "
    "zip_code postal_code city state classification specialization section display_name codes primary_only "
    "entity_type_code provider_sex_code plan_network has_insurance plan_release_id procedure_codes "
    "procedure_code_system medication_codes medication_code_system year page page_size limit start offset "
    "order_by include_total include_sources include_evidence debug show view min_address_sources "
    "min_address_score strict_address_score include_telehealth".split()
)
_PLAN_SCOPE_QUERY_FIELDS = frozenset({"plan_release_id"})


@dataclass(frozen=True, slots=True)
class _ParsedProviderRequest:
    target: transport._TransportTarget
    native_args: RequestParameters
    context: tuple[ReadFilter, ...]
    filters: tuple[ReadFilter, ...]
    order_terms: tuple[ReadOrderTerm, ...] | None
    require_match: bool
    grouped_entity_selection: dict[str, object] | None = None
    family_entitlement: str | None = None
    grouped_child_query: dict[str, object] | None = None
    # Missing preserves enrichment for deployed signed-v2 callers.
    include_filter: bool = True
    maximum_family_rows: int = MAX_FULL_FAMILY_PAGE_SIZE
    network_binding: ProviderNetworkBinding | None = None
    managed_collection: managed_collection.ManagedProviderCollection | None = None
    order_import: transport._ParsedOrderImport | None = None
    composed_order: tuple[tuple[str, ReadOrderTerm], ...] = ()


@dataclass(repr=False)
class _ProviderScopePreparer:
    """Retain the scoped relation used by native search and family hydration."""

    session: Any
    service: CustomImportReadService
    authorization: ExtensionReadAuthorization
    pinned_target: PinnedReadTarget
    query: NpiEntityRelationQuery
    prepared: PreparedNpiEntityRelation
    use_default_roots: bool = False

    async def prepare(self, native_entity_scope):
        """Restrict scores to complete native eligibility in the pinned snapshot."""

        self.prepared = await self.service.scope_npi_entity_relation(
            self.session,
            authorization=self.authorization,
            pinned_target=self.pinned_target,
            prepared=self.prepared,
            query=self.query,
            native_entity_scope=native_entity_scope,
            use_default_roots=self.use_default_roots,
        )
        return self.prepared

    async def prepare_provider_scope(self, native_entity_scope):
        """Compile the scoped relation for provider list and address queries."""

        prepared = await self.prepare(native_entity_scope)
        return ProviderImportQuery(
            prepared,
            compile_npi_entity_relation(prepared.statement),
            self.query.require_match,
            has_native_scope=True,
            prefilter_compiled=compile_npi_entity_prefilter(prepared.prefilter),
        )


def _provider_relation_query(
    parsed: _ParsedProviderRequest,
    *,
    require_exact_context: bool = False,
    native_npi: int | None = None,
) -> NpiEntityRelationQuery:
    """Bind one provider body to the read-core relation input."""

    return NpiEntityRelationQuery(
        context_filters=parsed.context,
        filters=parsed.filters,
        order_terms=parsed.order_terms,
        require_match=parsed.require_match,
        require_exact_context=require_exact_context,
        grouped_entity_selection=parsed.grouped_entity_selection,
        family_entitlement=parsed.family_entitlement,
        grouped_child_query=parsed.grouped_child_query,
        entity_values=None if native_npi is None else ((str(native_npi),) if len(str(native_npi)) == 10 else ()),
    )


def _parse_native_query(document: object) -> RequestParameters:
    """Keep native parsing while closing the signed provider-page input shape."""

    if type(document) is not dict or not set(document) <= _PROVIDER_QUERY_FIELDS:
        raise CustomImportReadRequestError("native provider query is invalid")
    values_by_name: dict[str, list[str]] = {}
    for name, value in document.items():
        values = value if (name == "name_like" or name in _PLAN_SCOPE_QUERY_FIELDS) and type(value) is list else [value]
        max_len = 2560 if name in _PLAN_SCOPE_QUERY_FIELDS else 2048
        max_count = 60 if name in _PLAN_SCOPE_QUERY_FIELDS else 16
        if not 1 <= len(values) <= max_count or any(type(item) is not str or len(item) > max_len for item in values):
            raise CustomImportReadRequestError("native provider query is invalid")
        values_by_name[name] = list(values)
    args = RequestParameters(values_by_name)
    if str(args.get("view", "")).strip().lower() == "sitemap":
        raise CustomImportReadRequestError("provider-page response is required")
    if "include_total" in document and args.get("include_total").strip().lower() not in {"1", "true", "yes", "on"}:
        raise CustomImportReadRequestError("exact provider totals are required")
    args["include_total"] = ["true"]
    return args


def _provider_document(
    body,
    *,
    allow_network_binding=False,
    allow_managed_collection=False,
    allow_order_import=False,
):
    document = transport._strict_json(body)
    base_keys = {"target", "native_query", "context", "filters", "order", "require_match"}
    optional_fields = {"include_filter"}
    if allow_network_binding:
        optional_fields.add("network_binding")
    if allow_managed_collection:
        optional_fields.add("managed_collection")
    if allow_order_import:
        optional_fields.add("order_import")
    if (
        type(document) is not dict
        or (set(document) - optional_fields)
        not in (
            base_keys,
            base_keys | {"grouped_entity_selection"},
            base_keys | {"grouped_entity_selection", "family_entitlement"},
            base_keys | {"grouped_entity_selection", "grouped_child_query"},
            base_keys | {"grouped_entity_selection", "grouped_child_query", "family_entitlement"},
        )
        or transport._canonical_json_bytes(document) != body
    ):
        raise transport._fail()
    return document


def _parse_provider_flags(document: dict[str, object]) -> tuple[bool, bool, dict[str, object] | None, object]:
    """Validate top-level provider request mode flags and optional grouped selection/entitlement."""

    if type(document["require_match"]) is not bool:
        raise CustomImportReadRequestError("imported membership mode is invalid")
    include_filter = document.get("include_filter", True)
    if type(include_filter) is not bool:
        raise CustomImportReadRequestError("imported payload mode is invalid")
    grouped = document.get("grouped_entity_selection")
    if "grouped_entity_selection" in document and type(grouped) is not dict:
        raise transport._fail()
    entitlement = document.get("family_entitlement")
    if "family_entitlement" in document and entitlement != "full_family":
        raise transport._fail()
    return document["require_match"], include_filter, grouped, entitlement


def _parse_provider_request(
    body: bytes,
    *,
    native_query_parser=_parse_native_query,
    maximum_family_rows=MAX_FULL_FAMILY_PAGE_SIZE,
    allow_network_binding=False,
    network_document=None,
    allow_managed_collection=False,
    collection_kind="list",
) -> _ParsedProviderRequest:
    """Separate context selectors from whether imported membership is required."""

    document = _provider_document(
        body,
        allow_network_binding=allow_network_binding,
        allow_managed_collection=allow_managed_collection,
        allow_order_import=collection_kind == "geo",
    )
    collection = managed_collection.parse_optional_managed_collection(
        document,
        kind=collection_kind,
        native_batch=network_document.get("native_batch") if network_document is not None else None,
    )
    network_binding = parse_provider_network_binding(document if network_document is None else network_document)
    require_match, include_filter, grouped, entitlement = _parse_provider_flags(document)
    order_import = transport._parse_order_import_descriptor(document)
    order, composed_order = _resolve_provider_order(document, grouped, order_import)
    context = transport._parse_filter_documents(document["context"])
    filters = transport._parse_filter_documents(
        document["filters"], maximum_terms=MAX_PROVIDER_FILTER_TERMS if grouped is not None else 3
    )
    child = transport._parse_grouped_child_descriptor(document)
    _validate_provider_predicates(context, filters, grouped, child)
    return _ParsedProviderRequest(
        target=transport._parse_target(document["target"]),
        native_args=_bounded_native_args(
            document["native_query"],
            native_query_parser,
            complete_family=include_filter and (grouped is None or entitlement == "full_family"),
            maximum_rows=maximum_family_rows,
        ),
        context=context,
        filters=filters,
        order_terms=order,
        require_match=require_match,
        grouped_entity_selection=grouped,
        family_entitlement=entitlement,
        grouped_child_query=child,
        include_filter=include_filter,
        maximum_family_rows=maximum_family_rows,
        network_binding=network_binding,
        managed_collection=collection,
        order_import=order_import,
        composed_order=composed_order,
    )


def _parse_provider_order(document, grouped):
    order = (
        None
        if document["order"] is None
        else transport._parse_order_documents(
            document["order"], maximum_terms=MAX_PROVIDER_ORDER_TERMS if grouped is not None else 3
        )
    )
    if order is None and not document["require_match"] and not document.get("filters"):
        raise CustomImportReadRequestError("order-only queries require imported ordering")
    return order


def _resolve_provider_order(document, grouped, order_import):
    """Dispatch single-import or dual-import geo order parsing."""
    if order_import is not None:
        return _parse_composed_provider_order(document, grouped, order_import)
    return _parse_provider_order(document, grouped), ()


def _parse_composed_provider_order(document, grouped, order_import):
    """Parse source-qualified order terms for dual-import geo ordering."""

    maximum_terms = (
        MAX_PROVIDER_ORDER_TERMS if (grouped is not None or order_import.grouped_entity_selection is not None) else 3
    )
    composed_order = transport._parse_composed_order_documents(document["order"], maximum_terms=maximum_terms)
    primary_order = tuple(term for source, term in composed_order if source == "primary") or None
    if primary_order is None and not document["require_match"] and not document.get("filters"):
        raise CustomImportReadRequestError("order-only queries require imported ordering")
    return primary_order, composed_order


def _validate_provider_predicates(context, filters, grouped, child):
    """Preserve context, metric and grouped-child predicate bounds for every caller."""

    maximum_terms = MAX_GROUPED_PREDICATE_TERMS if grouped is not None else MAX_FILTER_TERMS
    if child is not None:
        maximum_terms = MAX_GROUPED_CHILD_PREDICATE_TERMS
    if len(context) + len(filters) > maximum_terms or (grouped is not None and child is None and len(context) > 2):
        raise CustomImportReadRequestError("filter count exceeds the read-core limit")
    if any(predicate.operator != "eq" or predicate.value is None for predicate in context):
        raise CustomImportReadRequestError("context selectors are invalid")
    if any(
        predicate.operator not in {"eq", "gt", "gte", "lt", "lte"} or predicate.value is None for predicate in filters
    ):
        raise CustomImportReadRequestError("metric filters are invalid")


def _bounded_native_args(document, parser, *, complete_family, maximum_rows=MAX_FULL_FAMILY_PAGE_SIZE):
    """Reject oversized complete-family requests before reading any provider rows."""

    args = parser(document)
    if complete_family:
        for name in ("limit", "page_size"):
            limit = _parse_non_negative_int(args.get(name), name)
            if limit is not None and limit > maximum_rows:
                raise CustomImportReadRequestError("full-family provider page size exceeds its bound")
    return args


async def serve_custom_import_providers(request: Any, session: Any):
    """Run one authorized provider page in a single bounded read snapshot."""

    if (
        getattr(request, "method", None) != "POST"
        or getattr(request, "path", None) != CUSTOM_IMPORT_PROVIDERS_PATH
        or getattr(request, "query_string", "")
    ):
        return transport._error(404)
    is_managed_mode = False
    try:
        body = getattr(request, "body", None)
        if type(body) is not bytes or not 1 <= len(body) <= managed_collection.MAX_MANAGED_BODY_BYTES:
            raise transport._fail()
        parsed = _parse_provider_request(body, allow_network_binding=True, allow_managed_collection=True)
        is_managed_mode = parsed.managed_collection is not None
        if not is_managed_mode and len(body) > transport._MAX_BODY_BYTES:
            raise transport._fail()
        verified = transport._verify_provider_transport(
            headers=request.headers,
            body=body,
            request=parsed,
            trusted_now=transport._trusted_now(),
            keyring=transport._keyring(),
            path=CUSTOM_IMPORT_PROVIDERS_PATH,
            managed_collection=is_managed_mode,
        )
        if is_managed_mode:
            return await _serve_managed_provider_page(request, parsed, verified)
        async with (
            asyncio.timeout(DEFAULT_READ_TIMEOUT_MS / 1000),
            signed_request_reader(request, session, verified_request_id=verified.request_id) as session,
        ):
            async with (
                _bounded_read_window(session, timeout_ms=DEFAULT_READ_TIMEOUT_MS),
                provider_network_read_scope(session, parsed.network_binding) as manifest,
            ):
                provider_payload = await _read_provider_payload(request, session, parsed, verified)
                encoded = transport._canonical_json_bytes(provider_payload)
                if len(encoded) > _provider_response_limit(parsed, len(provider_payload["rows"])):
                    raise CustomImportReadUnavailableError("provider response is unavailable")
                return provider_network_response(encoded, manifest)
    except Exception as failure:
        transport._log_failure(failure)
        if is_managed_mode:
            return managed_collection.managed_collection_error(failure)
        status = 400 if isinstance(failure, InvalidUsage) else transport._failure_status(failure)
        return transport._error(status)


async def _serve_managed_provider_page(request, parsed, verified):
    async with asyncio.timeout(DEFAULT_READ_TIMEOUT_MS / 1000):
        async with managed_collection.managed_import_collection_scope(request, parsed.managed_collection) as (
            reader,
            manifest,
        ):
            provider_payload = await _read_provider_payload(request, reader, parsed, verified)
            return managed_collection.managed_collection_response(
                provider_payload,
                parsed.managed_collection,
                manifest,
                maximum_bytes=_provider_response_limit(parsed, len(provider_payload["rows"])),
            )


async def _read_provider_payload(request, session, parsed, verified):
    """Compose and hydrate one page inside the caller's read snapshot."""

    pinned_target = await transport._resolve_pinned_target(session, parsed.target)
    service = CustomImportReadService(authorizer=transport._TransportAuthorizer(verified, pinned_target))
    authorization = ExtensionReadAuthorization(verified.credential)
    from api.endpoint.npi import _normalize_exact_npi

    query = _provider_relation_query(parsed, native_npi=_normalize_exact_npi(parsed.native_args.get("npi")))
    prepared = await service.prepare_npi_entity_relation(
        session,
        authorization=authorization,
        target=pinned_target,
        query=query,
    )
    context = ProviderImportQuery(prepared, compile_npi_entity_relation(prepared.statement), query.require_match)

    statewide = bool(parsed.native_args.get("state")) and not (
        parsed.native_args.get("city") or parsed.native_args.get("zip_code")
    )
    scope_preparer = _ProviderScopePreparer(
        session, service, authorization, pinned_target, query, prepared, use_default_roots=statewide
    )
    reply = await _provider_page(
        request,
        native_args=parsed.native_args,
        import_context=context,
        native_scope_preparer=(
            scope_preparer.prepare_provider_scope
            if query.context_filters or query.filters or prepared.normalized_order_terms
            else None
        ),
    )
    if reply.status != 200 and parsed.managed_collection is not None:
        from sanic.exceptions import SanicException

        raise SanicException("Provider data is unavailable.", status_code=reply.status)
    if reply.status != 200:
        raise CustomImportReadUnavailableError("provider response is unavailable")
    provider_payload = _provider_payload(reply.body)
    if len(reply.body) > _provider_response_limit(parsed, len(provider_payload["rows"])):
        raise CustomImportReadUnavailableError("provider response is unavailable")
    await _hydrate_provider_rows(
        session, service, authorization, pinned_target, scope_preparer.prepared, parsed, query, provider_payload["rows"]
    )
    await verify_published_generation(session, pinned_target)
    return provider_payload


async def _hydrate_provider_rows(
    session,
    service,
    authorization,
    pinned_target,
    prepared,
    parsed,
    query,
    provider_rows,
):
    """Hydrate each selected family once, including multiple addresses per NPI."""

    _provider_response_limit(parsed, len(provider_rows), maximum_rows=parsed.maximum_family_rows)
    if not parsed.include_filter:
        return
    require_match = (
        query.require_match if prepared.effective_require_match is None else prepared.effective_require_match
    )
    entity_values = tuple(dict.fromkeys(str(provider["npi"]) for provider in provider_rows))
    imported_items_by_entity = {}
    for start in range(0, max(len(entity_values), 1), MAX_FULL_FAMILY_PAGE_SIZE):
        imported_items_by_entity.update(
            await service.hydrate_npi_page(
                session,
                authorization=authorization,
                pinned_target=pinned_target,
                prepared=prepared,
                entity_values=entity_values[start : start + MAX_FULL_FAMILY_PAGE_SIZE],
                query=query,
            )
        )
    family_response_bytes = (
        MAX_GROUPED_DETAIL_RESPONSE_BYTES if _is_grouped_full_family_response(parsed) else transport._MAX_RESPONSE_BYTES
    )
    payload_by_entity = {}
    for entity, imported_item in imported_items_by_entity.items():
        family_payload = transport._provider_import_payload(imported_item, parsed.target)
        if (parsed.grouped_entity_selection is None or parsed.family_entitlement == "full_family") and len(
            transport._canonical_json_bytes(family_payload)
        ) > family_response_bytes:
            raise CustomImportReadUnavailableError("provider import response is unavailable")
        payload_by_entity[entity] = family_payload
    for provider in provider_rows:
        imported_item = payload_by_entity.get(str(provider["npi"]))
        if imported_item is None and require_match:
            raise CustomImportReadUnavailableError("provider import match is unavailable")
        provider["custom_import"] = imported_item


def _is_grouped_full_family_response(parsed) -> bool:
    """Return whether a provider page hydrates grouped full-family payloads inline."""

    return (
        parsed.include_filter
        and parsed.grouped_entity_selection is not None
        and parsed.family_entitlement == "full_family"
    )


def _provider_response_limit(parsed, row_count, *, maximum_rows=MAX_FULL_FAMILY_PAGE_SIZE):
    """One bounded native envelope plus one bounded allowance per row."""

    if not 0 <= row_count <= MAX_NPI_PAGE_SIZE:
        raise CustomImportReadUnavailableError("provider page exceeds its bound")
    has_full_families = parsed.include_filter and (
        parsed.grouped_entity_selection is None or parsed.family_entitlement == "full_family"
    )
    if has_full_families and row_count > maximum_rows:
        raise CustomImportReadUnavailableError("full-family provider page exceeds its bound")
    ordinary_limit = (row_count + 1) * transport._MAX_RESPONSE_BYTES
    if _is_grouped_full_family_response(parsed) and row_count > 0:
        return max(
            ordinary_limit,
            min((row_count + 1) * MAX_GROUPED_DETAIL_RESPONSE_BYTES, MAX_GROUPED_PAGE_RESPONSE_BYTES),
        )
    return ordinary_limit


def _provider_payload(body: bytes) -> dict[str, Any]:
    """Reject malformed native pages before collecting bounded hydration keys."""

    payload = json.loads(body)
    if (
        type(payload) is not dict
        or type(payload.get("rows")) is not list
        or len(payload["rows"]) > MAX_NPI_PAGE_SIZE
        or any(
            type(provider) is not dict or type(provider.get("npi")) not in {int, str} or "custom_import" in provider
            for provider in payload["rows"]
        )
    ):
        raise CustomImportReadUnavailableError("provider response is unavailable")
    try:
        _validate_npi_page(tuple(str(provider["npi"]) for provider in payload["rows"]))
    except CustomImportReadRequestError:
        raise CustomImportReadUnavailableError("provider response is unavailable") from None
    return payload


async def _provider_page(request: Any, **kwargs: Any):
    """Load the native handler only after signed transport validation."""

    from api.endpoint.npi import list_providers

    return await list_providers(request, **kwargs)
