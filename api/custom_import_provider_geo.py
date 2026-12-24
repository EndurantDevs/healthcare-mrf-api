# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Signed imported-field geo reads with live-native identity pagination."""

from __future__ import annotations

import asyncio
import hashlib
import json
from dataclasses import dataclass
from typing import Any

from sanic.exceptions import InvalidUsage, SanicException
from sanic.request.parameters import RequestParameters

from api import custom_import_provider_collection as managed_collection
from api import custom_import_read_http as transport
from api.custom_import_provider_geo_cursor import GeoCursorState, issue_geo_cursor, open_geo_cursor
from api.custom_import_provider_http import (
    _hydrate_provider_rows,
    _parse_provider_request,
    _provider_relation_query,
    _provider_response_limit,
    _ProviderScopePreparer,
)
from api.custom_import_provider_sql import (
    SECONDARY_ORDER_PARAMETER_PREFIX,
    ComposedOrderTerm,
    ProviderImportQuery,
    compile_npi_entity_prefilter,
    compile_npi_entity_relation,
)
from api.network_address_scope import current_network_address_scope
from api.provider_geo_search import canonical_cursor_extra_clause
from api.provider_geo_sql import primary_selected_geo_entity_scope
from api.provider_list_sql import _is_unified_address_table
from api.signed_request_reader import signed_request_reader
from process.custom_import.read_contracts import (
    DEFAULT_READ_TIMEOUT_MS,
    MAX_CURSOR_TTL_SECONDS,
    CustomImportReadCursorError,
    CustomImportReadRequestError,
    CustomImportReadUnavailableError,
    ExtensionReadAuthorization,
    PinnedReadTarget,
    canonical_read_document,
)
from process.custom_import.read_core import (
    CustomImportReadService,
    NpiEntityRelationQuery,
    _bounded_read_window,
    _validate_npi_page,
)
from process.custom_import.read_identity import verify_published_generation

CUSTOM_IMPORT_PROVIDER_GEO_PATH = "/api/v1/extensions/custom-import/providers/geo"
MAX_GEO_PAGE_SIZE = 50
_GEO_QUERY_FIELDS = frozenset(
    "lat long state zip_codes radius limit cursor include_total paginate view q exclude_npi codes plan_network "
    "classification specialization section display_name primary_only entity_type_code provider_sex_code "
    "procedure_codes procedure_code_system medication_codes medication_code_system year plan_release_id "
    "min_address_sources min_address_score".split()
)
_GEO_PLAN_SCOPE_FIELDS = frozenset({"plan_release_id"})
_GEO_TRUE_VALUES = frozenset({"1", "true", "yes", "on"})
_GEO_FALSE_VALUES = frozenset({"0", "false"})


def _parse_geo_native_query(document: object) -> RequestParameters:
    """Close the signed native geo shape and require bounded pages with explicit total mode."""

    raw_include_total = str(document.get("include_total", "true")).strip().lower() if type(document) is dict else ""
    if (
        type(document) is not dict
        or not set(document) <= _GEO_QUERY_FIELDS
        or any(
            type(value) is not str or len(value) > (2560 if name in _GEO_PLAN_SCOPE_FIELDS else 2048) or "\x00" in value
            for name, value in document.items()
        )
        or str(document.get("view", "")).strip().lower() not in {"", "card"}
        or raw_include_total not in (_GEO_TRUE_VALUES | _GEO_FALSE_VALUES)
    ):
        raise CustomImportReadRequestError("native provider geo query is invalid")
    try:
        limit = int(document.get("limit", "5"))
    except ValueError:
        raise CustomImportReadRequestError("native provider geo query is invalid") from None
    if not 1 <= limit <= MAX_GEO_PAGE_SIZE:
        raise CustomImportReadRequestError("native provider geo query is invalid")
    normalized_include_total = "true" if raw_include_total in _GEO_TRUE_VALUES else "false"
    return RequestParameters(
        {**{name: [value] for name, value in document.items()}, "include_total": [normalized_include_total]}
    )


def _build_composed_order_terms(
    primary_prepared: Any,
    secondary_prepared: Any,
    composed_order: tuple[tuple[str, Any], ...],
) -> tuple[ComposedOrderTerm, ...]:
    """Map requested primary/order_import order terms to normalized sort slots and absent defaults."""

    primary_defaults = getattr(primary_prepared, "order_absent_defaults", ())
    secondary_defaults = getattr(secondary_prepared, "order_absent_defaults", ())
    primary_excluded = getattr(primary_prepared, "exclude_match", False)
    primary_index = 0
    secondary_index = 0
    composed_terms: list[ComposedOrderTerm] = []
    for source, _raw_term in composed_order:
        if source == "primary":
            if primary_excluded:
                continue
            term = primary_prepared.normalized_order_terms[primary_index]
            absent_default = primary_defaults[primary_index] if primary_index < len(primary_defaults) else None
            composed_terms.append(ComposedOrderTerm("primary", primary_index, term.direction, absent_default))
            primary_index += 1
        else:
            term = secondary_prepared.normalized_order_terms[secondary_index]
            absent_default = secondary_defaults[secondary_index] if secondary_index < len(secondary_defaults) else None
            composed_terms.append(ComposedOrderTerm("order_import", secondary_index, term.direction, absent_default))
            secondary_index += 1
    return tuple(composed_terms)


def _cursor_scope_digest(primary_scope: str, secondary_scope: str | None) -> str:
    """Bind geo cursors to the primary scope, or a composite digest when dual-import ordering is active."""

    if secondary_scope is None:
        return primary_scope
    return hashlib.sha256(
        canonical_read_document(
            {
                "contract": "custom-import-provider-geo-scope/v1",
                "order_import": secondary_scope,
                "primary": primary_scope,
            }
        )
    ).hexdigest()


@dataclass(repr=False)
class _DualGeoScopePreparer:
    """Scope primary relation to native_eligible_geo and secondary order relation to primary_selected_geo."""

    primary: _ProviderScopePreparer
    secondary: _ProviderScopePreparer
    composed_order: tuple[tuple[str, Any], ...]

    @property
    def prepared(self):
        """Return the latest prepared primary entity relation."""
        return self.primary.prepared

    @property
    def secondary_prepared(self):
        """Return the latest prepared secondary order-only entity relation."""
        return self.secondary.prepared

    async def prepare_provider_scope(self, native_entity_scope):
        """Compile both scoped relations with disjoint bind-parameter prefixes."""

        primary_prepared = await self.primary.prepare(native_entity_scope)
        secondary_prepared = await self.secondary.prepare(primary_selected_geo_entity_scope())
        composed_terms = _build_composed_order_terms(primary_prepared, secondary_prepared, self.composed_order)
        return ProviderImportQuery(
            primary_prepared,
            compile_npi_entity_relation(primary_prepared.statement),
            self.primary.query.require_match,
            has_native_scope=True,
            secondary_prepared=secondary_prepared,
            secondary_compiled=compile_npi_entity_relation(
                secondary_prepared.statement, parameter_prefix=SECONDARY_ORDER_PARAMETER_PREFIX
            ),
            composed_order_terms=composed_terms,
            prefilter_compiled=compile_npi_entity_prefilter(primary_prepared.prefilter),
        )


@dataclass
class _GeoCursorBinding:
    """Request-local binding after native coordinates and filters are resolved."""

    session: Any
    pinned_target: PinnedReadTarget
    import_context: ProviderImportQuery
    native_args: RequestParameters
    secret: bytes
    trusted_now: int
    query_fingerprint: str | None = None
    prior_cursor: GeoCursorState | None = None
    scope_preparer: Any | None = None
    network_generation: int | None = None

    def _active_scope_digest(self, prepared: Any, secondary_prepared: Any | None) -> str:
        secondary_scope = None if secondary_prepared is None else secondary_prepared.authorization_scope_sha256
        return _cursor_scope_digest(prepared.authorization_scope_sha256, secondary_scope)

    async def prepare(self, *, session: Any, **effective_query: Any) -> tuple[str, str] | None:
        """Open the cursor only against the complete effective native query."""

        if session is not self.session or self.query_fingerprint is not None:
            raise CustomImportReadUnavailableError("provider geo snapshot is unavailable")
        prepared = self.import_context.prepared if self.scope_preparer is None else self.scope_preparer.prepared
        secondary_prepared = (
            getattr(self.import_context, "secondary_prepared", None)
            if self.scope_preparer is None
            else getattr(self.scope_preparer, "secondary_prepared", None)
        )
        effective_query_by_name = dict(effective_query)
        minimum = int((effective_query_by_name.get("query_parameters") or {}).get("min_address_sources") or 0)
        if minimum and isinstance(effective_query_by_name.get("extra_clause"), str):
            address_sql = str(effective_query_by_name.get("address_table_sql") or "")
            effective_query_by_name["extra_clause"] = canonical_cursor_extra_clause(
                effective_query_by_name["extra_clause"],
                minimum,
                address_sql,
                is_unified_geo=_is_unified_address_table(address_sql),
            )
        cursor_document_by_name = {
            "contract": "custom-import-provider-geo/v1",
            "native_query": {name: self.native_args.getlist(name) for name in self.native_args if name != "cursor"},
            "effective_query": effective_query_by_name,
            "import_query": prepared.query_fingerprint,
            "require_match": self.import_context.require_match,
        }
        if secondary_prepared is not None:
            cursor_document_by_name["order_import_query"] = secondary_prepared.query_fingerprint
            cursor_document_by_name["composed_order"] = [
                [term.source, term.source_ordinal, term.direction] for term in self.import_context.composed_order_terms
            ]
        if getattr(self.import_context, "exclude_match", False):
            cursor_document_by_name["exclude_match"] = True
        scope = current_network_address_scope()
        if scope is not None:
            self.network_generation = scope.manifest.generation_id
            cursor_document_by_name["network_scope"] = {
                "generation": self.network_generation,
                "approved_custom_revision": scope.manifest.approved_custom_revision,
                "manifest_sha256": scope.manifest.manifest_sha256,
                "access_scope_sha256": scope.access_scope_sha256,
            }
        self.query_fingerprint = hashlib.sha256(canonical_read_document(cursor_document_by_name)).hexdigest()
        token = self.native_args.get("cursor")
        if token is None:
            return None
        self.prior_cursor = open_geo_cursor(
            token,
            secret=self.secret,
            pinned_target=self.pinned_target,
            query_fingerprint=self.query_fingerprint,
            authorization_scope_sha256=self._active_scope_digest(prepared, secondary_prepared),
            trusted_now=self.trusted_now,
            network_generation=self.network_generation,
        )
        return self.prior_cursor.anchor_npi, self.prior_cursor.anchor_address_key

    def next_cursor(self, anchor: list[str] | None) -> str | None:
        """Preserve the original expiry rather than extending every page's TTL."""

        if self.query_fingerprint is None:
            raise CustomImportReadUnavailableError("provider geo cursor binding is unavailable")
        if anchor is None:
            return None
        state = GeoCursorState(
            target=self.pinned_target,
            query_fingerprint=self.query_fingerprint,
            authorization_scope_sha256=self._active_scope_digest(
                self.import_context.prepared, getattr(self.import_context, "secondary_prepared", None)
            ),
            anchor_npi=anchor[0],
            anchor_address_key=anchor[1],
            issued_at=self.prior_cursor.issued_at if self.prior_cursor else self.trusted_now,
            expires_at=self.prior_cursor.expires_at if self.prior_cursor else self.trusted_now + MAX_CURSOR_TTL_SECONDS,
            network_generation=self.network_generation,
        )
        try:
            return issue_geo_cursor(state, secret=self.secret)
        except CustomImportReadCursorError:
            raise CustomImportReadUnavailableError("provider geo continuation is unavailable") from None


async def serve_custom_import_provider_geo(request: Any, session: Any):
    """Authorize before all geo reads and use one bounded read-only snapshot."""

    if (
        getattr(request, "method", None) != "POST"
        or getattr(request, "path", None) != CUSTOM_IMPORT_PROVIDER_GEO_PATH
        or getattr(request, "query_string", "")
    ):
        return transport._error(404)
    is_managed_mode = False
    try:
        body = getattr(request, "body", None)
        if type(body) is not bytes or not 1 <= len(body) <= managed_collection.MAX_MANAGED_BODY_BYTES:
            raise transport._fail()
        parsed = _parse_provider_request(
            body,
            native_query_parser=_parse_geo_native_query,
            allow_managed_collection=True,
            collection_kind="geo",
        )
        is_managed_mode = parsed.managed_collection is not None
        if not is_managed_mode and len(body) > transport._MAX_BODY_BYTES:
            raise transport._fail()
        trusted_now = transport._trusted_now()
        verified = transport._verify_provider_transport(
            headers=request.headers,
            body=body,
            request=parsed,
            trusted_now=trusted_now,
            keyring=transport._keyring(),
            path=CUSTOM_IMPORT_PROVIDER_GEO_PATH,
            managed_collection=is_managed_mode,
        )
        cursor_secret = transport._cursor_secret()
        if is_managed_mode:
            return await _serve_managed_geo(request, parsed, verified, cursor_secret, trusted_now)
        async with (
            asyncio.timeout(DEFAULT_READ_TIMEOUT_MS / 1000),
            signed_request_reader(request, session, verified_request_id=verified.request_id) as session,
        ):
            async with _bounded_read_window(session, timeout_ms=DEFAULT_READ_TIMEOUT_MS):
                geo_payload = await _read_geo_payload(request, session, parsed, verified, cursor_secret, trusted_now)
                encoded = transport._canonical_json_bytes(geo_payload)
                if len(encoded) > _provider_response_limit(parsed, len(geo_payload["items"])):
                    raise CustomImportReadUnavailableError("provider geo response is unavailable")
                return transport._response(encoded, 200)
    except Exception as failure:
        transport._log_failure(failure)
        if is_managed_mode:
            if isinstance(failure, CustomImportReadCursorError):
                return transport._error(409)
            return managed_collection.managed_collection_error(failure)
        status = 400 if isinstance(failure, InvalidUsage) else transport._failure_status(failure)
        return transport._error(status)


async def _serve_managed_geo(request, parsed, verified, cursor_secret, trusted_now):
    async with asyncio.timeout(DEFAULT_READ_TIMEOUT_MS / 1000):
        async with managed_collection.managed_import_collection_scope(request, parsed.managed_collection) as (
            reader,
            manifest,
        ):
            payload = await _read_geo_payload(request, reader, parsed, verified, cursor_secret, trusted_now)
            return managed_collection.managed_collection_response(
                payload,
                parsed.managed_collection,
                manifest,
                maximum_bytes=_provider_response_limit(parsed, len(payload["items"])),
            )


async def _prepare_secondary_order_import(
    session,
    parsed,
    verified,
    authorization,
    primary_prepared,
    primary_scope_preparer,
):
    """Resolve and prepare the optional secondary order-only import for geo composition."""

    order_import = parsed.order_import
    order_pinned_target = await transport._resolve_pinned_target(session, order_import.target)
    order_verified = transport._VerifiedTransport(
        verified.credential,
        order_import.authorization_scope_sha256,
        order_import.target,
        verified.request_id,
    )
    order_service = CustomImportReadService(
        authorizer=transport._TransportAuthorizer(order_verified, order_pinned_target)
    )
    order_query = NpiEntityRelationQuery(
        context_filters=(),
        filters=(),
        order_terms=tuple(term for order_source, term in parsed.composed_order if order_source == "order_import"),
        require_match=False,
        require_exact_context=False,
        grouped_entity_selection=order_import.grouped_entity_selection,
    )
    order_prepared = await order_service.prepare_npi_entity_relation(
        session,
        authorization=authorization,
        target=order_pinned_target,
        query=order_query,
    )
    composed_terms = _build_composed_order_terms(primary_prepared, order_prepared, parsed.composed_order)
    import_query = ProviderImportQuery(
        primary_prepared,
        compile_npi_entity_relation(primary_prepared.statement),
        primary_scope_preparer.query.require_match,
        secondary_prepared=order_prepared,
        secondary_compiled=compile_npi_entity_relation(
            order_prepared.statement, parameter_prefix=SECONDARY_ORDER_PARAMETER_PREFIX
        ),
        composed_order_terms=composed_terms,
        prefilter_compiled=compile_npi_entity_prefilter(primary_prepared.prefilter),
    )
    order_scope_preparer = _ProviderScopePreparer(
        session, order_service, authorization, order_pinned_target, order_query, order_prepared, use_default_roots=False
    )
    dual_preparer = _DualGeoScopePreparer(primary_scope_preparer, order_scope_preparer, parsed.composed_order)
    return order_pinned_target, import_query, dual_preparer


def _single_import_context(prepared: Any, require_match: bool) -> ProviderImportQuery:
    """Compile one primary imported relation with any optional read-core prefilter."""
    return ProviderImportQuery(
        prepared,
        compile_npi_entity_relation(prepared.statement),
        require_match,
        prefilter_compiled=compile_npi_entity_prefilter(prepared.prefilter),
    )


async def _read_geo_payload(request, session, parsed, verified, cursor_secret, trusted_now):
    """Compose live native addresses with one immutable imported family pin and optional order import."""

    pinned_target = await transport._resolve_pinned_target(session, parsed.target)
    service = CustomImportReadService(authorizer=transport._TransportAuthorizer(verified, pinned_target))
    authorization = ExtensionReadAuthorization(verified.credential)
    query = _provider_relation_query(parsed)
    prepared = await service.prepare_npi_entity_relation(
        session,
        authorization=authorization,
        target=pinned_target,
        query=query,
    )
    primary_scope_preparer = _ProviderScopePreparer(
        session, service, authorization, pinned_target, query, prepared, use_default_roots=query.require_match
    )
    order_pinned_target = None
    if parsed.order_import is not None:
        order_pinned_target, context, scope_preparer = await _prepare_secondary_order_import(
            session, parsed, verified, authorization, prepared, primary_scope_preparer
        )
    else:
        context = _single_import_context(prepared, query.require_match)
        scope_preparer = primary_scope_preparer
    binding = _GeoCursorBinding(
        session,
        pinned_target,
        context,
        parsed.native_args,
        cursor_secret,
        int(transport._canonical_utc(trusted_now)[1].timestamp()),
        scope_preparer=scope_preparer,
    )
    reply = await _geo_page(
        request,
        native_args=parsed.native_args,
        import_context=context,
        prepare_cursor=binding.prepare,
        native_scope_preparer=scope_preparer.prepare_provider_scope,
    )
    if reply.status != 200 and parsed.managed_collection is not None:
        raise SanicException("Provider data is unavailable.", status_code=reply.status)
    if reply.status != 200:
        raise CustomImportReadUnavailableError("provider geo response is unavailable")
    include_total = str(parsed.native_args.get("include_total", "true")).strip().lower() in _GEO_TRUE_VALUES
    geo_payload = _geo_payload(reply.body, int(parsed.native_args.get("limit", "5")), include_total=include_total)
    if len(reply.body) > _provider_response_limit(parsed, len(geo_payload["items"])):
        raise CustomImportReadUnavailableError("provider geo response is unavailable")
    geo_payload["next_cursor"] = binding.next_cursor(geo_payload.pop("_custom_import_next_anchor"))
    await _hydrate_provider_rows(
        session, service, authorization, pinned_target, scope_preparer.prepared, parsed, query, geo_payload["items"]
    )
    await verify_published_generation(session, pinned_target)
    if order_pinned_target is not None:
        await verify_published_generation(session, order_pinned_target)
    return geo_payload


def _geo_payload(body: bytes, limit: int, *, include_total: bool = True) -> dict[str, Any]:
    """Require the exact native page envelope before hydrating unique NPIs."""

    geo_payload = json.loads(body)
    valid_total = (
        type(geo_payload.get("total_count")) is int and geo_payload["total_count"] >= len(geo_payload["items"])
        if include_total
        else geo_payload.get("total_count") is None
    )
    if (
        type(geo_payload) is not dict
        or set(geo_payload)
        != {"items", "total_count", "next_cursor", "has_more", "result_identity", "_custom_import_next_anchor"}
        or type(geo_payload["items"]) is not list
        or not 0 <= len(geo_payload["items"]) <= limit
        or not valid_total
        or type(geo_payload["has_more"]) is not bool
        or geo_payload["result_identity"] != ["npi", "address_key"]
        or geo_payload["next_cursor"] is not None
        or any(
            type(provider) is not dict or type(provider.get("npi")) not in {int, str}
            for provider in geo_payload["items"]
        )
    ):
        raise CustomImportReadUnavailableError("provider geo response is unavailable")
    try:
        _validate_npi_page(tuple(dict.fromkeys(str(provider["npi"]) for provider in geo_payload["items"])))
    except CustomImportReadRequestError:
        raise CustomImportReadUnavailableError("provider geo response is unavailable") from None
    anchor = geo_payload["_custom_import_next_anchor"]
    if geo_payload["has_more"]:
        if (
            not geo_payload["items"]
            or type(anchor) is not list
            or len(anchor) != 2
            or any(type(anchor_part) is not str for anchor_part in anchor)
            or anchor[0] != str(geo_payload["items"][-1]["npi"])
            or ("address_key" in geo_payload["items"][-1] and anchor[1] != geo_payload["items"][-1]["address_key"])
        ):
            raise CustomImportReadUnavailableError("provider geo continuation is unavailable")
    elif anchor is not None:
        raise CustomImportReadUnavailableError("provider geo continuation is unavailable")
    return geo_payload


async def _geo_page(request: Any, **kwargs: Any):
    """Load the native geo handler only after signed authorization."""

    from api.endpoint.npi import get_near_npi

    return await get_near_npi(request, **kwargs)
