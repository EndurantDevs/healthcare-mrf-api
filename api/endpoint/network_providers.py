# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Authenticated provider identities and exact offices in pinned network serving."""

import re
from urllib.parse import parse_qs

import asyncpg
from sanic import Blueprint, response
from sqlalchemy.exc import SQLAlchemyError

from api.control_auth import require_registry_auth
from api.network_address_scope import network_address_read_scope
from api.network_provider_only_read import read_network_provider_only_page
from api.network_provider_read import (
    NetworkOfficeSelection,
    NetworkProviderNotFound,
    NetworkProviderReadError,
    NetworkProviderReadUnavailable,
    office_selection,
    read_network_provider_detail,
    read_network_provider_page,
)
from api.network_provider_read import (
    _selector as validate_provider_identity,
)
from api.network_serving_read_context import bind_network_request_reader, network_serving_read_context
from api.plan_member_read import serve_plan_member_detail, serve_plan_member_page
from api.plan_scope_selection import ALL_PLAN_SCOPE_PARAM_NAMES
from db.registry_schema import registry_schema
from process import registry_effective_network_catalog as catalog
from process.network_serving_read import (
    NetworkServingReadUnavailable,
    parse_canonical_network_ids,
    resolve_network_serving_manifest,
)

blueprint = Blueprint("network_providers", url_prefix="/registry/serving", version=1)
_HEADERS = {"Cache-Control": "private, no-store"}


@blueprint.middleware("response")
async def private_response(_request, result):
    """Keep authentication failures and all provider results private."""
    result.headers.update(_HEADERS)


def _decimal(value, minimum, maximum):
    if type(value) is not str or re.fullmatch(r"0|[1-9][0-9]{0,18}", value) is None:
        raise ValueError("network_provider_request_invalid")
    number = int(value)
    if not minimum <= number <= maximum:
        raise ValueError("network_provider_request_invalid")
    return number


def _parameters(request, *, is_detail):
    """Validate the complete unique selector boundary before database access."""
    if request.body or len(request.query_string.encode("utf-8")) > 2048:
        raise ValueError("network_provider_request_invalid")
    allowed_names = {
        "network_ids",
        "network_generation",
        "location_id",
        "lat",
        "long",
        "radius_miles",
        "membership_level",
        "min_address_sources",
    }
    if not is_detail:
        allowed_names.update(("limit", "offset"))
    query_by_name = parse_qs(
        request.query_string, keep_blank_values=True, strict_parsing=True, max_num_fields=len(allowed_names)
    )
    if (
        set(query_by_name) - allowed_names
        or "network_ids" not in query_by_name
        or any(len(query_values) != 1 for query_values in query_by_name.values())
    ):
        raise ValueError("network_provider_request_invalid")
    membership_level = query_by_name.get("membership_level", ["office"])[0]
    min_address_sources = _decimal(query_by_name.get("min_address_sources", ["0"])[0], 0, 2147483647)
    if membership_level not in ({"office", "all"} if is_detail else {"office", "provider"}) or (
        membership_level in {"provider", "all"}
        and (min_address_sources or set(query_by_name) & {"location_id", "lat", "long", "radius_miles"})
    ):
        raise ValueError("network_provider_request_invalid")
    network_ids = parse_canonical_network_ids(query_by_name["network_ids"][0])
    if membership_level == "provider" and len(network_ids) > 50:
        raise ValueError("network_provider_request_invalid")
    access_scope_sha256 = request.headers.get("X-Network-Access-Scope")
    if access_scope_sha256 is not None and re.fullmatch(r"[0-9a-f]{64}", access_scope_sha256) is None:
        raise ValueError("network_provider_request_invalid")
    generation_id = (
        _decimal(query_by_name["network_generation"][0], 1, 9223372036854775807)
        if "network_generation" in query_by_name
        else None
    )
    office_filters_by_name = {
        field: float(query_by_name[field][0]) for field in ("lat", "long", "radius_miles") if field in query_by_name
    }
    if "location_id" in query_by_name:
        office_filters_by_name["location_id"] = query_by_name["location_id"][0]
    if min_address_sources:
        office_filters_by_name["min_address_sources"] = min_address_sources
    office_selection(**office_filters_by_name)
    return {
        "network_ids": network_ids,
        "membership_level": membership_level,
        "generation_id": generation_id,
        "limit": _decimal(query_by_name.get("limit", ["50"])[0], 1, 100),
        "offset": _decimal(query_by_name.get("offset", ["0"])[0], 0, 1_000_000),
        "access_scope_sha256": access_scope_sha256,
        "office_filters": office_filters_by_name,
    }


def _error(status, generation_id=None):
    code_by_status = {
        400: "network_provider_request_invalid",
        404: "network_provider_not_found",
        503: "network_provider_unavailable",
    }
    headers = _HEADERS if generation_id is None else _HEADERS | {"X-Network-Generation": str(generation_id)}
    return response.json({"error": {"code": code_by_status[status]}}, status=status, headers=headers)


async def _read_provider_page(connection, scope, parameters_by_name):
    if parameters_by_name["membership_level"] == "provider":
        return await read_network_provider_only_page(
            connection, scope, limit=parameters_by_name["limit"], offset=parameters_by_name["offset"]
        )
    return await read_network_provider_page(
        connection,
        scope,
        limit=parameters_by_name["limit"],
        offset=parameters_by_name["offset"],
        office_filters=NetworkOfficeSelection(**parameters_by_name["office_filters"]),
    )


_DEFAULT_EFFECTIVE_CATALOG_SQL = catalog.effective_catalog_sql
_DEFAULT_EFFECTIVE_CATALOG_NETWORKS_SQL = catalog.effective_catalog_networks_sql


async def _provider_catalog_scope(driver, manifest, parameters_by_name, *, is_detail: bool):
    """Resolve bindings-only or full catalog SQL for the requested membership level."""
    selected_ids = parameters_by_name["network_ids"]
    if (
        not is_detail
        and parameters_by_name["membership_level"] == "provider"
        and catalog.effective_catalog_sql is _DEFAULT_EFFECTIVE_CATALOG_SQL
        and catalog.effective_catalog_networks_sql is _DEFAULT_EFFECTIVE_CATALOG_NETWORKS_SQL
    ):
        bindings_sql = await catalog.effective_catalog_bindings_sql(
            driver, manifest, registry_schema(), selected_networks="$2::integer[]"
        )
        return bindings_sql, None
    selected_sql = (
        "ARRAY[" + ",".join(str(int(network_id)) for network_id in selected_ids) + "]::integer[]"
        if selected_ids
        else None
    )
    records_sql = await catalog.effective_catalog_sql(
        driver, manifest, registry_schema(), selected_networks=selected_sql
    )
    networks_sql = await catalog.effective_catalog_networks_sql(driver, manifest, registry_schema())
    return records_sql, networks_sql


def _uses_plan_member_scope(request) -> bool:
    query_string = getattr(request, "query_string", "") or ""
    if getattr(request, "body", b"") or len(query_string.encode("utf-8")) > 4096:
        return False
    try:
        parsed_by_name = parse_qs(query_string, keep_blank_values=True, strict_parsing=True, max_num_fields=64)
    except ValueError:
        return False
    has_plan_key = bool(set(parsed_by_name) & set(ALL_PLAN_SCOPE_PARAM_NAMES))
    has_network_key = bool(set(parsed_by_name) & {"network_ids", "network_generation"})
    return has_plan_key and not has_network_key


async def _pin_provider_only_approved_revision(connection, manifest, control_schema: str) -> int:
    """Pin the manifest's retained approved membership source before reading provider-only evidence."""
    from process.network_approved_membership_source import pin_api_retained_approved_membership_source

    approved, _relation = await pin_api_retained_approved_membership_source(
        connection, manifest, control_schema=control_schema
    )
    if approved.generation_id != manifest.source_generations.get("custom_membership"):
        raise NetworkProviderReadUnavailable("Pinned provider-only approved mapping is unavailable")
    return approved.approved_revision


async def _matched_detail_provider_only_ids(connection, scope, *, provider_system, provider_id, candidate_ids):
    """Verify retained approved revision and probe provider-only matches for candidate networks."""
    from process.registry_provider_network_membership import (
        _active_candidate_network_ids,
        _matched_provider_only_network_ids,
    )

    control_schema = registry_schema()
    approved_revision = await _pin_provider_only_approved_revision(connection, scope.manifest, control_schema)
    active_ids = await _active_candidate_network_ids(
        connection, scope.manifest, control_schema, approved_revision, list(candidate_ids)
    )
    if not active_ids:
        return []
    return await _matched_provider_only_network_ids(
        connection,
        scope.manifest,
        provider_system,
        provider_id,
        active_ids,
        control_schema=control_schema,
        approved_revision=approved_revision,
    )


async def _read_provider_detail_with_level(connection, scope, *, provider_system, provider_id, parameters_by_name):
    """Read office-level detail, optionally falling back to provider-only evidence when membership_level='all'."""
    office_filters = NetworkOfficeSelection(**parameters_by_name["office_filters"])
    membership_level = parameters_by_name["membership_level"]
    try:
        detail_doc = await read_network_provider_detail(
            connection,
            scope,
            provider_system=provider_system,
            provider_id=provider_id,
            office_filters=office_filters,
        )
    except NetworkProviderNotFound:
        if membership_level != "all":
            raise
        matched_po_ids = await _matched_detail_provider_only_ids(
            connection,
            scope,
            provider_system=provider_system,
            provider_id=provider_id,
            candidate_ids=scope.network_ids,
        )
        if not matched_po_ids:
            raise
        return {
            "generation_id": scope.manifest.generation_id,
            "membership_level": "provider",
            "matched_network_ids": matched_po_ids,
            "provider": {
                "provider_system": provider_system,
                "provider_id": provider_id,
                "display_name": None,
                "npi": int(provider_id) if provider_system == "npi" and provider_id.isdigit() else None,
                "locations": [],
            },
        }
    if membership_level != "all":
        return detail_doc
    matched_ids = list(scope.network_ids)
    if len(scope.network_ids) > 1 and provider_system == "npi" and provider_id.isdigit():
        from process.registry_provider_network_membership import _matched_office_network_ids

        office_ids = await _matched_office_network_ids(
            connection, scope.manifest, int(provider_id), list(scope.network_ids)
        )
        remaining_ids = [nid for nid in scope.network_ids if nid not in set(office_ids)]
        po_ids = (
            await _matched_detail_provider_only_ids(
                connection, scope, provider_system=provider_system, provider_id=provider_id, candidate_ids=remaining_ids
            )
            if remaining_ids
            else []
        )
        matched_ids = sorted({*office_ids, *po_ids})
    return {**detail_doc, "membership_level": "office", "matched_network_ids": matched_ids}


async def _provider_response(request, *, provider_system=None, provider_id=None):
    """Pin and read one complete result in a request-owned read-only transaction."""
    require_registry_auth(request)
    is_detail = provider_system is not None
    if _uses_plan_member_scope(request):
        if is_detail:
            return await serve_plan_member_detail(request, provider_system, provider_id)
        return await serve_plan_member_page(request)
    try:
        parameters_by_name = _parameters(request, is_detail=is_detail)
        if is_detail:
            validate_provider_identity(provider_system, provider_id)
    except ValueError:
        return _error(400)
    try:
        session = await bind_network_request_reader(request)
        async with network_serving_read_context(session) as driver:
            manifest = await resolve_network_serving_manifest(
                driver, generation_id=parameters_by_name["generation_id"], api_read=True
            )
            catalog_records_sql, catalog_networks_sql = await _provider_catalog_scope(
                driver, manifest, parameters_by_name, is_detail=is_detail
            )
            with (
                catalog.effective_catalog_read_scope(catalog_records_sql, catalog_networks_sql),
                network_address_read_scope(
                    manifest,
                    parameters_by_name["network_ids"],
                    access_scope_sha256=parameters_by_name["access_scope_sha256"],
                ) as scope,
            ):
                if is_detail:
                    provider_document = await _read_provider_detail_with_level(
                        driver,
                        scope,
                        provider_system=provider_system,
                        provider_id=provider_id,
                        parameters_by_name=parameters_by_name,
                    )
                else:
                    provider_document = await _read_provider_page(driver, scope, parameters_by_name)
        return response.json(
            provider_document, headers=_HEADERS | {"X-Network-Generation": str(manifest.generation_id)}
        )
    except NetworkProviderReadError:
        return _error(400)
    except NetworkProviderNotFound:
        return _error(404, manifest.generation_id)
    except (
        NetworkProviderReadUnavailable,
        NetworkServingReadUnavailable,
        asyncpg.PostgresError,
        SQLAlchemyError,
        ValueError,
    ):
        return _error(503)


@blueprint.get("/providers", ignore_body=False)
async def network_provider_page(request):
    """Return a bounded page of exact identities and their selected offices."""
    return await _provider_response(request)


@blueprint.get("/providers/<provider_system>/<provider_id>", ignore_body=False)
async def network_provider_detail(request, provider_system, provider_id):
    """Return one explicit identity only when it has a selected office."""
    return await _provider_response(request, provider_system=provider_system, provider_id=provider_id)
