# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Authenticated provider identities and exact offices in pinned network serving."""

import re
from urllib.parse import parse_qs

import asyncpg
from sanic import Blueprint, response
from sqlalchemy.exc import SQLAlchemyError

from api.control_auth import require_registry_auth
from api.custom_network_read_scope import partition_network_ids
from api.network_address_scope import network_address_read_scope
from api.network_provider_only_read import MAX_PROVIDER_NETWORKS, read_network_provider_only_page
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
from api.telehealth_filter import parse_include_telehealth_with_flag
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


def _validate_provider_network_ids(network_ids, membership_level):
    standard_ids, _custom_ids = partition_network_ids(network_ids)
    if membership_level == "provider" and (len(standard_ids) > MAX_PROVIDER_NETWORKS or len(network_ids) > 60):
        raise ValueError("network_provider_request_invalid")


def _is_network_telehealth_included(query_by_name) -> bool:
    if "include_telehealth" not in query_by_name:
        return False
    try:
        return parse_include_telehealth_with_flag({"include_telehealth": query_by_name["include_telehealth"][0]})[0]
    except Exception as exc:
        raise ValueError("network_provider_request_invalid") from exc


def _build_network_office_filters(query_by_name, min_address_sources: int, include_telehealth: bool) -> dict:
    filters_by_name: dict = {
        field: float(query_by_name[field][0]) for field in ("lat", "long", "radius_miles") if field in query_by_name
    }
    if "location_id" in query_by_name:
        filters_by_name["location_id"] = query_by_name["location_id"][0]
    if min_address_sources:
        filters_by_name["min_address_sources"] = min_address_sources
    if include_telehealth:
        filters_by_name["include_telehealth"] = True
    office_selection(**filters_by_name)
    return filters_by_name


def _validate_network_membership_params(
    query_by_name, *, is_detail, membership_level, min_address_sources, include_telehealth
):
    has_spatial_params = bool(set(query_by_name) & {"lat", "long", "radius_miles"})
    has_office_only_params = bool(
        min_address_sources or include_telehealth or set(query_by_name) & {"location_id", "lat", "long", "radius_miles"}
    )
    if (
        membership_level not in ({"office", "all"} if is_detail else {"office", "provider"})
        or (membership_level in {"provider", "all"} and has_office_only_params)
        or (include_telehealth and has_spatial_params)
    ):
        raise ValueError("network_provider_request_invalid")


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
        "include_telehealth",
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
    include_telehealth = _is_network_telehealth_included(query_by_name)
    _validate_network_membership_params(
        query_by_name,
        is_detail=is_detail,
        membership_level=membership_level,
        min_address_sources=min_address_sources,
        include_telehealth=include_telehealth,
    )
    network_ids = parse_canonical_network_ids(query_by_name["network_ids"][0])
    _validate_provider_network_ids(network_ids, membership_level)
    access_scope_sha256 = request.headers.get("X-Network-Access-Scope")
    if access_scope_sha256 is not None and re.fullmatch(r"[0-9a-f]{64}", access_scope_sha256) is None:
        raise ValueError("network_provider_request_invalid")
    generation_id = (
        _decimal(query_by_name["network_generation"][0], 1, 9223372036854775807)
        if "network_generation" in query_by_name
        else None
    )
    office_filters_by_name = _build_network_office_filters(query_by_name, min_address_sources, include_telehealth)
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
        403: "network_provider_forbidden",
        404: "network_provider_not_found",
        409: "network_provider_source_changed",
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


def _dedupe_provider_locations(locations) -> list[dict]:
    seen_keys: set[str] = set()
    seen_ids: set[str] = set()
    deduped_locations: list[dict] = []
    for loc in sorted(locations, key=lambda entry: str(entry["location_id"])):
        loc_key = str(loc["location_key"])
        loc_id = str(loc["location_id"])
        if loc_key in seen_keys or loc_id in seen_ids:
            continue
        seen_keys.add(loc_key)
        seen_ids.add(loc_id)
        deduped_locations.append(loc)
    return deduped_locations[:100]


def _dedupe_page_provider_locations(entries: list[dict]) -> list[dict]:
    seen_page_keys: set[str] = set()
    filtered_entries: list[dict] = []
    for entry in entries:
        original_locs = entry.get("locations") or []
        kept_locs: list[dict] = []
        for loc in original_locs:
            loc_key = str(loc["location_key"])
            if loc_key not in seen_page_keys:
                seen_page_keys.add(loc_key)
                kept_locs.append(loc)
        if original_locs and not kept_locs:
            continue
        filtered_entries.append({**entry, "locations": kept_locs[:100]})
    return filtered_entries


def _merge_office_provider_entries(std_providers, custom_providers):
    by_id: dict[tuple[str, str], dict] = {}
    for entry in std_providers:
        key = (str(entry["provider_system"]), str(entry["provider_id"]))
        by_id[key] = {**entry, "locations": _dedupe_provider_locations(entry.get("locations") or [])}
    for entry in custom_providers:
        key = (str(entry["provider_system"]), str(entry["provider_id"]))
        if key not in by_id:
            by_id[key] = {**entry, "locations": _dedupe_provider_locations(entry.get("locations") or [])}
            continue
        existing = by_id[key]
        existing["locations"] = _dedupe_provider_locations(existing["locations"] + list(entry.get("locations") or []))
        if existing.get("display_name") is None and entry.get("display_name") is not None:
            existing["display_name"] = entry["display_name"]
    return _dedupe_page_provider_locations([by_id[key] for key in sorted(by_id)])


def _merge_provider_entries(
    std_providers: list[dict],
    custom_providers: list[dict],
    *,
    provider_level: bool = False,
) -> list[dict]:
    """Merge standard and custom provider-member records by (provider_system, provider_id)."""
    if not provider_level:
        return _merge_office_provider_entries(std_providers, custom_providers)
    by_id: dict[tuple[str, str], dict] = {}
    for entry in list(std_providers) + list(custom_providers):
        key = (str(entry["provider_system"]), str(entry["provider_id"]))
        existing = by_id.get(key)
        if existing is None:
            by_id[key] = {
                "provider_system": entry["provider_system"],
                "provider_id": entry["provider_id"],
                "display_name": entry.get("display_name"),
                "npi": entry.get("npi"),
                "network_memberships": list(entry.get("network_memberships") or []),
            }
            continue
        if existing.get("display_name") is None and entry.get("display_name") is not None:
            existing["display_name"] = entry["display_name"]
        by_net = {int(item["network_id"]): dict(item) for item in existing["network_memberships"]}
        for item in entry.get("network_memberships") or []:
            nid = int(item["network_id"])
            if nid not in by_net:
                by_net[nid] = {"network_id": nid, "evidence_ids": sorted(set(item.get("evidence_ids") or []))}
            else:
                merged_ev = sorted(set(by_net[nid].get("evidence_ids") or []) | set(item.get("evidence_ids") or []))
                by_net[nid]["evidence_ids"] = merged_ev
        existing["network_memberships"] = [by_net[nid] for nid in sorted(by_net)]
    return [by_id[key] for key in sorted(by_id)]


def _custom_providers_query(office_filters, *, provider_id=None, limit=50, offset=0, membership_level="office"):
    from api.custom_network_read_scope import CustomProvidersQuery

    return CustomProvidersQuery(
        provider_id=provider_id,
        lat=office_filters.get("lat"),
        long=office_filters.get("long"),
        radius_miles=office_filters.get("radius_miles"),
        location_id=office_filters.get("location_id"),
        min_address_sources=int(office_filters.get("min_address_sources") or 0),
        limit=limit,
        offset=offset,
        membership_level=membership_level,
        include_telehealth=bool(office_filters.get("include_telehealth", False)),
    )


async def _read_standard_provider_document(driver, manifest, parameters_by_name, *, provider_system, provider_id):
    is_detail = provider_system is not None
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
            return await _read_provider_detail_with_level(
                driver,
                scope,
                provider_system=provider_system,
                provider_id=provider_id,
                parameters_by_name=parameters_by_name,
            )
        return await _read_provider_page(driver, scope, parameters_by_name)


async def _read_optional_standard_detail(driver, manifest, parameters_by_name, standard_ids, provider_identity):
    if not standard_ids:
        return None
    provider_system, provider_id = provider_identity
    std_params = {**parameters_by_name, "network_ids": standard_ids}
    try:
        return await _read_standard_provider_document(
            driver, manifest, std_params, provider_system=provider_system, provider_id=provider_id
        )
    except NetworkProviderNotFound:
        return None


async def _read_custom_detail_entries(driver, custom_scope, office_filters, provider_id, level):
    from api.custom_network_read_scope import read_custom_network_providers

    query = _custom_providers_query(
        office_filters,
        provider_id=provider_id,
        limit=1,
        offset=0,
        membership_level="provider" if level == "all" else "office",
    )
    _, custom_providers = await read_custom_network_providers(driver, custom_scope, query)
    if level == "all":
        custom_providers = [
            {
                "provider_system": entry["provider_system"],
                "provider_id": entry["provider_id"],
                "display_name": entry.get("display_name"),
                "npi": entry.get("npi"),
                "locations": [],
            }
            for entry in custom_providers
        ]
    if level == "all" and not office_filters:
        office_query = _custom_providers_query(
            {}, provider_id=provider_id, limit=1, offset=0, membership_level="office"
        )
        _, custom_office_providers = await read_custom_network_providers(driver, custom_scope, office_query)
        if custom_office_providers:
            custom_providers = custom_office_providers
    return custom_providers


async def _read_custom_provider_detail(driver, manifest, parameters_by_name, custom_bundle, provider_identity):
    from api.custom_network_read_scope import matched_custom_network_ids_for_npi

    standard_ids, custom_ids, custom_client_id, custom_scope = custom_bundle
    provider_system, provider_id = provider_identity
    office_filters = parameters_by_name["office_filters"]
    level = parameters_by_name["membership_level"]
    std_doc = await _read_optional_standard_detail(
        driver, manifest, parameters_by_name, standard_ids, provider_identity
    )
    custom_providers = (
        await _read_custom_detail_entries(driver, custom_scope, office_filters, provider_id, level)
        if provider_system == "npi"
        else []
    )
    if std_doc is None and not custom_providers:
        raise NetworkProviderNotFound("Provider not found in selected networks")
    std_list = [std_doc["provider"]] if std_doc is not None else []
    merged_provider = _merge_provider_entries(std_list, custom_providers)[0]
    provider_document = {"generation_id": manifest.generation_id, "provider": merged_provider}
    if level == "all":
        matched_ids = list(std_doc.get("matched_network_ids", [])) if std_doc else []
        if provider_system == "npi" and provider_id.isdigit():
            matched_ids.extend(
                await matched_custom_network_ids_for_npi(
                    driver, custom_client_id, int(provider_id), custom_ids, manifest=manifest
                )
            )
        provider_document["membership_level"] = "office" if merged_provider["locations"] else "provider"
        provider_document["matched_network_ids"] = sorted(set(matched_ids))
    return provider_document


async def _fetch_standard_provider_window(
    driver, manifest, parameters_by_name, standard_ids, window_limit, *, start_offset=0
):
    std_providers: list[dict] = []
    std_total = 0
    catalog_records_sql, catalog_networks_sql = await _provider_catalog_scope(
        driver, manifest, {**parameters_by_name, "network_ids": standard_ids}, is_detail=False
    )
    with (
        catalog.effective_catalog_read_scope(catalog_records_sql, catalog_networks_sql),
        network_address_read_scope(
            manifest,
            standard_ids,
            access_scope_sha256=parameters_by_name["access_scope_sha256"],
        ) as std_scope,
    ):
        std_cursor = start_offset
        while std_cursor < window_limit:
            chunk_limit = min(100, window_limit - std_cursor)
            std_params = {
                **parameters_by_name,
                "network_ids": standard_ids,
                "limit": chunk_limit,
                "offset": std_cursor,
            }
            std_doc = await _read_provider_page(driver, std_scope, std_params)
            std_total = int(std_doc.get("total_count") or 0)
            batch_items = list(std_doc.get("providers") or [])
            std_providers.extend(batch_items)
            if len(batch_items) < chunk_limit or not std_doc.get("has_more"):
                break
            std_cursor += chunk_limit
    return std_total, std_providers


_MIXED_PROVIDER_WINDOW_MAX = 1000


def _provider_sort_key(entry: dict) -> tuple[str, str]:
    return str(entry["provider_system"]), str(entry["provider_id"])


def _compact_positional_sql(sql_text: str, params: list) -> tuple[str, list]:
    remap: dict[int, int] = {}
    compacted_params: list = []

    def _replace(match: re.Match[str]) -> str:
        old_idx = int(match.group(1))
        new_idx = remap.get(old_idx)
        if new_idx is None:
            new_idx = len(compacted_params) + 1
            remap[old_idx] = new_idx
            compacted_params.append(params[old_idx - 1])
        return f"${new_idx}"

    return re.sub(r"\$([0-9]+)\b", _replace, sql_text), compacted_params


def _extract_identities_cte_prefix(sql_text: str) -> str:
    for delimiter in ("), page_identities AS MATERIALIZED (", "), page AS MATERIALIZED ("):
        if delimiter in sql_text:
            return sql_text.split(delimiter, 1)[0]
    raise NetworkProviderReadUnavailable("Unable to build exact mixed provider union count")


async def _build_std_identities_sql(driver, manifest, parameters_by_name, standard_ids) -> tuple[str, list]:
    from api import network_provider_only_read as po_read
    from api import network_provider_read as std_read

    catalog_records_sql, catalog_networks_sql = await _provider_catalog_scope(
        driver, manifest, {**parameters_by_name, "network_ids": standard_ids}, is_detail=False
    )
    with catalog.effective_catalog_read_scope(catalog_records_sql, catalog_networks_sql):
        if parameters_by_name["membership_level"] == "provider":
            std_sql, base_args = await po_read._page_query(driver, manifest, registry_schema())
            all_params = [
                *base_args,
                list(standard_ids),
                1,
                0,
                po_read.MAX_PROVIDER_EVIDENCE,
                std_read.MAX_RESPONSE_BYTES,
                manifest.generation_id,
            ]
        else:
            office_sel = NetworkOfficeSelection(**parameters_by_name["office_filters"])
            office_args = office_sel.arguments()
            std_sql, addr_args = std_read._provider_query(
                manifest,
                standard_ids,
                (None, None),
                office_args,
                office_sel.min_address_sources,
                use_large_prefix=False,
                include_telehealth=office_sel.include_telehealth,
            )
            all_params = [
                "{" + ",".join(str(nid) for nid in standard_ids) + "}",
                None,
                None,
                1,
                0,
                std_read.MAX_LOCATIONS,
                std_read.MAX_RESPONSE_BYTES,
                manifest.generation_id,
                *office_args,
                *addr_args,
            ]
    return _compact_positional_sql(_extract_identities_cte_prefix(std_sql), all_params)


async def _count_mixed_provider_union(driver, manifest, parameters_by_name, standard_ids, custom_scope) -> int | None:
    from api.custom_network_catalog_read import build_custom_identities_cte
    from api.custom_network_read_scope import _fetch_one_val

    level = parameters_by_name["membership_level"]
    query = _custom_providers_query(parameters_by_name["office_filters"], membership_level=level)
    custom_cte = build_custom_identities_cte(custom_scope, query)
    if custom_cte is None:
        return None
    custom_cte_sql, custom_params = custom_cte
    std_prefix, std_params = await _build_std_identities_sql(driver, manifest, parameters_by_name, standard_ids)
    shift = len(std_params)
    shifted_custom_cte = re.sub(r"\$([0-9]+)\b", lambda match: f"${int(match.group(1)) + shift}", custom_cte_sql)
    union_sql = (
        f"{std_prefix}\n), {shifted_custom_cte}\n"
        "SELECT COUNT(*)::bigint FROM (\n"
        "  SELECT provider_system, provider_id FROM identities\n"
        "  UNION\n"
        "  SELECT 'npi'::text AS provider_system, lpad(npi::text, 10, '0') AS provider_id FROM _custom_identities\n"
        ") AS _combined_identities"
    )
    total_val = await _fetch_one_val(driver, union_sql, *std_params, *custom_params)
    return int(total_val or 0)


def _needs_more_mixed_entries(merged, fetched, window_limit, is_exhausted, cursor) -> bool:
    if is_exhausted or cursor >= _MIXED_PROVIDER_WINDOW_MAX:
        return False
    if len(merged) < window_limit:
        return True
    if not fetched:
        return False
    return _provider_sort_key(fetched[-1]) < _provider_sort_key(merged[window_limit - 1])


async def _fetch_mixed_source_chunk(
    driver,
    manifest,
    parameters_by_name,
    standard_ids,
    custom_scope,
    *,
    is_standard: bool,
    cursor: int,
    deficit: int,
) -> tuple[int, list[dict], bool]:
    from api.custom_network_read_scope import read_custom_network_providers

    chunk_size = min(100, _MIXED_PROVIDER_WINDOW_MAX - cursor, deficit)
    if is_standard:
        total, next_entries = await _fetch_standard_provider_window(
            driver, manifest, parameters_by_name, standard_ids, cursor + chunk_size, start_offset=cursor
        )
    else:
        next_query = _custom_providers_query(
            parameters_by_name["office_filters"],
            limit=chunk_size,
            offset=cursor,
            membership_level=parameters_by_name["membership_level"],
        )
        total, next_entries = await read_custom_network_providers(driver, custom_scope, next_query)
    is_exhausted = not next_entries or len(next_entries) < chunk_size or (cursor + len(next_entries)) >= total
    return total, next_entries, is_exhausted


async def _fill_mixed_provider_window(driver, manifest, parameters_by_name, standard_ids, custom_scope, window_limit):
    from api.custom_network_read_scope import read_custom_network_providers

    level = parameters_by_name["membership_level"]
    req_limit = int(parameters_by_name["limit"])
    std_total, std_providers = await _fetch_standard_provider_window(
        driver, manifest, parameters_by_name, standard_ids, window_limit
    )
    is_std_exhausted = len(std_providers) < window_limit or len(std_providers) >= std_total
    initial_query = _custom_providers_query(
        parameters_by_name["office_filters"], limit=window_limit, offset=0, membership_level=level
    )
    custom_total, custom_providers = await read_custom_network_providers(driver, custom_scope, initial_query)
    is_custom_exhausted = len(custom_providers) < window_limit or len(custom_providers) >= custom_total
    merged = _merge_provider_entries(std_providers, custom_providers, provider_level=(level == "provider"))
    while True:
        needs_std = _needs_more_mixed_entries(merged, std_providers, window_limit, is_std_exhausted, len(std_providers))
        needs_custom = _needs_more_mixed_entries(
            merged, custom_providers, window_limit, is_custom_exhausted, len(custom_providers)
        )
        if not (needs_std or needs_custom):
            break
        deficit = max(req_limit, window_limit - len(merged))
        if needs_std:
            std_total, next_std, is_std_exhausted = await _fetch_mixed_source_chunk(
                driver,
                manifest,
                parameters_by_name,
                standard_ids,
                custom_scope,
                is_standard=True,
                cursor=len(std_providers),
                deficit=deficit,
            )
            std_providers.extend(next_std)
        if needs_custom:
            custom_total, next_custom, is_custom_exhausted = await _fetch_mixed_source_chunk(
                driver,
                manifest,
                parameters_by_name,
                standard_ids,
                custom_scope,
                is_standard=False,
                cursor=len(custom_providers),
                deficit=deficit,
            )
            custom_providers.extend(next_custom)
        merged = _merge_provider_entries(std_providers, custom_providers, provider_level=(level == "provider"))
    return merged, std_total, custom_total, is_std_exhausted, is_custom_exhausted


async def _read_custom_provider_page(driver, manifest, parameters_by_name, standard_ids, custom_scope):
    from api.custom_network_read_scope import read_custom_network_providers

    office_filters = parameters_by_name["office_filters"]
    level = parameters_by_name["membership_level"]
    req_limit = int(parameters_by_name["limit"])
    req_offset = int(parameters_by_name["offset"])
    if not standard_ids:
        query = _custom_providers_query(office_filters, limit=req_limit, offset=req_offset, membership_level=level)
        total_count, providers = await read_custom_network_providers(driver, custom_scope, query)
        return {
            **({"membership_level": "provider"} if level == "provider" else {}),
            "generation_id": manifest.generation_id,
            "total_count": total_count,
            "limit": req_limit,
            "offset": req_offset,
            "has_more": total_count > req_offset + req_limit,
            "providers": providers,
        }
    window_limit = req_offset + req_limit
    if window_limit > _MIXED_PROVIDER_WINDOW_MAX:
        raise NetworkProviderReadError("Mixed standard and custom provider pagination window exceeded")
    merged, std_total, custom_total, std_exhausted, custom_exhausted = await _fill_mixed_provider_window(
        driver, manifest, parameters_by_name, standard_ids, custom_scope, window_limit
    )
    if std_exhausted and custom_exhausted:
        total_count = len(merged)
        has_more = len(merged) > window_limit
    else:
        if std_total == 0:
            total_count = custom_total
        elif custom_total == 0:
            total_count = std_total
        else:
            exact_total = await _count_mixed_provider_union(
                driver, manifest, parameters_by_name, standard_ids, custom_scope
            )
            total_count = std_total if exact_total is None else exact_total
        has_more = len(merged) > window_limit or total_count > window_limit
    page_items = merged[req_offset:window_limit]
    return {
        **({"membership_level": "provider"} if level == "provider" else {}),
        "generation_id": manifest.generation_id,
        "total_count": total_count,
        "limit": req_limit,
        "offset": req_offset,
        "has_more": has_more,
        "providers": page_items,
    }


async def _dispatch_provider_document(driver, manifest, parameters_by_name, custom_headers, provider_identity):
    from api.custom_network_read_scope import partition_network_ids, resolve_custom_network_read_scope

    provider_system, provider_id = provider_identity
    standard_ids, custom_ids = partition_network_ids(parameters_by_name["network_ids"])
    if not custom_ids:
        return await _read_standard_provider_document(
            driver, manifest, parameters_by_name, provider_system=provider_system, provider_id=provider_id
        )
    custom_client_id, pinned_custom_versions, client_custom_revision = custom_headers
    custom_scope = await resolve_custom_network_read_scope(
        driver,
        manifest,
        client_id=custom_client_id,
        requested_custom_ids=custom_ids,
        pinned_versions=pinned_custom_versions,
        client_revision=client_custom_revision,
    )
    if provider_system is not None:
        return await _read_custom_provider_detail(
            driver,
            manifest,
            parameters_by_name,
            (standard_ids, custom_ids, custom_client_id, custom_scope),
            provider_identity,
        )
    return await _read_custom_provider_page(driver, manifest, parameters_by_name, standard_ids, custom_scope)


async def _provider_response(request, *, provider_system=None, provider_id=None):
    """Pin and read one complete result in a request-owned read-only transaction."""
    from sanic.exceptions import SanicException

    from api.custom_network_read_scope import extract_custom_network_headers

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
        custom_headers = extract_custom_network_headers(request)
    except ValueError:
        return _error(400)
    try:
        session = await bind_network_request_reader(request)
        async with network_serving_read_context(session) as driver:
            manifest = await resolve_network_serving_manifest(
                driver, generation_id=parameters_by_name["generation_id"], api_read=True
            )
            provider_document = await _dispatch_provider_document(
                driver, manifest, parameters_by_name, custom_headers, (provider_system, provider_id)
            )
        return response.json(
            provider_document, headers=_HEADERS | {"X-Network-Generation": str(manifest.generation_id)}
        )
    except SanicException as error:
        status = error.status_code if error.status_code in {400, 403, 404, 409, 503} else 503
        return _error(status)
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
