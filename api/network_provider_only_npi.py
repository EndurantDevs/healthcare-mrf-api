# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Endpoint orchestration helpers for provider-only canonical network discovery."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping, Sequence
from collections.abc import Set as AbstractSet
from dataclasses import dataclass, replace
from typing import Any

import sanic
from sqlalchemy import false, select, text

from api.network_address_scope import (
    current_network_address_scope,
    scoped_address_parameters,
    scoped_address_relation_sql,
    scoped_default_public_geo_relation_sql,
    scoped_discovery_address_relation_sql,
    scoped_public_base_address_relation_sql,
)
from api.network_provider_only_location_policy import (
    PO_FALLBACK_ROW_FLAG,
    is_geo_query_outside_service_area,
    qualify_provider_only_addresses,
    service_area_state_sql,
)
from api.network_provider_only_scope import (
    PO_DISCOVERY_VERSION,
    _mixed_office_exists_sql,
    combined_point_hydration_address_relation_sql,
    custom_shadow_exclusion_sql,
    eligible_provider_only_npi_sql,
    merge_address_rows_by_location,
    provider_only_evidence_npi_rows_sql,
    provider_only_evidence_npis_sql,
    provider_only_evidence_probe_sql,
    public_base_address_relation_sql,
    pure_provider_only_npi_probe_sql,
    pure_provider_only_npi_sql,
    resolve_point_provider_only_npis,
    scoped_public_base_statement,
)
from api.provider_detail_sql import any_bigint_filter, any_string_filter
from api.provider_geo_search import prepare_nearby_projection_filters
from api.provider_geo_sql import nearby_extra_clauses
from db.models import EntityAddressUnified, NPIAddress


@dataclass(frozen=True)
class CombinedPoGeoContext:
    """Inputs required to build the public-office geo branch in combined network mode."""

    po_scope: Any
    base_extra_filters: Sequence[str]
    base_plan_pos: int
    provider_search: Any
    minimum: int
    score_and_geo: tuple[Any, ...]
    ilike_clause: str
    taxonomy_conditions: str
    query_flags: tuple[bool, bool, bool, bool]
    unified_cols: set[str]
    claims_scope: Any | None = None


@dataclass(frozen=True)
class NpiAddressBatchQuery:
    """Batch address query descriptor shared by candidate ranking and detail hydration."""

    address_model: Any
    address_table: Any
    selected_columns: Sequence[Any]
    unique_npis: list[int]
    existing_columns: set[str]
    extra_filters: Sequence[Any]
    type_clause: Any
    order_by_columns: Sequence[Any] = ()
    include_payer_logits: bool = False


def require_po_session(session: Any = None) -> Any:
    """Resolve the active reader session for provider-only queries, failing closed with 503."""
    if session is not None:
        return session
    from db.connection import current_session

    try:
        return current_session()
    except RuntimeError as error:
        raise sanic.exceptions.ServiceUnavailable("Canonical network reader is unavailable.") from error


async def execute_public_base_stmt(
    stmt: Any,
    po_scope: Any,
    *,
    session: Any,
    cap_deadline: Callable[[Any], Awaitable[Any]],
    read_fn: Callable[[Callable[[], Awaitable[Any]]], Awaitable[Any]],
    include_payer_logits: bool = False,
) -> Any:
    """Execute a SQLAlchemy SELECT rewritten against the pinned public base address relation."""
    rewritten = scoped_public_base_statement(stmt, po_scope, include_payer_logits=include_payer_logits)
    po_session = require_po_session(session)
    await cap_deadline(po_session)
    return await read_fn(lambda: po_session.execute(rewritten))


def append_po_cursor_scope(
    scope_entries: list[tuple[str, Any]],
    network_scope: Any,
    po_geo_source: str | None,
) -> None:
    """Bind provider-only and custom-network fingerprints into nearby cursor scopes."""
    if getattr(network_scope, "has_provider_only", False):
        po_scope = network_scope.provider_only
        scope_entries.append(
            (
                "network_po_discovery",
                (
                    PO_DISCOVERY_VERSION,
                    po_scope.pure_po_network_ids,
                    po_scope.mixed_network_ids,
                    po_scope.location_policy.fingerprint(),
                    po_geo_source or "",
                ),
            )
        )
    if network_scope is not None:
        if getattr(network_scope, "custom_scope", None) is not None:
            scope_entries.append(("network_custom_scope", network_scope.custom_scope.fingerprint()))
        return
    from api.custom_network_read_scope import current_unfiltered_custom_scope

    unfiltered_custom = current_unfiltered_custom_scope()
    if unfiltered_custom is not None:
        scope_entries.append(("unfiltered_custom_scope", unfiltered_custom.fingerprint()))


def resolve_list_po_address_table(
    network_scope: Any,
    address_table_sql: str,
    *,
    is_list_unified: bool,
    list_unified_cols: set[str],
) -> str:
    """Select public-base, combined PO, or custom-network discovery relation for /npi/all."""
    resolved_sql = address_table_sql
    has_inferred = not list_unified_cols or "inferred_npi" in list_unified_cols
    if getattr(network_scope, "has_provider_only", False) and is_list_unified:
        if getattr(network_scope, "is_standard_pure_provider_only", False):
            po_scope = network_scope.provider_only
            if getattr(network_scope, "has_custom_networks", False):
                pub_rel = scoped_public_base_address_relation_sql()
                npi_expr = "COALESCE(_po_std.npi, _po_std.inferred_npi)" if has_inferred else "_po_std.npi"
                probe = pure_provider_only_npi_probe_sql(po_scope, npi_expr=npi_expr)
                resolved_sql = f"(SELECT * FROM {pub_rel} AS _po_std WHERE {probe})"
            else:
                needs_payer_logits = bool(
                    po_scope.location_policy.corroboration_payer_keys
                    and (not list_unified_cols or "payer_positive_logits" in list_unified_cols)
                )
                resolved_sql = scoped_public_base_address_relation_sql(include_payer_logits=needs_payer_logits)
        else:
            resolved_sql = scoped_discovery_address_relation_sql(has_inferred_npi=has_inferred)
    if getattr(network_scope, "has_custom_networks", False) and is_list_unified:
        from api.custom_network_read_scope import custom_list_address_relation_sql

        standard_ids = getattr(
            network_scope, "effective_standard_network_ids", getattr(network_scope, "network_ids", None)
        )
        return custom_list_address_relation_sql(
            network_scope,
            resolved_sql if standard_ids else None,
            has_inferred_npi=has_inferred,
        )
    return resolved_sql


def list_po_service_area_clause(
    network_scope: Any,
    *,
    min_score: int,
    score_explicit: bool,
    available_columns: set[str] | frozenset[str] | None = None,
    alias: str = "c",
) -> str | None:
    """Return the SQL regional state fence for pure provider-only list/count reads when active."""
    if not getattr(network_scope, "is_pure_provider_only", False):
        return None
    if score_explicit and int(min_score) == 0:
        return None
    po_scope = getattr(network_scope, "provider_only", None)
    if po_scope is None or not po_scope.location_policy.service_area_states:
        return None
    has_state_code = bool(available_columns and "state_code" in available_columns)
    return service_area_state_sql(alias, has_state_code=has_state_code)


def append_list_po_service_area(
    address_clauses: list[str],
    network_scope: Any,
    *,
    min_score: int,
    score_explicit: bool,
    available_columns: set[str] | frozenset[str] | None = None,
) -> None:
    """Append the regional PO state fence to list/count SQL clauses when active."""
    po_state_clause = list_po_service_area_clause(
        network_scope,
        min_score=min_score,
        score_explicit=score_explicit,
        available_columns=available_columns,
    )
    if po_state_clause is not None:
        address_clauses.append(po_state_clause)


def list_candidate_columns(
    base_columns: Sequence[str],
    network_scope: Any,
    *,
    is_unified_search: bool,
    available_columns: set[str] | frozenset[str] | None,
) -> tuple[str, ...]:
    """Build lightweight list candidate columns, adding payer_positive_logits only when PO policy needs it."""
    needs_payer_logits = bool(
        is_unified_search
        and getattr(network_scope, "is_pure_provider_only", False)
        and network_scope.provider_only.location_policy.corroboration_payer_keys
        and (not available_columns or "payer_positive_logits" in available_columns)
    )
    extra_columns = ("entity_name", "source_record_ids", "address_sources")
    if needs_payer_logits:
        extra_columns = (*extra_columns, "payer_positive_logits")
    return tuple(dict.fromkeys((*base_columns, *extra_columns)))


def list_finalize_options(
    network_scope: Any,
    filters_by_name: Mapping[str, Any],
    *,
    minimum: int,
    min_score: int,
    score_explicit: bool,
    mode_flags: tuple[bool, bool],
) -> dict[str, Any]:
    """Assemble list location qualification and site-collapse options for one page."""
    from api.npi_address_score_helpers import PUBLIC_ADDRESS_SITE_KEY
    from api.npi_address_site_collapse import can_fold_site_specificity

    is_fast_card_mode, has_narrowed_filter = mode_flags
    return {
        "can_collapse": (
            not is_fast_card_mode
            and not filters_by_name.get("address_key")
            and not filters_by_name.get(PUBLIC_ADDRESS_SITE_KEY)
        ),
        "can_fold_specificity": can_fold_site_specificity(
            network_scope,
            min_address_sources=minimum,
            has_insurance_filter=has_narrowed_filter,
        ),
        "min_score": min_score,
        "score_explicit": score_explicit,
        "is_fast_card_mode": is_fast_card_mode,
    }


def is_fast_list_card_mode(view_mode: str | None, page_import_context: Any, network_scope: Any) -> bool:
    """Disable single-row fast card shortcut for provider-only and custom scopes so qualification sees all candidates."""
    return (
        view_mode == "card"
        and page_import_context is None
        and not getattr(network_scope, "has_provider_only", False)
        and not getattr(network_scope, "has_custom_networks", False)
    )


def _list_moved_guard_candidate_npis(
    provider_results: Sequence[Mapping[str, Any]],
    corroboration_payers: frozenset[str],
) -> list[int]:
    from api.network_provider_only_location_policy import has_payer_corroboration

    candidate_npis: list[int] = []
    for provider_result in provider_results:
        raw_npi = provider_result.get("npi")
        candidates = provider_result.get("_address_candidates") or ()
        if raw_npi is None or not candidates:
            continue
        if any(has_payer_corroboration(candidate, corroboration_payers) for candidate in candidates):
            continue
        candidate_npis.append(int(raw_npi))
    return sorted(set(candidate_npis))


async def attach_list_po_moved_npis(
    session: Any,
    network_scope: Any,
    provider_results: Sequence[Mapping[str, Any]],
    options_by_name: dict[str, Any],
    available_columns: set[str] | frozenset[str] | None,
) -> None:
    """Detect moved providers on a list page using unfiltered public same-payer evidence."""
    if not getattr(network_scope, "has_provider_only", False):
        return
    if options_by_name.get("score_explicit") and int(options_by_name.get("min_score", 0)) == 0:
        return
    policy = getattr(network_scope.provider_only, "location_policy", None)
    if policy is None or not (policy.corroboration_payer_keys and policy.moved_provider_guard):
        return
    if available_columns is not None and "payer_positive_logits" not in available_columns:
        return
    if session is None or not hasattr(session, "execute"):
        return
    check_npis = _list_moved_guard_candidate_npis(provider_results, policy.corroboration_payer_keys)
    if not check_npis:
        return
    from api.network_provider_only_location_policy import has_payer_corroboration

    public_sql = scoped_public_base_address_relation_sql(include_payer_logits=True)
    has_inferred = available_columns is None or "inferred_npi" in available_columns
    npi_select = "COALESCE(c.npi, c.inferred_npi)" if has_inferred else "c.npi"
    npi_where = (
        "(c.npi = ANY(:_po_moved_npis) OR c.inferred_npi = ANY(:_po_moved_npis))"
        if has_inferred
        else "c.npi = ANY(:_po_moved_npis)"
    )
    query_sql = (
        f"SELECT {npi_select} AS provider_npi, c.payer_positive_logits "
        f"FROM {public_sql} AS c WHERE {npi_where} AND c.payer_positive_logits IS NOT NULL"
    )
    query_result = await session.execute(
        text(query_sql),
        scoped_address_parameters({"_po_moved_npis": check_npis}),
    )
    moved_npis = {
        int(row_map["provider_npi"])
        for row_item in query_result.all()
        if (row_map := getattr(row_item, "_mapping", row_item)).get("provider_npi") is not None
        and has_payer_corroboration(
            {"payer_positive_logits": row_map.get("payer_positive_logits")},
            policy.corroboration_payer_keys,
        )
    }
    if moved_npis:
        options_by_name["moved_po_npis"] = frozenset(moved_npis)


async def prepare_list_finalize_options(
    network_scope: Any,
    filters_by_name: Mapping[str, Any],
    provider_results: Sequence[Mapping[str, Any]],
    *,
    session: Any,
    available_columns: set[str] | frozenset[str] | None,
    score_and_mode: tuple[int, int, bool, bool, bool],
) -> dict[str, Any]:
    """Build list location qualification options and resolve moved-provider suppression for the page."""
    minimum, min_score, score_explicit, is_fast_card_mode, has_narrowed_filter = score_and_mode
    options_by_name = list_finalize_options(
        network_scope,
        filters_by_name,
        minimum=minimum,
        min_score=min_score,
        score_explicit=score_explicit,
        mode_flags=(is_fast_card_mode, has_narrowed_filter),
    )
    await attach_list_po_moved_npis(session, network_scope, provider_results, options_by_name, available_columns)
    return options_by_name


async def _promote_list_ranked_map(
    ranked_by_npi: dict[int, list[dict[str, Any]]],
    *,
    network_scope: Any,
    filters_by_name: Mapping[str, Any],
    options_by_name: Mapping[str, Any],
    request_session: Any,
    rank_candidates: Callable[[Sequence[dict[str, Any]]], list[dict[str, Any]]],
    apply_statuses: Callable[[list[dict[str, Any]]], Awaitable[Any]] | None = None,
) -> dict[int, list[dict[str, Any]]]:
    from api.network_canonical_office_promotion import is_eligible_promotion_scope, promote_network_addresses_map

    is_promotion_blocked = (
        options_by_name["is_fast_card_mode"]
        or not options_by_name["can_collapse"]
        or bool(options_by_name.get("minimum"))
        or bool(filters_by_name.get("address_key"))
        or bool(filters_by_name.get("address_site_key"))
        or bool(filters_by_name.get("phone") or filters_by_name.get("phone_digits"))
        or bool(filters_by_name.get("has_insurance"))
        or bool(filters_by_name.get("plan_network"))
        or bool(filters_by_name.get("plan_release_id"))
    )
    if (
        is_promotion_blocked
        or request_session is None
        or not is_eligible_promotion_scope(network_scope)
        or not ranked_by_npi
    ):
        return ranked_by_npi
    return await promote_network_addresses_map(
        request_session,
        ranked_by_npi,
        scope=network_scope,
        min_score=int(options_by_name["min_score"]),
        dedupe_and_rank=rank_candidates,
        apply_statuses=apply_statuses,
    )


def _attach_list_selected_locations(
    ranked_entries: Sequence[tuple[dict[str, Any], int | None, list[dict[str, Any]], bool, int]],
    promoted_by_npi: Mapping[int, list[dict[str, Any]]],
    default_limit: int,
) -> None:
    for (
        provider_result,
        provider_npi,
        pre_promo_locations,
        candidates_are_complete,
        raw_address_total,
    ) in ranked_entries:
        final_locations = (
            promoted_by_npi.get(provider_npi, pre_promo_locations) if provider_npi is not None else pre_promo_locations
        )
        if candidates_are_complete:
            address_total = len(final_locations)
        else:
            collapsed_delta = max(0, len(pre_promo_locations) - len(final_locations))
            address_total = max(len(final_locations), raw_address_total - collapsed_delta)
        provider_result["_selected_locations"] = final_locations[:default_limit]
        provider_result["_selected_location_total"] = address_total


async def finalize_list_page_candidates(
    provider_results: Sequence[dict[str, Any]],
    network_scope: Any,
    filters_by_name: Mapping[str, Any],
    *,
    session_and_cols: tuple[Any, set[str] | frozenset[str] | None],
    score_and_mode: tuple[int, int, bool, bool, bool, int],
    rank_candidates: Callable[[Sequence[dict[str, Any]]], list[dict[str, Any]]],
    apply_statuses: Callable[[list[dict[str, Any]]], Awaitable[Any]] | None = None,
) -> None:
    """Rank, qualify, promote, and attach selected locations onto every provider row on one list page."""
    request_session, available_columns = session_and_cols
    minimum, min_score, score_explicit, is_fast_card_mode, has_narrowed_filter, default_limit = score_and_mode
    options_by_name = await prepare_list_finalize_options(
        network_scope,
        filters_by_name,
        provider_results,
        session=request_session,
        available_columns=available_columns,
        score_and_mode=(minimum, min_score, score_explicit, is_fast_card_mode, has_narrowed_filter),
    )
    options_by_name["minimum"] = minimum
    ranked_entries: list[tuple[dict[str, Any], int | None, list[dict[str, Any]], bool, int]] = []
    ranked_by_npi: dict[int, list[dict[str, Any]]] = {}
    for provider_result in provider_results:
        provider_result["do_business_as"] = provider_result.get("do_business_as") or []
        ranked_locations = finalize_list_ranked_locations(
            rank_candidates(provider_result.pop("_address_candidates", [])),
            network_scope=network_scope,
            npi=provider_result.get("npi"),
            options_by_name=options_by_name,
        )
        provider_npi = int(provider_result["npi"]) if provider_result.get("npi") is not None else None
        ranked_entries.append(
            (
                provider_result,
                provider_npi,
                ranked_locations,
                bool(provider_result.pop("_address_candidates_complete", False)),
                int(provider_result.pop("_address_total", 0) or 0),
            )
        )
        if provider_npi is not None and ranked_locations:
            ranked_by_npi[provider_npi] = ranked_locations
    promoted_by_npi = await _promote_list_ranked_map(
        ranked_by_npi,
        network_scope=network_scope,
        filters_by_name=filters_by_name,
        options_by_name=options_by_name,
        request_session=request_session,
        rank_candidates=rank_candidates,
        apply_statuses=apply_statuses,
    )
    _attach_list_selected_locations(ranked_entries, promoted_by_npi, default_limit)


def sync_list_root_address(
    provider_result: dict[str, Any],
    finalized_locations: Sequence[Mapping[str, Any]],
    address_column_keys: Sequence[str],
    network_scope: Any,
) -> None:
    """Sync the winning list location onto the provider root or clear rejected PO root fields."""
    from api.npi_address_score_helpers import _clear_root_address_fields, _sync_root_winner_address_fields

    if finalized_locations:
        _sync_root_winner_address_fields(provider_result, finalized_locations[0])
    elif getattr(network_scope, "has_provider_only", False):
        _clear_root_address_fields(provider_result, address_column_keys)


def finalize_list_ranked_locations(
    ranked_locations: list[dict[str, Any]],
    *,
    network_scope: Any,
    npi: int | None,
    options_by_name: Mapping[str, Any],
) -> list[dict[str, Any]]:
    """Qualify provider-only list addresses or collapse same-site office variants."""
    if getattr(network_scope, "has_provider_only", False):
        if options_by_name["is_fast_card_mode"]:
            return ranked_locations
        policy = network_scope.provider_only.location_policy
        moved_npis = options_by_name.get("moved_po_npis") or frozenset()
        pre_score_rows = (
            [{"payer_positive_logits": {next(iter(policy.corroboration_payer_keys)): 1.0}}]
            if npi is not None and int(npi) in moved_npis and policy.corroboration_payer_keys
            else None
        )
        return qualify_provider_only_addresses(
            ranked_locations,
            pre_score_addresses=pre_score_rows,
            policy=policy,
            is_pure_provider_only=network_scope.is_pure_provider_only,
            min_score=int(options_by_name["min_score"]),
            score_explicit=bool(options_by_name["score_explicit"]),
            npi=npi,
            allow_premise_collapse=bool(options_by_name["can_collapse"]),
        )
    if not options_by_name["can_collapse"]:
        return ranked_locations
    from api.npi_address_site_collapse import collapse_same_site_addresses

    collapsed_locations, _ = collapse_same_site_addresses(
        ranked_locations,
        npi=npi,
        allow_specificity_fold=bool(options_by_name["can_fold_specificity"]),
        is_ranked=True,
    )
    return collapsed_locations


def finalize_detail_locations(
    addresses: list[dict[str, Any]],
    pre_score_addresses: Sequence[dict[str, Any]],
    network_scope: Any,
    npi: int,
    *,
    detail_flags: tuple[bool, int, bool, int, int | None],
) -> tuple[list[dict[str, Any]], int | None]:
    """Qualify provider-only detail addresses or collapse same-site office variants."""
    is_flat_unkeyed, min_score, score_explicit, minimum, score_fallback_floor = detail_flags
    if getattr(network_scope, "has_provider_only", False):
        effective_min_score = score_fallback_floor if score_fallback_floor is not None else min_score
        qualified = qualify_provider_only_addresses(
            addresses,
            pre_score_addresses=pre_score_addresses,
            policy=network_scope.provider_only.location_policy,
            is_pure_provider_only=network_scope.is_pure_provider_only,
            min_score=effective_min_score,
            score_explicit=score_explicit,
            npi=npi,
            allow_premise_collapse=is_flat_unkeyed,
        )
        return qualified, (score_fallback_floor if qualified else None)
    if not is_flat_unkeyed:
        return addresses, score_fallback_floor
    from api.npi_address_site_collapse import can_fold_site_specificity, collapse_same_site_addresses

    collapsed_addresses, _ = collapse_same_site_addresses(
        addresses,
        npi=npi,
        allow_specificity_fold=can_fold_site_specificity(network_scope, min_address_sources=minimum),
        ambiguity_rows=pre_score_addresses,
        is_ranked=True,
    )
    return collapsed_addresses, score_fallback_floor


def resolve_po_plan_member(network_scope: Any, plan_member_sql: str | None) -> str | None:
    """Enforce selector exclusivity and supply the pure provider-only NPI subquery."""
    if not getattr(network_scope, "has_provider_only", False):
        return plan_member_sql
    if plan_member_sql is not None:
        raise sanic.exceptions.InvalidUsage("Choose one explicit network selector namespace.")
    if getattr(network_scope, "is_pure_provider_only", False):
        return pure_provider_only_npi_sql(network_scope.provider_only)
    return plan_member_sql


def list_po_ownership_table(
    network_scope: Any,
    address_table_sql: str,
    *,
    include_service_locations: bool,
) -> str | None:
    """Return the ownership relation for score-filter checks without scanning the combined UNION."""
    if not include_service_locations:
        return None
    if getattr(network_scope, "has_custom_networks", False):
        from api.custom_network_read_scope import custom_public_base_address_relation_sql

        return custom_public_base_address_relation_sql(network_scope.custom_scope)
    if getattr(network_scope, "is_combined_provider_only", False):
        return scoped_public_base_address_relation_sql()
    return address_table_sql


def combined_list_hydration_source(
    network_scope: Any,
    schema_name: str,
    address_source: str,
    address_table_sql: str,
    *,
    has_inferred_npi: bool,
    apply_po_service_area: bool = False,
) -> str:
    """Replace the page hydration source with a bounded point-NPI combined relation."""
    point_hydration_rel = combined_point_npi_relation(
        network_scope,
        schema_name,
        has_inferred_npi=has_inferred_npi,
        npi_ref="pn.npi",
        apply_po_service_area=apply_po_service_area,
    )
    if address_table_sql in address_source:
        return address_source.replace(address_table_sql, point_hydration_rel, 1)
    return f"{point_hydration_rel} as c"


def combined_point_npi_relation(
    network_scope: Any,
    schema_name: str,
    *,
    has_inferred_npi: bool,
    npi_ref: str = "fn.npi",
    apply_po_service_area: bool = True,
) -> str:
    """Return a bounded point-NPI combined relation driven by ``npi_ref`` for LATERAL joins."""
    office_lookup_sql = scoped_address_relation_sql(f"{schema_name}.entity_address_unified", location_lookup=True)
    return combined_point_hydration_address_relation_sql(
        office_lookup_sql,
        network_scope.provider_only,
        has_inferred_npi=has_inferred_npi,
        npi_ref=npi_ref,
        apply_po_service_area=apply_po_service_area,
    )


def has_selective_name_filter(filters_by_name: Mapping[str, Any]) -> bool:
    """Return True when an explicit clinician/organization name filter narrows mrf.npi (not bare entity_type_code)."""
    return bool(
        filters_by_name.get("names_like")
        or filters_by_name.get("first_name")
        or filters_by_name.get("last_name")
        or filters_by_name.get("organization_name")
        or filters_by_name.get("parsed_q")
    )


@dataclass(frozen=True)
class CombinedNameQuerySpec:
    """Address, CTE, and filter parameters shared across combined-PO name count, page, and hydration helpers."""

    cte_name: str
    address_table_sql: str
    provider_npi_sql: str
    phone_candidates_join: str
    has_inferred_npi: bool
    filters_by_name: Mapping[str, Any]


def combined_name_count_sql(
    network_scope: Any,
    schema_name: str,
    spec: CombinedNameQuerySpec,
    *,
    name_ctes: str,
    address_clauses: Sequence[str],
) -> str:
    """Build name-filtered COUNT SQL, using EXISTS + LATERAL point probe for selective combined-PO names."""
    where_sql = " AND ".join(address_clauses)
    if getattr(network_scope, "is_combined_provider_only", False) and has_selective_name_filter(spec.filters_by_name):
        point_rel = combined_point_npi_relation(
            network_scope,
            schema_name,
            has_inferred_npi=spec.has_inferred_npi,
            npi_ref="fn.npi",
            apply_po_service_area=(spec.filters_by_name.get("min_address_score") != 0),
        )
        return (
            f"{name_ctes}\nSELECT COUNT(*) FROM {spec.cte_name} AS fn "
            f"WHERE EXISTS (SELECT 1 FROM LATERAL {point_rel} AS c {spec.phone_candidates_join} WHERE {where_sql})"
        )
    return (
        f"{name_ctes}\nSELECT COUNT(DISTINCT {spec.provider_npi_sql}) FROM {spec.cte_name} AS fn "
        f"JOIN {spec.address_table_sql} AS c ON {spec.provider_npi_sql} = fn.npi "
        f"{spec.phone_candidates_join} WHERE {where_sql}"
    )


def combined_name_page_source(
    network_scope: Any,
    schema_name: str,
    spec: CombinedNameQuerySpec,
    *,
    direct_address_source: bool = False,
    allow_point_relevance: bool = False,
) -> tuple[str, bool]:
    """Build name-filtered /npi/all address source, using point LATERAL only for selective combined-PO names."""
    if direct_address_source:
        return f"{spec.address_table_sql} as c", False
    if getattr(network_scope, "is_combined_provider_only", False) and has_selective_name_filter(spec.filters_by_name):
        point_rel = combined_point_npi_relation(
            network_scope,
            schema_name,
            has_inferred_npi=spec.has_inferred_npi,
            npi_ref="fn.npi",
            apply_po_service_area=(spec.filters_by_name.get("min_address_score") != 0),
        )
        if allow_point_relevance and not spec.phone_candidates_join:
            return f"LATERAL {point_rel} as c", True
        return (
            f"{spec.cte_name} as fn\n    CROSS JOIN LATERAL {point_rel} as c\n    {spec.phone_candidates_join}",
            False,
        )
    return (
        f"{spec.cte_name} as fn\n    JOIN {spec.address_table_sql} as c ON {spec.provider_npi_sql} = fn.npi\n"
        f"    {spec.phone_candidates_join}",
        False,
    )


def combined_page_hydration_source(
    network_scope: Any,
    schema_name: str,
    address_source: str,
    spec: CombinedNameQuerySpec,
    *,
    is_name_filtered: bool = False,
) -> str:
    """Select bounded point-NPI hydration source for combined-PO /npi/all page results."""
    if is_name_filtered:
        is_service_area_applied = (
            has_selective_name_filter(spec.filters_by_name) and spec.filters_by_name.get("min_address_score") != 0
        )
        point_rel = combined_point_npi_relation(
            network_scope,
            schema_name,
            has_inferred_npi=spec.has_inferred_npi,
            npi_ref="pn.npi",
            apply_po_service_area=is_service_area_applied,
        )
        return (
            f"{point_rel} as c\n    {spec.phone_candidates_join}" if spec.phone_candidates_join else f"{point_rel} as c"
        )
    return combined_list_hydration_source(
        network_scope,
        schema_name,
        address_source,
        spec.address_table_sql,
        has_inferred_npi=spec.has_inferred_npi,
        apply_po_service_area=False,
    )


_COMBINED_LIST_TOP_LIMIT_SQL = "(CAST(:limit AS bigint) + CAST(:start AS bigint))"
_COMBINED_OFFICE_PREFIX_SCAN_LIMIT = 32768
_COMBINED_COMPACT_OFFICE_BOUND = 50_000
_COMBINED_COMPACT_STATE_OFFICE_BOUND = 500_000
_NPI_DIGITS_REGEX_SQL = "'^[0-9]{10}$'"
_COMBINED_LIST_LOCATOR_FILTERS = ("zip_code", "address_key", "address_site_key", "npi")
_COMBINED_LIST_PREFIX_BLOCKING_FILTERS = (
    "state",
    "city",
    "zip_code",
    "codes",
    "classification",
    "specialization",
    "section",
    "display_name",
    "has_insurance",
    "provider_sex_code",
    "entity_type_code",
    "min_address_sources",
    "procedure_codes_input",
    "medication_codes_input",
)


def _combined_office_prefix_arm_sql(
    po_scope: Any,
    clauses_sql: str,
    full_office_arm: str,
    membership_sql: str,
    *,
    has_inferred_npi: bool,
) -> str:
    """Fill a small unfiltered office arm from the ordered NPI index before falling back."""
    npi_expr = "COALESCE(c.npi, c.inferred_npi)" if has_inferred_npi else "c.npi"
    shadow_guard = custom_shadow_exclusion_sql(po_scope, "c")
    base_prefix = (
        f"SELECT c.location_key, {npi_expr} AS effective_npi "
        f"FROM {po_scope.base_relation_sql} AS c "
        f"WHERE c.row_origin <> 'network_custom'{shadow_guard} "
        f"AND {clauses_sql} AND {npi_expr} IS NOT NULL "
        f"ORDER BY effective_npi LIMIT {_COMBINED_OFFICE_PREFIX_SCAN_LIMIT}"
    )
    if po_scope.custom_relation_sql is not None:
        custom_prefix = (
            f"SELECT c.location_key, {npi_expr} AS effective_npi "
            f"FROM {po_scope.custom_relation_sql} AS c "
            f"WHERE {clauses_sql} AND {npi_expr} IS NOT NULL "
            f"ORDER BY effective_npi LIMIT {_COMBINED_OFFICE_PREFIX_SCAN_LIMIT}"
        )
        prefix_source = (
            f"SELECT location_key, effective_npi FROM (({base_prefix}) UNION ALL ({custom_prefix})) AS _pref_u "
            f"ORDER BY effective_npi LIMIT {_COMBINED_OFFICE_PREFIX_SCAN_LIMIT}"
        )
    else:
        prefix_source = base_prefix
    return (
        "WITH _po_off_prefix_page AS MATERIALIZED ("
        f"SELECT DISTINCT office.effective_npi AS npi FROM ({prefix_source}) AS office "
        f"WHERE {membership_sql} ORDER BY npi LIMIT {_COMBINED_LIST_TOP_LIMIT_SQL}"
        "), _po_off_prefix_filled AS ("
        f"SELECT COUNT(*) = {_COMBINED_LIST_TOP_LIMIT_SQL} AS filled FROM _po_off_prefix_page"
        ") "
        "SELECT npi FROM _po_off_prefix_page WHERE (SELECT filled FROM _po_off_prefix_filled) "
        "UNION ALL "
        f"SELECT npi FROM ({full_office_arm}) AS _po_off_full WHERE NOT (SELECT filled FROM _po_off_prefix_filled)"
    )


def _combined_po_ordered_arm_sql(
    po_scope: Any,
    public_base_sql: str,
    clauses_sql: str,
    network_param: str,
    *,
    exclude_explicit_office: bool = False,
    has_inferred_npi: bool = True,
    taxonomy_join: str = "",
) -> str:
    """Build one top-(limit+start) NPI-ordered provider-only list arm via PK-ordered LATERAL."""
    npi_expr = "COALESCE(c.npi, c.inferred_npi)" if has_inferred_npi else "c.npi"
    inner_npi_cast = f"(CASE WHEN _po.provider_id ~ {_NPI_DIGITS_REGEX_SQL} THEN _po.provider_id::bigint END)"
    outer_npi_cast = f"(CASE WHEN _po_arm.provider_id ~ {_NPI_DIGITS_REGEX_SQL} THEN _po_arm.provider_id::bigint END)"
    mixed_guard = f" AND NOT {_mixed_office_exists_sql(po_scope)}" if exclude_explicit_office else ""
    join_sql = f" {taxonomy_join}" if taxonomy_join else ""
    return (
        f"SELECT DISTINCT {outer_npi_cast} AS npi "
        f"FROM unnest(CAST(:{network_param} AS integer[])) AS _po_net(network_id) "
        "CROSS JOIN LATERAL ("
        "SELECT _po.provider_id "
        f"FROM {po_scope.evidence_relation_sql} AS _po "
        "WHERE _po.network_id = _po_net.network_id "
        "AND _po.provider_system = 'npi' "
        f"AND _po.provider_id ~ {_NPI_DIGITS_REGEX_SQL}"
        f"{mixed_guard} "
        f"AND EXISTS (SELECT 1 FROM {public_base_sql} AS c{join_sql} "
        f"WHERE {npi_expr} = {inner_npi_cast} AND {clauses_sql}) "
        "GROUP BY _po.provider_id "
        "ORDER BY _po.provider_id "
        f"LIMIT {_COMBINED_LIST_TOP_LIMIT_SQL}"
        ") AS _po_arm "
        f"ORDER BY npi LIMIT {_COMBINED_LIST_TOP_LIMIT_SQL}"
    )


def _combined_po_list_arms(
    po_scope: Any,
    clauses_sql: str,
    *,
    has_inferred_npi: bool,
    taxonomy_join: str,
) -> list[str]:
    """Build pure-PO and mixed-PO ordered top-limit list arms for combined /npi/all reads."""
    public_base_sql = public_base_address_relation_sql(po_scope)
    po_arms: list[str] = []
    if po_scope.pure_po_network_ids:
        po_arms.append(
            _combined_po_ordered_arm_sql(
                po_scope,
                public_base_sql,
                clauses_sql,
                "_po_pure_network_ids",
                exclude_explicit_office=False,
                has_inferred_npi=has_inferred_npi,
                taxonomy_join=taxonomy_join,
            )
        )
    if po_scope.mixed_network_ids:
        po_arms.append(
            _combined_po_ordered_arm_sql(
                po_scope,
                public_base_sql,
                clauses_sql,
                "_po_mixed_network_ids",
                exclude_explicit_office=True,
                has_inferred_npi=has_inferred_npi,
                taxonomy_join=taxonomy_join,
            )
        )
    return po_arms


def _network_search_pushdown_predicates(
    filters: Mapping[str, Any],
    clauses: Sequence[str],
    *,
    layout: Any = None,
) -> list[str]:
    """Extract sargable location/taxonomy/type predicates safe to push into layout.network_search."""
    predicates: list[str] = []
    if filters.get("state"):
        predicates.append("g.state_name = :state")
    if filters.get("city"):
        predicates.append("g.city_name = :city")
    has_provider_facts = bool(getattr(layout, "has_geo_search_provider_facts", False))
    if filters.get("entity_type_code") is not None and has_provider_facts:
        predicates.append("g.entity_type_code = :entity_type_code")
    if filters.get("codes") and not any(
        filters.get(name) for name in ("classification", "specialization", "section", "display_name")
    ):
        tax_col = (
            "g.primary_taxonomy_array" if filters.get("primary_only") and has_provider_facts else "g.taxonomy_array"
        )
        predicates.append(f"{tax_col} && (SELECT ARRAY_AGG(int_code) FROM mrf.nucc_taxonomy WHERE code = ANY(:codes))")
    for clause in clauses:
        stripped = clause.strip()
        if stripped.startswith("c.type ") and "(" not in stripped.split("IN", 1)[0]:
            predicates.append(f"g.{stripped[2:]}")
    return predicates


def _v2_ordered_office_bound_ctes(
    layout: Any,
    filters: Mapping[str, Any],
    clauses: Sequence[str],
    *,
    small_gate: str,
    has_inferred_npi: bool,
) -> str:
    """Build v2 NPI-ordered location_key CTEs for early-stop compact office paging."""
    from api.network_compact_address import _relation

    pushdowns = _network_search_pushdown_predicates(filters, clauses, layout=layout)
    artifact_binds = " AND ".join(
        f"CAST(:_compact_artifact_{idx} AS uuid) IS NOT NULL" for idx, _artifact in enumerate(layout.artifacts)
    )
    extra_filter = (" AND " + " AND ".join(f"({pred})" for pred in pushdowns)) if pushdowns else ""
    geo_npi_expr = "COALESCE(g.npi, g.inferred_npi)" if has_inferred_npi else "g.npi"
    selected_source = (
        f"SELECT g.location_key, {geo_npi_expr} AS effective_npi FROM ONLY {_relation(layout.network_search)} g "
        "WHERE g.canonical_network_ids OPERATOR(public.&&) CAST(:_po_office_network_ids AS integer[]) "
        f"AND {artifact_binds}{extra_filter} AND {geo_npi_expr} IS NOT NULL"
    )
    return (
        "_po_off_bound AS MATERIALIZED ("
        f"SELECT COALESCE(SUM(ref.row_count), 0) AS total FROM ONLY {_relation(layout.ref_map)} ref "
        "WHERE ref.network_id = ANY(CAST(:_po_office_network_ids AS integer[]))"
        "), _po_off_keys AS MATERIALIZED ("
        f"SELECT location_key, effective_npi FROM ({selected_source}) _po_sel "
        f"WHERE {small_gate} ORDER BY effective_npi ASC"
        ")"
    )


def _combined_compact_office_selection(
    layout: Any,
    filters: Mapping[str, Any],
    clauses: Sequence[str],
    *,
    has_inferred_npi: bool = True,
) -> tuple[str, str, int, str | None]:
    """Build bounded CTEs and full-row office sources for small-to-medium combined selections."""
    from api.network_compact_address import _membership_arms, _office_rows, _relation
    from process.network_compact_layout import compact_identifier, with_optional_address_columns

    has_v2_search = bool(layout.slice_contract_version == 2 and layout.artifacts and layout.network_search is not None)
    has_expanded_bound_filter = bool(
        filters.get("state") or filters.get("codes") or filters.get("entity_type_code") is not None
    )
    office_bound = (
        _COMBINED_COMPACT_STATE_OFFICE_BOUND
        if has_v2_search and has_expanded_bound_filter
        else _COMBINED_COMPACT_OFFICE_BOUND
    )
    small_gate = f"(SELECT total <= {office_bound} FROM _po_off_bound)"
    columns = ",".join(
        compact_identifier(col.name)
        for col in EntityAddressUnified.__table__.columns
        if col.name != "canonical_network_ids"
    )
    base_rows = with_optional_address_columns(_office_rows(layout, columns))
    if has_v2_search:
        bound_ctes = _v2_ordered_office_bound_ctes(
            layout, filters, clauses, small_gate=small_gate, has_inferred_npi=has_inferred_npi
        )
        return bound_ctes, base_rows, office_bound, "ordered_exists"
    raw_arms = _membership_arms(layout, selected=True) or "SELECT NULL::text AS location_key WHERE FALSE"
    selected_source = raw_arms.replace(":_canonical_network_ids", ":_po_office_network_ids")
    bound_ctes = (
        "_po_off_bound AS MATERIALIZED ("
        f"SELECT COALESCE(SUM(ref.row_count), 0) AS total FROM ONLY {_relation(layout.ref_map)} ref "
        "WHERE ref.network_id = ANY(CAST(:_po_office_network_ids AS integer[]))"
        "), _po_off_keys AS MATERIALIZED ("
        f"SELECT DISTINCT location_key FROM ({selected_source}) _po_sel WHERE {small_gate}"
        ")"
    )
    offices_relation = (
        "(SELECT office.* FROM _po_off_keys _ok CROSS JOIN LATERAL "
        f"(SELECT native.* FROM ({base_rows}) native WHERE native.location_key = _ok.location_key OFFSET 0) office)"
    )
    return bound_ctes, offices_relation, office_bound, None


def _combined_compact_office_arm_sql(
    compact_office_relation_sql: str,
    full_office_arm: str,
    clauses_sql: str,
    join_sql: str,
    *,
    npi_expr: str,
    compact_office_bound: int,
    compact_mode: str | None,
) -> str:
    """Wrap a bounded compact office arm with its full-office fallback gate."""
    small_gate = f"(SELECT total <= {compact_office_bound} FROM _po_off_bound)"
    if compact_mode == "ordered_exists":
        compact_arm = (
            "SELECT DISTINCT _ok.effective_npi AS npi "
            "FROM _po_off_keys _ok "
            "WHERE EXISTS ("
            f"SELECT 1 FROM ({compact_office_relation_sql}) AS c{join_sql} "
            f"WHERE c.location_key = _ok.location_key AND {clauses_sql} "
            f"AND {npi_expr} = _ok.effective_npi OFFSET 0"
            ") "
            f"ORDER BY npi LIMIT {_COMBINED_LIST_TOP_LIMIT_SQL}"
        )
    else:
        compact_arm = (
            f"SELECT DISTINCT {npi_expr} AS npi "
            f"FROM {compact_office_relation_sql} AS c{join_sql} "
            f"WHERE {clauses_sql} AND {npi_expr} IS NOT NULL "
            f"ORDER BY npi LIMIT {_COMBINED_LIST_TOP_LIMIT_SQL}"
        )
    return (
        f"SELECT npi FROM ({compact_arm}) AS _po_off_compact WHERE {small_gate} "
        "UNION ALL "
        f"SELECT npi FROM ({full_office_arm}) AS _po_off_large WHERE NOT {small_gate}"
    )


def combined_ordered_list_page_sql(
    po_scope: Any,
    office_relation_sql: str,
    clauses: Sequence[str],
    *,
    has_inferred_npi: bool = True,
    taxonomy_join: str = "",
    office_prefix_membership_sql: str | None = None,
    po_page_options: tuple[Any, ...] = (None, _COMBINED_COMPACT_OFFICE_BOUND, True),
) -> str:
    """Return an exact top-(limit+start) UNION page splitting explicit-office and PO list arms."""
    compact_office_relation_sql, compact_office_bound, apply_po_service_area = po_page_options[:3]
    compact_mode = po_page_options[3] if len(po_page_options) > 3 else None
    npi_expr = "COALESCE(c.npi, c.inferred_npi)" if has_inferred_npi else "c.npi"
    clauses_sql = " AND ".join(f"({clause})" for clause in clauses) if clauses else "TRUE"
    po_clauses = list(clauses)
    if apply_po_service_area and po_scope.location_policy.service_area_states:
        po_clauses.append(service_area_state_sql("c", has_state_code=False))
    po_clauses_sql = " AND ".join(f"({clause})" for clause in po_clauses) if po_clauses else "TRUE"
    join_sql = f" {taxonomy_join}" if taxonomy_join else ""
    full_office_arm = (
        f"SELECT DISTINCT {npi_expr} AS npi "
        f"FROM {office_relation_sql} AS c{join_sql} "
        f"WHERE {clauses_sql} AND {npi_expr} IS NOT NULL "
        f"ORDER BY npi LIMIT {_COMBINED_LIST_TOP_LIMIT_SQL}"
    )
    if office_prefix_membership_sql:
        office_arm = _combined_office_prefix_arm_sql(
            po_scope, clauses_sql, full_office_arm, office_prefix_membership_sql, has_inferred_npi=has_inferred_npi
        )
    elif compact_office_relation_sql:
        office_arm = _combined_compact_office_arm_sql(
            compact_office_relation_sql,
            full_office_arm,
            clauses_sql,
            join_sql,
            npi_expr=npi_expr,
            compact_office_bound=compact_office_bound,
            compact_mode=compact_mode,
        )
    else:
        office_arm = full_office_arm
    arms = [
        office_arm,
        *_combined_po_list_arms(
            po_scope, po_clauses_sql, has_inferred_npi=has_inferred_npi, taxonomy_join=taxonomy_join
        ),
    ]
    union_body = " UNION ".join(f"({arm})" for arm in arms)
    return f"SELECT npi FROM ({union_body}) AS _po_combined_page ORDER BY npi LIMIT :limit OFFSET :start"


def _uses_combined_office_location_lookup(filters: Mapping[str, Any], has_prefix: bool) -> bool:
    """Keep correlated location_lookup on unfiltered or city+state combined-PO office arms."""
    if has_prefix or (filters.get("city") and filters.get("state")):
        return True
    return not any(filters.get(name) for name in _COMBINED_LIST_PREFIX_BLOCKING_FILTERS)


def _combined_office_prefix_membership(
    layout: Any, page_end: int, taxonomy_join: str, filters: Mapping[str, Any]
) -> str | None:
    """Return compact prefix membership SQL for small unfiltered combined-PO list pages."""
    if (
        page_end > 64
        or taxonomy_join
        or layout is None
        or any(filters.get(name) for name in _COMBINED_LIST_PREFIX_BLOCKING_FILTERS)
    ):
        return None
    from api.network_compact_address import _prefix_office_membership

    return _prefix_office_membership(layout)


def build_combined_list_plain_page(
    scope: Any,
    filters: Mapping[str, Any],
    clauses: Sequence[str],
    schema_name: str,
    page_end: int,
    *,
    taxonomy_page: Sequence[Any],
    address_source: str | None,
    has_inferred_npi: bool,
) -> tuple[str | None, str | None, Callable[[str], str], str] | None:
    """Build a bounded top-(limit+start) UNION page plan for combined office + PO /npi/all reads."""
    if (
        address_source is None
        or not scope.is_compact_network_selection
        or not scope.manifest.supports_location_lookup
        or any(filters.get(name) for name in _COMBINED_LIST_LOCATOR_FILTERS)
    ):
        return None
    taxonomy_join, prior_keys = taxonomy_page[0], taxonomy_page[1]
    address_table_sql = address_source.split(" as c", 1)[0].strip()
    layout = scope.manifest.compact_layout
    office_prefix_membership_sql = _combined_office_prefix_membership(layout, page_end, taxonomy_join, filters)
    compact_office_relation_sql, compact_office_bound, compact_mode, combined_keys = (
        None,
        _COMBINED_COMPACT_OFFICE_BOUND,
        None,
        prior_keys,
    )
    if office_prefix_membership_sql is None and layout is not None:
        bound_ctes, compact_office_relation_sql, compact_office_bound, compact_mode = (
            _combined_compact_office_selection(layout, filters, clauses, has_inferred_npi=has_inferred_npi)
        )
        combined_keys = ",\n".join(part for part in (prior_keys, bound_ctes) if part)
    is_service_area_applied = filters.get("min_address_score") != 0
    office_relation_sql = scoped_address_relation_sql(
        f"{schema_name}.entity_address_unified",
        location_lookup=_uses_combined_office_location_lookup(filters, office_prefix_membership_sql is not None),
    )
    combined_page_sql = combined_ordered_list_page_sql(
        scope.provider_only,
        office_relation_sql,
        clauses,
        has_inferred_npi=has_inferred_npi,
        taxonomy_join=taxonomy_join,
        office_prefix_membership_sql=office_prefix_membership_sql,
        po_page_options=(compact_office_relation_sql, compact_office_bound, is_service_area_applied, compact_mode),
    )
    hydration_source = combined_list_hydration_source(
        scope,
        schema_name,
        address_source,
        address_table_sql,
        has_inferred_npi=has_inferred_npi,
        apply_po_service_area=is_service_area_applied,
    )
    return combined_keys, None, lambda _page_sql: combined_page_sql, hydration_source


def initial_nearby_po_cursor(
    args: Mapping[str, Any],
    cursor_raw: str | None,
    build_scope: Callable[..., str],
    decode_cursor: Callable[[str, str], Any],
) -> tuple[str | None, Any]:
    """Defer nearby cursor decoding when provider-only mode must bind its resolved geo source first."""
    if getattr(current_network_address_scope(), "has_provider_only", False):
        return None, None
    cursor_scope = build_scope(args)
    return cursor_scope, decode_cursor(cursor_raw, cursor_scope) if cursor_raw else None


async def resolve_nearby_po_sources(
    active_network_scope: Any,
    *,
    in_lat: float | None,
    in_long: float | None,
    schema_name: str,
    default_address_sql: Callable[[], Awaitable[str]],
) -> tuple[Any, bool, bool, str]:
    """Resolve provider-only flags and primary address relation for /npi/geo."""
    po_scope = active_network_scope.provider_only if getattr(active_network_scope, "has_provider_only", False) else None
    is_pure_po_geo = bool(po_scope is not None and po_scope.is_pure_provider_only)
    is_combined_po_geo = bool(po_scope is not None and po_scope.is_combined)
    if is_pure_po_geo:
        return po_scope, is_pure_po_geo, is_combined_po_geo, scoped_public_base_address_relation_sql()
    if is_combined_po_geo:
        return (
            po_scope,
            is_pure_po_geo,
            is_combined_po_geo,
            scoped_address_relation_sql(f"{schema_name}.entity_address_unified", location_lookup=True),
        )
    if active_network_scope is not None and in_long is not None and in_lat is not None:
        address_table_sql = scoped_default_public_geo_relation_sql() or scoped_address_relation_sql(
            f"{schema_name}.entity_address_unified", location_lookup=True
        )
    else:
        address_table_sql = await default_address_sql()
    return po_scope, is_pure_po_geo, is_combined_po_geo, address_table_sql


def _is_geo_outside_po_policy(
    po_scope: Any,
    *,
    min_score: int,
    score_explicit: bool,
    geo_bounds: tuple[float | None, float | None, float | None, str | None] | None,
) -> bool:
    if not po_scope.location_policy.service_area_states or (score_explicit and int(min_score) == 0):
        return False
    if geo_bounds is None:
        return False
    in_lat, in_long, radius_miles, state_filter = geo_bounds
    return is_geo_query_outside_service_area(
        po_scope.location_policy.service_area_states,
        lat=in_lat,
        lon=in_long,
        radius_miles=radius_miles,
        state_filter=state_filter,
    )


def prepare_nearby_po_filters(
    po_scope: Any,
    extra_filters: list[str],
    plan_member_sql: str | None,
    provider_search: Any,
    *,
    score_filter: tuple[Any, ...] | None = None,
    min_score: int = 45,
    score_explicit: bool = False,
) -> tuple[str | None, Any]:
    """Apply pure-PO probe, regional fence, or custom-shadow filters and select the office branch geo projection."""
    if po_scope is None:
        return plan_member_sql, provider_search
    geo_bounds: tuple[float | None, float | None, float | None, str | None] | None = None
    if score_filter is not None:
        min_score, score_explicit = score_filter[0], score_filter[1]
        if len(score_filter) >= 6:
            geo_bounds = (score_filter[2], score_filter[3], score_filter[4], score_filter[5])
    if po_scope.is_pure_provider_only:
        if _is_geo_outside_po_policy(
            po_scope, min_score=min_score, score_explicit=score_explicit, geo_bounds=geo_bounds
        ):
            extra_filters.append("FALSE")
            return None, provider_search
        if po_scope.location_policy.service_area_states and not (score_explicit and int(min_score) == 0):
            extra_filters.append(service_area_state_sql("a", has_state_code=False))
        if provider_search is None:
            extra_filters.append(pure_provider_only_npi_probe_sql(po_scope, npi_expr="a.npi"))
            return None, provider_search
        if plan_member_sql is None:
            extra_filters.append(pure_provider_only_npi_probe_sql(po_scope, npi_expr="a.npi"))
        if po_scope.custom_relation_sql is not None:
            shadow_predicate = custom_shadow_exclusion_sql(po_scope, "a").removeprefix(" AND ")
            if shadow_predicate:
                extra_filters.append(shadow_predicate)
        return plan_member_sql, provider_search
    return plan_member_sql, None


_SMALL_MIXED_PO_NPI_LIMIT = 2_000
_PO_BBOX_MAX_RADIUS_MILES = 25.0
_PO_EVIDENCE_PREFILTER_MAX_ROWS = 4_000
_PO_EVIDENCE_PREFILTER_FILTERED_MAX_ROWS = 15_000
# Wide primary-taxonomy searches above the filtered cap: narrow evidence by taxonomy in SQL and run the
# evidence-first arm only when <= narrowed cap NPIs survive from <= raw-cap evidence rows (else spatial).
_PO_EVIDENCE_GATED_RAW_CAP = 150_000
_PO_EVIDENCE_NARROWED_CAP = 15_000
_PO_EVIDENCE_NPI_FILTERS = (
    ("d.entity_type_code = :entity_type_code", "d.entity_type_code = :entity_type_code"),
    ("sex_provider.provider_sex_code = :provider_sex_code", "d.provider_sex_code = :provider_sex_code"),
)


def _po_evidence_npi_filter_sql(base_extra_filters: Sequence[str]) -> str:
    matched_clauses: list[str] = []
    for clause in base_extra_filters:
        stripped = clause.strip()
        for needle, rendered in _PO_EVIDENCE_NPI_FILTERS:
            if needle in stripped and rendered not in matched_clauses:
                matched_clauses.append(rendered)
    return "".join(f"\n       AND {clause}" for clause in matched_clauses)


def _has_exact_npi_filter(base_extra_filters: Sequence[str]) -> bool:
    return any("a.npi = :q_npi" in clause for clause in base_extra_filters)


def _is_wide_taxonomy_po_search(context: CombinedPoGeoContext, has_primary_taxonomy: bool) -> bool:
    """Return True for primary-taxonomy PO searches wider than the covering bbox path serves (no exact NPI)."""
    if not has_primary_taxonomy or _has_exact_npi_filter(context.base_extra_filters):
        return False
    coords = _finite_geo_coordinates(*context.score_and_geo[2:5]) if len(context.score_and_geo) >= 5 else None
    return coords is not None and coords[2] > _PO_BBOX_MAX_RADIUS_MILES


def _po_evidence_lookup_predicate(context: CombinedPoGeoContext, geo_type_clause: str) -> str | None:
    """Choose the scored or plain NPI index predicate for retained-base PO evidence lookups."""
    min_score, is_score_explicit = (
        (int(context.score_and_geo[0]), bool(context.score_and_geo[1]))
        if len(context.score_and_geo) >= 2
        else (45, False)
    )
    has_confidence_col = not context.unified_cols or "confidence_score" in context.unified_cols
    score_filter_active = is_score_explicit or ("global_logit" in context.unified_cols)
    can_use_scored_index = (
        min_score >= 45
        and score_filter_active
        and has_confidence_col
        and "'primary'" in geo_type_clause
        and bool(getattr(context.po_scope, "has_inferred_npi", True))
        and bool(getattr(context.po_scope, "has_npi_score_index", False))
    )
    if can_use_scored_index:
        npi_expr = context.po_scope.effective_npi_expr("a")
        return (
            f"{npi_expr} = _pk.npi\n"
            "             AND a.type IN ('primary', 'secondary', 'practice', 'site')\n"
            "             AND (a.confidence_score IS NULL OR a.confidence_score >= 45)"
        )
    if bool(getattr(context.po_scope, "has_npi_index", False)):
        return "a.npi = _pk.npi"
    return None


def _po_evidence_prefilter(
    context: CombinedPoGeoContext,
    po_member_sql: str | None,
    geo_type_clause: str,
) -> Any | None:
    """Build an NPI-first evidence prefilter for bounded retained-base PO geo scans."""
    from api.provider_geo_sql import PoEvidencePrefilter

    if (
        context.provider_search is not None
        or po_member_sql is not None
        or _has_exact_npi_filter(context.base_extra_filters)
    ):
        return None
    upper_bound = getattr(context.po_scope, "po_raw_npi_upper_bound", None)
    if type(upper_bound) is not int or upper_bound < 0:
        return None
    has_primary_taxonomy = bool(context.query_flags[0]) and bool(context.query_flags[1])
    npi_filter_sql = _po_evidence_npi_filter_sql(context.base_extra_filters)
    max_rows = (
        _PO_EVIDENCE_PREFILTER_FILTERED_MAX_ROWS
        if (has_primary_taxonomy or bool(npi_filter_sql))
        else _PO_EVIDENCE_PREFILTER_MAX_ROWS
    )
    narrowed_cap = None
    if upper_bound > max_rows:
        if not _is_wide_taxonomy_po_search(context, has_primary_taxonomy):
            return None
        narrowed_cap = _PO_EVIDENCE_NARROWED_CAP
    lookup_predicate = _po_evidence_lookup_predicate(context, geo_type_clause)
    if lookup_predicate is None:
        return None
    return PoEvidencePrefilter(
        evidence_npis_sql=provider_only_evidence_npis_sql(context.po_scope),
        npi_lookup_predicate_sql=lookup_predicate,
        npi_filter_sql=npi_filter_sql,
        narrowed_cap=narrowed_cap,
        raw_rows_sql=provider_only_evidence_npi_rows_sql(context.po_scope) if narrowed_cap is not None else None,
        raw_cap=_PO_EVIDENCE_GATED_RAW_CAP if narrowed_cap is not None else None,
    )


def _strip_po_evidence_probe_with_match(po_extra_clause: str, po_scope: Any) -> tuple[str, str | None]:
    for probe in (
        provider_only_evidence_probe_sql(po_scope, npi_expr="a.npi"),
        pure_provider_only_npi_probe_sql(po_scope, npi_expr="a.npi"),
    ):
        clause = f"\n          AND {probe}"
        if clause in po_extra_clause:
            return po_extra_clause.replace(clause, "", 1), clause
    return po_extra_clause, None


def _strip_redundant_po_evidence_probe(po_extra_clause: str, po_scope: Any) -> str:
    return _strip_po_evidence_probe_with_match(po_extra_clause, po_scope)[0]


_PO_BBOX_REQUIRED_COLS = frozenset({"lat", "long", "npi", "address_key", "address_precision", "type"})


def _finite_geo_coordinates(raw_lat: Any, raw_long: Any, raw_radius: Any) -> tuple[float, float, float] | None:
    import math

    if any(value is None or isinstance(value, bool) for value in (raw_lat, raw_long, raw_radius)):
        return None
    try:
        lat_val, long_val, radius_val = float(raw_lat), float(raw_long), float(raw_radius)
    except TypeError, ValueError:
        return None
    if not (math.isfinite(lat_val) and math.isfinite(long_val) and math.isfinite(radius_val)):
        return None
    if not (-90.0 <= lat_val <= 90.0 and -180.0 <= long_val <= 180.0):
        return None
    return lat_val, long_val, radius_val


def _po_bbox_prefilter(
    context: CombinedPoGeoContext,
    po_member_sql: str | None,
    geo_precision_clause: str,
    geo_type_clause: str,
) -> Any | None:
    """Build an index-only bbox prefilter when retained-base PO geo runs without provider_geo_search."""
    from api.network_provider_only_scope import _po_evidence_network_ids_expr
    from api.provider_geo_sql import PoBboxPrefilter
    from api.ptg2_address_assurance_sql import geo_envelope_bounds

    if (
        context.provider_search is not None
        or po_member_sql is not None
        or _has_exact_npi_filter(context.base_extra_filters)
    ):
        return None
    if not getattr(context.po_scope, "has_bbox_indexes", False):
        return None
    if len(context.score_and_geo) < 5:
        return None
    if context.unified_cols and not _PO_BBOX_REQUIRED_COLS.issubset(context.unified_cols):
        return None
    if "city_zip" not in geo_precision_clause or "'primary'" not in geo_type_clause:
        return None
    coords = _finite_geo_coordinates(context.score_and_geo[2], context.score_and_geo[3], context.score_and_geo[4])
    if coords is None:
        return None
    in_lat, in_long, radius = coords
    if not (0.0 < radius <= _PO_BBOX_MAX_RADIUS_MILES):
        return None
    bounds = geo_envelope_bounds(in_lat, in_long, radius)
    if bounds["geo_min_long"] <= -180.0 or bounds["geo_max_long"] >= 180.0:
        return None
    min_score, is_score_explicit = int(context.score_and_geo[0]), bool(context.score_and_geo[1])
    confidence_predicate: str | None = None
    has_confidence_col = not context.unified_cols or "confidence_score" in context.unified_cols
    if min_score > 0 and has_confidence_col:
        if is_score_explicit:
            confidence_predicate = f"b.confidence_score >= {min_score}"
        elif "global_logit" in context.unified_cols:
            confidence_predicate = f"(b.confidence_score IS NULL OR b.confidence_score >= {min_score})"
    carry_network_ids = bool(context.po_scope.mixed_network_ids and po_member_sql is None)
    return PoBboxPrefilter(
        physical_base_sql=context.po_scope.base_relation_sql,
        evidence_probe_sql=provider_only_evidence_probe_sql(context.po_scope, npi_expr="b.npi"),
        confidence_predicate_sql=confidence_predicate,
        evidence_relation_sql=context.po_scope.evidence_relation_sql if carry_network_ids else None,
        network_ids_expr_sql=_po_evidence_network_ids_expr(context.po_scope) if carry_network_ids else None,
    )


def po_bbox_parameters(nearby_query: Any, in_lat: Any, in_long: Any, radius: Any) -> dict[str, float]:
    """Return execution-only bbox bounds for a pure, combined PO, or custom query using the covering bbox prefilter."""
    from api.ptg2_address_assurance_sql import geo_envelope_bounds

    po_branch = getattr(nearby_query, "combined_po_branch", None)
    extra_branches = getattr(nearby_query, "extra_geo_branches", ()) or ()
    has_bbox = (
        getattr(nearby_query, "po_bbox_prefilter", None) is not None
        or (po_branch is not None and getattr(po_branch, "po_bbox_prefilter", None) is not None)
        or any(getattr(branch, "po_bbox_prefilter", None) is not None for branch in extra_branches)
    )
    if not has_bbox:
        return {}
    coords = _finite_geo_coordinates(in_lat, in_long, radius)
    if coords is None:
        return {}
    bounds = geo_envelope_bounds(*coords)
    return {
        "_po_bbox_min_lat": bounds["geo_min_lat"],
        "_po_bbox_max_lat": bounds["geo_max_lat"],
        "_po_bbox_min_long": bounds["geo_min_long"],
        "_po_bbox_max_long": bounds["geo_max_long"],
    }


def apply_po_bbox_parameters(
    parameters_by_name: dict[str, Any],
    nearby_query: Any,
    in_lat: Any,
    in_long: Any,
    radius: Any,
) -> None:
    """Attach execution-only PO bbox parameters after cursor scope fingerprinting."""
    bbox_params = po_bbox_parameters(nearby_query, in_lat, in_long, radius)
    if bbox_params:
        parameters_by_name.update(bbox_params)


def _use_small_mixed_po_member_sql(po_scope: Any, provider_search: Any) -> bool:
    """Use evidence-first PO subtraction when selected mixed PO networks have bounded raw NPI cardinality."""
    upper_bound = getattr(po_scope, "po_raw_npi_upper_bound", None)
    return (
        provider_search is not None
        and bool(po_scope.mixed_network_ids)
        and isinstance(upper_bound, int)
        and 0 <= upper_bound <= _SMALL_MIXED_PO_NPI_LIMIT
    )


def _initial_po_geo_filters(
    po_scope: Any,
    base_extra_filters: Sequence[str],
    provider_search: Any,
    *,
    min_score: int = 45,
    score_explicit: bool = False,
) -> tuple[list[str], str | None]:
    """Build initial provider-only geo filter list and optional pure-PO member subquery."""
    po_filters = list(base_extra_filters)
    if po_scope.location_policy.service_area_states and not (score_explicit and int(min_score) == 0):
        po_filters.append(service_area_state_sql("a", has_state_code=False))
    if provider_search is not None and po_scope.custom_relation_sql is not None:
        shadow_predicate = custom_shadow_exclusion_sql(po_scope, "a").removeprefix(" AND ")
        if shadow_predicate:
            po_filters.append(shadow_predicate)
    po_member_sql = None
    if po_scope.mixed_network_ids:
        if _use_small_mixed_po_member_sql(po_scope, provider_search):
            po_member_sql = eligible_provider_only_npi_sql(po_scope)
        else:
            po_filters.append(provider_only_evidence_probe_sql(po_scope, npi_expr="a.npi"))
    elif provider_search is None:
        po_filters.append(pure_provider_only_npi_probe_sql(po_scope, npi_expr="a.npi"))
    else:
        po_member_sql = pure_provider_only_npi_sql(po_scope)
    return po_filters, po_member_sql


def _po_score_filter_context(
    context: CombinedPoGeoContext,
    po_address_table_sql: str,
    po_has_provider_proj: bool,
    score_ctx_cls: Any,
) -> Any:
    """Create the score-filter context for the public-office geo branch."""
    min_score, is_score_explicit = int(context.score_and_geo[0]), bool(context.score_and_geo[1])
    has_telehealth_only = (
        bool(context.provider_search is not None and getattr(context.provider_search, "has_telehealth_only", False))
        if po_has_provider_proj
        else ("is_telehealth_only" in context.unified_cols)
    )
    return score_ctx_cls(
        min_score=min_score,
        is_score_explicit=is_score_explicit,
        address_table_sql=po_address_table_sql,
        is_unified_geo=True,
        has_network_projection=False,
        has_scoped_scores=False,
        active_network_scope=None,
        has_provider_projection=po_has_provider_proj,
        has_provider_scores=bool(context.provider_search is not None and context.provider_search.has_address_score),
        has_facility_ownership=bool(
            context.provider_search is not None and context.provider_search.has_facility_ownership
        ),
        has_telehealth_only=has_telehealth_only,
    )


def _po_branch_claims_scope(context: CombinedPoGeoContext, po_address_table_sql: str) -> Any | None:
    if (
        context.po_scope.uses_live_base
        and context.claims_scope is not None
        and context.claims_scope.address_table_sql == po_address_table_sql
    ):
        return context.claims_scope
    return None


def _apply_po_retained_prefilters(
    base_query: Any,
    context: CombinedPoGeoContext,
    po_member_sql: str | None,
) -> Any:
    """Attach evidence-first or covering-bbox prefilters to a retained-base PO NearbySqlQuery."""
    evidence_prefilter = _po_evidence_prefilter(context, po_member_sql, base_query.geo_type_clause)
    if evidence_prefilter is not None:
        stripped_extra, matched_probe = _strip_po_evidence_probe_with_match(base_query.extra_clause, context.po_scope)
        base_query = replace(base_query, extra_clause=stripped_extra)
        if evidence_prefilter.narrowed_cap is not None and matched_probe is not None:
            # Keep the evidence arm free of the redundant probe while preserving it for the spatial fallback arm.
            evidence_prefilter = replace(evidence_prefilter, spatial_fallback_probe_sql=matched_probe)
        bbox_prefilter = None
    else:
        bbox_prefilter = _po_bbox_prefilter(
            context,
            po_member_sql,
            base_query.geo_precision_clause,
            base_query.geo_type_clause,
        )
        if bbox_prefilter is not None:
            base_query = replace(
                base_query,
                extra_clause=_strip_redundant_po_evidence_probe(base_query.extra_clause, context.po_scope),
            )
    return replace(
        base_query,
        po_bbox_prefilter=bbox_prefilter,
        po_evidence_prefilter=evidence_prefilter,
    )


def attach_pure_po_geo_prefilters(nearby_query: Any, context: CombinedPoGeoContext | None) -> Any:
    """Attach evidence-first or covering-bbox prefilters to retained-base pure-PO geo queries."""
    if context is None:
        return nearby_query
    po_scope = context.po_scope
    if (
        po_scope is None
        or not po_scope.is_pure_provider_only
        or nearby_query.search_table_sql
        or nearby_query.plan_member_sql is not None
        or nearby_query.combined_po_branch is not None
    ):
        return nearby_query
    if any(clause.strip() in {"1=0", "FALSE"} for clause in context.base_extra_filters):
        return nearby_query
    min_score, is_score_explicit = int(context.score_and_geo[0]), bool(context.score_and_geo[1])
    geo_bounds = tuple(context.score_and_geo[2:6]) if len(context.score_and_geo) >= 6 else None
    if _is_geo_outside_po_policy(
        po_scope, min_score=min_score, score_explicit=is_score_explicit, geo_bounds=geo_bounds
    ):
        return nearby_query
    return _apply_po_retained_prefilters(nearby_query, context, None)


def capture_geo_base_filters(extra_filters: Sequence[str], active_network_scope: Any) -> list[str] | None:
    """Snapshot base nearby filters when PO or custom-network branch queries need them."""
    po_scope = active_network_scope.provider_only if getattr(active_network_scope, "has_provider_only", False) else None
    is_po_geo = bool(po_scope is not None and (po_scope.is_pure_provider_only or po_scope.is_combined))
    if is_po_geo or getattr(active_network_scope, "has_custom_networks", False):
        return list(extra_filters)
    return None


async def _apply_custom_nearby_branches(
    nearby_query: Any,
    context: CombinedPoGeoContext,
    hooks: Any,
) -> Any:
    active_scope = current_network_address_scope()
    if not getattr(active_scope, "has_custom_networks", False):
        return nearby_query
    from api.custom_network_read_scope import CustomGeoBranchContext, build_custom_geo_branches

    min_score, score_explicit, in_lat, in_long, radius = context.score_and_geo[:5]
    has_taxonomy, is_primary, has_resolved, has_trigram = context.query_flags
    branch_ctx = CustomGeoBranchContext(
        base_extra_filters=context.base_extra_filters,
        base_plan_pos=context.base_plan_pos,
        provider_search=context.provider_search,
        minimum=context.minimum,
        min_score=int(min_score),
        score_explicit=bool(score_explicit),
        in_lat=in_lat,
        in_long=in_long,
        radius=radius,
        ilike_clause=context.ilike_clause,
        taxonomy_conditions=context.taxonomy_conditions,
        use_taxonomy_filter=bool(has_taxonomy),
        primary_only=bool(is_primary),
        use_resolved_taxonomy_arrays=bool(has_resolved),
        name_has_trigram=bool(has_trigram),
        unified_cols=context.unified_cols,
        claims_scope=context.claims_scope,
    )
    custom_branches = await build_custom_geo_branches(active_scope, branch_ctx, hooks)
    return replace(
        nearby_query,
        extra_geo_branches=custom_branches,
        skip_primary_branch=bool(getattr(active_scope, "is_custom_only", False)),
    )


async def apply_nearby_po_queries(
    nearby_query: Any,
    context: CombinedPoGeoContext | None,
    *,
    is_combined_po_geo: bool,
    score_ctx_cls: Any,
    append_scores: Callable[[list[str], Any, set[str]], Awaitable[Any]],
    build_nearby_query: Callable[..., Any],
    exact_geo_precision: Callable[[str], str],
) -> Any:
    """Attach PO and custom-network branch queries or prefilters to a NearbySqlQuery."""
    if context is None:
        return nearby_query
    if is_combined_po_geo:
        po_branch = await build_combined_po_branch(
            context,
            score_ctx_cls=score_ctx_cls,
            append_scores=append_scores,
            build_nearby_query=build_nearby_query,
            exact_geo_precision=exact_geo_precision,
        )
        nearby_query = replace(nearby_query, combined_po_branch=po_branch)
    else:
        nearby_query = attach_pure_po_geo_prefilters(nearby_query, context)
    from api.custom_network_read_scope import CustomGeoBranchHooks

    hooks = CustomGeoBranchHooks(score_ctx_cls, append_scores, build_nearby_query, exact_geo_precision)
    return await _apply_custom_nearby_branches(nearby_query, context, hooks)


def _build_po_branch_query(
    context: CombinedPoGeoContext,
    po_address_table_sql: str,
    po_extra_clause: str,
    po_member_sql: str | None,
    *,
    build_nearby_query: Callable[..., Any],
    exact_geo_precision: Callable[[str], str],
) -> Any:
    from api.provider_geo_claims_sql import attach_claims_scope_to_nearby

    has_taxonomy, is_primary, has_resolved, has_trigram = context.query_flags
    base_query = attach_claims_scope_to_nearby(
        build_nearby_query(
            context.taxonomy_conditions,
            po_extra_clause,
            context.ilike_clause,
            use_taxonomy_filter=has_taxonomy,
            primary_only=is_primary,
            address_table_sql=po_address_table_sql,
            geo_precision_clause=exact_geo_precision(po_address_table_sql),
            provider_search=context.provider_search,
        ),
        context.provider_search,
        _po_branch_claims_scope(context, po_address_table_sql),
    )
    prefiltered = _apply_po_retained_prefilters(base_query, context, po_member_sql)
    return replace(
        prefiltered,
        plan_member_sql=po_member_sql,
        po_spatial_scope=context.po_scope if (context.po_scope.mixed_network_ids and po_member_sql is None) else None,
        use_resolved_taxonomy_arrays=has_resolved,
        name_has_trigram=has_trigram,
        include_total=False,
    )


async def build_combined_po_branch(
    context: CombinedPoGeoContext,
    *,
    score_ctx_cls: Any,
    append_scores: Callable[[list[str], Any, set[str]], Awaitable[Any]],
    build_nearby_query: Callable[..., Any],
    exact_geo_precision: Callable[[str], str],
) -> Any:
    """Build the public-office NearbySqlQuery branch for combined office + provider-only geo search."""
    po_scope = context.po_scope
    min_score, is_score_explicit = int(context.score_and_geo[0]), bool(context.score_and_geo[1])
    geo_bounds = tuple(context.score_and_geo[2:6]) if len(context.score_and_geo) >= 6 else None
    if _is_geo_outside_po_policy(
        po_scope, min_score=min_score, score_explicit=is_score_explicit, geo_bounds=geo_bounds
    ):
        return None
    from api.provider_geo_search import usable_provider_geo_search_for_modality

    po_provider_search = usable_provider_geo_search_for_modality(context.provider_search, context.unified_cols)
    context = replace(context, provider_search=po_provider_search)
    po_address_table_sql = scoped_public_base_address_relation_sql()
    po_filters, po_member_sql = _initial_po_geo_filters(
        po_scope,
        context.base_extra_filters,
        context.provider_search,
        min_score=min_score,
        score_explicit=is_score_explicit,
    )
    po_plan_pos = context.base_plan_pos
    _, po_has_provider_proj, po_source_shift = prepare_nearby_projection_filters(
        po_filters,
        po_address_table_sql,
        context.provider_search,
        {
            "minimum": context.minimum,
            "min_score": min_score,
            "pre_extra_clause": nearby_extra_clauses(po_filters, po_member_sql, po_plan_pos)[0],
            "ilike_clause": context.ilike_clause,
            "is_unified_geo": True,
            "claims_scope": _po_branch_claims_scope(context, po_address_table_sql),
        },
        {"scoped_relation": lambda *_args: None, "has_network_source_count": lambda: False},
    )
    po_plan_pos += po_source_shift
    await append_scores(
        po_filters,
        _po_score_filter_context(context, po_address_table_sql, po_has_provider_proj, score_ctx_cls),
        context.unified_cols,
    )
    po_extra_clause, _ = nearby_extra_clauses(po_filters, po_member_sql, po_plan_pos)
    return _build_po_branch_query(
        context,
        po_address_table_sql,
        po_extra_clause,
        po_member_sql,
        build_nearby_query=build_nearby_query,
        exact_geo_precision=exact_geo_precision,
    )


def append_po_counted_with(counted_with: tuple[Any, ...], po_scope: Any, provider_search: Any) -> tuple[Any, ...]:
    """Extend cursor total fingerprint with provider-only and custom-network scope keys."""
    if po_scope is not None:
        effective_source = provider_search.table_sql if provider_search is not None else po_scope.base_relation_sql
        counted_with = (
            *counted_with,
            (
                PO_DISCOVERY_VERSION,
                po_scope.pure_po_network_ids,
                po_scope.mixed_network_ids,
                po_scope.location_policy.fingerprint(),
                effective_source,
            ),
        )
    from api.custom_network_read_scope import current_unfiltered_custom_scope

    active_scope = current_network_address_scope()
    custom_scope = (
        active_scope.custom_scope
        if getattr(active_scope, "custom_scope", None) is not None
        else current_unfiltered_custom_scope()
    )
    if custom_scope is not None:
        return (*counted_with, custom_scope.fingerprint())
    return counted_with


async def is_authorized_zero_address_po(
    network_scope: Any,
    npi: int,
    request_session: Any,
    *,
    is_profile_present: bool,
    address_key: str | None,
    address_site_key: str | None,
) -> bool:
    """Authorize zero-address detail reads for verified provider-only or custom-network NPIs."""
    has_po = bool(getattr(network_scope, "has_provider_only", False))
    has_custom = bool(getattr(network_scope, "has_custom_networks", False))
    if (
        network_scope is None
        or not (has_po or has_custom)
        or not is_profile_present
        or address_key is not None
        or address_site_key is not None
    ):
        return False
    detail_session = request_session
    if detail_session is None:
        from db.connection import current_session

        try:
            detail_session = current_session()
        except RuntimeError:
            return False
    if has_po and npi in await resolve_point_provider_only_npis(detail_session, network_scope.provider_only, [npi]):
        return True
    if has_custom:
        from api.custom_network_read_scope import fetch_custom_member_npis

        return npi in await fetch_custom_member_npis(detail_session, network_scope.custom_scope, [npi])
    return False


def _build_batch_statement(
    query: NpiAddressBatchQuery,
    npis: Sequence[int],
    build_npi_filters: Callable[..., list[Any]],
) -> Any:
    """Build one SQLAlchemy SELECT for an NPI batch using the configured columns, filters, and order."""
    npi_filters = build_npi_filters(
        query.address_model,
        query.address_table,
        list(npis),
        has_inferred_npi="inferred_npi" in query.existing_columns,
    )
    stmt = select(*query.selected_columns).where(*npi_filters, *query.extra_filters).where(query.type_clause)
    if query.order_by_columns:
        stmt = stmt.order_by(*query.order_by_columns)
    return stmt


def address_identity_filter(
    address_model: Any,
    address_table: Any,
    address_row_identities: Sequence[str] | None,
) -> tuple[set[str], Any | None]:
    """Translate selected location/legacy address identities into a SQLAlchemy predicate."""
    selected_identities = {str(identity) for identity in (address_row_identities or []) if str(identity or "").strip()}
    if address_row_identities is None:
        return selected_identities, None
    if address_model is EntityAddressUnified:
        selected_keys = sorted(
            identity.split(":", 1)[1] for identity in selected_identities if identity.startswith("location:")
        )
        return selected_identities, (
            any_string_filter(address_table.c.location_key, selected_keys, "selected_location_keys")
            if selected_keys
            else false()
        )
    selected_checksums = sorted(
        int(identity.rsplit(":", 1)[1])
        for identity in selected_identities
        if identity.startswith("legacy:") and identity.rsplit(":", 1)[1].lstrip("-").isdigit()
    )
    return selected_identities, (
        any_bigint_filter(address_table.c.checksum, selected_checksums, "selected_checksums")
        if selected_checksums
        else false()
    )


def address_hydration_columns(
    address_model: Any,
    address_table: Any,
    existing_columns: set[str],
    hooks: NpiAddressEndpointHooks,
    *,
    include_sources: bool,
    include_evidence: bool,
    include_location_key: bool,
) -> list[Any]:
    """Select the hydrated columns permitted for the active serving address model."""
    allowed_columns = set(hooks.model_table_columns(NPIAddress))
    if address_model is EntityAddressUnified:
        allowed_columns.update(hooks.attribution_columns)
        allowed_columns.update(hooks.unified_extra_columns)
    if include_sources or include_evidence:
        allowed_columns.update(hooks.source_debug_columns)
    if include_evidence:
        allowed_columns.update(hooks.evidence_debug_columns)
    if include_location_key:
        allowed_columns.add("location_key")
    return [
        address_table.c[column.key]
        for column in address_table.columns
        if column.key in allowed_columns and column.key in existing_columns
    ]


@dataclass(frozen=True)
class NpiAddressEndpointHooks:
    """Endpoint callbacks read live from api.endpoint.npi so runtime monkeypatches stay respected."""

    address_serving_model: Callable[..., Awaitable[Any]]
    public_serving_column_keys: Callable[[], set[str]]
    table_columns: Callable[..., Awaitable[set[str]]]
    model_table_columns: Callable[[Any], set[str]]
    npi_batch_address_filters: Callable[..., list[Any]]
    detail_address_type_clause: Callable[[Any, Any], Any]
    execute_stmt: Callable[..., Awaitable[Any]]
    cap_deadline: Callable[[Any], Awaitable[Any]]
    read_fn: Callable[[Callable[[], Awaitable[Any]]], Awaitable[Any]]
    group_candidates: Callable[[Any, Sequence[Any]], dict[int, list[dict[str, Any]]]]
    hydrate_rows_map: Callable[..., dict[int, list[dict[str, Any]]]]
    address_source_filter: Callable[[Any, int], Any]
    address_score_filter: Callable[..., Any]
    candidate_column_names: Sequence[str]
    attribution_columns: AbstractSet[str]
    unified_extra_columns: AbstractSet[str]
    source_debug_columns: AbstractSet[str]
    evidence_debug_columns: AbstractSet[str]


def _endpoint_hooks() -> NpiAddressEndpointHooks:
    from api.endpoint import npi as npi_mod

    return NpiAddressEndpointHooks(
        npi_mod._address_serving_model,
        npi_mod._public_address_serving_column_keys,
        npi_mod._table_columns,
        npi_mod._model_table_columns,
        npi_mod._npi_batch_address_filters,
        npi_mod._provider_detail_address_type_clause,
        npi_mod._execute_stmt,
        npi_mod.cap_statement_at_deadline,
        npi_mod._npi_count_read,
        npi_mod._group_npi_location_candidates,
        npi_mod._hydrate_address_query_rows_map,
        npi_mod.address_source_filter,
        npi_mod.address_score_filter,
        npi_mod.NPI_LOCATION_CANDIDATE_COLUMNS,
        npi_mod.PUBLIC_ADDRESS_ATTRIBUTION_COLUMNS,
        npi_mod.UNIFIED_HYDRATION_EXTRA_COLUMNS,
        npi_mod.PUBLIC_ADDRESS_SOURCE_DEBUG_COLUMNS,
        npi_mod.PUBLIC_ADDRESS_EVIDENCE_DEBUG_COLUMNS,
    )


async def _execute_custom_public_base_stmt(
    stmt: Any,
    custom_scope: Any,
    *,
    session: Any,
    cap_deadline: Callable[[Any], Awaitable[Any]],
    read_fn: Callable[[Callable[[], Awaitable[Any]]], Awaitable[Any]],
) -> Any:
    """Execute a SQLAlchemy SELECT rewritten against the pinned public base relation for custom DB offices."""
    from sqlalchemy.sql import visitors

    from api.custom_network_read_scope import custom_public_base_address_relation_sql

    original = EntityAddressUnified.__table__
    needed_cols: list[str] = []
    seen_cols: set[str] = set()
    for element in visitors.iterate(stmt):
        if getattr(element, "table", None) is original and element.key not in seen_cols:
            seen_cols.add(element.key)
            needed_cols.append(element.key)
    if not needed_cols:
        needed_cols = [col.name for col in original.columns]
    base_sql = custom_public_base_address_relation_sql(custom_scope, columns=needed_cols)
    base_subquery = (
        text(f"SELECT * FROM {base_sql} AS _cn_pub_base")
        .columns(*[original.c[col] for col in needed_cols])
        .subquery("entity_address_unified")
    )

    def _replace(element: Any) -> Any:
        if element._deannotate() is original:
            return base_subquery
        if getattr(element, "table", None) is original:
            return base_subquery.c[element.key]
        return None

    rewritten = visitors.replacement_traverse(stmt, {}, _replace)
    cn_session = require_po_session(session)
    await cap_deadline(cn_session)
    return await read_fn(lambda: cn_session.execute(rewritten))


async def _execute_po_batch_addresses(
    query: NpiAddressBatchQuery,
    hooks: NpiAddressEndpointHooks,
    active_scope: Any,
    statement: Any,
    *,
    session: Any,
    map_rows: Callable[[Any], dict[int, list[dict[str, Any]]]],
) -> dict[int, list[dict[str, Any]]]:
    po_session = require_po_session(session)
    po_npis = await resolve_point_provider_only_npis(po_session, active_scope.provider_only, query.unique_npis)
    office_by_npi: dict[int, list[dict[str, Any]]] = {}
    is_std_pure_po = bool(getattr(active_scope, "is_standard_pure_provider_only", active_scope.is_pure_provider_only))
    if not is_std_pure_po:
        office_by_npi = map_rows(await hooks.execute_stmt(statement, session=session))
    if not po_npis:
        return office_by_npi
    po_statement = _build_batch_statement(query, sorted(po_npis), hooks.npi_batch_address_filters)
    po_result = await execute_public_base_stmt(
        po_statement,
        active_scope.provider_only,
        session=po_session,
        cap_deadline=hooks.cap_deadline,
        read_fn=hooks.read_fn,
        include_payer_logits=query.include_payer_logits,
    )
    public_by_npi = map_rows(po_result)
    for npi_address_rows in public_by_npi.values():
        for address_row in npi_address_rows:
            if isinstance(address_row, dict):
                address_row[PO_FALLBACK_ROW_FLAG] = True
    if is_std_pure_po:
        return public_by_npi
    return {
        provider_npi: merge_address_rows_by_location(
            office_by_npi.get(provider_npi, ()), public_by_npi.get(provider_npi, ())
        )
        for provider_npi in sorted(set(office_by_npi) | set(public_by_npi))
    }


def _merge_custom_db_rows(
    base_rows: Sequence[dict[str, Any]],
    custom_db_rows: Sequence[dict[str, Any]],
) -> list[dict[str, Any]]:
    merged_rows = merge_address_rows_by_location(base_rows, custom_db_rows)
    custom_keys = {
        str(custom_row.get("location_key") or custom_row.get("address_key") or "")
        for custom_row in custom_db_rows
        if isinstance(custom_row, dict)
    }
    custom_keys.discard("")
    for merged_row in merged_rows:
        if (
            isinstance(merged_row, dict)
            and str(merged_row.get("location_key") or merged_row.get("address_key") or "") in custom_keys
        ):
            merged_row.pop(PO_FALLBACK_ROW_FLAG, None)
    return merged_rows


async def _augment_custom_db_addresses(
    base_by_npi: dict[int, list[dict[str, Any]]],
    query: NpiAddressBatchQuery,
    hooks: NpiAddressEndpointHooks,
    custom_scope: Any,
    *,
    cn_session: Any,
    map_rows: Callable[[Any], dict[int, list[dict[str, Any]]]],
) -> dict[int, list[dict[str, Any]]]:
    from api.custom_network_read_scope import fetch_custom_member_npis

    if not (
        custom_scope.is_selected and custom_scope.db_plus_csv_networks and query.address_model is EntityAddressUnified
    ):
        return base_by_npi
    db_member_npis = await fetch_custom_member_npis(cn_session, custom_scope, query.unique_npis, db_only=True)
    if not db_member_npis:
        return base_by_npi
    cn_db_stmt = _build_batch_statement(query, sorted(db_member_npis), hooks.npi_batch_address_filters)
    cn_db_result = await _execute_custom_public_base_stmt(
        cn_db_stmt,
        custom_scope,
        session=cn_session,
        cap_deadline=hooks.cap_deadline,
        read_fn=hooks.read_fn,
    )
    cn_db_by_npi = map_rows(cn_db_result)
    return {
        provider_npi: _merge_custom_db_rows(base_by_npi.get(provider_npi, ()), cn_db_by_npi.get(provider_npi, ()))
        for provider_npi in sorted(set(base_by_npi) | set(cn_db_by_npi))
    }


async def _augment_custom_csv_addresses(
    base_by_npi: dict[int, list[dict[str, Any]]],
    unique_npis: Sequence[int],
    custom_scope: Any,
    custom_options: Mapping[str, Any] | None,
    *,
    cn_session: Any,
) -> dict[int, list[dict[str, Any]]]:
    from api.custom_network_read_scope import (
        CustomLocationFilter,
        fetch_custom_npi_locations_map,
        merge_custom_locations_with_score_floor,
    )

    opts = custom_options or {}
    raw_identities = opts.get("address_row_identities")
    selected_lkeys = (
        {str(identity).split(":", 1)[1] for identity in raw_identities if str(identity).startswith("location:")}
        if raw_identities is not None
        else None
    )
    location_filter = CustomLocationFilter(
        address_key=opts.get("address_key"),
        address_site_key=opts.get("address_site_key"),
        location_keys=None,
        min_address_score=int(opts.get("min_address_score") or 0),
        min_address_sources=int(opts.get("min_address_sources") or 0),
        unfiltered=custom_scope.is_unfiltered_owner,
    )
    custom_locs_by_npi = await fetch_custom_npi_locations_map(
        cn_session, custom_scope, unique_npis, location_filter=location_filter
    )
    if not custom_locs_by_npi:
        return base_by_npi
    merged = merge_custom_locations_with_score_floor(
        base_by_npi, custom_locs_by_npi, apply_score_floor=custom_scope.is_selected
    )
    if selected_lkeys is None:
        return merged
    return {
        provider_npi: [
            loc_row
            for loc_row in loc_rows
            if not loc_row.get("_custom_network_location") or str(loc_row.get("location_key") or "") in selected_lkeys
        ]
        for provider_npi, loc_rows in merged.items()
    }


async def execute_npi_address_batch(
    query: NpiAddressBatchQuery,
    hooks: NpiAddressEndpointHooks,
    *,
    session: Any,
    map_rows: Callable[[Any], dict[int, list[dict[str, Any]]]],
    custom_options: Mapping[str, Any] | None = None,
) -> dict[int, list[dict[str, Any]]]:
    """Execute a batch address query, merging standard, provider-only, and custom-network rows."""
    from api.custom_network_read_scope import current_unfiltered_custom_scope

    statement = _build_batch_statement(query, query.unique_npis, hooks.npi_batch_address_filters)
    active_scope = current_network_address_scope()
    custom_scope = (
        getattr(active_scope, "custom_scope", None) if active_scope is not None else current_unfiltered_custom_scope()
    )
    base_by_npi: dict[int, list[dict[str, Any]]] = {}
    if not getattr(active_scope, "is_custom_only", False):
        if getattr(active_scope, "has_provider_only", False) and query.address_model is EntityAddressUnified:
            base_by_npi = await _execute_po_batch_addresses(
                query, hooks, active_scope, statement, session=session, map_rows=map_rows
            )
        else:
            base_by_npi = map_rows(await hooks.execute_stmt(statement, session=session))
    if custom_scope is None or not (custom_scope.is_selected or custom_scope.is_unfiltered_owner):
        return base_by_npi
    cn_session = require_po_session(session)
    base_by_npi = await _augment_custom_db_addresses(
        base_by_npi, query, hooks, custom_scope, cn_session=cn_session, map_rows=map_rows
    )
    return await _augment_custom_csv_addresses(
        base_by_npi, query.unique_npis, custom_scope, custom_options, cn_session=cn_session
    )


def _candidate_extra_filters(
    address_model: Any,
    address_table: Any,
    existing_columns: set[str],
    options_by_name: Mapping[str, Any],
    hooks: NpiAddressEndpointHooks,
) -> list[Any] | None:
    extra_filters: list[Any] = []
    if options_by_name.get("min_address_sources"):
        extra_filters.append(hooks.address_source_filter(address_table, options_by_name["min_address_sources"]))
    if options_by_name.get("min_address_score"):
        is_explicit = bool(options_by_name.get("min_address_score_explicit"))
        extra_filters.append(
            hooks.address_score_filter(
                address_table, options_by_name["min_address_score"], explicit=is_explicit, allow_null=not is_explicit
            )
        )
    if options_by_name.get("address_key") is not None:
        extra_filters.append(address_table.c.address_key == options_by_name["address_key"])
    if options_by_name.get("address_site_key") is not None:
        if address_model is not EntityAddressUnified or "premise_key" not in existing_columns:
            return None
        extra_filters.append(address_table.c.premise_key == options_by_name["address_site_key"])
    return extra_filters


async def fetch_location_candidates_map(
    npis: Sequence[int],
    options_by_name: Mapping[str, Any],
) -> dict[int, list[dict[str, Any]]]:
    """Read ranking fields for many providers across explicit-office and provider-only scopes."""
    hooks = _endpoint_hooks()
    unique_npis = sorted({int(npi) for npi in npis})
    if not unique_npis:
        return {}
    session = options_by_name.get("session")
    address_model = await hooks.address_serving_model(
        hooks.public_serving_column_keys() - {"procedures_array", "medications_array"}, session=session
    )
    address_table = address_model.__table__
    existing_columns = await hooks.table_columns(
        address_model.__tablename__, session=session
    ) or hooks.model_table_columns(address_model)
    candidate_columns = [address_table.c[col] for col in hooks.candidate_column_names if col in existing_columns]
    extra_filters = _candidate_extra_filters(address_model, address_table, existing_columns, options_by_name, hooks)
    if extra_filters is None:
        return {}
    active_scope = current_network_address_scope()
    po_scope = (
        getattr(active_scope, "provider_only", None) if getattr(active_scope, "has_provider_only", False) else None
    )
    include_payer_logits = bool(
        po_scope is not None
        and address_model is EntityAddressUnified
        and po_scope.location_policy.corroboration_payer_keys
        and "payer_positive_logits" in existing_columns
    )
    query = NpiAddressBatchQuery(
        address_model,
        address_table,
        candidate_columns,
        unique_npis,
        existing_columns,
        extra_filters,
        hooks.detail_address_type_clause(address_model, address_table),
        include_payer_logits=include_payer_logits,
    )
    return await execute_npi_address_batch(
        query,
        hooks,
        session=session,
        map_rows=lambda query_result: hooks.group_candidates(query_result, candidate_columns),
        custom_options=options_by_name,
    )


async def fetch_address_rows_map(
    npis: Sequence[int],
    options_by_name: Mapping[str, Any],
) -> dict[int, list[dict[str, Any]]]:
    """Hydrate selected address rows for many NPIs across explicit-office and provider-only scopes."""
    hooks = _endpoint_hooks()
    unique_npis = sorted({int(npi) for npi in npis})
    if not unique_npis:
        return {}
    session = options_by_name.get("session")
    include_sources = bool(options_by_name.get("include_sources"))
    include_evidence = bool(options_by_name.get("include_evidence"))
    address_key = options_by_name.get("address_key")
    address_row_identities = options_by_name.get("address_row_identities")
    address_model = await hooks.address_serving_model(
        hooks.public_serving_column_keys() - {"procedures_array", "medications_array"}, session=session
    )
    address_table = address_model.__table__
    existing_columns = await hooks.table_columns(
        address_model.__tablename__, session=session
    ) or hooks.model_table_columns(address_model)
    selected_columns = address_hydration_columns(
        address_model,
        address_table,
        existing_columns,
        hooks,
        include_sources=include_sources,
        include_evidence=include_evidence,
        include_location_key=address_row_identities is not None,
    )
    extra_filters: list[Any] = [address_table.c.address_key == address_key] if address_key is not None else []
    selected_identities, identity_filter = address_identity_filter(address_model, address_table, address_row_identities)
    if identity_filter is not None:
        extra_filters.append(identity_filter)
    query = NpiAddressBatchQuery(
        address_model,
        address_table,
        selected_columns,
        unique_npis,
        existing_columns,
        extra_filters,
        hooks.detail_address_type_clause(address_model, address_table),
        (address_table.c.type, address_table.c.first_line, address_table.c.city_name),
    )
    return await execute_npi_address_batch(
        query,
        hooks,
        session=session,
        map_rows=lambda query_result: hooks.hydrate_rows_map(
            query_result,
            selected_columns,
            selected_identities,
            preserve_entity_type=include_sources or include_evidence,
        ),
        custom_options=options_by_name,
    )
