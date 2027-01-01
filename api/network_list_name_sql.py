# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Bounded SQL page builders for network-scoped name-filtered provider list searches."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from api.network_address_scope import scoped_address_relation_sql
from api.network_provider_only_location_policy import service_area_state_sql
from api.network_provider_only_scope import (
    _mixed_office_exists_sql,
    public_base_address_relation_sql,
)
from db.models import EntityAddressUnified

_NETWORK_NAME_TOP_LIMIT_SQL = "(CAST(:limit AS bigint) + CAST(:start AS bigint))"
_NETWORK_NAME_COMPACT_OFFICE_BOUND = 500_000
_NPI_DIGITS_REGEX_SQL = "'^[0-9]{10}$'"
_SELECTIVE_ADDRESS_FILTER_KEYS = (
    "zip_code",
    "phone_digits",
    "address_key",
    "npi",
    "plan_network",
)


@dataclass(frozen=True)
class NetworkNamePageSpec:
    """Shared inputs for building a network-scoped name-filtered list page query."""

    cte_name: str
    provider_npi_sql: str
    has_inferred_npi: bool
    order_by: str
    filters_by_name: Mapping[str, Any]
    clauses: Sequence[str]
    schema_name: str
    plan_predicate: str | None = None


def _is_supported_name_network_scope(network_scope: Any) -> bool:
    """Return True when the active canonical network scope supports bounded name paging."""
    if network_scope is None or getattr(network_scope, "has_custom_networks", False):
        return False
    if getattr(network_scope, "is_standard_pure_provider_only", False):
        return True
    if not (
        getattr(network_scope, "is_compact_network_selection", False)
        and network_scope.manifest.supports_location_lookup
    ):
        return False
    return bool(
        getattr(network_scope, "is_combined_provider_only", False)
        or not getattr(network_scope, "has_provider_only", False)
    )


def can_use_network_name_page(
    ctx: Any,
    filters_by_name: Mapping[str, Any],
    state: Any,
    access: Any,
    *,
    has_selective_name: bool,
    site_key_name: str,
) -> bool:
    """Return True when a network-scoped name search should use bounded network-first paging."""
    if not (
        _is_supported_name_network_scope(ctx.network_scope)
        and state.is_unified_search
        and state.npi_where
        and has_selective_name
        and ctx.order_by in ("npi", "relevance")
        and not ctx.inline_name_taxonomy_total
        and state.page_import_context is None
        and ctx.native_npis is None
        and not state.dynamic_code_parameters
        and not state.phone_candidates_join
        and not access.use_tiered_relevance
        and not access.use_bounded_broad_name_page
    ):
        return False
    blocking_keys = (*_SELECTIVE_ADDRESS_FILTER_KEYS, site_key_name)
    return not any(filters_by_name.get(key) not in (None, "", (), [], {}) for key in blocking_keys)


def _name_search_pushdowns(filters_by_name: Mapping[str, Any], clauses: Sequence[str]) -> list[str]:
    """Extract sargable state/city/type predicates safe to push into network_geo_search."""
    predicates: list[str] = []
    if filters_by_name.get("state"):
        predicates.append("g.state_name = :state")
    if filters_by_name.get("city"):
        predicates.append("g.city_name = :city")
    for clause in clauses:
        stripped = clause.strip()
        if stripped.startswith("c.type ") and "(" not in stripped.split("IN", 1)[0]:
            predicates.append(f"g.{stripped[2:]}")
    return predicates


def _office_base_rows_sql(layout: Any) -> str:
    """Build the full-column retained + custom office row source for key verification."""
    from api.network_compact_address import _office_rows
    from process.network_compact_layout import compact_identifier, with_optional_address_columns

    columns = ",".join(
        compact_identifier(col.name)
        for col in EntityAddressUnified.__table__.columns
        if col.name != "canonical_network_ids"
    )
    return with_optional_address_columns(_office_rows(layout, columns))


def _name_order_tokens(order_by: str) -> tuple[str, str, str, str]:
    """Return projection and ordering SQL fragments for NPI or relevance name paging."""
    if order_by == "relevance":
        return (
            "npi, relevance_score",
            "relevance_score DESC, npi ASC",
            "fn.npi, fn.relevance_score",
            "fn.relevance_score DESC, fn.npi ASC",
        )
    return "npi", "npi ASC", "fn.npi", "fn.npi ASC"


def _large_office_name_arm_sql(
    spec: NetworkNamePageSpec,
    office_lookup_sql: str,
    clauses_sql: str,
) -> str:
    """Build a sorted-name-CTE EXISTS arm with location_lookup for large networks."""
    _out_cols, _out_order, fn_cols, fn_order = _name_order_tokens(spec.order_by)
    ranked_cols = "ranked.npi, ranked.relevance_score" if spec.order_by == "relevance" else "ranked.npi"
    ranked_order = "ranked.relevance_score DESC, ranked.npi ASC" if spec.order_by == "relevance" else "ranked.npi ASC"
    return (
        f"SELECT {fn_cols} "
        "FROM ("
        f"SELECT {ranked_cols} FROM {spec.cte_name} AS ranked "
        f"ORDER BY {ranked_order} OFFSET 0"
        ") AS fn "
        "WHERE EXISTS ("
        f"SELECT 1 FROM {office_lookup_sql} AS c "
        f"WHERE {spec.provider_npi_sql} = fn.npi AND {clauses_sql} OFFSET 0"
        ") "
        f"ORDER BY {fn_order} LIMIT {_NETWORK_NAME_TOP_LIMIT_SQL}"
    )


def _v2_office_name_ctes(
    layout: Any,
    network_param: str,
    spec: NetworkNamePageSpec,
    small_gate: str,
) -> str:
    """Build bounded network_geo_search hash-join CTEs ordered for early-stop EXISTS."""
    from api.network_compact_address import _relation

    artifact_binds = " AND ".join(
        f"CAST(:_compact_artifact_{idx} AS uuid) IS NOT NULL" for idx, _artifact in enumerate(layout.artifacts)
    )
    pushdowns = _name_search_pushdowns(spec.filters_by_name, spec.clauses)
    extra_filter = (" AND " + " AND ".join(f"({pred})" for pred in pushdowns)) if pushdowns else ""
    geo_npi_expr = "COALESCE(g.npi, g.inferred_npi)" if spec.has_inferred_npi else "g.npi"
    _out_cols, _out_order, fn_cols, fn_order = _name_order_tokens(spec.order_by)
    return (
        "_net_name_bound AS MATERIALIZED ("
        f"SELECT COALESCE(SUM(ref.row_count), 0) AS total FROM ONLY {_relation(layout.ref_map)} ref "
        f"WHERE ref.network_id = ANY(CAST(:{network_param} AS integer[]))"
        "), _net_name_off_keys AS MATERIALIZED ("
        f"SELECT g.location_key, {fn_cols} "
        f"FROM ONLY {_relation(layout.network_search)} g "
        f"JOIN {spec.cte_name} AS fn ON fn.npi = {geo_npi_expr} "
        f"WHERE g.canonical_network_ids OPERATOR(public.&&) CAST(:{network_param} AS integer[]) "
        f"AND {artifact_binds}{extra_filter} AND {small_gate} "
        f"ORDER BY {fn_order}"
        ")"
    )


def _office_name_arm_with_ctes(
    layout: Any,
    network_param: str,
    spec: NetworkNamePageSpec,
    office_lookup_sql: str,
    clauses_sql: str,
) -> tuple[str, str]:
    """Build bounded network_geo_search hash-join + large sorted-EXISTS office name arm."""
    large_arm = _large_office_name_arm_sql(spec, office_lookup_sql, clauses_sql)
    has_v2_search = bool(
        layout is not None
        and layout.slice_contract_version == 2
        and layout.artifacts
        and layout.network_search is not None
    )
    if not has_v2_search:
        return "", large_arm
    out_cols, _out_order, _fn_cols, _fn_order = _name_order_tokens(spec.order_by)
    ok_cols = "_ok.npi, _ok.relevance_score" if spec.order_by == "relevance" else "_ok.npi"
    ok_order = "_ok.relevance_score DESC, _ok.npi ASC" if spec.order_by == "relevance" else "_ok.npi ASC"
    small_gate = f"(SELECT total <= {_NETWORK_NAME_COMPACT_OFFICE_BOUND} FROM _net_name_bound)"
    bound_ctes = _v2_office_name_ctes(layout, network_param, spec, small_gate)
    compact_arm = (
        f"SELECT DISTINCT {ok_cols} FROM _net_name_off_keys _ok "
        "WHERE EXISTS ("
        f"SELECT 1 FROM ({_office_base_rows_sql(layout)}) AS c "
        f"WHERE c.location_key = _ok.location_key AND {clauses_sql} AND {spec.provider_npi_sql} = _ok.npi OFFSET 0"
        ") "
        f"ORDER BY {ok_order} LIMIT {_NETWORK_NAME_TOP_LIMIT_SQL}"
    )
    office_arm = (
        f"SELECT {out_cols} FROM ({compact_arm}) AS _net_name_compact WHERE {small_gate} "
        "UNION ALL "
        f"SELECT {out_cols} FROM ({large_arm}) AS _net_name_large WHERE NOT {small_gate}"
    )
    return bound_ctes, office_arm


def _po_name_arm_sql(
    po_scope: Any,
    network_param: str,
    spec: NetworkNamePageSpec,
    po_clauses_sql: str,
    *,
    exclude_explicit_office: bool,
) -> str:
    """Intersect provider-only evidence with the name CTE before ordered address probes."""
    _out_cols, _out_order, fn_cols, fn_order = _name_order_tokens(spec.order_by)
    public_base_sql = public_base_address_relation_sql(po_scope)
    po_cols = "_po.npi, _po.relevance_score" if spec.order_by == "relevance" else "_po.npi"
    po_order = "_po.relevance_score DESC, _po.npi ASC" if spec.order_by == "relevance" else "_po.npi ASC"
    if exclude_explicit_office:
        inner_cols = f"_po_ev.network_id, _po_ev.provider_id, {fn_cols}"
        inner_order = f"{fn_order}, _po_ev.network_id, _po_ev.provider_id"
        mixed_guard = f"NOT {_mixed_office_exists_sql(po_scope)} AND "
    else:
        inner_cols = fn_cols
        inner_order = fn_order
        mixed_guard = ""
    return (
        f"SELECT DISTINCT {po_cols} "
        "FROM ("
        f"SELECT DISTINCT {inner_cols} "
        f"FROM {po_scope.evidence_relation_sql} AS _po_ev "
        f"JOIN {spec.cte_name} AS fn "
        "ON _po_ev.provider_system = 'npi' "
        f"AND _po_ev.provider_id ~ {_NPI_DIGITS_REGEX_SQL} "
        "AND (_po_ev.provider_id)::bigint = fn.npi "
        f"WHERE _po_ev.network_id = ANY(CAST(:{network_param} AS integer[])) "
        f"ORDER BY {inner_order} OFFSET 0"
        ") AS _po "
        f"WHERE {mixed_guard}EXISTS ("
        f"SELECT 1 FROM {public_base_sql} AS c "
        f"WHERE {spec.provider_npi_sql} = _po.npi AND {po_clauses_sql} OFFSET 0"
        ") "
        f"ORDER BY {po_order} LIMIT {_NETWORK_NAME_TOP_LIMIT_SQL}"
    )


def _po_name_clauses_sql(
    po_scope: Any,
    spec: NetworkNamePageSpec,
    *,
    is_combined: bool,
) -> str:
    """Build address filter clauses for the PO arm, stripping redundant pure-PO membership probes."""
    po_clauses = [clause for clause in spec.clauses if spec.plan_predicate is None or clause != spec.plan_predicate]
    if (
        is_combined
        and spec.filters_by_name.get("min_address_score") != 0
        and po_scope.location_policy.service_area_states
    ):
        po_clauses.append(service_area_state_sql("c", has_state_code=False))
    return " AND ".join(f"({clause})" for clause in po_clauses) if po_clauses else "TRUE"


def build_network_name_page_sql(
    network_scope: Any,
    spec: NetworkNamePageSpec,
) -> tuple[str, str, str | None]:
    """Build bounded eligible-NPI SQL for pure-office, pure-PO, and combined-PO name searches."""
    out_cols, out_order, _fn_cols, _fn_order = _name_order_tokens(spec.order_by)
    page_order_sql = f"ORDER BY {out_order}"
    clauses_sql = " AND ".join(f"({clause})" for clause in spec.clauses) if spec.clauses else "TRUE"
    if getattr(network_scope, "is_standard_pure_provider_only", False):
        po_scope = network_scope.provider_only
        po_clauses_sql = _po_name_clauses_sql(po_scope, spec, is_combined=False)
        po_arm = _po_name_arm_sql(po_scope, "_po_pure_network_ids", spec, po_clauses_sql, exclude_explicit_office=False)
        return f"SELECT {out_cols} FROM ({po_arm}) AS _net_name_page", page_order_sql, None
    office_lookup_sql = scoped_address_relation_sql(f"{spec.schema_name}.entity_address_unified", location_lookup=True)
    layout = network_scope.manifest.compact_layout
    if getattr(network_scope, "is_combined_provider_only", False):
        po_scope = network_scope.provider_only
        bound_ctes, office_arm = _office_name_arm_with_ctes(
            layout, "_po_office_network_ids", spec, office_lookup_sql, clauses_sql
        )
        po_clauses_sql = _po_name_clauses_sql(po_scope, spec, is_combined=True)
        arms = [office_arm]
        if po_scope.pure_po_network_ids:
            arms.append(
                _po_name_arm_sql(po_scope, "_po_pure_network_ids", spec, po_clauses_sql, exclude_explicit_office=False)
            )
        if po_scope.mixed_network_ids:
            arms.append(
                _po_name_arm_sql(po_scope, "_po_mixed_network_ids", spec, po_clauses_sql, exclude_explicit_office=True)
            )
        union_body = " UNION ".join(f"({arm})" for arm in arms)
        with_prefix = f"WITH {bound_ctes} " if bound_ctes else ""
        return (
            f"{with_prefix}SELECT {out_cols} FROM ({union_body}) AS _po_combined_name_page",
            page_order_sql,
            None,
        )
    bound_ctes, office_arm = _office_name_arm_with_ctes(
        layout, "_canonical_network_ids", spec, office_lookup_sql, clauses_sql
    )
    with_prefix = f"WITH {bound_ctes} " if bound_ctes else ""
    return (
        f"{with_prefix}SELECT {out_cols} FROM ({office_arm}) AS _net_name_page",
        page_order_sql,
        f"{office_lookup_sql} as c",
    )
